"""Deduplication pipeline stage."""

from __future__ import annotations

import heapq
import hashlib
from collections.abc import Iterable
from concurrent.futures import ProcessPoolExecutor, as_completed
from pathlib import Path
import shutil
import tempfile

import pyarrow as pa
import pyarrow.parquet as pq

from cumar.config import DeduplicationConfig, PipelineConfig
from cumar.curation.deduplicate import _CompactDedupGroup, _identity_value
from cumar.execution import resolve_worker_count
from cumar.io.readers import iter_standardized_parquet
from cumar.pipelines._common import (
    config_from_path,
    deduplicated_path,
    enabled_sources,
    prepare_output_path,
    progress_bar,
    stage_started_at,
    standardized_path,
    write_chunked_artifact,
    write_stage_summary,
)
from cumar.schemas import (
    CuratedMoleculeRecord,
    RecordStatus,
    StageResult,
    StandardizedMoleculeRecord,
)


def run_deduplication(
    config_path: str,
    *,
    force: bool | None = None,
    progress: bool | None = None,
    workers: int | None = None,
) -> StageResult:
    """Run global deduplication."""

    started_at = stage_started_at()
    config = config_from_path(config_path, force=force, progress=progress, workers=workers)
    path = deduplicated_path(config)
    upstream_paths = tuple(standardized_path(config, source.name) for source in enabled_sources(config))
    if not prepare_output_path(
        path,
        config,
        stage_name="deduplicate",
        upstream_paths=upstream_paths,
    ):
        return write_stage_summary(config, StageResult(
            stage_name="deduplicate",
            output_paths=(path,),
            metrics={
                "resumed": True,
                "_started_at": started_at,
                "_input_paths": upstream_paths,
            },
        ))

    work_dir = _temporary_deduplication_dir(config, path)
    try:
        partition_input_dir = work_dir / "partitioned_standardized"
        partition_output_dir = work_dir / "partitioned_deduplicated"
        effective_partitions = config.deduplication.partitions
        prescan_counts: dict[str, int] | None = None
        if config.deduplication.target_records_per_partition is not None:
            prescan_counts = _count_standardized_artifacts(config)
            effective_partitions = _effective_partition_count(
                config.deduplication,
                accepted_records=prescan_counts["accepted"],
            )
        standardized = progress_bar(
            _iter_standardized(config),
            config,
            desc="deduplicate:partition",
        )
        partition_metrics = _partition_standardized_records(
            standardized,
            partition_input_dir,
            config.deduplication,
            chunk_size=config.execution.chunk_size,
            partition_count=effective_partitions,
        )
        if prescan_counts is not None and (
            prescan_counts["records"] != partition_metrics["records"]
            or prescan_counts["accepted"] != partition_metrics["accepted"]
        ):
            raise RuntimeError("Deduplication prescan counts changed during partitioning")
        deduplication_metrics = _deduplicate_partitions(
            partition_input_dir,
            partition_output_dir,
            config.deduplication,
            chunk_size=config.execution.chunk_size,
            partition_count=effective_partitions,
            progress_config=config,
            workers=_deduplication_worker_count(config, override=workers),
        )
        deduplicated = _iter_merged_partition_outputs(
            partition_output_dir,
            effective_partitions,
        )
        deduplicated = progress_bar(
            deduplicated,
            config,
            desc="deduplicate:write-final",
            total=int(deduplication_metrics["unique_records"] or 0),
        )
        _, deduplicated_count, chunk_count = write_chunked_artifact(
            deduplicated,
            path,
            config,
            stage_name="deduplicate",
            upstream_paths=upstream_paths,
        )
    finally:
        if work_dir.exists():
            shutil.rmtree(work_dir)

    return write_stage_summary(config, StageResult(
        stage_name="deduplicate",
        output_paths=(path,),
        metrics={
            "standardized_records": partition_metrics["records"],
            "standardized_accepted": partition_metrics["accepted"],
            "deduplicated_records": deduplicated_count,
            "deduplicated_chunks": chunk_count,
            **_prefixed_metrics("partition", partition_metrics),
            **_prefixed_metrics("deduplicate", deduplication_metrics),
            "_started_at": started_at,
            "_throughput_records": deduplicated_count,
            "_input_paths": upstream_paths,
        },
    ))


def _iter_standardized(config) -> Iterable[StandardizedMoleculeRecord]:
    for source in enabled_sources(config):
        yield from iter_standardized_parquet(standardized_path(config, source.name))


def _deduplication_worker_count(config: PipelineConfig, *, override: int | None = None) -> int:
    if override is not None:
        if override <= 0:
            raise ValueError("Deduplication worker override must be positive")
        return override
    if config.deduplication.workers is not None:
        return config.deduplication.workers
    if config.execution.workers is not None:
        return resolve_worker_count(config)
    return 1


def _count_standardized_records(
    records: Iterable[StandardizedMoleculeRecord],
) -> dict[str, int]:
    counts = {"records": 0, "accepted": 0}
    for record in records:
        counts["records"] += 1
        if record.standardization_status == RecordStatus.ACCEPTED:
            counts["accepted"] += 1
    return counts


def _count_standardized_artifacts(config) -> dict[str, int]:
    counts = {"records": 0, "accepted": 0}
    part_paths = tuple(
        part_path
        for source in enabled_sources(config)
        for part_path in _standardized_artifact_parts(
            standardized_path(config, source.name)
        )
    )
    for part_path in progress_bar(
        part_paths,
        config,
        desc="deduplicate:prescan",
        total=len(part_paths),
        unit="parts",
    ):
        source_counts = _count_standardized_artifact(part_path)
        counts["records"] += source_counts["records"]
        counts["accepted"] += source_counts["accepted"]
    return counts


def _count_standardized_artifact(path: Path) -> dict[str, int]:
    counts = {"records": 0, "accepted": 0}
    parquet_file = pq.ParquetFile(path)
    counts["records"] += parquet_file.metadata.num_rows
    for batch in parquet_file.iter_batches(
        batch_size=8192,
        columns=["standardization_status"],
    ):
        for status in batch.column("standardization_status").to_pylist():
            if status == RecordStatus.ACCEPTED.value:
                counts["accepted"] += 1
    return counts


def _standardized_artifact_parts(path: Path) -> tuple[Path, ...]:
    if path.is_dir():
        return tuple(sorted(path.glob("part-*.parquet")))
    return (path,)


def _effective_partition_count(
    config: DeduplicationConfig,
    *,
    accepted_records: int,
) -> int:
    if config.target_records_per_partition is None:
        return config.partitions
    adaptive_partitions = _ceil_div(
        accepted_records,
        config.target_records_per_partition,
    )
    return max(config.partitions, adaptive_partitions)


def _partition_standardized_records(
    records: Iterable[StandardizedMoleculeRecord],
    output_dir: Path,
    config: DeduplicationConfig,
    *,
    chunk_size: int,
    partition_count: int | None = None,
) -> dict[str, int | float | None]:
    active_partition_count = partition_count or config.partitions
    writer_chunk_size = min(chunk_size, config.partition_write_chunk_size)
    counts = {"records": 0, "accepted": 0}
    partition_input_counts = [0] * active_partition_count
    writer = _PartitionWriter(
        output_dir,
        partition_count=active_partition_count,
        chunk_size=writer_chunk_size,
        max_buffered_rows=config.max_writer_buffered_rows,
    )
    try:
        for global_index, record in enumerate(records):
            counts["records"] += 1
            if record.standardization_status != RecordStatus.ACCEPTED:
                continue
            counts["accepted"] += 1
            identity = _identity_value(record, config.identity_key)
            partition_index = _partition_index(identity, active_partition_count)
            partition_input_counts[partition_index] += 1
            _validate_partition_size(
                partition_index,
                partition_input_counts[partition_index],
                config,
            )
            writer.write(
                partition_index,
                _standardized_partition_row(global_index, identity, record),
            )
    finally:
        writer.close()
    return {
        **counts,
        "partitions": active_partition_count,
        "non_empty_partitions": _non_empty_count(partition_input_counts),
        "max_partition_records": max(partition_input_counts, default=0),
        "mean_records_per_partition": (
            counts["accepted"] / active_partition_count
            if active_partition_count
            else 0.0
        ),
        "largest_partition_index": _largest_count_index(partition_input_counts),
        "partitions_over_max_records": _partitions_over_max(
            partition_input_counts,
            config.max_records_per_partition,
        ),
        **writer.metrics(),
    }


def _deduplicate_partitions(
    input_dir: Path,
    output_dir: Path,
    config: DeduplicationConfig,
    *,
    chunk_size: int,
    partition_count: int | None = None,
    progress_config: PipelineConfig | None = None,
    workers: int = 1,
) -> dict[str, int | float | None]:
    active_partition_count = partition_count or config.partitions
    active_workers = max(1, min(workers, active_partition_count))
    payloads = tuple(
        _DeduplicationPartitionTask(
            partition_index=partition_index,
            partition_count=active_partition_count,
            input_dir=input_dir,
            output_dir=output_dir,
            config=config,
            chunk_size=min(chunk_size, config.partition_write_chunk_size),
        )
        for partition_index in range(active_partition_count)
    )
    try:
        if active_workers <= 1:
            results = list(
                _progress_partition_results(
                    (_deduplicate_partition(task) for task in payloads),
                    progress_config=progress_config,
                    total=active_partition_count,
                )
            )
        else:
            results = _deduplicate_partitions_parallel(
                payloads,
                workers=active_workers,
                progress_config=progress_config,
            )
    except Exception:
        if output_dir.exists():
            shutil.rmtree(output_dir)
        raise

    unique_counts = [0] * active_partition_count
    writer_parts = 0
    writer_max_buffered_rows = 0
    writer_max_buffered_partition_rows = 0
    for result in results:
        partition_index = int(result["partition_index"])
        unique_counts[partition_index] = int(result["unique_records"])
        writer_parts += int(result["writer_parts"])
        writer_max_buffered_rows = max(
            writer_max_buffered_rows,
            int(result["writer_max_buffered_rows"]),
        )
        writer_max_buffered_partition_rows = max(
            writer_max_buffered_partition_rows,
            int(result["writer_max_buffered_partition_rows"]),
        )
    return {
        "partitions": active_partition_count,
        "non_empty_partitions": _non_empty_count(unique_counts),
        "unique_records": sum(unique_counts),
        "max_unique_records": max(unique_counts, default=0),
        "mean_unique_records_per_partition": (
            sum(unique_counts) / active_partition_count
            if active_partition_count
            else 0.0
        ),
        "largest_unique_partition_index": _largest_count_index(unique_counts),
        "writer_max_buffered_rows": writer_max_buffered_rows,
        "writer_max_buffered_partition_rows": writer_max_buffered_partition_rows,
        "writer_parts": writer_parts,
    }


class _DeduplicationPartitionTask:
    def __init__(
        self,
        *,
        partition_index: int,
        partition_count: int,
        input_dir: Path,
        output_dir: Path,
        config: DeduplicationConfig,
        chunk_size: int,
    ) -> None:
        self.partition_index = partition_index
        self.partition_count = partition_count
        self.input_dir = input_dir
        self.output_dir = output_dir
        self.config = config
        self.chunk_size = chunk_size


def _deduplicate_partitions_parallel(
    payloads: tuple[_DeduplicationPartitionTask, ...],
    *,
    workers: int,
    progress_config: PipelineConfig | None,
) -> list[dict[str, int]]:
    results: list[dict[str, int]] = []
    with ProcessPoolExecutor(max_workers=workers) as executor:
        futures = [executor.submit(_deduplicate_partition, payload) for payload in payloads]
        completed = _progress_partition_results(
            as_completed(futures),
            progress_config=progress_config,
            total=len(futures),
        )
        try:
            for future in completed:
                results.append(future.result())
        except Exception:
            for future in futures:
                future.cancel()
            raise
    return results


def _progress_partition_results(
    results: Iterable,
    *,
    progress_config: PipelineConfig | None,
    total: int,
) -> Iterable:
    if progress_config is None:
        return results
    return progress_bar(
        results,
        progress_config,
        desc="deduplicate:dedup-partitions",
        total=total,
        unit="partitions",
    )


def _deduplicate_partition(
    task: _DeduplicationPartitionTask,
) -> dict[str, int]:
    groups: dict[str, _CompactDedupGroup] = {}
    partition_dir = _partition_dir(task.input_dir, task.partition_index)
    for row in _iter_partition_rows(partition_dir):
        identity = str(row["identity"])
        global_index = int(row["global_index"])
        record = _standardized_from_partition_row(row)
        group = groups.get(identity)
        if group is None:
            groups[identity] = _CompactDedupGroup.create(
                identity=identity,
                index=global_index,
                record=record,
                priority=task.config.primary_source_priority,
            )
            continue
        group.add(
            index=global_index,
            record=record,
            priority=task.config.primary_source_priority,
        )

    writer = _PartitionWriter(
        task.output_dir,
        partition_count=task.partition_count,
        chunk_size=task.chunk_size,
        max_buffered_rows=task.config.max_writer_buffered_rows,
    )
    try:
        for group in sorted(groups.values(), key=lambda item: item.first_index):
            writer.write(
                task.partition_index,
                _curated_partition_row(
                    group.first_index,
                    group.to_curated(task.config),
                ),
            )
    finally:
        writer.close()

    return {
        "partition_index": task.partition_index,
        "unique_records": len(groups),
        **writer.metrics(),
    }


def _iter_merged_partition_outputs(
    output_dir: Path,
    partition_count: int,
) -> Iterable[CuratedMoleculeRecord]:
    iterators = [
        iter(_iter_partition_rows(_partition_dir(output_dir, partition_index)))
        for partition_index in range(partition_count)
    ]
    heap: list[tuple[int, int, dict[str, object]]] = []
    for partition_index, iterator in enumerate(iterators):
        try:
            row = next(iterator)
        except StopIteration:
            continue
        heapq.heappush(heap, (int(row["first_index"]), partition_index, row))

    while heap:
        _, partition_index, row = heapq.heappop(heap)
        yield _curated_from_partition_row(row)
        try:
            next_row = next(iterators[partition_index])
        except StopIteration:
            continue
        heapq.heappush(
            heap,
            (int(next_row["first_index"]), partition_index, next_row),
        )


def _temporary_deduplication_dir(config: PipelineConfig, final_path: Path) -> Path:
    root = config.execution.scratch_dir or final_path.parent
    root.mkdir(parents=True, exist_ok=True)
    return Path(tempfile.mkdtemp(prefix=".deduplicate.", dir=root))


def _partition_index(identity: str, partition_count: int) -> int:
    digest = hashlib.sha256(identity.encode("utf-8")).digest()
    return int.from_bytes(digest[:8], byteorder="big") % partition_count


def _partition_dir(root: Path, partition_index: int) -> Path:
    return root / f"partition-{partition_index:06d}"


def _ceil_div(numerator: int, denominator: int) -> int:
    if denominator <= 0:
        raise ValueError("denominator must be positive")
    if numerator <= 0:
        return 0
    return (numerator + denominator - 1) // denominator


def _validate_partition_size(
    partition_index: int,
    partition_size: int,
    config: DeduplicationConfig,
) -> None:
    limit = config.max_records_per_partition
    if limit is None or partition_size <= limit:
        return
    raise RuntimeError(
        "Deduplication partition exceeded max_records_per_partition: "
        f"partition={partition_index}, records={partition_size}, limit={limit}. "
        "Increase deduplication.partitions or target_records_per_partition."
    )


def _non_empty_count(counts: list[int]) -> int:
    return sum(1 for count in counts if count > 0)


def _largest_count_index(counts: list[int]) -> int | None:
    if not counts or max(counts) == 0:
        return None
    return max(range(len(counts)), key=counts.__getitem__)


def _partitions_over_max(counts: list[int], limit: int | None) -> int:
    if limit is None:
        return 0
    return sum(1 for count in counts if count > limit)


def _prefixed_metrics(
    prefix: str,
    metrics: dict[str, int | float | None],
) -> dict[str, int | float | None]:
    return {f"{prefix}_{key}": value for key, value in metrics.items()}


def _standardized_partition_row(
    global_index: int,
    identity: str,
    record: StandardizedMoleculeRecord,
) -> dict[str, object]:
    row = {
        "global_index": global_index,
        "identity": identity,
        "source": record.source,
        "source_original_id": record.source_original_id,
        "raw_smiles": record.raw_smiles,
        "canonical_smiles": record.canonical_smiles,
        "inchi": record.inchi,
        "inchikey": record.inchikey,
        "inchikey_first_block": record.inchikey_first_block,
        "standardization_status": record.standardization_status.value,
        "standardization_reason": record.standardization_reason,
    }
    if record.standardized_smiles and record.standardized_smiles != record.canonical_smiles:
        row["standardized_smiles"] = record.standardized_smiles
    return row


def _standardized_from_partition_row(row: dict[str, object]) -> StandardizedMoleculeRecord:
    return StandardizedMoleculeRecord(
        source=str(row["source"]),
        source_original_id=str(row["source_original_id"]),
        raw_smiles=str(row["raw_smiles"]),
        standardized_smiles=str(row.get("standardized_smiles") or row["canonical_smiles"]),
        canonical_smiles=str(row["canonical_smiles"]),
        inchi=str(row["inchi"]),
        inchikey=str(row["inchikey"]),
        inchikey_first_block=str(row["inchikey_first_block"]),
        standardization_status=RecordStatus(str(row["standardization_status"])),
        standardization_reason=_optional_str(row.get("standardization_reason")),
    )


def _curated_partition_row(
    first_index: int,
    record: CuratedMoleculeRecord,
) -> dict[str, object]:
    row = {
        "first_index": first_index,
        "molecule_id": record.molecule_id,
        "source_membership": list(record.source_membership),
        "primary_source": record.primary_source,
        "canonical_smiles": record.canonical_smiles,
        "inchikey": record.inchikey,
        "bemis_murcko_scaffold": record.bemis_murcko_scaffold,
        "generic_scaffold": record.generic_scaffold,
        "source": record.source,
        "source_original_id": record.source_original_id,
        "raw_smiles": record.raw_smiles,
        "inchi": record.inchi,
        "inchikey_first_block": record.inchikey_first_block,
    }
    if record.standardized_smiles and record.standardized_smiles != record.canonical_smiles:
        row["standardized_smiles"] = record.standardized_smiles
    return row


def _curated_from_partition_row(row: dict[str, object]) -> CuratedMoleculeRecord:
    return CuratedMoleculeRecord(
        molecule_id=str(row["molecule_id"]),
        source_membership=tuple(row.get("source_membership") or ()),
        primary_source=str(row["primary_source"]),
        canonical_smiles=str(row["canonical_smiles"]),
        inchikey=str(row["inchikey"]),
        bemis_murcko_scaffold=str(row["bemis_murcko_scaffold"]),
        generic_scaffold=str(row["generic_scaffold"]),
        source=str(row.get("source") or ""),
        source_original_id=str(row.get("source_original_id") or ""),
        raw_smiles=str(row.get("raw_smiles") or ""),
        standardized_smiles=str(row.get("standardized_smiles") or row["canonical_smiles"]),
        inchi=str(row.get("inchi") or ""),
        inchikey_first_block=str(row.get("inchikey_first_block") or ""),
    )


def _iter_partition_rows(
    partition_dir: Path,
    *,
    batch_size: int = 8192,
) -> Iterable[dict[str, object]]:
    if not partition_dir.exists():
        return
    for part_path in sorted(partition_dir.glob("part-*.parquet")):
        parquet_file = pq.ParquetFile(part_path)
        for batch in parquet_file.iter_batches(batch_size=batch_size):
            yield from batch.to_pylist()


def _optional_str(value: object) -> str | None:
    if value is None:
        return None
    text = str(value)
    return text or None


class _PartitionWriter:
    def __init__(
        self,
        root: Path,
        *,
        partition_count: int,
        chunk_size: int,
        max_buffered_rows: int,
    ) -> None:
        if chunk_size <= 0:
            raise ValueError("chunk_size must be positive")
        if max_buffered_rows < chunk_size:
            raise ValueError("max_buffered_rows must be >= chunk_size")
        self.root = root
        self.partition_count = partition_count
        self.chunk_size = chunk_size
        self.max_buffered_rows = max_buffered_rows
        self.buffers: dict[int, list[dict[str, object]]] = {}
        self.part_indices: dict[int, int] = {}
        self.total_buffered_rows = 0
        self.max_observed_buffered_rows = 0
        self.max_observed_partition_rows = 0

    def write(self, partition_index: int, row: dict[str, object]) -> None:
        if partition_index < 0 or partition_index >= self.partition_count:
            raise ValueError(f"Partition index out of range: {partition_index}")
        buffer = self.buffers.setdefault(partition_index, [])
        buffer.append(row)
        self.total_buffered_rows += 1
        self.max_observed_buffered_rows = max(
            self.max_observed_buffered_rows,
            self.total_buffered_rows,
        )
        self.max_observed_partition_rows = max(
            self.max_observed_partition_rows,
            len(buffer),
        )
        if len(buffer) >= self.chunk_size:
            self._flush(partition_index)
        elif self.total_buffered_rows >= self.max_buffered_rows:
            self._flush_largest_buffer()

    def close(self) -> None:
        for partition_index in list(self.buffers):
            self._flush(partition_index)

    def metrics(self) -> dict[str, int]:
        """Return writer buffering and part-count metrics."""

        return {
            "writer_max_buffered_rows": self.max_observed_buffered_rows,
            "writer_max_buffered_partition_rows": self.max_observed_partition_rows,
            "writer_parts": sum(self.part_indices.values()),
        }

    def _flush(self, partition_index: int) -> None:
        rows = self.buffers.get(partition_index, [])
        if not rows:
            return
        partition_dir = _partition_dir(self.root, partition_index)
        partition_dir.mkdir(parents=True, exist_ok=True)
        part_index = self.part_indices.get(partition_index, 0)
        part_path = partition_dir / f"part-{part_index:06d}.parquet"
        temp_path = partition_dir / f".{part_path.name}.tmp"
        pq.write_table(pa.Table.from_pylist(rows), temp_path)
        temp_path.replace(part_path)
        self.part_indices[partition_index] = part_index + 1
        self.total_buffered_rows -= len(rows)
        self.buffers[partition_index] = []

    def _flush_largest_buffer(self) -> None:
        if not self.buffers:
            return
        partition_index = max(
            self.buffers,
            key=lambda index: len(self.buffers[index]),
        )
        self._flush(partition_index)
