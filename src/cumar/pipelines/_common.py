"""Shared pipeline orchestration helpers."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import asdict, replace
from datetime import datetime
import errno
import hashlib
import json
from pathlib import Path
import resource
import shutil
import sys
import tempfile
import time
from typing import TypeVar

import pyarrow as pa
import pyarrow.parquet as pq
from tqdm import tqdm

from cumar.config import PipelineConfig, SourceConfig, load_config
from cumar.execution import resolve_worker_count as worker_count
from cumar.io.readers import read_curated_parquet, read_standardized_parquet
from cumar.io.writers import write_parquet_chunks
from cumar.schemas import CuratedMoleculeRecord, StageResult, StandardizedMoleculeRecord
from cumar.sources.base import MolecularSource
from cumar.sources.chemdiv import ChemdivSource
from cumar.sources.guacamol import GuacamolSource
from cumar.sources.molexp import MolExpSource
from cumar.sources.moses import MosesSource
from cumar.sources.pubchem import PubChemSource
from cumar.sources.zinc import ZincSource

T = TypeVar("T")
ARTIFACT_METADATA_VERSION = 1

SOURCE_REGISTRY: dict[str, type[MolecularSource]] = {
    "chemdiv": ChemdivSource,
    "guacamol": GuacamolSource,
    "molexp": MolExpSource,
    "moses": MosesSource,
    "pubchem": PubChemSource,
    "zinc": ZincSource,
}


class ArtifactValidationError(RuntimeError):
    """Raised when an existing pipeline artifact is unsafe to resume from."""


def config_from_path(
    config_path: str | Path,
    *,
    force: bool | None = None,
    progress: bool | None = None,
    workers: int | None = None,
) -> PipelineConfig:
    """Load a validated pipeline config."""

    config = load_config(config_path)
    execution = config.execution
    if force is not None:
        execution = replace(execution, force=force)
    if progress is not None:
        execution = replace(execution, progress=progress)
    if workers is not None:
        execution = replace(execution, workers=workers)
    if execution != config.execution:
        config = replace(config, execution=execution)
    return config


def _timestamped_progress_desc(
    desc: str,
    now: datetime | None = None,
) -> str:
    timestamp = (now or datetime.now()).strftime("%d.%m.%Y; %H:%M")
    return f"[{timestamp}]{desc}"


class _TimestampedTqdm(tqdm):
    def __init__(
        self,
        *args,
        timestamp_desc: str,
        **kwargs,
    ) -> None:
        self._cumar_timestamp_desc = timestamp_desc
        kwargs["desc"] = _timestamped_progress_desc(timestamp_desc)
        super().__init__(*args, **kwargs)

    def display(self, msg=None, pos=None) -> bool | None:
        self.desc = _timestamped_progress_desc(self._cumar_timestamp_desc)
        return super().display(msg=msg, pos=pos)


def progress_bar(
    iterable: Iterable[T],
    config: PipelineConfig,
    *,
    desc: str,
    total: int | None = None,
    unit: str = "records",
) -> Iterable[T]:
    """Wrap an iterable with tqdm when progress reporting is enabled."""

    if not config.execution.progress:
        return iterable
    return _TimestampedTqdm(
        iterable,
        timestamp_desc=desc,
        total=total,
        unit=unit,
        file=sys.stdout,
    )


def source_reader(source: SourceConfig) -> MolecularSource:
    """Instantiate the configured source reader."""

    reader_cls = SOURCE_REGISTRY.get(source.name.lower())
    if reader_cls is None:
        supported = ", ".join(sorted(SOURCE_REGISTRY))
        raise ValueError(f"Unsupported source '{source.name}'. Supported sources: {supported}")
    return reader_cls(source)


def raw_path(config: PipelineConfig, source_name: str) -> Path:
    return config.run.output_dir / "raw" / f"{source_name}.parquet"


def standardized_path(config: PipelineConfig, source_name: str) -> Path:
    return config.run.output_dir / "standardized" / f"{source_name}.parquet"


def deduplicated_path(config: PipelineConfig) -> Path:
    return config.run.output_dir / "merged" / "curated_deduplicated.parquet"


def annotated_path(config: PipelineConfig) -> Path:
    return config.run.output_dir / "curated" / "curated_annotated.parquet"


def curated_path(config: PipelineConfig) -> Path:
    return config.run.output_dir / "curated" / "curated_all.parquet"


def rejected_path(config: PipelineConfig) -> Path:
    return config.run.output_dir / "curated" / "rejected.parquet"


def split_path(config: PipelineConfig) -> Path:
    return config.run.output_dir / "curated" / "curated_split.parquet"


def metadata_path(config: PipelineConfig) -> Path:
    return config.run.output_dir / "curated" / "metadata.parquet"


def manifest_path(config: PipelineConfig) -> Path:
    return config.run.output_dir / "manifest.json"


def stage_summary_path(config: PipelineConfig, stage_name: str) -> Path:
    return config.run.output_dir / "reports" / "stages" / f"{stage_name}.json"


def enabled_sources(config: PipelineConfig) -> tuple[SourceConfig, ...]:
    return tuple(source for source in config.sources if source.enabled)


def read_all_standardized(config: PipelineConfig) -> list[StandardizedMoleculeRecord]:
    """Read all enabled standardized source artifacts."""

    records: list[StandardizedMoleculeRecord] = []
    for source in enabled_sources(config):
        records.extend(read_standardized_parquet(standardized_path(config, source.name)))
    return records


def read_curated(path: Path) -> list[CuratedMoleculeRecord]:
    """Read curated records if the artifact exists."""

    if not path.exists():
        return []
    return read_curated_parquet(path)


def count_by_attribute(records: Iterable[object], attribute: str) -> dict[str, int]:
    """Count records by a simple attribute value."""

    counts: dict[str, int] = {}
    for record in records:
        value = getattr(record, attribute)
        if hasattr(value, "value"):
            value = value.value
        key = str(value)
        counts[key] = counts.get(key, 0) + 1
    return counts


def write_stage_summary(config: PipelineConfig, result: StageResult) -> StageResult:
    """Write a small JSON summary for one stage and return the result."""

    metrics = dict(result.metrics)
    started_at = metrics.pop("_started_at", None)
    throughput_records = metrics.pop("_throughput_records", None)
    input_paths = tuple(Path(path) for path in metrics.pop("_input_paths", ()))
    if isinstance(started_at, int | float):
        metrics["telemetry"] = stage_telemetry(
            config,
            started_at=float(started_at),
            output_paths=result.output_paths,
            input_paths=input_paths,
            throughput_records=(
                int(throughput_records)
                if isinstance(throughput_records, int | float)
                else None
            ),
        )

    path = stage_summary_path(config, result.stage_name)
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "stage_name": result.stage_name,
        "output_paths": [str(output_path) for output_path in result.output_paths],
        "metrics": metrics,
    }
    path.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return StageResult(
        stage_name=result.stage_name,
        output_paths=result.output_paths,
        metrics=metrics,
    )


def stage_started_at() -> float:
    """Return a monotonic timestamp for stage telemetry."""

    return time.perf_counter()


def stage_telemetry(
    config: PipelineConfig,
    *,
    started_at: float,
    output_paths: Iterable[Path],
    input_paths: Iterable[Path] = (),
    throughput_records: int | None = None,
) -> dict[str, object]:
    """Build operational telemetry for a completed stage."""

    wall_time = max(0.0, time.perf_counter() - started_at)
    telemetry: dict[str, object] = {
        "wall_time_seconds": wall_time,
        "max_rss_mb": _max_rss_mb(),
        "workers": worker_count(config),
        "chunk_size": config.execution.chunk_size,
        "batch_size": config.execution.batch_size,
        "duckdb_threads": config.execution.duckdb_threads,
        "output_bytes": sum(artifact_size_bytes(path) for path in output_paths),
        "output_parquet_parts": sum(artifact_part_count(path) for path in output_paths),
        "input_bytes": sum(artifact_size_bytes(path) for path in input_paths),
        "free_bytes": {
            "output_dir": free_bytes_for_path(config.run.output_dir),
            "scratch_dir": (
                free_bytes_for_path(config.execution.scratch_dir)
                if config.execution.scratch_dir is not None
                else None
            ),
            "duckdb_temp_dir": (
                free_bytes_for_path(config.execution.duckdb_temp_dir)
                if config.execution.duckdb_temp_dir is not None
                else None
            ),
        },
    }
    if throughput_records is not None:
        telemetry["throughput_records"] = throughput_records
        telemetry["records_per_second"] = (
            throughput_records / wall_time if wall_time > 0 else None
        )
    return telemetry


def artifact_size_bytes(path: Path) -> int:
    """Return the byte size of a known pipeline artifact."""

    if not path.exists():
        return 0
    if path.is_dir():
        part_bytes = sum(part.stat().st_size for part in path.glob("part-*.parquet"))
        success_path = path / "_SUCCESS"
        success_bytes = success_path.stat().st_size if success_path.exists() else 0
        return part_bytes + success_bytes
    return path.stat().st_size


def artifact_part_count(path: Path) -> int:
    """Return the number of parquet parts for a pipeline artifact."""

    if not path.is_dir():
        return 0
    return sum(1 for _ in path.glob("part-*.parquet"))


def free_bytes_for_path(path: Path) -> int:
    """Return available bytes for the nearest existing parent of a path."""

    existing_path = path if path.exists() else _nearest_existing_parent(path)
    return shutil.disk_usage(existing_path).free


def artifact_complete(path: Path) -> bool:
    """Return whether a file or chunked parquet directory is complete."""

    if path.is_dir():
        try:
            validate_artifact(path)
        except ArtifactValidationError:
            return False
        return True
    return path.exists()


def prepare_output_path(
    path: Path,
    config: PipelineConfig,
    *,
    stage_name: str | None = None,
    upstream_paths: Iterable[Path] = (),
) -> bool:
    """Prepare an artifact path and return whether the caller should write it."""

    if config.execution.force and path.exists():
        if path.is_dir():
            shutil.rmtree(path)
        else:
            path.unlink()
    if path.exists():
        if config.execution.resume:
            validate_artifact(
                path,
                config=config,
                stage_name=stage_name,
                upstream_paths=tuple(upstream_paths),
            )
            return False
        raise ArtifactValidationError(
            f"Output artifact already exists and resume is disabled: {path}. "
            "Use force=True to rebuild it."
        )
    return True


def mark_complete(path: Path, metrics: dict[str, object] | None = None) -> None:
    """Write a completion marker for a chunked parquet artifact."""

    if not path.is_dir():
        return
    payload = metrics or {}
    (path / "_SUCCESS").write_text(
        json.dumps(payload, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )


def write_chunked_artifact(
    records: Iterable[object],
    path: Path,
    config: PipelineConfig,
    *,
    stage_name: str,
    upstream_paths: Iterable[Path] = (),
) -> tuple[Path, int, int]:
    """Write a chunked parquet artifact atomically with validated metadata."""

    temp_path = temporary_artifact_dir(path, config)
    upstream_tuple = tuple(upstream_paths)
    try:
        _, record_count, chunk_count = write_parquet_chunks(
            records,
            temp_path,
            chunk_size=config.execution.chunk_size,
        )
        metadata = artifact_metadata(
            temp_path,
            config,
            stage_name=stage_name,
            records=record_count,
            chunks=chunk_count,
            upstream_paths=upstream_tuple,
        )
        mark_complete(temp_path, metadata)
        validate_artifact(
            temp_path,
            config=config,
            stage_name=stage_name,
            upstream_paths=upstream_tuple,
        )
        publish_completed_dir(temp_path, path)
    finally:
        if temp_path.exists():
            shutil.rmtree(temp_path)
    return path, record_count, chunk_count


def publish_parquet_artifact(
    parquet_path: Path,
    path: Path,
    config: PipelineConfig,
    *,
    stage_name: str,
    upstream_paths: Iterable[Path] = (),
) -> tuple[Path, int, int]:
    """Publish existing parquet data as a validated chunked artifact without Python rows."""

    temp_path = temporary_artifact_dir(path, config)
    upstream_tuple = tuple(upstream_paths)
    try:
        record_count, chunk_count = _copy_parquet_chunks(
            parquet_path,
            temp_path,
            chunk_size=config.execution.chunk_size,
        )
        metadata = artifact_metadata(
            temp_path,
            config,
            stage_name=stage_name,
            records=record_count,
            chunks=chunk_count,
            upstream_paths=upstream_tuple,
        )
        mark_complete(temp_path, metadata)
        validate_artifact(
            temp_path,
            config=config,
            stage_name=stage_name,
            upstream_paths=upstream_tuple,
        )
        publish_completed_dir(temp_path, path)
    finally:
        if temp_path.exists():
            shutil.rmtree(temp_path)
    return path, record_count, chunk_count


def publish_prepared_parquet_artifact(
    parquet_path: Path,
    path: Path,
    config: PipelineConfig,
    *,
    stage_name: str,
    upstream_paths: Iterable[Path] = (),
) -> tuple[Path, int, int]:
    """Publish an already chunked parquet directory as a validated artifact."""

    if not parquet_path.is_dir():
        return publish_parquet_artifact(
            parquet_path,
            path,
            config,
            stage_name=stage_name,
            upstream_paths=upstream_paths,
        )

    upstream_tuple = tuple(upstream_paths)
    normalize_parquet_part_names(parquet_path)
    parts = _inspect_parts(parquet_path)
    record_count = sum(int(part["rows"]) for part in parts)
    chunk_count = len(parts)
    metadata = artifact_metadata(
        parquet_path,
        config,
        stage_name=stage_name,
        records=record_count,
        chunks=chunk_count,
        upstream_paths=upstream_tuple,
    )
    mark_complete(parquet_path, metadata)
    validate_artifact(
        parquet_path,
        config=config,
        stage_name=stage_name,
        upstream_paths=upstream_tuple,
    )
    publish_completed_dir(parquet_path, path)
    return path, record_count, chunk_count


def normalize_parquet_part_names(path: Path) -> None:
    """Rename parquet files in a directory to CuMAr's contiguous part names."""

    part_paths = sorted(path.glob("*.parquet"))
    temp_paths: list[Path] = []
    for index, part_path in enumerate(part_paths):
        temp_path = path / f".renaming-{index:06d}.parquet"
        part_path.replace(temp_path)
        temp_paths.append(temp_path)
    for index, temp_path in enumerate(temp_paths):
        temp_path.replace(path / f"part-{index:06d}.parquet")


def artifact_metadata(
    path: Path,
    config: PipelineConfig,
    *,
    stage_name: str,
    records: int,
    chunks: int,
    upstream_paths: Iterable[Path] = (),
) -> dict[str, object]:
    """Build completion metadata for a chunked parquet artifact."""

    parts = _inspect_parts(path)
    return {
        "metadata_version": ARTIFACT_METADATA_VERSION,
        "stage_name": stage_name,
        "config_hash": config_hash(config),
        "upstreams": {
            str(upstream_path): artifact_fingerprint(upstream_path)
            for upstream_path in upstream_paths
        },
        "records": records,
        "chunks": chunks,
        "parts": parts,
    }


def validate_artifact(
    path: Path,
    *,
    config: PipelineConfig | None = None,
    stage_name: str | None = None,
    upstream_paths: Iterable[Path] = (),
) -> dict[str, object]:
    """Validate a completed artifact and return its completion metadata."""

    if not path.exists():
        raise ArtifactValidationError(f"Output artifact does not exist: {path}")
    if not path.is_dir():
        return {"kind": "file", "path": str(path)}

    metadata = _read_success_metadata(path)
    if metadata.get("metadata_version") != ARTIFACT_METADATA_VERSION:
        raise ArtifactValidationError(
            f"Unsupported artifact metadata version for {path}: "
            f"{metadata.get('metadata_version')!r}"
        )
    if stage_name is not None and metadata.get("stage_name") != stage_name:
        raise ArtifactValidationError(
            f"Artifact stage mismatch for {path}: expected {stage_name}, "
            f"found {metadata.get('stage_name')!r}"
        )
    if config is not None and metadata.get("config_hash") != config_hash(config):
        raise ArtifactValidationError(
            f"Artifact config hash mismatch for {path}. Rebuild with force=True."
        )

    records = _nonnegative_int(metadata, "records", path)
    chunks = _nonnegative_int(metadata, "chunks", path)
    expected_parts = metadata.get("parts")
    if not isinstance(expected_parts, list):
        raise ArtifactValidationError(f"Artifact metadata is missing parts list: {path}")
    if len(expected_parts) != chunks:
        raise ArtifactValidationError(
            f"Artifact chunk count mismatch for {path}: metadata has {chunks}, "
            f"parts list has {len(expected_parts)}"
        )

    actual_parts = _inspect_parts(path)
    _validate_part_metadata(path, expected_parts, actual_parts, records, chunks)

    if upstream_paths:
        expected_upstreams = metadata.get("upstreams")
        if not isinstance(expected_upstreams, dict):
            raise ArtifactValidationError(
                f"Artifact metadata is missing upstream fingerprints: {path}"
            )
        actual_upstreams = {
            str(upstream_path): artifact_fingerprint(upstream_path)
            for upstream_path in upstream_paths
        }
        if expected_upstreams != actual_upstreams:
            raise ArtifactValidationError(
                f"Artifact upstream fingerprint mismatch for {path}. "
                "Rebuild with force=True."
            )
    return metadata


def artifact_fingerprint(path: Path) -> dict[str, object]:
    """Return a cheap deterministic fingerprint for an upstream artifact."""

    if not path.exists():
        raise ArtifactValidationError(f"Upstream artifact does not exist: {path}")
    if not path.is_dir():
        stat = path.stat()
        return {
            "kind": "file",
            "size_bytes": stat.st_size,
            "mtime_ns": stat.st_mtime_ns,
        }

    metadata = validate_artifact(path)
    success_bytes = (path / "_SUCCESS").read_bytes()
    parts = _inspect_parts(path)
    return {
        "kind": "chunked_parquet",
        "success_sha256": hashlib.sha256(success_bytes).hexdigest(),
        "records": metadata.get("records"),
        "chunks": metadata.get("chunks"),
        "parts": parts,
    }


def config_hash(config: PipelineConfig) -> str:
    """Return a stable hash for data-affecting pipeline configuration."""

    payload = _json_safe(asdict(config))
    if isinstance(payload, dict):
        payload.pop("reporting", None)
        splitting = payload.get("splitting")
        if isinstance(splitting, dict) and splitting.get("counts") is None:
            splitting.pop("counts", None)
        execution = payload.get("execution")
        if isinstance(execution, dict):
            payload["execution"] = {}
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def atomic_replace_dir(temp_path: Path, final_path: Path) -> None:
    """Atomically publish a completed artifact directory where possible."""

    final_path.parent.mkdir(parents=True, exist_ok=True)
    if final_path.exists():
        if final_path.is_dir():
            shutil.rmtree(final_path)
        else:
            final_path.unlink()
    temp_path.replace(final_path)


def publish_completed_dir(temp_path: Path, final_path: Path) -> None:
    """Publish a completed artifact directory, writing _SUCCESS last across filesystems."""

    try:
        atomic_replace_dir(temp_path, final_path)
    except OSError as error:
        if error.errno != errno.EXDEV:
            raise
        _copy_completed_dir_cross_device(temp_path, final_path)


def _copy_completed_dir_cross_device(temp_path: Path, final_path: Path) -> None:
    success_path = temp_path / "_SUCCESS"
    success_text = success_path.read_text(encoding="utf-8") if success_path.exists() else None
    if final_path.exists():
        if final_path.is_dir():
            shutil.rmtree(final_path)
        else:
            final_path.unlink()
    try:
        shutil.copytree(
            temp_path,
            final_path,
            ignore=lambda _dir, names: {"_SUCCESS"} if "_SUCCESS" in names else set(),
        )
        if success_text is not None:
            (final_path / "_SUCCESS").write_text(success_text, encoding="utf-8")
    except Exception:
        if final_path.exists():
            if final_path.is_dir():
                shutil.rmtree(final_path)
            else:
                final_path.unlink()
        raise
    shutil.rmtree(temp_path)


def temporary_artifact_dir(final_path: Path, config: PipelineConfig | None = None) -> Path:
    """Create a temporary artifact directory next to a final artifact path."""

    root = config.execution.scratch_dir if config is not None else None
    if root is None:
        root = final_path.parent
    root.mkdir(parents=True, exist_ok=True)
    return Path(tempfile.mkdtemp(prefix=f".{final_path.name}.", dir=root))


def _copy_parquet_chunks(
    input_path: Path,
    output_path: Path,
    *,
    chunk_size: int,
) -> tuple[int, int]:
    if chunk_size <= 0:
        raise ValueError("chunk_size must be positive")
    output_path.mkdir(parents=True, exist_ok=True)
    pending_batches: list[pa.RecordBatch] = []
    pending_rows = 0
    total_rows = 0
    chunk_index = 0
    schema: pa.Schema | None = None

    def flush() -> None:
        nonlocal chunk_index, pending_batches, pending_rows
        if not pending_batches:
            return
        if schema is None:
            raise RuntimeError("Cannot flush parquet batches without a schema")
        table = pa.Table.from_batches(pending_batches, schema=schema)
        _write_parquet_table_part(table, output_path, chunk_index)
        pending_batches = []
        pending_rows = 0
        chunk_index += 1

    for batch in _iter_parquet_batches(input_path, batch_size=chunk_size):
        if schema is None:
            schema = batch.schema
        offset = 0
        while offset < batch.num_rows:
            available = chunk_size - pending_rows
            next_batch = batch.slice(offset, available)
            pending_batches.append(next_batch)
            pending_rows += next_batch.num_rows
            total_rows += next_batch.num_rows
            offset += next_batch.num_rows
            if pending_rows >= chunk_size:
                flush()
    flush()
    return total_rows, chunk_index


def _iter_parquet_batches(input_path: Path, *, batch_size: int) -> Iterable[pa.RecordBatch]:
    if input_path.is_dir():
        for part_path in sorted(input_path.glob("part-*.parquet")):
            yield from pq.ParquetFile(part_path).iter_batches(batch_size=batch_size)
        return
    yield from pq.ParquetFile(input_path).iter_batches(batch_size=batch_size)


def _write_parquet_table_part(table: pa.Table, output_path: Path, chunk_index: int) -> None:
    part_path = output_path / f"part-{chunk_index:06d}.parquet"
    temp_path = output_path / f".{part_path.name}.tmp"
    pq.write_table(table, temp_path)
    temp_path.replace(part_path)


def _read_success_metadata(path: Path) -> dict[str, object]:
    success_path = path / "_SUCCESS"
    if not success_path.exists():
        raise ArtifactValidationError(f"Artifact is missing _SUCCESS marker: {path}")
    try:
        metadata = json.loads(success_path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as error:
        raise ArtifactValidationError(f"Artifact has invalid _SUCCESS JSON: {path}") from error
    if not isinstance(metadata, dict):
        raise ArtifactValidationError(f"Artifact _SUCCESS must contain a JSON object: {path}")
    return metadata


def _inspect_parts(path: Path) -> list[dict[str, object]]:
    parts: list[dict[str, object]] = []
    for part_path in sorted(path.glob("part-*.parquet")):
        try:
            row_count = pq.ParquetFile(part_path).metadata.num_rows
        except Exception as error:
            raise ArtifactValidationError(f"Unreadable parquet part: {part_path}") from error
        parts.append({
            "name": part_path.name,
            "rows": row_count,
            "size_bytes": part_path.stat().st_size,
        })
    return parts


def _validate_part_metadata(
    path: Path,
    expected_parts: list[object],
    actual_parts: list[dict[str, object]],
    records: int,
    chunks: int,
) -> None:
    normalized_expected = [_part_metadata(part, path) for part in expected_parts]
    expected_names = [f"part-{index:06d}.parquet" for index in range(chunks)]
    actual_names = [str(part["name"]) for part in actual_parts]
    metadata_names = [str(part["name"]) for part in normalized_expected]
    if metadata_names != expected_names or actual_names != expected_names:
        raise ArtifactValidationError(f"Artifact parquet parts are missing or non-contiguous: {path}")
    if normalized_expected != actual_parts:
        raise ArtifactValidationError(f"Artifact parquet part metadata mismatch: {path}")
    actual_records = sum(int(part["rows"]) for part in actual_parts)
    if actual_records != records:
        raise ArtifactValidationError(
            f"Artifact row count mismatch for {path}: metadata has {records}, "
            f"parts contain {actual_records}"
        )


def _part_metadata(value: object, path: Path) -> dict[str, object]:
    if not isinstance(value, dict):
        raise ArtifactValidationError(f"Invalid part metadata entry in {path}")
    name = value.get("name")
    rows = value.get("rows")
    size_bytes = value.get("size_bytes")
    if not isinstance(name, str):
        raise ArtifactValidationError(f"Invalid part name in artifact metadata: {path}")
    if not isinstance(rows, int) or rows < 0:
        raise ArtifactValidationError(f"Invalid part row count in artifact metadata: {path}")
    if not isinstance(size_bytes, int) or size_bytes < 0:
        raise ArtifactValidationError(f"Invalid part size in artifact metadata: {path}")
    return {"name": name, "rows": rows, "size_bytes": size_bytes}


def _nonnegative_int(metadata: dict[str, object], key: str, path: Path) -> int:
    value = metadata.get(key)
    if not isinstance(value, int) or value < 0:
        raise ArtifactValidationError(f"Artifact metadata field {key!r} is invalid: {path}")
    return value


def _nearest_existing_parent(path: Path) -> Path:
    current = path
    while not current.exists():
        parent = current.parent
        if parent == current:
            return Path(".")
        current = parent
    return current


def _max_rss_mb() -> float:
    # Linux reports ru_maxrss in KiB.
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0


def _json_safe(value: object) -> object:
    if isinstance(value, Path):
        return str(value)
    if isinstance(value, dict):
        return {str(key): _json_safe(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_safe(item) for item in value]
    return value
