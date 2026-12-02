"""Global curation pipeline stage."""

from __future__ import annotations

from collections import Counter
import hashlib
from pathlib import Path
import shutil
import tempfile

from cumar.curation.filters import apply_filters
from cumar.curation.duckdb_utils import duckdb_settings_summary
from cumar.curation.sampling_duckdb import (
    sample_parquet_records,
    summarize_sampling_result,
)
from cumar.config import PipelineConfig
from cumar.io.readers import iter_curated_parquet
from cumar.io.writers import ChunkedParquetWriter, record_to_parquet_row
from cumar.pipelines._common import (
    annotated_path,
    config_from_path,
    curated_path,
    prepare_output_path,
    publish_prepared_parquet_artifact,
    progress_bar,
    rejected_path,
    stage_started_at,
    write_stage_summary,
)
from cumar.reports.counts import summarize_rejection_reason_counts
from cumar.schemas import CuratedMoleculeRecord, RecordStatus, StageResult


def run_curation(
    config_path: str,
    *,
    force: bool | None = None,
    progress: bool | None = None,
    workers: int | None = None,
) -> StageResult:
    """Run global filtering and sampling."""

    started_at = stage_started_at()
    config = config_from_path(
        config_path, force=force, progress=progress, workers=workers
    )
    curated_output = curated_path(config)
    rejected_output = rejected_path(config)
    input_path = annotated_path(config)
    write_curated = prepare_output_path(
        curated_output,
        config,
        stage_name="curate",
        upstream_paths=(input_path,),
    )
    write_rejected = prepare_output_path(
        rejected_output,
        config,
        stage_name="curate",
        upstream_paths=(input_path,),
    )
    if not write_curated and not write_rejected:
        return write_stage_summary(
            config,
            StageResult(
                stage_name="curate",
                output_paths=(curated_output, rejected_output),
                metrics={
                    "resumed": True,
                    "_started_at": started_at,
                    "_input_paths": (input_path,),
                },
            ),
        )
    if write_curated != write_rejected:
        raise RuntimeError(
            "Curation outputs are incomplete or partially resumed. "
            "Rebuild the stage with force=True."
        )

    curated_output.parent.mkdir(parents=True, exist_ok=True)
    temp_root = config.execution.scratch_dir or curated_output.parent
    temp_root.mkdir(parents=True, exist_ok=True)
    working_dir = Path(tempfile.mkdtemp(prefix=".curate.", dir=temp_root))
    try:
        accepted_temp = working_dir / "accepted.parquet"
        rejected_temp = working_dir / "rejected.parquet"
        annotated_count, accepted_count, rejected_count, rejection_summary = (
            _write_filtered_temp_artifacts(
                input_path,
                accepted_temp,
                rejected_temp,
                config,
            )
        )
        sampled_temp = _sampled_temp_path(accepted_temp, working_dir, config)
        sampling_summary = summarize_sampling_result(
            sampled_temp,
            config.sampling,
            execution=config.execution,
        )

        _, curated_count, curated_chunks = publish_prepared_parquet_artifact(
            sampled_temp,
            curated_output,
            config,
            stage_name="curate",
            upstream_paths=(input_path,),
        )
        _, final_rejected_count, rejected_chunks = publish_prepared_parquet_artifact(
            rejected_temp,
            rejected_output,
            config,
            stage_name="curate",
            upstream_paths=(input_path,),
        )
    finally:
        shutil.rmtree(working_dir, ignore_errors=True)

    return write_stage_summary(
        config,
        StageResult(
            stage_name="curate",
            output_paths=(curated_output, rejected_output),
            metrics={
                "annotated_records": annotated_count,
                "filtered_accepted": accepted_count,
                "filtered_rejected": rejected_count,
                "curated_records": curated_count,
                "curated_chunks": curated_chunks,
                "rejected_records": final_rejected_count,
                "rejected_chunks": rejected_chunks,
                "rejection_summary": rejection_summary,
                "sampling_summary": sampling_summary,
                "duckdb": duckdb_settings_summary(config.execution),
                "_started_at": started_at,
                "_throughput_records": curated_count,
                "_input_paths": (input_path,),
            },
        ),
    )


def _write_filtered_temp_artifacts(
    input_path: Path,
    accepted_temp: Path,
    rejected_temp: Path,
    config: PipelineConfig,
) -> tuple[int, int, int, dict[str, object]]:
    """Filter annotated records once and write accepted/rejected temp artifacts."""

    accepted_writer = ChunkedParquetWriter(
        accepted_temp,
        chunk_size=config.execution.chunk_size,
    )
    rejected_writer = ChunkedParquetWriter(
        rejected_temp,
        chunk_size=config.execution.chunk_size,
    )

    annotated_count = 0
    rejection_reasons: Counter[str] = Counter()
    for record in progress_bar(
        iter_curated_parquet(input_path),
        config,
        desc="curate:filter",
    ):
        annotated_count += 1
        filtered_record = apply_filters(record, config.filters, config.descriptors)
        if filtered_record.filter_status == RecordStatus.ACCEPTED:
            accepted_writer.write(
                _record_with_sampling_columns(filtered_record, config.sampling.seed)
            )
        else:
            rejected_writer.write(
                _selected_record_columns(
                    filtered_record,
                    config.curation.rejected_record_columns,
                )
            )
            if filtered_record.filter_reason:
                rejection_reasons[filtered_record.filter_reason] += 1

    _, accepted_count, _ = accepted_writer.close()
    _, rejected_count, _ = rejected_writer.close()
    return (
        annotated_count,
        accepted_count,
        rejected_count,
        summarize_rejection_reason_counts(rejection_reasons),
    )


def _sampled_temp_path(
    accepted_temp: Path,
    working_dir: Path,
    config: PipelineConfig,
) -> Path:
    """Return a temp artifact containing accepted records after sampling."""

    if not _requires_duckdb_sampling(config):
        return accepted_temp

    sampled_temp = working_dir / "sampled.parquet"
    return sample_parquet_records(
        accepted_temp,
        sampled_temp,
        config.sampling,
        execution=config.execution,
    )


def _requires_duckdb_sampling(config: PipelineConfig) -> bool:
    """Return whether the sampling config needs global DuckDB selection."""

    return (
        bool(config.sampling.scaffold_caps) or config.sampling.target_size is not None
    )


def _record_with_sampling_columns(
    record: CuratedMoleculeRecord,
    seed: int,
) -> dict[str, object]:
    """Return a curated record row enriched with deterministic sampling helper columns."""

    row = record_to_parquet_row(record)
    row["sampling_rank"] = _sampling_rank(seed, record.molecule_id)
    row["source_key"] = record.primary_source.lower()
    row["scaffold_key"] = record.bemis_murcko_scaffold or record.canonical_smiles
    return row


def _selected_record_columns(
    record: CuratedMoleculeRecord,
    columns: tuple[str, ...],
) -> dict[str, object]:
    """Return a parquet row with only the requested record columns."""

    return {column: _selected_record_value(record, column) for column in columns}


def _selected_record_value(record: CuratedMoleculeRecord, column: str) -> object:
    if column in record.descriptors:
        return record.descriptors[column]
    if not hasattr(record, column):
        return None
    value = getattr(record, column)
    if hasattr(value, "value"):
        return value.value
    if isinstance(value, tuple):
        return list(value)
    return value


def _sampling_rank(seed: int, molecule_id: str) -> int:
    """Return a stable signed 63-bit sampling rank for a molecule."""

    payload = f"{seed}:{molecule_id}".encode("utf-8")
    digest = hashlib.sha256(payload).digest()
    return int.from_bytes(digest[:8], byteorder="big") & ((1 << 63) - 1)
