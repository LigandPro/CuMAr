"""Standardization pipeline stage."""

from __future__ import annotations

from collections.abc import Iterable

from cumar.chemistry.standardize import standardize_record
from cumar.config import PipelineConfig, StandardizationConfig
from cumar.execution import parallel_batch_records
from cumar.io.readers import iter_raw_parquet
from cumar.pipelines._common import (
    config_from_path,
    prepare_output_path,
    progress_bar,
    raw_path,
    stage_started_at,
    standardized_path,
    write_chunked_artifact,
    worker_count,
    write_stage_summary,
)
from cumar.schemas import (
    RawMoleculeRecord,
    RecordStatus,
    StageResult,
    StandardizedMoleculeRecord,
)

_WORKER_STANDARDIZATION_CONFIG: StandardizationConfig | None = None


def run_standardization(
    config_path: str,
    *,
    force: bool | None = None,
    progress: bool | None = None,
    workers: int | None = None,
) -> StageResult:
    """Run molecule parsing and standardization."""

    started_at = stage_started_at()
    config = config_from_path(config_path, force=force, progress=progress, workers=workers)
    output_paths = []
    metrics: dict[str, int] = {}
    input_paths = []
    total_records = 0
    for source in config.sources:
        if not source.enabled:
            continue
        path = standardized_path(config, source.name)
        input_path = raw_path(config, source.name)
        input_paths.append(input_path)
        if not prepare_output_path(
            path,
            config,
            stage_name="standardize",
            upstream_paths=(input_path,),
        ):
            output_paths.append(path)
            continue

        standardized = _standardized_records(
            iter_raw_parquet(input_path),
            config,
            config.standardization,
            batch_size=config.execution.batch_size,
            workers=worker_count(config),
        )
        standardized = progress_bar(
            standardized,
            config,
            desc=f"standardize:{source.name}",
        )
        status_counts: dict[RecordStatus, int] = {}
        standardized = _with_standardization_status_counts(standardized, status_counts)
        _, record_count, chunk_count = write_chunked_artifact(
            standardized,
            path,
            config,
            stage_name="standardize",
            upstream_paths=(input_path,),
        )

        accepted = status_counts.get(RecordStatus.ACCEPTED, 0)
        output_paths.append(path)
        metrics[f"{source.name}.standardized_records"] = record_count
        metrics[f"{source.name}.standardized_accepted"] = accepted
        metrics[f"{source.name}.standardized_failed"] = record_count - accepted
        metrics[f"{source.name}.standardized_chunks"] = chunk_count
        total_records += record_count

    return write_stage_summary(config, StageResult(
        stage_name="standardize",
        output_paths=tuple(output_paths),
        metrics={
            **metrics,
            "_started_at": started_at,
            "_throughput_records": total_records,
            "_input_paths": tuple(input_paths),
        },
    ))


def _standardized_records(
    records: Iterable[RawMoleculeRecord],
    pipeline_config: PipelineConfig,
    config: StandardizationConfig,
    *,
    batch_size: int,
    workers: int,
) -> Iterable[StandardizedMoleculeRecord]:
    yield from parallel_batch_records(
        records,
        _standardize_batch,
        config=pipeline_config,
        batch_size=batch_size,
        workers=workers,
        initializer=_initialize_standardization_worker,
        initargs=(config,),
    )


def _initialize_standardization_worker(config: StandardizationConfig) -> None:
    """Initialize process-local standardization settings."""

    global _WORKER_STANDARDIZATION_CONFIG
    _WORKER_STANDARDIZATION_CONFIG = config


def _standardize_batch(
    records: list[RawMoleculeRecord],
) -> list[StandardizedMoleculeRecord]:
    config = _active_standardization_config()
    return [standardize_record(record, config) for record in records]


def _active_standardization_config() -> StandardizationConfig:
    if _WORKER_STANDARDIZATION_CONFIG is None:
        raise RuntimeError("Standardization worker was not initialized")
    return _WORKER_STANDARDIZATION_CONFIG


def _with_standardization_status_counts(
    records: Iterable[StandardizedMoleculeRecord],
    status_counts: dict[RecordStatus, int],
) -> Iterable[StandardizedMoleculeRecord]:
    for record in records:
        status = record.standardization_status
        status_counts[status] = status_counts.get(status, 0) + 1
        yield record
