"""Ingestion pipeline stage."""

from __future__ import annotations

from cumar.pipelines._common import (
    config_from_path,
    prepare_output_path,
    progress_bar,
    raw_path,
    source_reader,
    stage_started_at,
    write_chunked_artifact,
    write_stage_summary,
)
from cumar.schemas import StageResult
from cumar.sources.zinc import zinc_input_paths


def run_ingest(
    config_path: str,
    *,
    force: bool | None = None,
    progress: bool | None = None,
    workers: int | None = None,
) -> StageResult:
    """Run raw source ingestion."""

    started_at = stage_started_at()
    config = config_from_path(config_path, force=force, progress=progress, workers=workers)
    output_paths = []
    metrics: dict[str, int] = {}
    total_records = 0
    for source in config.sources:
        if not source.enabled:
            continue
        upstream_paths = zinc_input_paths(source.path) if source.name.lower() == "zinc" else ()
        path = raw_path(config, source.name)
        if not prepare_output_path(path, config, stage_name="ingest", upstream_paths=upstream_paths):
            output_paths.append(path)
            continue

        records = progress_bar(
            source_reader(source).records(),
            config,
            desc=f"ingest:{source.name}",
        )
        _, record_count, chunk_count = write_chunked_artifact(
            records,
            path,
            config,
            stage_name="ingest",
            upstream_paths=upstream_paths,
        )
        output_paths.append(path)
        metrics[f"{source.name}.raw_records"] = record_count
        metrics[f"{source.name}.raw_chunks"] = chunk_count
        total_records += record_count

    return write_stage_summary(config, StageResult(
        stage_name="ingest",
        output_paths=tuple(output_paths),
        metrics={
            **metrics,
            "_started_at": started_at,
            "_throughput_records": total_records,
        },
    ))
