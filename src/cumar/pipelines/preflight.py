"""Operational preflight checks for large pipeline runs."""

from __future__ import annotations

import os
from pathlib import Path

from cumar.config import PipelineConfig, SourceConfig
from cumar.pipelines._common import (
    config_from_path,
    free_bytes_for_path,
    stage_started_at,
    write_stage_summary,
)
from cumar.schemas import StageResult
from cumar.sources.zinc import zinc_input_paths

BYTES_PER_CURATED_RECORD_ESTIMATE = 2_048


def run_preflight(
    config_path: str,
    *,
    force: bool | None = None,
    progress: bool | None = None,
    workers: int | None = None,
) -> StageResult:
    """Check disk capacity and write a preflight stage summary."""

    started_at = stage_started_at()
    config = config_from_path(config_path, force=force, progress=progress, workers=workers)
    metrics = preflight_metrics(config)
    result = write_stage_summary(
        config,
        StageResult(
            stage_name="preflight",
            metrics={**metrics, "_started_at": started_at},
        ),
    )
    if not metrics["passes"]:
        raise RuntimeError(str(metrics["failure_reason"]))
    return result


def preflight_metrics(config: PipelineConfig) -> dict[str, object]:
    """Estimate disk needs and available space for a configured run."""

    source_metrics = {
        source.name: _source_metrics(source)
        for source in config.sources
        if source.enabled
    }
    source_bytes = sum(
        int(metrics["size_bytes"])
        for metrics in source_metrics.values()
        if metrics["exists"]
    )
    estimated_curated_bytes = _estimated_curated_bytes(config, source_bytes)
    estimated_temporary_bytes = int(
        estimated_curated_bytes * config.execution.preflight_artifact_multiplier
    )
    required_free_bytes = max(
        config.execution.preflight_min_free_bytes,
        estimated_temporary_bytes,
    )
    output_required_free_bytes = max(
        config.execution.preflight_min_free_bytes,
        estimated_curated_bytes,
    )
    scratch_required_free_bytes = required_free_bytes
    duckdb_required_free_bytes = required_free_bytes
    output_free_bytes = free_bytes_for_path(config.run.output_dir)
    scratch_dir = config.execution.scratch_dir or config.run.output_dir
    scratch_free_bytes = free_bytes_for_path(scratch_dir)
    duckdb_free_bytes = (
        free_bytes_for_path(config.execution.duckdb_temp_dir)
        if config.execution.duckdb_temp_dir is not None
        else None
    )
    missing_sources = [
        source_name
        for source_name, metrics in source_metrics.items()
        if not metrics["exists"]
    ]
    failure_reason = _failure_reason(
        missing_sources=missing_sources,
        output_free_bytes=output_free_bytes,
        output_required_free_bytes=output_required_free_bytes,
        scratch_free_bytes=scratch_free_bytes,
        scratch_required_free_bytes=scratch_required_free_bytes,
        duckdb_free_bytes=duckdb_free_bytes,
        duckdb_required_free_bytes=duckdb_required_free_bytes,
    )
    return {
        "passes": failure_reason is None,
        "failure_reason": failure_reason,
        "source_bytes": source_bytes,
        "sources": source_metrics,
        "estimated_curated_bytes": estimated_curated_bytes,
        "estimated_temporary_bytes": estimated_temporary_bytes,
        "required_free_bytes": required_free_bytes,
        "required_free_bytes_by_location": {
            "output_dir": output_required_free_bytes,
            "scratch_dir": scratch_required_free_bytes,
            "duckdb_temp_dir": duckdb_required_free_bytes,
        },
        "free_bytes": {
            "output_dir": output_free_bytes,
            "scratch_dir": scratch_free_bytes,
            "duckdb_temp_dir": duckdb_free_bytes,
        },
        "settings": {
            "scratch_dir": str(config.execution.scratch_dir)
            if config.execution.scratch_dir is not None
            else None,
            "duckdb_temp_dir": str(config.execution.duckdb_temp_dir)
            if config.execution.duckdb_temp_dir is not None
            else None,
            "preflight_min_free_bytes": config.execution.preflight_min_free_bytes,
            "preflight_artifact_multiplier": (
                config.execution.preflight_artifact_multiplier
            ),
        },
    }


def _source_metrics(source: SourceConfig) -> dict[str, object]:
    exists = source.path.exists()
    paths = zinc_input_paths(source.path) if exists and source.name.lower() == "zinc" else (source.path,)
    return {
        "path": str(source.path),
        "exists": exists,
        "size_bytes": sum(_path_size_bytes(path) for path in paths) if exists else 0,
        "max_records": source.metadata.get("max_records"),
    }


def _estimated_curated_bytes(config: PipelineConfig, source_bytes: int) -> int:
    if config.sampling.target_size is None:
        return source_bytes
    return max(
        source_bytes,
        config.sampling.target_size * BYTES_PER_CURATED_RECORD_ESTIMATE,
    )


def _failure_reason(
    *,
    missing_sources: list[str],
    output_free_bytes: int,
    output_required_free_bytes: int,
    scratch_free_bytes: int,
    scratch_required_free_bytes: int,
    duckdb_free_bytes: int | None,
    duckdb_required_free_bytes: int,
) -> str | None:
    failures: list[str] = []
    if missing_sources:
        missing_text = ", ".join(sorted(missing_sources))
        failures.append(f"missing enabled source paths: {missing_text}")
    if output_free_bytes < output_required_free_bytes:
        failures.append(
            "output_dir free space "
            f"{output_free_bytes} < required {output_required_free_bytes}"
        )
    if scratch_free_bytes < scratch_required_free_bytes:
        failures.append(
            "scratch_dir free space "
            f"{scratch_free_bytes} < required {scratch_required_free_bytes}"
        )
    if duckdb_free_bytes is not None and duckdb_free_bytes < duckdb_required_free_bytes:
        failures.append(
            "duckdb_temp_dir free space "
            f"{duckdb_free_bytes} < required {duckdb_required_free_bytes}"
        )
    return "; ".join(failures) if failures else None


def _path_size_bytes(path: Path) -> int:
    if path.is_file():
        return path.stat().st_size
    total = 0
    for root, _, filenames in os.walk(path):
        root_path = Path(root)
        for filename in filenames:
            file_path = root_path / filename
            try:
                total += file_path.stat().st_size
            except OSError:
                continue
    return total
