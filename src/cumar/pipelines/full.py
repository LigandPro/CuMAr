"""Full pipeline orchestration."""

from __future__ import annotations

from cumar.pipelines.annotate import run_annotation
from cumar.pipelines.curate import run_curation
from cumar.pipelines.deduplicate import run_deduplication
from cumar.pipelines.export import run_export
from cumar.pipelines.ingest import run_ingest
from cumar.pipelines.preflight import run_preflight
from cumar.pipelines.split import run_splitting
from cumar.pipelines.standardize import run_standardization
from cumar.reports import generate_reports
from cumar.schemas import StageResult


def run_full_pipeline(
    config_path: str,
    *,
    force: bool | None = None,
    progress: bool | None = None,
    workers: int | None = None,
) -> tuple[StageResult, ...]:
    """Run all pipeline stages in canonical order."""

    preflight_result = None
    if run_preflight_enabled(config_path):
        preflight_result = run_preflight(
            config_path,
            force=force,
            progress=progress,
            workers=workers,
        )
    results = (
        run_ingest(config_path, force=force, progress=progress, workers=workers),
        run_standardization(config_path, force=force, progress=progress, workers=workers),
        run_deduplication(config_path, force=force, progress=progress, workers=workers),
        run_annotation(config_path, force=force, progress=progress, workers=workers),
        run_curation(config_path, force=force, progress=progress, workers=workers),
        run_splitting(config_path, force=force, progress=progress, workers=workers),
        run_export(config_path, force=force, progress=progress, workers=workers),
    )
    generate_reports(config_path)
    if preflight_result is None:
        return results
    return (preflight_result, *results)


def run_preflight_enabled(config_path: str) -> bool:
    """Return whether full pipeline runs should start with preflight checks."""

    from cumar.config import load_config

    return load_config(config_path).execution.preflight_enabled
