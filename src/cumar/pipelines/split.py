"""Dataset splitting pipeline stage."""

from __future__ import annotations

from pathlib import Path
import shutil
import tempfile

from cumar.curation.duckdb_utils import duckdb_settings_summary
from cumar.curation.splitting_duckdb import split_parquet_records
from cumar.pipelines._common import (
    config_from_path,
    curated_path,
    prepare_output_path,
    publish_prepared_parquet_artifact,
    split_path,
    stage_started_at,
    write_stage_summary,
)
from cumar.schemas import StageResult


def run_splitting(
    config_path: str,
    *,
    force: bool | None = None,
    progress: bool | None = None,
    workers: int | None = None,
) -> StageResult:
    """Run train, random-validation, and scaffold-validation splitting."""

    started_at = stage_started_at()
    config = config_from_path(
        config_path, force=force, progress=progress, workers=workers
    )
    path = split_path(config)
    input_path = curated_path(config)
    if not prepare_output_path(
        path,
        config,
        stage_name="split",
        upstream_paths=(input_path,),
    ):
        return write_stage_summary(
            config,
            StageResult(
                stage_name="split",
                output_paths=(path,),
                metrics={
                    "resumed": True,
                    "_started_at": started_at,
                    "_input_paths": (input_path,),
                },
            ),
        )

    path.parent.mkdir(parents=True, exist_ok=True)
    temp_root = config.execution.scratch_dir or path.parent
    temp_root.mkdir(parents=True, exist_ok=True)
    working_dir = Path(tempfile.mkdtemp(prefix=".split.", dir=temp_root))
    try:
        temp_split_path = working_dir / "curated_split.parquet"
        split_counts = split_parquet_records(
            input_path,
            temp_split_path,
            config.splitting,
            config.run.seed,
            execution=config.execution,
        )
        _, record_count, chunk_count = publish_prepared_parquet_artifact(
            temp_split_path,
            path,
            config,
            stage_name="split",
            upstream_paths=(input_path,),
        )
    finally:
        shutil.rmtree(working_dir, ignore_errors=True)

    return write_stage_summary(
        config,
        StageResult(
            stage_name="split",
            output_paths=(path,),
            metrics={
                "split_records": record_count,
                "split_chunks": chunk_count,
                "duckdb": duckdb_settings_summary(config.execution),
                **split_counts,
                "_started_at": started_at,
                "_throughput_records": record_count,
                "_input_paths": (input_path,),
            },
        ),
    )
