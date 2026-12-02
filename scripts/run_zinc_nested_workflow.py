"""Gated ZINC smoke, parent preparation, and nested training exports."""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import subprocess
import traceback

import duckdb

from cumar.config import load_config
from cumar.curation.duckdb_utils import parquet_glob, sql_path
from cumar.pipelines._common import validate_artifact, raw_path
from cumar.sources.zinc import zinc_input_paths

BASE = Path(os.environ.get("CUMAR_OUTPUT_BASE", "outputs"))
LOGS = BASE / "zinc_nested_run"


def status(phase: str, state: str, **details: object) -> None:
    LOGS.mkdir(exist_ok=True)
    record = dict(
        timestamp=datetime.now(timezone.utc).isoformat(),
        phase=phase,
        state=state,
        **details,
    )
    temp = LOGS / ".status.json.tmp"
    temp.write_text(json.dumps(record, indent=2) + "\n")
    temp.replace(LOGS / "status.json")
    with (LOGS / "events.jsonl").open("a") as stream:
        stream.write(json.dumps(record) + "\n")
    print(json.dumps(record), flush=True)


def command(phase: str, args: list[str]) -> None:
    status(phase, "running", command=args)
    with (LOGS / f"{phase}.log").open("a") as log:
        log.write(f"\nSTART {datetime.now(timezone.utc).isoformat()} {args!r}\n")
        log.flush()
        result = subprocess.run(args, stdout=log, stderr=subprocess.STDOUT)
        log.write(
            f"\nEND {datetime.now(timezone.utc).isoformat()} exit_code={result.returncode}\n"
        )
    if result.returncode:
        raise RuntimeError(
            f"{phase} failed with exit code {result.returncode}; see {LOGS / (phase + '.log')}"
        )
    status(phase, "complete", exit_code=0)


def validate_parent(config_path: str, minimum_train: int) -> None:
    config = load_config(config_path)
    path = config.run.output_dir / "curated/metadata.parquet"
    marker = validate_artifact(path, stage_name="export_metadata")
    with duckdb.connect(
        config={"threads": config.execution.duckdb_threads or 4, "memory_limit": "64GB"}
    ) as connection:
        connection.execute(
            f"CREATE VIEW records AS SELECT * FROM read_parquet('{sql_path(parquet_glob(path))}')"
        )
        counts = dict(
            connection.execute(
                "SELECT split,count(*) FROM records GROUP BY split"
            ).fetchall()
        )
        if counts.get("train", 0) < minimum_train:
            raise ValueError(f"Insufficient training pool: {counts}")
        for split, expected in config.splitting.counts.items():
            actual = counts.get(split, 0)
            if actual < expected if split == "test_scaffold" else actual != expected:
                raise ValueError(f"Holdout count mismatch: {counts}")
        if sum(counts.values()) != marker["records"]:
            raise ValueError("Parent artifact counts mismatch")
        if not connection.execute(
            "SELECT count(*) FROM records WHERE list_contains(source_membership, 'zinc')"
        ).fetchone()[0]:
            raise ValueError("No ZINC molecules survived")
        identities = connection.execute(
            "SELECT count(*),count(DISTINCT molecule_id),count(DISTINCT inchikey),count(DISTINCT canonical_smiles) FROM records"
        ).fetchone()
        if len(set(identities)) != 1:
            raise ValueError("Parent molecular identity duplication/leakage")
        overlap = connection.execute("""SELECT count(*) FROM (
            SELECT bemis_murcko_scaffold FROM records
            WHERE bemis_murcko_scaffold IS NOT NULL AND bemis_murcko_scaffold <> ''
            GROUP BY bemis_murcko_scaffold
            HAVING bool_or(split='test_scaffold') AND bool_or(split<>'test_scaffold'))""").fetchone()[
            0
        ]
        if overlap:
            raise ValueError("Parent scaffold-test leakage")
        scaffolds = connection.execute(
            "SELECT count(DISTINCT bemis_murcko_scaffold) FROM records WHERE split='test_scaffold'"
        ).fetchone()[0]
    report = dict(
        counts=counts,
        test_scaffold_unique=scaffolds,
        test_scaffold_overshoot=counts.get("test_scaffold", 0)
        - config.splitting.counts["test_scaffold"],
        identity_unique=True,
        scaffold_separation=True,
    )
    (config.run.output_dir / "reports" / "holdout_validation.json").write_text(
        json.dumps(report, indent=2) + "\n"
    )
    status(config.run.name + "_validation", "complete", **report)


def check_resources() -> None:
    import shutil

    memory = next(
        int(line.split()[1]) * 1024
        for line in Path("/proc/meminfo").read_text().splitlines()
        if line.startswith("MemAvailable:")
    )
    required = int(os.environ.get("SLURM_CPUS_PER_TASK", "4"))
    if os.environ.get("SLURM_JOB_ID"):
        if int(os.environ.get("SLURM_MEM_PER_NODE", "0")) < 128 * 1024:
            raise RuntimeError("Slurm allocation must include 128 GiB memory")
    elif memory < 128 * 1024**3:
        raise RuntimeError("Need 128 GiB available memory")
    if len(os.sched_getaffinity(0)) < required:
        raise RuntimeError(f"Need {required} CPUs in process affinity")
    if shutil.disk_usage(BASE).free < 500000000000:
        raise RuntimeError("Need at least 500 GB free storage")


STAGES = (
    "preflight",
    "ingest",
    "standardize",
    "deduplicate",
    "annotate",
    "curate",
    "split",
    "export",
    "report",
)


def validate_ingestion(config_path: str) -> dict[str, int]:
    """Verify completed raw artifacts before skipping ingestion."""
    config = load_config(config_path)
    counts = {}
    for source in config.sources:
        if not source.enabled:
            continue
        upstreams = (
            zinc_input_paths(source.path) if source.name.lower() == "zinc" else ()
        )
        metadata = validate_artifact(
            raw_path(config, source.name),
            config=config,
            stage_name="ingest",
            upstream_paths=upstreams,
        )
        counts[source.name] = int(metadata["records"])
    return counts


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--smoke-only", action="store_true")
    parser.add_argument("--production-only", action="store_true")
    parser.add_argument("--smoke-pipeline-config", default=None)
    parser.add_argument("--smoke-nested-config", default=None)
    parser.add_argument(
        "--start-stage", choices=("preflight", "standardize"), default="preflight"
    )
    parser.add_argument(
        "--pipeline-config", default="configs/pipeline_zinc_parent_51m.yaml"
    )
    parser.add_argument(
        "--nested-config", default="configs/nested_subsets_zinc_50m.yaml"
    )
    parser.add_argument("--workers", type=int)
    args = parser.parse_args()
    if args.start_stage != "preflight" and not args.production_only:
        parser.error("--start-stage requires --production-only")
    if args.workers is not None and args.workers <= 0:
        parser.error("--workers must be positive")
    if args.smoke_only and not (args.smoke_pipeline_config and args.smoke_nested_config):
        parser.error("--smoke-only requires --smoke-pipeline-config and --smoke-nested-config")
    try:
        check_resources()
        validate_artifact(BASE / "zinc_subsets_31m/31m", stage_name="zinc-subset")
        phases = []
        if not args.production_only and args.smoke_pipeline_config and args.smoke_nested_config:
            phases.append(
                (
                    "smoke",
                    args.smoke_pipeline_config,
                    args.smoke_nested_config,
                    200,
                )
            )
        if not args.smoke_only:
            phases.append(
                (
                    "parent",
                    args.pipeline_config,
                    args.nested_config,
                    50000000,
                )
            )
        for label, pipeline, nested, minimum in phases:
            if args.start_stage == "standardize":
                counts = validate_ingestion(pipeline)
                status("ingestion_reused", "complete", counts=counts)
                command(
                    label + "_preflight",
                    [
                        "uv",
                        "run",
                        "--no-sync",
                        "cumar",
                        "preflight",
                        "--config",
                        pipeline,
                    ],
                )
            for stage in STAGES[STAGES.index(args.start_stage) :]:
                check_resources()
                command(
                    f"{label}_{stage}",
                    ["uv", "run", "--no-sync", "cumar", stage, "--config", pipeline]
                    + (
                        ["--workers", str(args.workers)]
                        if args.workers is not None
                        else []
                    ),
                )
            validate_parent(pipeline, minimum)
            check_resources()
            command(
                label + "_nested_preflight",
                [
                    "uv",
                    "run",
                    "--no-sync",
                    "python",
                    "scripts/run_cumar_nested_subsets.py",
                    "--config",
                    nested,
                    "--check-only",
                ],
            )
            command(
                label + "_nested",
                [
                    "uv",
                    "run",
                    "--no-sync",
                    "python",
                    "scripts/run_cumar_nested_subsets.py",
                    "--config",
                    nested,
                ]
                + ([] if os.environ.get("SLURM_JOB_ID") else ["--local"]),
            )
            if label == "smoke":
                (LOGS / "smoke_passed.json").write_text(
                    json.dumps(dict(timestamp=datetime.now(timezone.utc).isoformat()))
                    + "\n"
                )
        status("workflow", "complete")
    except BaseException:
        status("workflow", "failed", error=traceback.format_exc())
        raise


if __name__ == "__main__":
    main()
