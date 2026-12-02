"""Build nested, source-proportional training subsets with inherited holdouts.

The parent is a completed final export, never an annotation pool. --check-only
creates no output. Production execution uses the companion Slurm wrapper or
explicit --local mode inside tmux; build_subsets() also supports tiny fixtures.
"""

from __future__ import annotations

import argparse
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
import fcntl
import hashlib
import importlib.metadata
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import time
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import yaml

from cumar.config import ExecutionConfig
from cumar.curation.duckdb_utils import (
    duckdb_connection,
    parquet_glob,
    quoted_column,
    sql_path,
)
from cumar.io.manifests import DatasetManifest, write_manifest
from cumar.pipelines._common import (
    ARTIFACT_METADATA_VERSION,
    artifact_fingerprint,
    free_bytes_for_path,
    mark_complete,
    validate_artifact,
)

ALGORITHM = "cumar-subset-v1"
SPLITS = ("train", "valid_random", "valid_scaffold", "test", "test_random", "test_scaffold")


@dataclass(frozen=True)
class SubsetConfig:
    parent_run: Path
    output_root: Path
    targets: dict[str, int]
    seed: int
    execution: ExecutionConfig


def read_json(path: Path) -> dict[str, Any]:
    return json.loads(path.read_text(encoding="utf-8"))


def write_json(path: Path, value: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + ".tmp")
    temporary.write_text(
        json.dumps(value, indent=2, sort_keys=True, default=str, allow_nan=False)
        + "\n",
        encoding="utf-8",
    )
    temporary.replace(path)


def digest(value: object) -> str:
    return hashlib.sha256(
        json.dumps(value, sort_keys=True, separators=(",", ":"), default=str).encode()
    ).hexdigest()


def file_summary(path: Path) -> dict[str, Any]:
    checksum = hashlib.sha256()
    lines = 0
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(8 * 1024 * 1024), b""):
            checksum.update(block)
            lines += block.count(b"\n")
    return {
        "sha256": checksum.hexdigest(),
        "lines": lines,
        "bytes": path.stat().st_size,
    }


def load_subset_config(path: Path) -> SubsetConfig:
    data = yaml.safe_load(path.read_text(encoding="utf-8"))
    execution = dict(data.get("execution", {}))
    for key in ("scratch_dir", "duckdb_temp_dir"):
        if execution.get(key):
            execution[key] = Path(execution[key]).resolve()
    config = SubsetConfig(
        parent_run=Path(data["parent_run"]).resolve(),
        output_root=Path(data["output_root"]).resolve(),
        targets=dict(data["targets"]),
        seed=data.get("seed", 42),
        execution=ExecutionConfig(**execution),
    )
    if not config.targets or any(
        not re.fullmatch(r"[a-z0-9_]+", name) or type(size) is not int or size <= 0
        for name, size in config.targets.items()
    ):
        raise ValueError(
            "Targets require safe names and positive integer training sizes"
        )
    if len(set(config.targets.values())) != len(config.targets):
        raise ValueError("Training sizes must be distinct")
    if type(config.seed) is not int or config.execution.chunk_size <= 0:
        raise ValueError("Seed must be an integer and chunk_size must be positive")
    if config.execution.force or not config.execution.resume:
        raise ValueError("Subset builds require resume: true and force: false")
    return config


def source_quotas(counts: dict[str, int], target: int) -> dict[str, int]:
    """Integer largest-remainder quotas, with alphabetical ties."""
    total = sum(counts.values())
    if not counts or any(v <= 0 for v in counts.values()) or not 0 < target <= total:
        raise ValueError("Training target exceeds the available positive source counts")
    quotas = {source: target * count // total for source, count in counts.items()}
    remainder_order = sorted(counts, key=lambda s: (-(target * counts[s] % total), s))
    for source in remainder_order[: target - sum(quotas.values())]:
        quotas[source] += 1
    return dict(sorted(quotas.items()))


def parent_snapshot(config: SubsetConfig) -> dict[str, Any]:
    artifact = config.parent_run / "curated/metadata.parquet"
    return {
        "metadata": artifact_fingerprint(artifact),
        "part_mtimes_ns": {
            p.name: p.stat().st_mtime_ns
            for p in sorted(artifact.glob("part-*.parquet"))
        },
        "manifest_sha256": file_summary(config.parent_run / "manifest.json")["sha256"],
        "holdouts": {
            name: file_summary(config.parent_run / "curated" / f"{name}.smi")
            for name in SPLITS[1:]
            if (config.parent_run / "curated" / f"{name}.smi").exists()
        },
    }


def install_parent(connection: duckdb.DuckDBPyConnection, config: SubsetConfig) -> None:
    path = parquet_glob(config.parent_run / "curated/metadata.parquet")
    connection.execute(
        f"CREATE VIEW parent AS SELECT * FROM read_parquet('{sql_path(path)}', union_by_name=true)"
    )


def check_existing(path: Path, build_id: str, *, complete: bool) -> None:
    if not path.exists():
        return
    if path.is_symlink() or not (path / "provenance.json").is_file():
        raise ValueError(f"Conflicting or unowned destination: {path}")
    if read_json(path / "provenance.json").get("build_id") != build_id:
        raise ValueError(f"Parent or subset specification conflict: {path}")
    if complete and not (path / "_SUCCESS").is_file():
        raise ValueError(f"Published output lacks completion marker: {path}")
    if any(p.is_symlink() for p in path.rglob("*")):
        raise ValueError(f"Unexpected output symlink: {path}")


def preflight(config: SubsetConfig) -> dict[str, Any]:
    """Read-only validation: no scratch database or output directory is created."""
    parent, root = config.parent_run, config.output_root
    if parent == root or root.is_relative_to(parent) or parent.is_relative_to(root):
        raise ValueError("Output and parent run directories must be disjoint")
    for location in (config.execution.scratch_dir, config.execution.duckdb_temp_dir):
        if location and (
            location == parent
            or location.is_relative_to(parent)
            or parent.is_relative_to(location)
            or location == root
            or location.is_relative_to(root)
            or root.is_relative_to(location)
        ):
            raise ValueError(
                "Scratch must be separate from parent and published outputs"
            )
    artifact = parent / "curated/metadata.parquet"
    marker = validate_artifact(artifact, stage_name="export_metadata")
    schemas = [pq.read_schema(p) for p in sorted(artifact.glob("part-*.parquet"))]
    schema = pa.unify_schemas(schemas, promote_options="permissive")
    required = {
        "molecule_id",
        "primary_source",
        "source_membership",
        "canonical_smiles",
        "inchikey",
        "bemis_murcko_scaffold",
        "split",
    }
    if not required.issubset(schema.names):
        raise ValueError(
            f"Parent lacks columns: {sorted(required - set(schema.names))}"
        )
    with duckdb.connect(config={"threads": 2, "memory_limit": "2GB"}) as connection:
        install_parent(connection, config)
        rows = connection.execute(
            "SELECT split, primary_source, count(*) FROM parent GROUP BY split, primary_source"
        ).fetchall()
    splits: dict[str, int] = {}
    sources: dict[str, int] = {}
    for split, source, count in rows:
        if split not in SPLITS or not source:
            raise ValueError("Parent has invalid split or primary source")
        splits[split] = splits.get(split, 0) + count
        if split == "train":
            sources[source] = count
    manifest = read_json(parent / "manifest.json")
    if (
        sum(splits.values()) != marker["records"]
        or marker["records"] != manifest["counts"]["metadata_records"]
    ):
        raise ValueError("Parent manifest and metadata total counts disagree")
    if any(splits.get(s, 0) != manifest["counts"].get(s, 0) for s in SPLITS):
        raise ValueError("Parent manifest and actual split counts disagree")
    quotas = {
        name: source_quotas(sources, size) for name, size in config.targets.items()
    }
    previous = dict.fromkeys(sources, 0)
    for name in sorted(config.targets, key=config.targets.get):
        if any(quotas[name][s] < previous[s] for s in sources):
            raise ValueError("Rounded source quotas are not nested for these sizes")
        previous = quotas[name]
    snapshot = parent_snapshot(config)
    for split in SPLITS[1:]:
        if snapshot["holdouts"].get(split, {}).get("lines", 0) != splits.get(split, 0):
            raise ValueError(f"Parent holdout SMILES count mismatch: {split}")
    specification = {
        "algorithm": ALGORITHM,
        "runner_sha256": file_summary(Path(__file__))["sha256"],
        "parent_run": str(parent),
        "output_root": str(root),
        "targets": config.targets,
        "seed": config.seed,
        "parent_snapshot": snapshot,
        "quotas": quotas,
        "split_policy": "inherit_all_parent_holdouts",
        "source_ratio_basis": "parent_train_primary_source",
    }
    build_id = digest(specification)
    if root.exists():
        if any(p.is_symlink() for p in root.parents) or root.is_symlink():
            raise ValueError("Output path must not be symlinked")
        for name in config.targets:
            check_existing(root / name, build_id, complete=True)
            check_existing(root / f".{name}.incomplete", build_id, complete=False)
    for path in (root, config.execution.duckdb_temp_dir or root):
        if free_bytes_for_path(path) < config.execution.preflight_min_free_bytes:
            raise ValueError(f"Insufficient free storage at {path}")
    return {
        "build_id": build_id,
        "specification": specification,
        "parent_split_counts": splits,
        "parent_train_source_counts": sources,
        "quotas": quotas,
        "schema": schema,
    }


def create_ranking(connection: duckdb.DuckDBPyConnection, seed: int) -> None:
    connection.execute(
        """CREATE TEMP TABLE ranked AS
        SELECT molecule_id, primary_source, rank_hash,
               row_number() OVER (PARTITION BY primary_source ORDER BY rank_hash, molecule_id) AS source_rank
        FROM (SELECT molecule_id, primary_source, sha256(? || ':' || molecule_id) AS rank_hash
              FROM parent WHERE split = 'train')""",
        [f"{ALGORITHM}:{seed}"],
    )


def select_target(
    connection: duckdb.DuckDBPyConnection, quotas: dict[str, int]
) -> None:
    connection.execute("CREATE OR REPLACE TEMP TABLE quotas(source VARCHAR, n BIGINT)")
    connection.executemany("INSERT INTO quotas VALUES (?, ?)", list(quotas.items()))
    connection.execute("""CREATE OR REPLACE TEMP TABLE selected AS
        SELECT r.* FROM ranked r JOIN quotas q ON r.primary_source=q.source
        WHERE r.source_rank <= q.n""")


def write_export(
    connection: duckdb.DuckDBPyConnection,
    config: SubsetConfig,
    checked: dict[str, Any],
    staging: Path,
) -> dict[str, int]:
    """Stream parent Arrow rows unchanged, restoring their original Arrow schema."""
    curated = staging / "curated"
    metadata = curated / "metadata.parquet"
    metadata.mkdir(parents=True)
    parts = []
    counts: dict[str, int] = {}
    for split in SPLITS:
        print(f"Exporting {staging.name}: {split}", flush=True)
        if split == "train":
            sql = "SELECT p.* FROM parent p JOIN selected s USING(molecule_id) WHERE p.split='train' ORDER BY s.rank_hash, p.molecule_id"
        else:
            sql = "SELECT * FROM parent WHERE split=? ORDER BY molecule_id"
        cursor = connection.execute(sql, [] if split == "train" else [split])
        reader = cursor.to_arrow_reader(config.execution.chunk_size)
        count = 0
        smiles = (
            (curated / "train.smi").open("w", encoding="utf-8")
            if split == "train"
            else None
        )
        try:
            for batch in reader:
                arrays = []
                for field in checked["schema"]:
                    column = batch.column(batch.schema.get_field_index(field.name))
                    if pa.types.is_null(field.type):
                        if column.null_count != batch.num_rows:
                            raise ValueError(
                                f"Unexpected value in null-only column {field.name}"
                            )
                        arrays.append(pa.nulls(batch.num_rows))
                    else:
                        arrays.append(column.cast(field.type))
                table = pa.Table.from_arrays(arrays, schema=checked["schema"])
                path = metadata / f"part-{len(parts):06d}.parquet"
                pq.write_table(table, path)
                parts.append(
                    {
                        "name": path.name,
                        "rows": table.num_rows,
                        "size_bytes": path.stat().st_size,
                    }
                )
                count += table.num_rows
                if smiles is not None:
                    smiles.writelines(
                        s + "\n" for s in table.column("canonical_smiles").to_pylist()
                    )
        finally:
            if smiles is not None:
                smiles.close()
        if count:
            counts[split] = count
        if (
            split != "train"
            and (config.parent_run / "curated" / f"{split}.smi").exists()
        ):
            shutil.copyfile(
                config.parent_run / "curated" / f"{split}.smi", curated / f"{split}.smi"
            )
    mark_complete(
        metadata,
        {
            "metadata_version": ARTIFACT_METADATA_VERSION,
            "stage_name": "nested_subset_export",
            "config_hash": checked["build_id"],
            "upstreams": {
                str(config.parent_run / "curated/metadata.parquet"): checked[
                    "specification"
                ]["parent_snapshot"]["metadata"]
            },
            "records": sum(counts.values()),
            "chunks": len(parts),
            "parts": parts,
        },
    )
    return counts


def fetch_dicts(
    connection: duckdb.DuckDBPyConnection, sql: str
) -> list[dict[str, Any]]:
    cursor = connection.execute(sql)
    return [
        dict(zip([c[0] for c in cursor.description], row)) for row in cursor.fetchall()
    ]


def validate_export(
    connection: duckdb.DuckDBPyConnection,
    config: SubsetConfig,
    checked: dict[str, Any],
    name: str,
    path: Path,
) -> dict[str, Any]:
    metadata = path / "curated/metadata.parquet"
    marker = validate_artifact(metadata, stage_name="nested_subset_export")
    if marker["config_hash"] != checked["build_id"]:
        raise ValueError("Subset marker specification mismatch")
    connection.execute(
        f"CREATE OR REPLACE VIEW child AS SELECT * FROM read_parquet('{sql_path(parquet_glob(metadata))}')"
    )
    total, ids, keys, smiles = connection.execute(
        "SELECT count(*),count(DISTINCT molecule_id),count(DISTINCT inchikey),count(DISTINCT canonical_smiles) FROM child"
    ).fetchone()
    expected = dict(checked["parent_split_counts"], train=config.targets[name])
    actual = dict(
        connection.execute("SELECT split,count(*) FROM child GROUP BY split").fetchall()
    )
    if actual != expected or any(n != total for n in (ids, keys, smiles)):
        raise ValueError(
            f"Subset count/identity failure: {name}: {actual}, {total}/{ids}/{keys}/{smiles}"
        )
    source_counts = dict(
        connection.execute(
            "SELECT primary_source,count(*) FROM child WHERE split='train' GROUP BY primary_source"
        ).fetchall()
    )
    if source_counts != {s: n for s, n in checked["quotas"][name].items() if n}:
        raise ValueError("Training source quotas do not match")
    # The join also checks every selected molecule retained its original split.
    missing = connection.execute("""SELECT count(*) FROM child c LEFT JOIN parent p USING(molecule_id)
        WHERE p.molecule_id IS NULL OR c.split IS DISTINCT FROM p.split""").fetchone()[
        0
    ]
    if missing:
        raise ValueError(f"Parent membership or inherited split violation: {missing}")
    holdout_difference = connection.execute("""SELECT count(*) FROM (
        (SELECT molecule_id,split FROM parent WHERE split<>'train' EXCEPT SELECT molecule_id,split FROM child WHERE split<>'train')
        UNION ALL
        (SELECT molecule_id,split FROM child WHERE split<>'train' EXCEPT SELECT molecule_id,split FROM parent WHERE split<>'train'))""").fetchone()[
        0
    ]
    overlap = connection.execute("""SELECT count(*) FROM (
        SELECT bemis_murcko_scaffold FROM child
        WHERE bemis_murcko_scaffold IS NOT NULL AND bemis_murcko_scaffold<>''
        GROUP BY bemis_murcko_scaffold
        HAVING (bool_or(split='valid_scaffold') AND bool_or(split<>'valid_scaffold'))
            OR (bool_or(split='test_scaffold') AND bool_or(split<>'test_scaffold')))""").fetchone()[
        0
    ]
    if holdout_difference or overlap:
        raise ValueError("Holdout identity or nonempty scaffold separation failure")
    files = {}
    for split, count in actual.items():
        entry = file_summary(path / "curated" / f"{split}.smi")
        if entry["lines"] != count:
            raise ValueError(f"Exported SMILES count mismatch: {split}")
        if (
            split != "train"
            and entry != checked["specification"]["parent_snapshot"]["holdouts"][split]
        ):
            raise ValueError(f"Parent holdout checksum mismatch: {split}")
        files[split] = entry
    return {
        "records": total,
        "split_counts": actual,
        "unique_molecule_ids": ids,
        "unique_inchikeys": keys,
        "unique_canonical_smiles": smiles,
        "train_source_counts": source_counts,
        "parent_membership_violations": missing,
        "holdout_identity_differences": holdout_difference,
        "nonempty_scaffold_validation_overlap": overlap,
        "smiles_files": files,
    }


def write_reports(
    connection: duckdb.DuckDBPyConnection, path: Path, result: dict[str, Any]
) -> None:
    reports = path / "reports"
    write_json(reports / "validation.json", result)
    write_json(
        reports / "source_composition.json",
        fetch_dicts(
            connection,
            """SELECT split,primary_source,count(*) AS count,
        count(*)::DOUBLE/sum(count(*)) OVER(PARTITION BY split) AS fraction_of_split
        FROM child GROUP BY split,primary_source ORDER BY split,primary_source""",
        ),
    )
    write_json(
        reports / "source_membership.json",
        fetch_dicts(
            connection,
            """SELECT split,source,count(*) AS count FROM
        (SELECT split,unnest(list_distinct(source_membership)) AS source FROM child)
        GROUP BY split,source ORDER BY split,source""",
        ),
    )
    schema = pq.read_schema(
        next((path / "curated/metadata.parquet").glob("part-*.parquet"))
    )
    expressions = []
    for field in schema:
        if pa.types.is_integer(field.type) or pa.types.is_floating(field.type):
            for function in ("count", "min", "max", "avg", "stddev_pop"):
                expressions.append(
                    f"{function}({quoted_column(field.name)}) AS {quoted_column(field.name + '__' + function)}"
                )
    if expressions:
        write_json(
            reports / "train_descriptors.json",
            fetch_dicts(
                connection,
                "SELECT count(*) AS train_records,"
                + ",".join(expressions)
                + " FROM child WHERE split='train'",
            )[0],
        )
    connection.execute("""CREATE OR REPLACE TEMP TABLE scaffold_counts AS
        SELECT coalesce(bemis_murcko_scaffold,'') AS scaffold,count(*) AS n
        FROM child WHERE split='train' GROUP BY coalesce(bemis_murcko_scaffold,'')""")
    n = result["split_counts"]["train"]
    scaffold = fetch_dicts(
        connection,
        f"""SELECT count(*) FILTER(WHERE scaffold<>'') AS unique_nonempty_scaffolds,
        coalesce(sum(n) FILTER(WHERE scaffold=''),0) AS empty_or_acyclic_molecules,
        -sum(n::DOUBLE/{n}*ln(n::DOUBLE/{n})) AS entropy_nats_including_empty_group
        FROM scaffold_counts""",
    )[0]
    tops = connection.execute(
        "SELECT n FROM scaffold_counts ORDER BY n DESC LIMIT 100"
    ).fetchall()
    scaffold.update(
        train_records=n,
        top_10_fraction=sum(r[0] for r in tops[:10]) / n,
        top_100_fraction=sum(r[0] for r in tops) / n,
    )
    write_json(reports / "train_scaffolds.json", scaffold)
    (reports / "README.md").write_text(
        f"# Nested training subset\n\nTraining molecules: {n:,}. "
        "Validation molecules are inherited unchanged from the parent. Size labels refer to training only.\n\n"
        "Source composition uses primary-source counts; membership counts overlap. "
        "Descriptor summaries cover all training molecules (count excludes nulls; stddev is population). "
        "Scaffold statistics are exact; entropy/top-frequency fractions include one empty/acyclic group. "
        "The nonempty scaffold leakage check excludes acyclic molecules. "
        "Chemistry, filtering, and original scaffold caps were executed in the parent run, not rerun here.\n",
        encoding="utf-8",
    )


def verify_nesting(
    connection: duckdb.DuckDBPyConnection, smaller: Path, larger: Path
) -> None:
    small = sql_path(parquet_glob(smaller / "curated/metadata.parquet"))
    large = sql_path(parquet_glob(larger / "curated/metadata.parquet"))
    count = connection.execute(f"""SELECT count(*) FROM (
        SELECT molecule_id FROM read_parquet('{small}') WHERE split='train'
        EXCEPT SELECT molecule_id FROM read_parquet('{large}') WHERE split='train')""").fetchone()[
        0
    ]
    if count:
        raise ValueError(
            f"Nesting failure: {count} smaller-set molecules absent in larger set"
        )


def build_subsets(config: SubsetConfig, config_path: Path) -> dict[str, Any]:
    checked = preflight(config)
    root = config.output_root
    root.mkdir(parents=True, exist_ok=True)
    with (root / ".build.lock").open("a+") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with duckdb_connection(
            config.execution, work_dir=root, prefix="nested-subsets"
        ) as connection:
            install_parent(connection, config)
            ranking_ready = False
            results = {}
            previous = None
            for name in sorted(config.targets, key=config.targets.get):
                start = time.monotonic()
                target = root / name
                check_existing(target, checked["build_id"], complete=True)
                if target.exists():
                    print(f"Verifying completed target {name}", flush=True)
                    result = validate_export(connection, config, checked, name, target)
                    if read_json(target / "reports/validation.json") != result:
                        raise ValueError(
                            "Completed target no longer matches its recorded validation"
                        )
                    manifest = read_json(target / "manifest.json")
                    if any(
                        manifest["counts"].get(s, 0) != result["split_counts"].get(s, 0)
                        for s in SPLITS
                    ):
                        raise ValueError(
                            "Completed manifest no longer matches exported splits"
                        )
                else:
                    if not ranking_ready:
                        print("Ranking parent training molecules", flush=True)
                        create_ranking(connection, config.seed)
                        ranking_ready = True
                    select_target(connection, checked["quotas"][name])
                    staging = root / f".{name}.incomplete"
                    check_existing(staging, checked["build_id"], complete=False)
                    if staging.exists():
                        shutil.rmtree(staging)
                    staging.mkdir()
                    provenance = {
                        "build_id": checked["build_id"],
                        "specification": checked["specification"],
                        "target": name,
                        "target_training_records": config.targets[name],
                        "created_at_utc": datetime.now(timezone.utc).isoformat(),
                        "slurm_job_id": os.environ.get("SLURM_JOB_ID"),
                        "execution_mode": "slurm"
                        if os.environ.get("SLURM_JOB_ID")
                        else "local",
                        "cpu_affinity": sorted(os.sched_getaffinity(0)),
                        "nice": os.getpriority(os.PRIO_PROCESS, 0),
                        "execution": asdict(config.execution),
                        "versions": {
                            p: importlib.metadata.version(p)
                            for p in ("duckdb", "pyarrow", "rdkit", "cumar")
                        },
                        "git_head": subprocess.check_output(
                            ["git", "rev-parse", "HEAD"], text=True
                        ).strip(),
                        "chemistry_policy": "inherited unchanged from final parent export",
                    }
                    write_json(staging / "provenance.json", provenance)
                    shutil.copyfile(config_path, staging / "subset_config.yaml")
                    shutil.copyfile(
                        config.parent_run / "manifest.json",
                        staging / "parent_manifest.json",
                    )
                    counts = write_export(connection, config, checked, staging)
                    print(f"Validating {name}", flush=True)
                    result = validate_export(connection, config, checked, name, staging)
                    if counts != result["split_counts"]:
                        raise ValueError(
                            "Streaming export counts disagree with validation"
                        )
                    if previous is not None:
                        verify_nesting(connection, previous, staging)
                    write_reports(connection, staging, result)
                    write_manifest(
                        DatasetManifest(
                            name=name,
                            output_dir=target,
                            files={
                                "metadata": target / "curated/metadata.parquet",
                                **{s: target / "curated" / f"{s}.smi" for s in counts},
                            },
                            counts={
                                "metadata_records": sum(counts.values()),
                                "metadata_chunks": len(
                                    list(
                                        (staging / "curated/metadata.parquet").glob(
                                            "part-*.parquet"
                                        )
                                    )
                                ),
                                **counts,
                            },
                            config_path=target / "subset_config.yaml",
                        ),
                        staging / "manifest.json",
                    )
                    if (
                        parent_snapshot(config)
                        != checked["specification"]["parent_snapshot"]
                    ):
                        raise ValueError(
                            "Parent changed during export; refusing publication"
                        )
                    write_json(
                        staging / "_SUCCESS",
                        {
                            "build_id": checked["build_id"],
                            "wall_time_seconds": time.monotonic() - start,
                            "validation": "passed",
                        },
                    )
                    if target.exists():
                        raise ValueError("Destination appeared during export")
                    staging.rename(target)
                if previous is not None:
                    verify_nesting(connection, previous, target)
                previous = target
                results[name] = result
                print(f"Completed {name}: {result['split_counts']}", flush=True)
            if parent_snapshot(config) != checked["specification"]["parent_snapshot"]:
                raise ValueError("Parent changed during build")
            summary = {
                "build_id": checked["build_id"],
                "parent_split_counts": checked["parent_split_counts"],
                "parent_train_source_counts": checked["parent_train_source_counts"],
                "seed": config.seed,
                "nested": True,
                "results": results,
            }
            write_json(root / "comparison_manifest.json", summary)
            return summary


def available_memory_bytes() -> int:
    """Read Linux memory available to an explicitly requested local build."""
    for line in Path("/proc/meminfo").read_text().splitlines():
        if line.startswith("MemAvailable:"):
            return int(line.split()[1]) * 1024
    raise ValueError("Cannot determine available memory for local execution")


def validate_execution(config: SubsetConfig, *, local: bool) -> None:
    required_cpus = config.execution.duckdb_threads or config.execution.workers or 16
    if local:
        if os.environ.get("SLURM_JOB_ID"):
            raise ValueError("--local cannot be used inside a Slurm allocation")
        if len(os.sched_getaffinity(0)) < required_cpus:
            raise ValueError(
                f"Local CPU affinity must provide at least {required_cpus} CPUs"
            )
        if available_memory_bytes() < 128 * 1024**3:
            raise ValueError(
                "Local execution requires at least 128 GiB available memory"
            )
        return
    memory = int(os.environ.get("SLURM_MEM_PER_NODE", "0"))
    cpus = int(os.environ.get("SLURM_CPUS_PER_TASK", "0"))
    memory = memory or int(os.environ.get("SLURM_MEM_PER_CPU", "0")) * cpus
    required_cpus = config.execution.duckdb_threads or config.execution.workers or 16
    if (
        not os.environ.get("SLURM_JOB_ID")
        or cpus < required_cpus
        or memory < 128 * 1024
    ):
        raise ValueError(
            f"Execution requires Slurm with {required_cpus} CPUs and 128G; use --check-only outside Slurm"
        )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--config", type=Path, default=Path("configs/nested_subsets_zinc_50m.yaml")
    )
    parser.add_argument("--check-only", action="store_true")
    parser.add_argument(
        "--local",
        action="store_true",
        help="Explicitly run outside Slurm; use tmux and a bounded CPU affinity",
    )
    args = parser.parse_args()
    config = load_subset_config(args.config)
    if args.check_only:
        checked = preflight(config)
        checked.pop("schema")
        print(json.dumps(checked, indent=2, default=str))
        return
    validate_execution(config, local=args.local)
    print(json.dumps(build_subsets(config, args.config), indent=2))


if __name__ == "__main__":
    main()
