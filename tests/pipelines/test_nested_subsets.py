"""Scientific invariants and safe publication of nested final-export subsets."""

from dataclasses import replace
import hashlib
import importlib.util
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import pyarrow as pa
import pyarrow.parquet as pq
import yaml

from cumar.pipelines._common import ARTIFACT_METADATA_VERSION, mark_complete

SCRIPT = Path(__file__).resolve().parents[2] / "scripts/run_cumar_nested_subsets.py"
SPEC = importlib.util.spec_from_file_location("nested_subset_runner", SCRIPT)
runner = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = runner
SPEC.loader.exec_module(runner)


class NestedSubsetTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.parent = self.root / "parent"
        rows = []
        for source, count in (("alpha", 20), ("beta", 10)):
            for index in range(count):
                key = f"{source}-{index}"
                rows.append(
                    {
                        "molecule_id": key,
                        "inchikey": key,
                        "canonical_smiles": key,
                        "primary_source": source,
                        "source_membership": [source, "overlap"]
                        if index % 2
                        else [source],
                        "split": "train",
                        "bemis_murcko_scaffold": f"scaffold-{index % 3}",
                        "molecular_weight": 100.5 + index,
                        "nullable_descriptor": None if index % 2 else float(index),
                        "has_pains": bool(index % 2),
                        "extra_metadata": f"preserve-{key}",
                        "always_null": None,
                    }
                )
        for split in ("valid_random", "valid_scaffold"):
            for index in range(3):
                key = f"{split}-{index}"
                rows.append(
                    {
                        "molecule_id": key,
                        "inchikey": key,
                        "canonical_smiles": key,
                        "primary_source": "alpha",
                        "source_membership": ["alpha"],
                        "split": split,
                        "bemis_murcko_scaffold": "held-out-scaffold"
                        if split == "valid_scaffold"
                        else "scaffold-0",
                        "molecular_weight": 150.0,
                        "nullable_descriptor": None,
                        "has_pains": False,
                        "extra_metadata": f"preserve-{key}",
                        "always_null": None,
                    }
                )
        self.rows = rows
        self.make_parent(self.parent, rows)
        self.config_path = self.root / "subsets.yaml"
        self.config_path.write_text(
            yaml.safe_dump(
                {
                    "parent_run": str(self.parent),
                    "output_root": str(self.root / "outputs"),
                    "seed": 42,
                    "targets": {"small": 6, "large": 15},
                    "execution": {
                        "chunk_size": 4,
                        "duckdb_threads": 1,
                        "duckdb_memory_limit": "512MB",
                        "duckdb_temp_dir": str(self.root / "scratch"),
                    },
                }
            )
        )
        self.config = runner.load_subset_config(self.config_path)

    def test_three_targets_with_random_and_scaffold_tests(self):
        rows = [dict(row) for row in self.rows]
        for row in rows:
            if row["split"] == "valid_scaffold":
                row["split"] = "test_scaffold"
        for i in range(2):
            rows.append(
                {
                    **rows[0],
                    "molecule_id": f"random-test-{i}",
                    "inchikey": f"random-test-{i}",
                    "canonical_smiles": f"random-test-{i}",
                    "split": "test_random",
                }
            )
        parent = self.root / "new_parent"
        self.make_parent(parent, rows)
        config = replace(
            self.config,
            parent_run=parent,
            targets={"small": 6, "medium": 15, "large": 24},
        )
        result = runner.build_subsets(config, self.config_path)
        self.assertTrue(result["nested"])
        for name, size in config.targets.items():
            counts = result["results"][name]["split_counts"]
            self.assertEqual(
                counts, dict(train=size, valid_random=3, test_scaffold=3, test_random=2)
            )
        # The normal validator checks holdout hashes and adjacent-target nesting.
        second = runner.build_subsets(config, self.config_path)
        self.assertEqual(result, second)

    def make_parent(self, root: Path, rows: list[dict]) -> None:
        artifact = root / "curated/metadata.parquet"
        artifact.mkdir(parents=True)
        table = pa.Table.from_pylist(rows)
        parts = []
        for i, offset in enumerate(range(0, len(rows), 9)):
            path = artifact / f"part-{i:06d}.parquet"
            block = table.slice(offset, 9)
            pq.write_table(block, path)
            parts.append(
                {
                    "name": path.name,
                    "rows": len(block),
                    "size_bytes": path.stat().st_size,
                }
            )
        counts = {}
        for split in runner.SPLITS:
            selected = [r["canonical_smiles"] for r in rows if r["split"] == split]
            if selected:
                counts[split] = len(selected)
                (root / "curated" / f"{split}.smi").write_text(
                    "\n".join(selected) + "\n"
                )
        runner.write_json(
            root / "manifest.json",
            {"counts": {"metadata_records": len(rows), **counts}},
        )
        mark_complete(
            artifact,
            {
                "metadata_version": ARTIFACT_METADATA_VERSION,
                "stage_name": "export_metadata",
                "config_hash": "fixture",
                "records": len(rows),
                "chunks": len(parts),
                "parts": parts,
                "upstreams": {},
            },
        )

    def read_rows(self, path: Path) -> list[dict]:
        return pq.ParquetDataset(path / "curated/metadata.parquet").read().to_pylist()

    def train_ids(self, path: Path) -> set[str]:
        return {r["molecule_id"] for r in self.read_rows(path) if r["split"] == "train"}

    def snapshot(self, root: Path) -> dict[str, str]:
        return {
            str(p.relative_to(root)): hashlib.sha256(p.read_bytes()).hexdigest()
            for p in root.rglob("*")
            if p.is_file()
        }

    def test_quota_rounding_ties_and_real_counts(self) -> None:
        self.assertEqual(
            runner.source_quotas({"z": 1, "a": 1, "b": 1}, 2), {"a": 1, "b": 1, "z": 0}
        )
        counts = {
            "chemdiv": 68895,
            "zinc": 8381084,
            "guacamol": 26978,
            "molexp": 166485,
            "moses": 484402,
            "pubchem": 38372155,
        }
        self.assertEqual(
            runner.source_quotas(counts, 2000000),
            {
                "chemdiv": 2901,
                "zinc": 352888,
                "guacamol": 1136,
                "molexp": 7010,
                "moses": 20396,
                "pubchem": 1615669,
            },
        )
        with self.assertRaises(ValueError):
            runner.source_quotas({"a": 2}, 3)

    def test_local_execution_checks_affinity_memory_and_slurm_context(self) -> None:
        with (
            patch.dict(runner.os.environ, {}, clear=True),
            patch.object(runner.os, "sched_getaffinity", return_value={1, 2, 3, 4}),
            patch.object(runner, "available_memory_bytes", return_value=256 * 1024**3),
        ):
            runner.validate_execution(self.config, local=True)
            with patch.object(runner.os, "sched_getaffinity", return_value=set()):
                with self.assertRaisesRegex(ValueError, "CPU affinity"):
                    runner.validate_execution(self.config, local=True)
            with patch.object(
                runner, "available_memory_bytes", return_value=64 * 1024**3
            ):
                with self.assertRaisesRegex(ValueError, "128 GiB"):
                    runner.validate_execution(self.config, local=True)
            with patch.dict(runner.os.environ, {"SLURM_JOB_ID": "123"}):
                with self.assertRaisesRegex(ValueError, "inside a Slurm"):
                    runner.validate_execution(self.config, local=True)
            with self.assertRaisesRegex(ValueError, "Execution requires Slurm"):
                runner.validate_execution(self.config, local=False)

    def test_check_only_has_no_side_effects(self) -> None:
        before = self.snapshot(self.root)
        checked = runner.preflight(self.config)
        self.assertEqual(checked["quotas"]["small"], {"alpha": 4, "beta": 2})
        self.assertEqual(self.snapshot(self.root), before)
        self.assertFalse(self.config.output_root.exists())
        self.assertFalse(self.config.execution.duckdb_temp_dir.exists())

    def test_export_invariants_and_resume(self) -> None:
        before = self.snapshot(self.parent)
        result = runner.build_subsets(self.config, self.config_path)
        parent_by_id = {r["molecule_id"]: r for r in self.rows}
        for name, size in self.config.targets.items():
            target = self.config.output_root / name
            rows = self.read_rows(target)
            self.assertEqual(len(rows), size + 6)
            self.assertEqual(len(self.train_ids(target)), size)
            for row in rows:
                self.assertEqual(row, parent_by_id[row["molecule_id"]])
            for split in ("valid_random", "valid_scaffold"):
                self.assertEqual(
                    (target / "curated" / f"{split}.smi").read_bytes(),
                    (self.parent / "curated" / f"{split}.smi").read_bytes(),
                )
            train_lines = (target / "curated/train.smi").read_text().splitlines()
            self.assertEqual(set(train_lines), self.train_ids(target))
            expected_order = sorted(
                train_lines,
                key=lambda k: (
                    hashlib.sha256(f"cumar-subset-v1:42:{k}".encode()).hexdigest(),
                    k,
                ),
            )
            self.assertEqual(train_lines, expected_order)
            self.assertTrue((target / "_SUCCESS").exists())
        self.assertLess(
            self.train_ids(self.config.output_root / "small"),
            self.train_ids(self.config.output_root / "large"),
        )
        outputs_before = self.snapshot(self.config.output_root)
        self.assertEqual(runner.build_subsets(self.config, self.config_path), result)
        self.assertEqual(self.snapshot(self.config.output_root), outputs_before)
        self.assertEqual(self.snapshot(self.parent), before)

    def test_reordered_input_and_threads_preserve_selection(self) -> None:
        runner.build_subsets(self.config, self.config_path)
        second_parent = self.root / "reordered"
        self.make_parent(second_parent, list(reversed(self.rows)))
        second = replace(
            self.config,
            parent_run=second_parent,
            output_root=self.root / "other",
            execution=replace(self.config.execution, duckdb_threads=2, chunk_size=7),
        )
        runner.build_subsets(second, self.config_path)
        for name in self.config.targets:
            self.assertEqual(
                (self.config.output_root / name / "curated/train.smi").read_bytes(),
                (second.output_root / name / "curated/train.smi").read_bytes(),
            )

    def test_interruption_recovers_only_owned_staging(self) -> None:
        with patch.object(
            runner, "write_export", side_effect=RuntimeError("interrupted")
        ):
            with self.assertRaisesRegex(RuntimeError, "interrupted"):
                runner.build_subsets(self.config, self.config_path)
        self.assertFalse((self.config.output_root / "small").exists())
        self.assertTrue(
            (self.config.output_root / ".small.incomplete/provenance.json").exists()
        )
        runner.build_subsets(self.config, self.config_path)
        self.assertTrue((self.config.output_root / "large/_SUCCESS").exists())
        self.assertFalse((self.config.output_root / ".small.incomplete").exists())

    def test_conflicting_seed_and_modified_parent_are_rejected(self) -> None:
        runner.build_subsets(self.config, self.config_path)
        with self.assertRaisesRegex(ValueError, "conflict"):
            runner.preflight(replace(self.config, seed=43))
        path = self.parent / "curated/valid_random.smi"
        path.write_text(path.read_text().replace("valid_random-0", "valid_random-X"))
        with self.assertRaisesRegex(ValueError, "conflict"):
            runner.preflight(self.config)

    def test_parent_nested_output_and_unowned_staging_rejected(self) -> None:
        with self.assertRaisesRegex(ValueError, "disjoint"):
            runner.preflight(replace(self.config, output_root=self.parent / "child"))
        staging = self.config.output_root / ".small.incomplete"
        staging.mkdir(parents=True)
        sentinel = staging / "user-file"
        sentinel.write_text("leave this alone")
        with self.assertRaisesRegex(ValueError, "unowned"):
            runner.preflight(self.config)
        self.assertEqual(sentinel.read_text(), "leave this alone")

    def test_invalid_parent_split_and_manifest_mismatch(self) -> None:
        path = self.parent / "manifest.json"
        data = json.loads(path.read_text())
        data["counts"]["train"] += 1
        runner.write_json(path, data)
        with self.assertRaisesRegex(ValueError, "split counts"):
            runner.preflight(self.config)

    def test_scaffold_leakage_is_rejected_before_publication(self) -> None:
        rows = [dict(r) for r in self.rows]
        for row in rows:
            row["bemis_murcko_scaffold"] = "shared-scaffold"
        other = self.root / "leaking-parent"
        self.make_parent(other, rows)
        config = replace(self.config, parent_run=other)
        with self.assertRaisesRegex(ValueError, "scaffold separation"):
            runner.build_subsets(config, self.config_path)
        self.assertFalse((config.output_root / "small").exists())

    def test_completed_smiles_corruption_is_rejected(self) -> None:
        runner.build_subsets(self.config, self.config_path)
        path = self.config.output_root / "small/curated/train.smi"
        path.write_text(path.read_text().replace("alpha", "xxxxx"))
        with self.assertRaisesRegex(ValueError, "recorded validation"):
            runner.build_subsets(self.config, self.config_path)


if __name__ == "__main__":
    unittest.main()
