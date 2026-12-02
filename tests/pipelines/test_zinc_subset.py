import json
from pathlib import Path
import shutil
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import yaml

from cumar.cli import main
from cumar.config import SourceConfig, load_config
from cumar.io.readers import iter_curated_parquet
from cumar.pipelines._common import ArtifactValidationError, validate_artifact
from cumar.pipelines.full import run_full_pipeline
from cumar.pipelines.ingest import run_ingest
from cumar.pipelines.preflight import preflight_metrics
from cumar.pipelines.zinc_subset import load_subset_config, run_zinc_subset, zinc_hash
from cumar.sources.zinc import ZincSource
from tests.sources.test_zinc import write_tranche


class ZincSubsetTests(unittest.TestCase):
    def config(self, root, **overrides):
        data = dict(
            input_path=str(root / "input"),
            output_dir=str(root / "output"),
            fractions={"small": 0.25, "large": 0.8, "all": 1, "empty": 0},
            seed=42,
            workers=1,
            chunk_size=7,
        )
        data.update(overrides)
        path = root / "subset.yaml"
        path.write_text(yaml.safe_dump(data))
        return path

    def rows(self, root, name):
        return list(
            ZincSource(
                SourceConfig("zinc", root / "output" / name, "parquet")
            ).records()
        )

    def test_nested_repeatable_resumable_and_parallel(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            write_tranche(root / "input" / "CAAA.txt", [str(i) for i in range(100)])
            write_tranche(root / "input" / "DAAA.txt", ["0", "100", "101"])
            config = self.config(root)
            first = run_zinc_subset(str(config), progress=False)
            small = {r.source_original_id for r in self.rows(root, "small")}
            large = {r.source_original_id for r in self.rows(root, "large")}
            self.assertTrue(small < large)
            self.assertEqual(len(self.rows(root, "all")), 103)
            self.assertEqual(self.rows(root, "empty"), [])
            self.assertEqual(first["scanned"], 103)
            self.assertEqual(
                sum(r.source_original_id == "0" for r in self.rows(root, "all")), 2
            )
            with patch(
                "cumar.pipelines.zinc_subset._sample_tranche",
                side_effect=AssertionError("unexpected rescan"),
            ):
                resumed = run_zinc_subset(str(config), progress=False)
                self.assertEqual(resumed["newly_scanned"], 0)
            # Simulate interruption after a tranche was committed but before publication.
            shutil.rmtree(root / "output" / "small")
            shutil.rmtree(root / "output" / "tranches" / "DAAA")
            resumed = run_zinc_subset(str(config), progress=False)
            self.assertEqual(resumed["newly_scanned"], 3)
            self.assertEqual(
                small, {r.source_original_id for r in self.rows(root, "small")}
            )
            run_zinc_subset(str(config), progress=False, force=True, workers=2)
            self.assertEqual(
                small, {r.source_original_id for r in self.rows(root, "small")}
            )
            # Row order cannot change selection.
            write_tranche(
                root / "input" / "CAAA.txt", [str(i) for i in reversed(range(100))]
            )
            with self.assertRaises(ValueError):
                run_zinc_subset(str(config), progress=False)
            run_zinc_subset(str(config), progress=False, force=True)
            self.assertEqual(
                small, {r.source_original_id for r in self.rows(root, "small")}
            )
            # Corrupted outputs and missing completion markers are rejected.
            part = next((root / "output" / "small").glob("part-*.parquet"))
            part.unlink()
            with self.assertRaises(ArtifactValidationError):
                self.rows(root, "small")
            (root / "output" / "large" / "_SUCCESS").unlink()
            with self.assertRaises(ValueError):
                self.rows(root, "large")

    def test_config_cli_and_fingerprint(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            write_tranche(root / "input" / "CAAA.txt", ["1", "2"])
            config = self.config(root)
            self.assertEqual(
                main(["zinc-subset", "--config", str(config), "--no-progress"]), 0
            )
            for fractions in (
                {"bad/name": 0.1},
                {"bad": -1},
                {"bad": 2},
                {"bad": float("nan")},
                {},
            ):
                self.config(root, fractions=fractions)
                with self.assertRaises(ValueError):
                    load_subset_config(config)
            self.config(root, seed=3)
            with self.assertRaises(ValueError):
                run_zinc_subset(str(config), progress=False)
            # Validate production examples without touching their outputs.
            for path in Path("configs").glob("pipeline_zinc_*.yaml"):
                load_config(path)
            load_subset_config("configs/zinc_subset_31m.yaml")

    def test_persistent_progress_and_failure(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            for i in range(4):
                write_tranche(
                    root / "input" / f"T{i}.txt", [str(j) for j in range(3000)]
                )
            config = self.config(
                root,
                workers=4,
                chunk_size=500,
                fractions={"sample": 0.09},
                log_interval_seconds=0.001,
                estimated_records=12000,
            )
            result = run_zinc_subset(str(config), progress=False)
            logs = root / "output_run"
            state = json.loads((logs / "progress.json").read_text())
            events = [
                json.loads(line)
                for line in (logs / "events.jsonl").read_text().splitlines()
            ]
            self.assertEqual(state["status"], "complete")
            self.assertEqual(state["scanned"], 12000)
            self.assertEqual(state["selected"], result["selected"])
            self.assertEqual(state["completed_tranches"], 4)
            self.assertFalse(state["active_tranches"])
            self.assertTrue(
                any(event["event"] == "tranche_progress" for event in events)
            )
            self.assertGreater(
                len(
                    {
                        event["pid"]
                        for event in events
                        if event["event"] == "tranche_start"
                    }
                ),
                1,
            )
            run_zinc_subset(str(config), progress=False)
            state = json.loads((logs / "progress.json").read_text())
            self.assertEqual(state["scanned"], 12000)
            self.assertEqual(state["records_per_second"], 0)
            # Malformed input records a durable failure with traceback.
            (root / "input" / "T0.txt").write_text("bad header\n")
            with self.assertRaises(ValueError):
                run_zinc_subset(str(config), progress=False, force=True)
            state = json.loads((logs / "progress.json").read_text())
            self.assertEqual(state["status"], "failed")
            self.assertIn("Unexpected ZINC header", state["error"])

    def test_hash_vectors(self):
        self.assertEqual(zinc_hash("000123", 42), 16616137707747422496)
        self.assertNotEqual(zinc_hash("000123", 42), zinc_hash("000123", 43))

    def test_mixed_pipeline_and_stale_ingestion(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            smiles = [
                "CCOc1ccccc1",
                "CCOc1ccncc1",
                "CCOc1ccoc1",
                "OCCCc1ccsc1",
                "CCOC1CCCCC1",
                "CCOC1CCCC1",
                "CCOC1CCNCC1",
                "CCOc1ccc2ccccc2c1",
            ]
            for i, smi in enumerate(smiles):
                write_tranche(root / "input" / f"T{i}.txt", [str(i)], smi)
            config = self.config(root, fractions={"all": 1})
            run_zinc_subset(str(config), progress=False)
            pubchem = root / "pubchem_all.smi"
            pubchem.write_text(smiles[0] + "\n")
            data = dict(
                run=dict(name="test", output_dir=str(root / "run")),
                execution=dict(
                    workers=1, chunk_size=3, progress=False, duckdb_threads=1
                ),
                sources=[
                    dict(
                        name="zinc", path=str(root / "output" / "all"), format="parquet"
                    ),
                    dict(name="pubchem", path=str(pubchem), format="smiles"),
                ],
                descriptors=dict(
                    overrides={
                        "heavy_atom_count": dict(enabled=True, lower=5, upper=80)
                    }
                ),
                sampling=dict(target_size=8),
                splitting=dict(
                    train=0.5, valid_random=0.25, valid_scaffold=0.25, test=0
                ),
                reporting=dict(mode="quick"),
            )
            pipeline = root / "pipeline.yaml"
            pipeline.write_text(yaml.safe_dump(data))
            run_full_pipeline(str(pipeline), progress=False, workers=1)
            rows = list(
                iter_curated_parquet(root / "run" / "curated" / "curated_split.parquet")
            )
            self.assertEqual(
                len(rows),
                8,
                (root / "run" / "reports" / "stages" / "curate.json").read_text(),
            )
            self.assertTrue(
                any(set(r.source_membership) == {"zinc", "pubchem"} for r in rows)
            )
            self.assertEqual(len({r.inchikey for r in rows}), 8)
            held = {
                r.bemis_murcko_scaffold
                for r in rows
                if r.split.value == "valid_scaffold"
            }
            other = {
                r.bemis_murcko_scaffold
                for r in rows
                if r.split.value != "valid_scaffold"
            }
            self.assertTrue(held)
            self.assertFalse(held & other)
            self.assertTrue((root / "run" / "curated" / "train.smi").exists())
            metrics = preflight_metrics(load_config(pipeline))
            self.assertTrue(metrics["passes"])
            # Valid metadata changes must invalidate downstream ingestion reuse.
            success = root / "output" / "all" / "_SUCCESS"
            metadata = json.loads(success.read_text())
            metadata["seed"] = 999
            success.write_text(json.dumps(metadata))
            validate_artifact(success.parent)
            with self.assertRaisesRegex(
                ArtifactValidationError, "fingerprint mismatch"
            ):
                run_ingest(str(pipeline), progress=False)
