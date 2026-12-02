"""Slurm migration preserves raw hashes and validates the skipped stage."""

from dataclasses import replace
import importlib.util
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

import yaml

from cumar.config import load_config
from cumar.pipelines._common import config_hash, ArtifactValidationError
from cumar.pipelines.deduplicate import _deduplication_worker_count
from cumar.pipelines.ingest import run_ingest

spec = importlib.util.spec_from_file_location(
    "zinc_workflow", "scripts/run_zinc_nested_workflow.py"
)
workflow = importlib.util.module_from_spec(spec)
spec.loader.exec_module(workflow)


class SlurmResumeTests(unittest.TestCase):
    def test_runtime_change_preserves_hash_and_worker_override(self):
        local = load_config("configs/pipeline_zinc_parent_51m.yaml")
        slurm = replace(
            local,
            execution=replace(local.execution, workers=16, duckdb_threads=16),
        )
        self.assertEqual(config_hash(local), config_hash(slurm))
        self.assertEqual(slurm.execution.workers, 16)
        self.assertEqual(slurm.execution.duckdb_threads, 16)
        self.assertEqual(_deduplication_worker_count(slurm, override=16), 16)
        self.assertEqual(_deduplication_worker_count(slurm), 4)
        with self.assertRaises(ValueError):
            _deduplication_worker_count(slurm, override=0)
        changed = replace(
            slurm, standardization=replace(slurm.standardization, neutralization=False)
        )
        self.assertNotEqual(config_hash(local), config_hash(changed))

    def test_raw_resume_validation_rejects_missing_and_stale(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            source = root / "pubchem_all.smi"
            source.write_text("CCO\nCCN\n")
            path = root / "config.yaml"
            data = dict(
                run=dict(name="fixture", output_dir=str(root / "out")),
                sources=[dict(name="pubchem", path=str(source), format="smiles")],
            )
            path.write_text(yaml.safe_dump(data))
            with self.assertRaises(ArtifactValidationError):
                workflow.validate_ingestion(str(path))
            run_ingest(str(path), progress=False)
            self.assertEqual(workflow.validate_ingestion(str(path)), {"pubchem": 2})
            data["run"]["seed"] = 999
            path.write_text(yaml.safe_dump(data))
            with self.assertRaises(ArtifactValidationError):
                workflow.validate_ingestion(str(path))
