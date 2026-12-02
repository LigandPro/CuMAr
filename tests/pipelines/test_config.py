from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from cumar.chemistry.descriptors import DESCRIPTOR_NAMES
from cumar.config import load_config


class PipelineConfigTests(unittest.TestCase):
    def test_loads_pipeline_config_with_defaults(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            config_path = root / "pipeline.yaml"
            source_dir = root / "moses"
            source_dir.mkdir()
            config_path.write_text(
                f"""
run:
  name: smoke
  output_dir: {root / "out"}
sources:
  - name: moses
    path: {source_dir}
    format: csv
    metadata:
      max_records: 10
splitting:
  train: 0.5
  valid_random: 0.25
  valid_scaffold: 0.25
  test: 0.0
""",
                encoding="utf-8",
            )

            config = load_config(config_path)

        self.assertEqual(config.run.name, "smoke")
        self.assertEqual(config.sources[0].name, "moses")
        self.assertEqual(config.sources[0].metadata["max_records"], 10)
        self.assertEqual(config.splitting.train, 0.5)

    def test_loads_execution_config(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            config_path = root / "pipeline.yaml"
            config_path.write_text(
                f"""
run:
  name: execution
  output_dir: {root / "out"}
execution:
  resume: false
  force: true
  chunk_size: 25
  batch_size: 10
  workers: 2
  mp_start_method: forkserver
  progress: false
  scratch_dir: {root / "scratch"}
  preflight_enabled: false
  preflight_min_free_bytes: 123
  preflight_artifact_multiplier: 2.5
  duckdb_temp_dir: {root / "duckdb"}
  duckdb_memory_limit: 128MB
  duckdb_threads: 1
reporting:
  mode: quick
  descriptor_sample_limit: 50
  quick_descriptor_records: 25
  scaffold_top_k: 10
sources: []
""",
                encoding="utf-8",
            )

            config = load_config(config_path)

        self.assertFalse(config.execution.resume)
        self.assertTrue(config.execution.force)
        self.assertEqual(config.execution.chunk_size, 25)
        self.assertEqual(config.execution.batch_size, 10)
        self.assertEqual(config.execution.workers, 2)
        self.assertEqual(config.execution.mp_start_method, "forkserver")
        self.assertFalse(config.execution.progress)
        self.assertEqual(config.execution.scratch_dir, root / "scratch")
        self.assertFalse(config.execution.preflight_enabled)
        self.assertEqual(config.execution.preflight_min_free_bytes, 123)
        self.assertEqual(config.execution.preflight_artifact_multiplier, 2.5)
        self.assertEqual(config.execution.duckdb_temp_dir, root / "duckdb")
        self.assertEqual(config.execution.duckdb_memory_limit, "128MB")
        self.assertEqual(config.execution.duckdb_threads, 1)
        self.assertEqual(config.reporting.mode, "quick")
        self.assertEqual(config.reporting.descriptor_sample_limit, 50)
        self.assertEqual(config.reporting.quick_descriptor_records, 25)
        self.assertEqual(config.reporting.scaffold_top_k, 10)

    def test_default_output_dir_is_local_outputs_path(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            config_path = root / "pipeline.yaml"
            config_path.write_text(
                """
run:
  name: default-output
sources: []
""",
                encoding="utf-8",
            )

            config = load_config(config_path)

        self.assertEqual(
            config.run.output_dir,
            Path("outputs"),
        )

    def test_invalid_split_ratio_is_rejected(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            config_path = root / "pipeline.yaml"
            config_path.write_text(
                f"""
run:
  name: bad
  output_dir: {root / "out"}
sources: []
splitting:
  train: 0.9
  valid_random: 0.2
  valid_scaffold: 0.0
  test: 0.0
""",
                encoding="utf-8",
            )

            with self.assertRaisesRegex(ValueError, "sum to 1.0"):
                load_config(config_path)

    def test_invalid_identity_key_is_rejected(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            config_path = root / "pipeline.yaml"
            config_path.write_text(
                f"""
run:
  name: bad
  output_dir: {root / "out"}
sources: []
deduplication:
  identity_key: source_original_id
""",
                encoding="utf-8",
            )

            with self.assertRaisesRegex(ValueError, "Unsupported deduplication"):
                load_config(config_path)

    def test_invalid_execution_mp_start_method_is_rejected(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            config_path = root / "pipeline.yaml"
            config_path.write_text(
                f"""
run:
  name: bad
  output_dir: {root / "out"}
sources: []
execution:
  mp_start_method: bad
""",
                encoding="utf-8",
            )

            with self.assertRaisesRegex(ValueError, "execution.mp_start_method"):
                load_config(config_path)

    def test_invalid_deduplication_partitions_are_rejected(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            config_path = root / "pipeline.yaml"
            config_path.write_text(
                f"""
run:
  name: bad
  output_dir: {root / "out"}
sources: []
deduplication:
  partitions: 0
""",
                encoding="utf-8",
            )

            with self.assertRaisesRegex(ValueError, "deduplication.partitions"):
                load_config(config_path)

    def test_loads_deduplication_scale_config(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            config_path = root / "pipeline.yaml"
            config_path.write_text(
                f"""
run:
  name: dedup-scale
  output_dir: {root / "out"}
sources: []
deduplication:
  partitions: 128
  target_records_per_partition: 100000
  max_records_per_partition: 250000
  max_writer_buffered_rows: 50000
  partition_write_chunk_size: 25000
  workers: 4
""",
                encoding="utf-8",
            )

            config = load_config(config_path)

        self.assertEqual(config.deduplication.partitions, 128)
        self.assertEqual(config.deduplication.target_records_per_partition, 100000)
        self.assertEqual(config.deduplication.max_records_per_partition, 250000)
        self.assertEqual(config.deduplication.max_writer_buffered_rows, 50000)
        self.assertEqual(config.deduplication.partition_write_chunk_size, 25000)
        self.assertEqual(config.deduplication.workers, 4)

    def test_loads_curation_rejected_record_columns(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            config_path = root / "pipeline.yaml"
            config_path.write_text(
                f"""
run:
  name: curation-output
  output_dir: {root / "out"}
sources: []
curation:
  rejected_record_columns:
    - molecule_id
    - filter_reason
    - molecular_weight
""",
                encoding="utf-8",
            )

            config = load_config(config_path)

        self.assertEqual(
            config.curation.rejected_record_columns,
            ("molecule_id", "filter_reason", "molecular_weight"),
        )

    def test_invalid_curation_rejected_record_column_is_rejected(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            config_path = root / "pipeline.yaml"
            config_path.write_text(
                f"""
run:
  name: bad
  output_dir: {root / "out"}
sources: []
curation:
  rejected_record_columns: [molecule_id, nope]
""",
                encoding="utf-8",
            )

            with self.assertRaisesRegex(ValueError, "rejected_record_columns"):
                load_config(config_path)

    def test_invalid_deduplication_scale_values_are_rejected(self) -> None:
        invalid_fields = (
            ("target_records_per_partition", 0),
            ("max_records_per_partition", 0),
            ("max_writer_buffered_rows", 0),
            ("partition_write_chunk_size", 0),
            ("workers", 0),
        )
        for field_name, value in invalid_fields:
            with self.subTest(field_name=field_name):
                with TemporaryDirectory() as tmpdir:
                    root = Path(tmpdir)
                    config_path = root / "pipeline.yaml"
                    config_path.write_text(
                        f"""
run:
  name: bad
  output_dir: {root / "out"}
sources: []
deduplication:
  {field_name}: {value}
""",
                        encoding="utf-8",
                    )

                    with self.assertRaisesRegex(ValueError, field_name):
                        load_config(config_path)

    def test_invalid_filter_bounds_are_rejected(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            config_path = root / "pipeline.yaml"
            config_path.write_text(
                f"""
run:
  name: bad
  output_dir: {root / "out"}
sources: []
descriptors:
  overrides:
    molecular_weight:
      enabled: true
      lower: 800.0
      upper: 100.0
""",
                encoding="utf-8",
            )

            with self.assertRaisesRegex(ValueError, "molecular_weight"):
                load_config(config_path)

    def test_loads_descriptor_config_with_overrides(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            rules_path = root / "descriptors.yaml"
            rules_path.write_text(
                "descriptors:\n"
                + "\n".join(
                    f"  {name}: {{enabled: true, lower: null, upper: null}}"
                    for name in DESCRIPTOR_NAMES
                )
                + "\n",
                encoding="utf-8",
            )
            config_path = root / "pipeline.yaml"
            config_path.write_text(
                f"""
run:
  name: descriptors
  output_dir: {root / "out"}
sources: []
descriptors:
  rules_path: descriptors.yaml
  overrides:
    mce18:
      enabled: false
      lower: null
      upper: null
    macrocycle_count:
      enabled: true
      lower: null
      upper: 2
""",
                encoding="utf-8",
            )

            config = load_config(config_path)

        self.assertNotIn("mce18", config.descriptors.active_names)
        self.assertEqual(config.descriptors.rules["macrocycle_count"].upper, 2.0)
        self.assertIn("macrocycle_count", config.descriptors.bounded_rules)

    def test_unknown_descriptor_override_is_rejected(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            config_path = root / "pipeline.yaml"
            config_path.write_text(
                f"""
run:
  name: bad
  output_dir: {root / "out"}
sources: []
descriptors:
  overrides:
    no_such_descriptor:
      enabled: true
      lower: null
      upper: null
""",
                encoding="utf-8",
            )

            with self.assertRaisesRegex(ValueError, "Unknown descriptor"):
                load_config(config_path)

    def test_invalid_sampling_values_are_rejected(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            config_path = root / "pipeline.yaml"
            config_path.write_text(
                f"""
run:
  name: bad
  output_dir: {root / "out"}
sources: []
sampling:
  target_size: -1
""",
                encoding="utf-8",
            )

            with self.assertRaisesRegex(ValueError, "target_size"):
                load_config(config_path)

    def test_invalid_duckdb_thread_count_is_rejected(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            config_path = root / "pipeline.yaml"
            config_path.write_text(
                f"""
run:
  name: bad
  output_dir: {root / "out"}
execution:
  duckdb_threads: 0
sources: []
""",
                encoding="utf-8",
            )

            with self.assertRaisesRegex(ValueError, "duckdb_threads"):
                load_config(config_path)

    def test_invalid_preflight_values_are_rejected(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            config_path = root / "pipeline.yaml"
            config_path.write_text(
                f"""
run:
  name: bad
  output_dir: {root / "out"}
execution:
  preflight_artifact_multiplier: 0
sources: []
""",
                encoding="utf-8",
            )

            with self.assertRaisesRegex(ValueError, "preflight_artifact_multiplier"):
                load_config(config_path)

    def test_invalid_reporting_mode_is_rejected(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            config_path = root / "pipeline.yaml"
            config_path.write_text(
                f"""
run:
  name: bad
  output_dir: {root / "out"}
reporting:
  mode: instant
sources: []
""",
                encoding="utf-8",
            )

            with self.assertRaisesRegex(ValueError, "reporting.mode"):
                load_config(config_path)

    def test_sampling_seed_inherits_run_seed_when_omitted(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            config_path = root / "pipeline.yaml"
            config_path.write_text(
                f"""
run:
  name: seeded
  output_dir: {root / "out"}
  seed: 123
sources: []
sampling:
  target_size: 10
""",
                encoding="utf-8",
            )

            config = load_config(config_path)

        self.assertEqual(config.sampling.seed, 123)

    def test_explicit_sampling_seed_overrides_run_seed(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            config_path = root / "pipeline.yaml"
            config_path.write_text(
                f"""
run:
  name: seeded
  output_dir: {root / "out"}
  seed: 123
sources: []
sampling:
  seed: 456
""",
                encoding="utf-8",
            )

            config = load_config(config_path)

        self.assertEqual(config.sampling.seed, 456)

    def test_loads_sampling_take_all_sources(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            config_path = root / "pipeline.yaml"
            config_path.write_text(
                f"""
run:
  name: sampling
  output_dir: {root / "out"}
sources: []
sampling:
  target_size: 10
  take_all_sources: [zinc, moses]
  source_shares:
    pubchem: 1.0
""",
                encoding="utf-8",
            )

            config = load_config(config_path)

        self.assertEqual(config.sampling.take_all_sources, ("zinc", "moses"))
        self.assertEqual(config.sampling.source_shares, {"pubchem": 1.0})

    def test_sampling_take_all_sources_cannot_overlap_source_shares(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            config_path = root / "pipeline.yaml"
            config_path.write_text(
                f"""
run:
  name: bad
  output_dir: {root / "out"}
sources: []
sampling:
  target_size: 10
  take_all_sources: [pubchem]
  source_shares:
    pubchem: 1.0
""",
                encoding="utf-8",
            )

            with self.assertRaisesRegex(ValueError, "take_all_sources"):
                load_config(config_path)

    def test_unknown_alert_selector_is_rejected(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            config_path = root / "pipeline.yaml"
            config_path.write_text(
                f"""
run:
  name: bad
  output_dir: {root / "out"}
sources: []
filters:
  alert_rule_categories:
    reactive: [NOPE]
""",
                encoding="utf-8",
            )

            with self.assertRaisesRegex(ValueError, "Unknown SMARTS alert selector"):
                load_config(config_path)

    def test_loads_table_driven_alert_config(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            config_path = root / "pipeline.yaml"
            config_path.write_text(
                f"""
run:
  name: alert-rules
  output_dir: {root / "out"}
sources: []
filters:
  alert_rules_path: all_smarts.csv
  alert_metadata_max_reasons: 2
  emit_alert_metadata: true
  alert_rule_categories:
    reactive:
      - Glaxo:R*
    pains: PAINS
""",
                encoding="utf-8",
            )

            config = load_config(config_path)

        self.assertEqual(config.filters.alert_rules_path, Path("all_smarts.csv"))
        self.assertEqual(config.filters.alert_metadata_max_reasons, 2)
        self.assertTrue(config.filters.emit_alert_metadata)
        self.assertEqual(
            config.filters.alert_rule_categories,
            {"reactive": ("Glaxo:R*",), "pains": ("PAINS",)},
        )

    def test_empty_alert_rule_category_is_rejected(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            config_path = root / "pipeline.yaml"
            config_path.write_text(
                f"""
run:
  name: bad
  output_dir: {root / "out"}
sources: []
filters:
  alert_rule_categories:
    reactive: []
""",
                encoding="utf-8",
            )

            with self.assertRaisesRegex(ValueError, "alert_rule_categories.reactive"):
                load_config(config_path)


if __name__ == "__main__":
    unittest.main()
