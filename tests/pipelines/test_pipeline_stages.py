import json
from datetime import datetime
from pathlib import Path
import shutil
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import pyarrow.parquet as pq

from cumar.config import DeduplicationConfig, load_config
from cumar.io.readers import (
    iter_curated_parquet,
    iter_standardized_parquet,
    read_curated_parquet,
    read_standardized_parquet,
)
from cumar.pipelines.annotate import run_annotation
from cumar.pipelines.curate import run_curation
from cumar.pipelines.deduplicate import run_deduplication
from cumar.pipelines.deduplicate import (
    _PartitionWriter,
    _deduplicate_partitions,
    _effective_partition_count,
    _iter_merged_partition_outputs,
    _partition_standardized_records,
)
from cumar.pipelines.export import run_export, _write_split_smiles_files
from cumar.pipelines.full import run_full_pipeline
from cumar.pipelines.ingest import run_ingest
from cumar.pipelines._common import (
    _timestamped_progress_desc,
    progress_bar,
    split_path,
)
from cumar.pipelines.preflight import run_preflight
from cumar.pipelines.split import run_splitting
from cumar.pipelines.standardize import run_standardization
from cumar.schemas import (
    CuratedMoleculeRecord,
    RecordStatus,
    SplitName,
    StandardizedMoleculeRecord,
)


class PipelineStageTests(unittest.TestCase):
    def _write_moses_source(self, root: Path) -> Path:
        source_dir = root / "moses"
        source_dir.mkdir()
        source_dir.joinpath("dataset_v1.csv").write_text(
            "SMILES,SPLIT\nNC(=O)c1ccccc1,train\nO=C(O)c1ccccc1,train\n",
            encoding="utf-8",
        )
        return source_dir

    def _write_moses_config(
        self,
        root: Path,
        source_dir: Path,
        *,
        chunk_size: int = 2,
        min_heavy_atoms: int = 1,
        scratch_dir: Path | None = None,
        duckdb_temp_dir: Path | None = None,
    ) -> Path:
        scratch_line = f"  scratch_dir: {scratch_dir}\n" if scratch_dir else ""
        duckdb_line = f"  duckdb_temp_dir: {duckdb_temp_dir}\n" if duckdb_temp_dir else ""
        config_path = root / "pipeline.yaml"
        config_path.write_text(
            f"""
run:
  name: resume-smoke
  output_dir: {root / "out"}
  seed: 7
execution:
  chunk_size: {chunk_size}
  progress: false
{scratch_line}{duckdb_line}  duckdb_memory_limit: 256MB
sources:
  - name: moses
    path: {source_dir}
    format: csv
descriptors:
  overrides:
    molecular_weight:
      enabled: true
      lower: 50.0
      upper: 800.0
    heavy_atom_count:
      enabled: true
      lower: {min_heavy_atoms}
      upper: 80
sampling:
  target_size: 2
  seed: 7
splitting:
  train: 0.5
  valid_random: 0.5
  valid_scaffold: 0.0
  test: 0.0
reporting:
  mode: quick
""",
            encoding="utf-8",
        )
        return config_path

    def _split_files(self, root: Path) -> dict[SplitName, Path]:
        return {
            SplitName.TRAIN: root / "train.smi",
            SplitName.VALID_RANDOM: root / "valid_random.smi",
            SplitName.VALID_SCAFFOLD: root / "valid_scaffold.smi",
            SplitName.TEST: root / "test.smi",
        }

    def _curated_record(
        self, molecule_id: str, smiles: str, split: SplitName
    ) -> CuratedMoleculeRecord:
        return CuratedMoleculeRecord(
            molecule_id=molecule_id,
            source_membership=("pubchem",),
            primary_source="pubchem",
            canonical_smiles=smiles,
            inchikey=molecule_id,
            bemis_murcko_scaffold="",
            generic_scaffold="",
            split=split,
        )

    def _standardized_record(
        self,
        source: str,
        canonical_smiles: str,
        inchikey: str,
        *,
        status: RecordStatus = RecordStatus.ACCEPTED,
    ) -> StandardizedMoleculeRecord:
        return StandardizedMoleculeRecord(
            source=source,
            source_original_id=f"{source}:{canonical_smiles}",
            raw_smiles=canonical_smiles,
            standardized_smiles=canonical_smiles,
            canonical_smiles=canonical_smiles,
            inchi=f"InChI=1S/{canonical_smiles}",
            inchikey=inchikey,
            inchikey_first_block=inchikey.split("-", maxsplit=1)[0],
            standardization_status=status,
            standardization_reason="parse_failure"
            if status == RecordStatus.FAILED
            else None,
        )

    def test_progress_description_includes_minute_timestamp(self) -> None:
        self.assertEqual(
            _timestamped_progress_desc(
                "deduplicate:partition",
                datetime(2026, 4, 29, 14, 5),
            ),
            "[29.04.2026; 14:05]deduplicate:partition",
        )

    def test_progress_bar_accepts_custom_unit(self) -> None:
        class FakeProgress:
            def __init__(self, iterable, **kwargs) -> None:
                self.iterable = iterable
                self.kwargs = kwargs

            def __iter__(self):
                return iter(self.iterable)

        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            config_path = root / "pipeline.yaml"
            config_path.write_text(
                f"""
run:
  name: progress
  output_dir: {root / "out"}
sources: []
""",
                encoding="utf-8",
            )
            config = load_config(config_path)

            with patch(
                "cumar.pipelines._common._TimestampedTqdm",
                side_effect=lambda iterable, **kwargs: FakeProgress(iterable, **kwargs),
            ) as tqdm_mock:
                wrapped = progress_bar(
                    [0, 1],
                    config,
                    desc="deduplicate:dedup-partitions",
                    total=2,
                    unit="partitions",
                )

        self.assertEqual(list(wrapped), [0, 1])
        self.assertEqual(tqdm_mock.call_args.kwargs["unit"], "partitions")
        self.assertEqual(tqdm_mock.call_args.kwargs["total"], 2)
        self.assertEqual(
            tqdm_mock.call_args.kwargs["timestamp_desc"],
            "deduplicate:dedup-partitions",
        )

    def test_progress_bar_disabled_returns_raw_iterable(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            source_dir = self._write_moses_source(root)
            config = load_config(self._write_moses_config(root, source_dir))
            records = [0, 1]

            wrapped = progress_bar(records, config, desc="deduplicate:partition")

        self.assertIs(wrapped, records)

    def test_full_stage_sequence_on_small_fixtures(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            moses = root / "moses"
            pubchem = root / "pubchem"
            moses.mkdir()
            pubchem.mkdir()
            moses.joinpath("dataset_v1.csv").write_text(
                "\n".join(
                    [
                        "SMILES,SPLIT",
                        "NC(=O)c1ccccc1,train",
                        "CC(=O)Oc1ccccc1C(=O)O,train",
                        "not_smiles,train",
                    ]
                )
                + "\n",
                encoding="utf-8",
            )
            pubchem.joinpath("pubchem_all.smi").write_text(
                "\n".join(
                    [
                        "NC(=O)c1ccccc1",
                        "O=C(O)c1ccccc1",
                        "c1ccncc1",
                        "CC1CCCCC1",
                    ]
                )
                + "\n",
                encoding="utf-8",
            )
            config_path = root / "pipeline.yaml"
            config_path.write_text(
                f"""
run:
  name: smoke
  output_dir: {root / "out"}
  seed: 7
sources:
  - name: moses
    path: {moses}
    format: csv
  - name: pubchem
    path: {pubchem}
    format: smiles
splitting:
  train: 0.5
  valid_random: 0.25
  valid_scaffold: 0.25
  test: 0.0
descriptors:
  overrides:
    molecular_weight:
      enabled: true
      lower: 50.0
      upper: 800.0
    heavy_atom_count:
      enabled: true
      lower: 1
      upper: 80
sampling:
  target_size: 4
  seed: 7
""",
                encoding="utf-8",
            )

            run_ingest(str(config_path))
            run_standardization(str(config_path))
            run_deduplication(str(config_path))
            run_annotation(str(config_path))
            run_curation(str(config_path))
            run_splitting(str(config_path))
            run_export(str(config_path))

            standardized = read_standardized_parquet(
                root / "out" / "standardized" / "moses.parquet"
            )
            curated = read_curated_parquet(
                root / "out" / "curated" / "curated_all.parquet"
            )
            split = read_curated_parquet(
                root / "out" / "curated" / "curated_split.parquet"
            )
            metadata = read_curated_parquet(
                root / "out" / "curated" / "metadata.parquet"
            )
            train_smiles = root / "out" / "curated" / "train.smi"
            valid_random_smiles = root / "out" / "curated" / "valid_random.smi"
            valid_scaffold_smiles = root / "out" / "curated" / "valid_scaffold.smi"
            train_exists = train_smiles.exists()
            valid_random_exists = valid_random_smiles.exists()
            valid_scaffold_exists = valid_scaffold_smiles.exists()

        failed = [
            record
            for record in standardized
            if record.standardization_status == RecordStatus.FAILED
        ]
        self.assertEqual(failed[0].standardization_reason, "parse_failure")
        self.assertEqual(len(curated), 4)
        duplicate = next(
            record for record in curated if record.canonical_smiles == "NC(=O)c1ccccc1"
        )
        self.assertEqual(duplicate.source_membership, ("moses", "pubchem"))
        self.assertEqual(duplicate.primary_source, "pubchem")
        self.assertEqual(len(metadata), len(split))
        self.assertTrue(train_exists)
        self.assertTrue(valid_random_exists)
        self.assertTrue(valid_scaffold_exists)
        self.assertEqual(
            {record.split for record in split},
            {
                SplitName.TRAIN,
                SplitName.VALID_RANDOM,
                SplitName.VALID_SCAFFOLD,
            },
        )

    def test_full_pipeline_returns_results_and_writes_reports(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            moses = root / "moses"
            moses.mkdir()
            moses.joinpath("dataset_v1.csv").write_text(
                "SMILES,SPLIT\nNC(=O)c1ccccc1,train\nO=C(O)c1ccccc1,train\n",
                encoding="utf-8",
            )
            config_path = root / "pipeline.yaml"
            config_path.write_text(
                f"""
run:
  name: full-smoke
  output_dir: {root / "out"}
  seed: 11
sources:
  - name: moses
    path: {moses}
    format: csv
descriptors:
  overrides:
    molecular_weight:
      enabled: true
      lower: 50.0
      upper: 800.0
    heavy_atom_count:
      enabled: true
      lower: 1
      upper: 80
sampling:
  target_size: 2
  seed: 11
splitting:
  train: 0.5
  valid_random: 0.5
  valid_scaffold: 0.0
  test: 0.0
reporting:
  mode: quick
""",
                encoding="utf-8",
            )

            results = run_full_pipeline(str(config_path))
            stage_summary = root / "out" / "reports" / "stages" / "ingest.json"
            filter_report = root / "out" / "reports" / "filter_report.md"
            time_report = root / "out" / "reports" / "time_report.md"
            html_report = root / "out" / "reports" / "pipeline_report.html"
            results_len = len(results)
            stage_summary_exists = stage_summary.exists()
            filter_report_exists = filter_report.exists()
            time_report_exists = time_report.exists()
            time_report_text = time_report.read_text(encoding="utf-8")
            html_report_exists = html_report.exists()
            html_report_text = html_report.read_text(encoding="utf-8")

        self.assertEqual(results_len, 8)
        self.assertTrue(stage_summary_exists)
        self.assertTrue(filter_report_exists)
        self.assertTrue(time_report_exists)
        self.assertTrue(html_report_exists)
        self.assertIn("total_wall_time", time_report_text)
        self.assertIn("ingest", time_report_text)
        self.assertIn("standardize", time_report_text)
        self.assertIn("export", time_report_text)
        self.assertIn("Wall Time", html_report_text)
        self.assertIn("Ingest", html_report_text)
        self.assertIn("Standardize", html_report_text)
        self.assertIn("Export", html_report_text)

    def test_preflight_writes_summary(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            source_dir = self._write_moses_source(root)
            config_path = self._write_moses_config(root, source_dir)

            result = run_preflight(str(config_path))
            summary_path = root / "out" / "reports" / "stages" / "preflight.json"
            summary = json.loads(summary_path.read_text(encoding="utf-8"))

        self.assertEqual(result.stage_name, "preflight")
        self.assertTrue(result.metrics["passes"])
        self.assertTrue(summary["metrics"]["passes"])
        self.assertIn("required_free_bytes_by_location", summary["metrics"])
        self.assertIn("scratch_dir", summary["metrics"]["free_bytes"])
        self.assertIn("duckdb_temp_dir", summary["metrics"]["free_bytes"])
        self.assertIn("telemetry", summary["metrics"])

    def test_resume_skips_completed_artifact_with_matching_metadata(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            source_dir = self._write_moses_source(root)
            config_path = self._write_moses_config(root, source_dir)

            first_result = run_ingest(str(config_path))
            second_result = run_ingest(str(config_path))

        self.assertEqual(first_result.output_paths, second_result.output_paths)
        self.assertIn("telemetry", second_result.metrics)
        self.assertEqual(second_result.metrics["telemetry"]["throughput_records"], 0)

    def test_resume_keeps_artifact_when_only_chunk_size_changes(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            source_dir = self._write_moses_source(root)
            config_path = self._write_moses_config(root, source_dir, chunk_size=2)
            first_result = run_ingest(str(config_path))
            self._write_moses_config(root, source_dir, chunk_size=3)
            second_result = run_ingest(str(config_path))

        self.assertEqual(first_result.output_paths, second_result.output_paths)
        self.assertEqual(second_result.metrics["telemetry"]["throughput_records"], 0)

    def test_resume_rejects_artifact_when_data_config_changes(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            source_dir = self._write_moses_source(root)
            config_path = self._write_moses_config(root, source_dir, min_heavy_atoms=1)
            run_ingest(str(config_path))
            self._write_moses_config(root, source_dir, min_heavy_atoms=2)

            with self.assertRaisesRegex(RuntimeError, "config hash mismatch"):
                run_ingest(str(config_path))

    def test_resume_rejects_incomplete_artifact_without_success_marker(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            source_dir = self._write_moses_source(root)
            config_path = self._write_moses_config(root, source_dir)
            incomplete_output = root / "out" / "raw" / "moses.parquet"
            incomplete_output.mkdir(parents=True)

            with self.assertRaisesRegex(RuntimeError, "missing _SUCCESS"):
                run_ingest(str(config_path))

    def test_resume_rejects_artifact_with_missing_part(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            source_dir = self._write_moses_source(root)
            config_path = self._write_moses_config(root, source_dir, chunk_size=1)
            run_ingest(str(config_path))
            part_path = root / "out" / "raw" / "moses.parquet" / "part-000000.parquet"
            part_path.unlink()

            with self.assertRaisesRegex(RuntimeError, "missing or non-contiguous"):
                run_ingest(str(config_path))

    def test_resume_rejects_artifact_with_row_count_mismatch(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            source_dir = self._write_moses_source(root)
            config_path = self._write_moses_config(root, source_dir)
            run_ingest(str(config_path))
            success_path = root / "out" / "raw" / "moses.parquet" / "_SUCCESS"
            metadata = json.loads(success_path.read_text(encoding="utf-8"))
            metadata["records"] += 1
            success_path.write_text(
                json.dumps(metadata, indent=2, sort_keys=True) + "\n",
                encoding="utf-8",
            )

            with self.assertRaisesRegex(RuntimeError, "row count mismatch"):
                run_ingest(str(config_path))

    def test_curation_resume_rejects_partially_complete_outputs(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            source_dir = self._write_moses_source(root)
            config_path = self._write_moses_config(root, source_dir)
            run_ingest(str(config_path))
            run_standardization(str(config_path))
            run_deduplication(str(config_path))
            run_annotation(str(config_path))
            run_curation(str(config_path))
            shutil.rmtree(root / "out" / "curated" / "rejected.parquet")

            with self.assertRaisesRegex(
                RuntimeError, "incomplete or partially resumed"
            ):
                run_curation(str(config_path))

    def test_curation_writes_rejected_output_while_sampling_accepted_records(
        self,
    ) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            source_dir = root / "moses"
            source_dir.mkdir()
            source_dir.joinpath("dataset_v1.csv").write_text(
                "SMILES,SPLIT\nCCO,train\nNC(=O)c1ccccc1,train\n",
                encoding="utf-8",
            )
            config_path = self._write_moses_config(root, source_dir)
            run_ingest(str(config_path))
            run_standardization(str(config_path))
            run_deduplication(str(config_path))
            run_annotation(str(config_path))

            result = run_curation(str(config_path))
            curated = read_curated_parquet(
                root / "out" / "curated" / "curated_all.parquet"
            )
            rejected = read_curated_parquet(
                root / "out" / "curated" / "rejected.parquet"
            )
            rejected_columns = set(
                pq.ParquetFile(
                    root
                    / "out"
                    / "curated"
                    / "rejected.parquet"
                    / "part-000000.parquet"
                ).schema.names
            )

        self.assertEqual(result.metrics["annotated_records"], 2)
        self.assertEqual(result.metrics["filtered_accepted"], 1)
        self.assertEqual(result.metrics["filtered_rejected"], 1)
        self.assertEqual(len(curated), 1)
        self.assertEqual(len(rejected), 1)
        self.assertEqual(rejected[0].filter_reason, "molecular_weight_out_of_range")
        self.assertEqual(
            rejected_columns,
            {
                "molecule_id",
                "primary_source",
                "canonical_smiles",
                "filter_status",
                "filter_reason",
            },
        )

    def test_standardization_metrics_do_not_reread_output(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            source_dir = self._write_moses_source(root)
            config_path = self._write_moses_config(root, source_dir)
            run_ingest(str(config_path))

            with patch(
                "cumar.io.readers.iter_standardized_parquet",
                side_effect=AssertionError("standardization re-read output"),
            ):
                result = run_standardization(str(config_path))

        self.assertEqual(result.metrics["moses.standardized_records"], 2)
        self.assertEqual(result.metrics["moses.standardized_accepted"], 2)

    def test_deduplication_metrics_scan_standardized_once(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            source_dir = self._write_moses_source(root)
            config_path = self._write_moses_config(root, source_dir)
            run_ingest(str(config_path))
            run_standardization(str(config_path))
            calls: list[Path] = []

            def counting_iter(path: Path):
                calls.append(Path(path))
                yield from iter_standardized_parquet(path)

            with patch(
                "cumar.pipelines.deduplicate.iter_standardized_parquet",
                side_effect=counting_iter,
            ):
                result = run_deduplication(str(config_path))

        self.assertEqual(len(calls), 1)
        self.assertEqual(result.metrics["standardized_records"], 2)
        self.assertEqual(result.metrics["standardized_accepted"], 2)
        self.assertEqual(result.metrics["deduplicate_unique_records"], 2)

    def test_partitioned_deduplication_is_deterministic_across_partition_counts(
        self,
    ) -> None:
        records = [
            self._standardized_record("PubChem", "CCO", "AAAAAAAAAAAAAA-BBBBBBBBBB-C"),
            self._standardized_record(
                "PubChem",
                "",
                "",
                status=RecordStatus.FAILED,
            ),
            self._standardized_record("ChEMBL", "OCC", "AAAAAAAAAAAAAA-BBBBBBBBBB-C"),
            self._standardized_record("ZINC", "CCN", "CCCCCCCCCCCCCC-BBBBBBBBBB-C"),
            self._standardized_record("PubChem", "CCC", "DDDDDDDDDDDDDD-BBBBBBBBBB-C"),
        ]

        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            outputs_by_count = {}
            counts_by_count = {}
            dedup_metrics_by_count = {}
            for partitions in (2, 5):
                config = DeduplicationConfig(partitions=partitions)
                input_dir = root / f"input-{partitions}"
                output_dir = root / f"output-{partitions}"
                counts_by_count[partitions] = _partition_standardized_records(
                    records,
                    input_dir,
                    config,
                    chunk_size=2,
                )
                dedup_metrics_by_count[partitions] = _deduplicate_partitions(
                    input_dir,
                    output_dir,
                    config,
                    chunk_size=2,
                )
                outputs_by_count[partitions] = list(
                    _iter_merged_partition_outputs(output_dir, partitions)
                )

        first_output = outputs_by_count[2]
        second_output = outputs_by_count[5]
        self.assertEqual(
            [record.molecule_id for record in first_output],
            [record.molecule_id for record in second_output],
        )
        self.assertEqual(counts_by_count[2]["records"], 5)
        self.assertEqual(counts_by_count[2]["accepted"], 4)
        self.assertEqual(counts_by_count[2]["partitions"], 2)
        self.assertGreaterEqual(counts_by_count[2]["non_empty_partitions"], 1)
        self.assertGreaterEqual(counts_by_count[2]["max_partition_records"], 1)
        self.assertEqual(dedup_metrics_by_count[2]["unique_records"], 3)
        self.assertEqual(
            [record.primary_source for record in first_output],
            [
                "ChEMBL",
                "ZINC",
                "PubChem",
            ],
        )
        self.assertEqual(first_output[0].source_membership, ("PubChem", "ChEMBL"))
        self.assertEqual(first_output[0].canonical_smiles, "OCC")

    def test_adaptive_deduplication_partition_count_respects_floor(self) -> None:
        config = DeduplicationConfig(
            partitions=4,
            target_records_per_partition=2,
        )

        self.assertEqual(
            _effective_partition_count(config, accepted_records=3),
            4,
        )
        self.assertEqual(
            _effective_partition_count(config, accepted_records=9),
            5,
        )

    def test_partition_metrics_and_skew_limit_are_reported(self) -> None:
        records = [
            self._standardized_record("PubChem", f"CC{index}", f"KEY{index}-BBBBBBBBBB-C")
            for index in range(4)
        ]

        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            metrics = _partition_standardized_records(
                records,
                root / "input",
                DeduplicationConfig(partitions=2),
                chunk_size=2,
            )

        self.assertEqual(metrics["records"], 4)
        self.assertEqual(metrics["accepted"], 4)
        self.assertEqual(metrics["partitions"], 2)
        self.assertGreaterEqual(metrics["non_empty_partitions"], 1)
        self.assertGreaterEqual(metrics["max_partition_records"], 1)
        self.assertIn("writer_max_buffered_rows", metrics)

    def test_partition_write_chunk_size_controls_temp_part_counts(self) -> None:
        records = [
            self._standardized_record("PubChem", f"CC{index}", f"KEY{index}-BBBBBBBBBB-C")
            for index in range(5)
        ]

        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            small_chunk_metrics = _partition_standardized_records(
                records,
                root / "small",
                DeduplicationConfig(
                    partitions=1,
                    max_writer_buffered_rows=10,
                    partition_write_chunk_size=1,
                ),
                chunk_size=10,
            )
            large_chunk_metrics = _partition_standardized_records(
                records,
                root / "large",
                DeduplicationConfig(
                    partitions=1,
                    max_writer_buffered_rows=10,
                    partition_write_chunk_size=10,
                ),
                chunk_size=10,
            )

        self.assertEqual(small_chunk_metrics["writer_parts"], 5)
        self.assertEqual(large_chunk_metrics["writer_parts"], 1)

    def test_parallel_and_single_process_partition_deduplication_match(self) -> None:
        records = [
            self._standardized_record("PubChem", "CCO", "AAAAAAAAAAAAAA-BBBBBBBBBB-C"),
            self._standardized_record("ChEMBL", "OCC", "AAAAAAAAAAAAAA-BBBBBBBBBB-C"),
            self._standardized_record("ZINC", "CCN", "CCCCCCCCCCCCCC-BBBBBBBBBB-C"),
            self._standardized_record("PubChem", "CCC", "DDDDDDDDDDDDDD-BBBBBBBBBB-C"),
        ]

        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            config = DeduplicationConfig(partitions=2)
            _partition_standardized_records(
                records,
                root / "input",
                config,
                chunk_size=2,
            )
            single_metrics = _deduplicate_partitions(
                root / "input",
                root / "single",
                config,
                chunk_size=2,
                workers=1,
            )
            parallel_metrics = _deduplicate_partitions(
                root / "input",
                root / "parallel",
                config,
                chunk_size=2,
                workers=2,
            )
            single_output = list(_iter_merged_partition_outputs(root / "single", 2))
            parallel_output = list(_iter_merged_partition_outputs(root / "parallel", 2))

        self.assertEqual(single_metrics, parallel_metrics)
        self.assertEqual(single_output, parallel_output)

    def test_parallel_partition_deduplication_cleans_output_after_failure(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            input_dir = root / "input"
            output_dir = root / "output"
            writer = _PartitionWriter(
                input_dir,
                partition_count=2,
                chunk_size=1,
                max_buffered_rows=1,
            )
            writer.write(0, {"global_index": 0})
            writer.close()
            output_dir.mkdir()
            output_dir.joinpath("stale.txt").write_text("stale\n", encoding="utf-8")

            with self.assertRaises(KeyError):
                _deduplicate_partitions(
                    input_dir,
                    output_dir,
                    DeduplicationConfig(partitions=2),
                    chunk_size=1,
                    workers=2,
                )

            output_exists = output_dir.exists()

        self.assertFalse(output_exists)

    def test_partition_size_limit_rejects_oversized_partition(self) -> None:
        records = [
            self._standardized_record("PubChem", "CCO", "AAAAAAAAAAAAAA-BBBBBBBBBB-C"),
            self._standardized_record("PubChem", "CCN", "CCCCCCCCCCCCCC-BBBBBBBBBB-C"),
        ]

        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            with self.assertRaisesRegex(RuntimeError, "max_records_per_partition"):
                _partition_standardized_records(
                    records,
                    root / "input",
                    DeduplicationConfig(partitions=1, max_records_per_partition=1),
                    chunk_size=10,
                )

    def test_partition_writer_flushes_when_global_buffer_is_full(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            writer = _PartitionWriter(
                root / "partitioned",
                partition_count=3,
                chunk_size=3,
                max_buffered_rows=3,
            )
            writer.write(0, {"value": "a"})
            writer.write(0, {"value": "b"})
            writer.write(1, {"value": "c"})
            metrics_before_close = writer.metrics()
            writer.close()
            part_files = sorted((root / "partitioned").glob("partition-*/*.parquet"))

        self.assertEqual(metrics_before_close["writer_max_buffered_rows"], 3)
        self.assertEqual(metrics_before_close["writer_parts"], 1)
        self.assertGreaterEqual(len(part_files), 2)

    def test_splitting_does_not_iterate_curated_input_in_python(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            source_dir = self._write_moses_source(root)
            config_path = self._write_moses_config(root, source_dir)
            run_ingest(str(config_path))
            run_standardization(str(config_path))
            run_deduplication(str(config_path))
            run_annotation(str(config_path))
            run_curation(str(config_path))
            config = load_config(config_path)
            input_path = root / "out" / "curated" / "curated_all.parquet"

            with patch(
                "cumar.io.readers.iter_curated_parquet",
                side_effect=AssertionError("split iterated curated records in Python"),
            ):
                result = run_splitting(str(config_path))
            expected_output = split_path(config)
            input_exists = input_path.exists()
            split_records = read_curated_parquet(expected_output)

        self.assertEqual(result.output_paths, (expected_output,))
        self.assertTrue(input_exists)
        self.assertEqual(len(split_records), result.metrics["split_records"])

    def test_splitting_resume_skips_completed_matching_artifact(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            source_dir = self._write_moses_source(root)
            config_path = self._write_moses_config(root, source_dir)
            run_ingest(str(config_path))
            run_standardization(str(config_path))
            run_deduplication(str(config_path))
            run_annotation(str(config_path))
            run_curation(str(config_path))
            first_result = run_splitting(str(config_path))
            second_result = run_splitting(str(config_path))

        self.assertEqual(first_result.output_paths, second_result.output_paths)
        self.assertTrue(second_result.metrics["resumed"])
        self.assertIn("telemetry", second_result.metrics)

    def test_export_reads_split_parquet_once_for_fresh_metadata(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            source_dir = self._write_moses_source(root)
            config_path = self._write_moses_config(root, source_dir)
            run_ingest(str(config_path))
            run_standardization(str(config_path))
            run_deduplication(str(config_path))
            run_annotation(str(config_path))
            run_curation(str(config_path))
            run_splitting(str(config_path))
            calls: list[Path] = []

            def counting_iter(path: Path):
                calls.append(Path(path))
                yield from iter_curated_parquet(path)

            with patch(
                "cumar.pipelines.export.iter_curated_parquet",
                side_effect=counting_iter,
            ):
                run_export(str(config_path))

            expected_path = split_path(load_config(config_path))

        self.assertEqual(calls, [expected_path])

    def test_deduplication_cleans_temporary_partition_directories(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            source_dir = self._write_moses_source(root)
            config_path = self._write_moses_config(root, source_dir)
            run_ingest(str(config_path))
            run_standardization(str(config_path))

            run_deduplication(str(config_path))

            temp_dirs = list((root / "out" / "merged").glob(".deduplicate.*"))

        self.assertEqual(temp_dirs, [])

    def test_pipeline_stage_temporary_directories_use_configured_scratch(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            scratch_dir = root / "scratch"
            duckdb_dir = root / "duckdb"
            source_dir = self._write_moses_source(root)
            config_path = self._write_moses_config(
                root,
                source_dir,
                scratch_dir=scratch_dir,
                duckdb_temp_dir=duckdb_dir,
            )

            run_ingest(str(config_path))
            run_standardization(str(config_path))
            run_deduplication(str(config_path))
            run_annotation(str(config_path))
            run_curation(str(config_path))
            run_splitting(str(config_path))
            run_export(str(config_path))

            output_temp_dirs = list((root / "out").glob("**/.*"))
            scratch_leftovers = list(scratch_dir.glob(".*"))
            duckdb_leftovers = list(duckdb_dir.glob(".*"))

        self.assertEqual(output_temp_dirs, [])
        self.assertEqual(scratch_leftovers, [])
        self.assertEqual(duckdb_leftovers, [])

    def test_split_smiles_export_preserves_existing_files_on_failure(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            split_files = self._split_files(root)
            for path in split_files.values():
                path.write_text("old\n", encoding="utf-8")

            def failing_records():
                yield self._curated_record("m1", "CCO", SplitName.TRAIN)
                raise RuntimeError("boom")

            with self.assertRaisesRegex(RuntimeError, "boom"):
                _write_split_smiles_files(failing_records(), split_files, temp_dir=None)

            final_text = {
                split: path.read_text(encoding="utf-8")
                for split, path in split_files.items()
            }
            temp_files = list(root.glob("*.tmp"))

        self.assertEqual(final_text, {split: "old\n" for split in split_files})
        self.assertEqual(temp_files, [])

    def test_split_smiles_export_replaces_files_after_success(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            split_files = self._split_files(root)
            for path in split_files.values():
                path.write_text("old\n", encoding="utf-8")
            records = [
                self._curated_record("m1", "CCO", SplitName.TRAIN),
                self._curated_record("m2", "CCN", SplitName.VALID_RANDOM),
                self._curated_record("m3", "CCC", SplitName.VALID_SCAFFOLD),
                self._curated_record("m4", "CCCl", SplitName.TEST),
            ]

            counts = _write_split_smiles_files(records, split_files, temp_dir=None)
            final_text = {
                split: path.read_text(encoding="utf-8")
                for split, path in split_files.items()
            }

        self.assertEqual(counts, {split: 1 for split in split_files})
        self.assertEqual(final_text[SplitName.TRAIN], "CCO\n")
        self.assertEqual(final_text[SplitName.VALID_RANDOM], "CCN\n")
        self.assertEqual(final_text[SplitName.VALID_SCAFFOLD], "CCC\n")
        self.assertEqual(final_text[SplitName.TEST], "CCCl\n")

    def test_split_smiles_export_removes_stale_empty_test_split(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            split_files = self._split_files(root)
            split_files[SplitName.TEST].write_text("old-test\n", encoding="utf-8")
            records = [
                self._curated_record("m1", "CCO", SplitName.TRAIN),
                self._curated_record("m2", "CCN", SplitName.VALID_RANDOM),
                self._curated_record("m3", "CCC", SplitName.VALID_SCAFFOLD),
            ]

            counts = _write_split_smiles_files(records, split_files, temp_dir=None)
            test_exists = split_files[SplitName.TEST].exists()
            train_text = split_files[SplitName.TRAIN].read_text(encoding="utf-8")

        self.assertEqual(counts[SplitName.TEST], 0)
        self.assertFalse(test_exists)
        self.assertEqual(train_text, "CCO\n")


if __name__ == "__main__":
    unittest.main()
