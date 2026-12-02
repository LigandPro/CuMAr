from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from cumar.config import ExecutionConfig, SamplingConfig
from cumar.curation.duckdb_utils import duckdb_connection
from cumar.curation.sampling_duckdb import (
    sample_parquet_records,
    summarize_sampling_result,
)
from cumar.io.readers import read_curated_parquet
from cumar.io.writers import write_parquet_chunks
from cumar.pipelines.curate import _record_with_sampling_columns
from cumar.schemas import CuratedMoleculeRecord, RecordStatus


def _record(
    molecule_id: str,
    source: str = "PubChem",
    scaffold: str = "",
    *,
    canonical_smiles: str | None = None,
    status: RecordStatus = RecordStatus.ACCEPTED,
) -> CuratedMoleculeRecord:
    return CuratedMoleculeRecord(
        molecule_id=molecule_id,
        source_membership=(source,),
        primary_source=source,
        canonical_smiles=canonical_smiles or molecule_id,
        inchikey=molecule_id,
        bemis_murcko_scaffold=scaffold,
        generic_scaffold=scaffold,
        filter_status=status,
    )


def _write_accepted_fixture(
    records: list[CuratedMoleculeRecord],
    path: Path,
    *,
    seed: int = 7,
) -> None:
    write_parquet_chunks(
        (_record_with_sampling_columns(record, seed) for record in records),
        path,
        chunk_size=2,
    )


class DuckDbSamplingTests(unittest.TestCase):
    def test_duckdb_connection_applies_resource_settings(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            scratch_dir = root / "duckdb"
            execution = ExecutionConfig(
                duckdb_temp_dir=scratch_dir,
                duckdb_memory_limit="128MB",
                duckdb_threads=1,
            )

            with duckdb_connection(execution, work_dir=root, prefix="test") as connection:
                threads = connection.execute(
                    "SELECT current_setting('threads')"
                ).fetchone()[0]
                temp_directory = connection.execute(
                    "SELECT current_setting('temp_directory')"
                ).fetchone()[0]
                preserve_order = connection.execute(
                    "SELECT current_setting('preserve_insertion_order')"
                ).fetchone()[0]
                temp_dirs_during_run = list(scratch_dir.glob(".test.*"))

            temp_dirs_after_run = list(scratch_dir.glob(".test.*"))

        self.assertEqual(threads, 1)
        self.assertIn("spill", str(temp_directory))
        self.assertFalse(preserve_order)
        self.assertEqual(len(temp_dirs_during_run), 1)
        self.assertEqual(temp_dirs_after_run, [])

    def test_target_size_sampling_is_deterministic(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            accepted_path = root / "accepted.parquet"
            first_output = root / "first.parquet"
            second_output = root / "second.parquet"
            records = [_record(f"mol-{index}") for index in range(8)]
            config = SamplingConfig(target_size=3, seed=11)

            _write_accepted_fixture(records, accepted_path, seed=config.seed)
            sample_parquet_records(accepted_path, first_output, config)
            sample_parquet_records(accepted_path, second_output, config)

            first_ids = [
                record.molecule_id for record in read_curated_parquet(first_output)
            ]
            second_ids = [
                record.molecule_id for record in read_curated_parquet(second_output)
            ]

        self.assertEqual(len(first_ids), 3)
        self.assertEqual(first_ids, second_ids)

    def test_sampling_temp_database_is_cleaned_after_failure(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            scratch_dir = root / "duckdb"
            accepted_path = root / "accepted.parquet"
            output_path = root / "sampled.parquet"
            records = [_record(f"mol-{index}") for index in range(3)]
            config = SamplingConfig(target_size=2, seed=11)
            execution = ExecutionConfig(duckdb_temp_dir=scratch_dir)

            _write_accepted_fixture(records, accepted_path, seed=config.seed)
            with patch(
                "cumar.curation.sampling_duckdb._copy_selected_records",
                side_effect=RuntimeError("boom"),
            ):
                with self.assertRaisesRegex(RuntimeError, "boom"):
                    sample_parquet_records(
                        accepted_path,
                        output_path,
                        config,
                        execution=execution,
                    )
            temp_dirs = list(scratch_dir.glob(".duckdb-sampling.*"))

        self.assertEqual(temp_dirs, [])

    def test_source_quota_fallback_fills_target_size(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            accepted_path = root / "accepted.parquet"
            output_path = root / "sampled.parquet"
            records = [
                *[_record(f"pub-{index}", "PubChem") for index in range(5)],
                _record("chem-0", "ChEMBL"),
            ]
            config = SamplingConfig(
                target_size=4,
                source_shares={"pubchem": 0.5, "chembl": 0.5},
                seed=13,
            )

            _write_accepted_fixture(records, accepted_path, seed=config.seed)
            sample_parquet_records(accepted_path, output_path, config)
            sampled = read_curated_parquet(output_path)

        self.assertEqual(len(sampled), 4)
        self.assertEqual(
            sum(record.primary_source == "ChEMBL" for record in sampled),
            1,
        )
        self.assertEqual(
            sum(record.primary_source == "PubChem" for record in sampled),
            3,
        )

    def test_take_all_sources_fill_remaining_with_source_shares(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            accepted_path = root / "accepted.parquet"
            output_path = root / "sampled.parquet"
            records = [
                *[_record(f"pub-{index}", "PubChem") for index in range(6)],
                *[_record(f"ena-{index}", "ZINC") for index in range(2)],
                _record("moses-0", "MOSES"),
            ]
            config = SamplingConfig(
                target_size=5,
                take_all_sources=("zinc", "moses"),
                source_shares={"pubchem": 1.0},
                seed=13,
            )

            _write_accepted_fixture(records, accepted_path, seed=config.seed)
            sample_parquet_records(accepted_path, output_path, config)
            sampled = read_curated_parquet(output_path)
            summary = summarize_sampling_result(output_path, config)

        self.assertEqual(len(sampled), 5)
        self.assertEqual(
            {record.molecule_id for record in sampled if record.primary_source != "PubChem"},
            {"ena-0", "ena-1", "moses-0"},
        )
        self.assertEqual(
            sum(record.primary_source == "PubChem" for record in sampled),
            2,
        )
        self.assertEqual(summary["take_all_source_counts"], {"zinc": 2, "moses": 1})
        self.assertEqual(summary["requested_source_quotas"], {"pubchem": 2})
        self.assertEqual(summary["unmet_source_quotas"], {})

    def test_take_all_sources_cannot_exceed_target_size(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            accepted_path = root / "accepted.parquet"
            output_path = root / "sampled.parquet"
            records = [
                _record(f"ena-{index}", "ZINC")
                for index in range(3)
            ]
            config = SamplingConfig(
                target_size=2,
                take_all_sources=("zinc",),
                seed=13,
            )

            _write_accepted_fixture(records, accepted_path, seed=config.seed)
            with self.assertRaisesRegex(ValueError, "take_all_sources"):
                sample_parquet_records(accepted_path, output_path, config)

    def test_sampling_summary_reports_unmet_source_quotas(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            accepted_path = root / "accepted.parquet"
            output_path = root / "sampled.parquet"
            records = [
                *[_record(f"pub-{index}", "PubChem") for index in range(5)],
                _record("chem-0", "ChEMBL"),
            ]
            config = SamplingConfig(
                target_size=4,
                source_shares={"pubchem": 0.5, "chembl": 0.5},
                seed=13,
            )

            _write_accepted_fixture(records, accepted_path, seed=config.seed)
            sample_parquet_records(accepted_path, output_path, config)
            summary = summarize_sampling_result(output_path, config)

        self.assertEqual(summary["requested_source_quotas"], {"chembl": 2, "pubchem": 2})
        self.assertEqual(summary["final_source_counts"], {"chembl": 1, "pubchem": 3})
        self.assertEqual(summary["unmet_source_quotas"], {"chembl": 1})
        self.assertEqual(summary["output_order"], "hash")

    def test_strict_source_shares_reject_unmet_quotas(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            accepted_path = root / "accepted.parquet"
            output_path = root / "sampled.parquet"
            records = [
                *[_record(f"pub-{index}", "PubChem") for index in range(5)],
                _record("chem-0", "ChEMBL"),
            ]
            config = SamplingConfig(
                target_size=4,
                source_shares={"pubchem": 0.5, "chembl": 0.5},
                seed=13,
                strict_source_shares=True,
            )

            _write_accepted_fixture(records, accepted_path, seed=config.seed)
            sample_parquet_records(accepted_path, output_path, config)

            with self.assertRaisesRegex(ValueError, "strict source shares"):
                summarize_sampling_result(output_path, config)

    def test_scaffold_caps_apply_per_source_scaffold(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            accepted_path = root / "accepted.parquet"
            output_path = root / "sampled.parquet"
            records = [
                _record("mol-1", "PubChem", "scaffold-a"),
                _record("mol-2", "PubChem", "scaffold-a"),
                _record("mol-3", "PubChem", "scaffold-b"),
            ]
            config = SamplingConfig(scaffold_caps={"pubchem": 1}, seed=17)

            _write_accepted_fixture(records, accepted_path, seed=config.seed)
            sample_parquet_records(accepted_path, output_path, config)
            sampled = read_curated_parquet(output_path)

        self.assertEqual(len(sampled), 2)
        self.assertLessEqual(
            sum(record.bemis_murcko_scaffold == "scaffold-a" for record in sampled),
            1,
        )

    def test_empty_scaffold_caps_fallback_to_canonical_smiles(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            accepted_path = root / "accepted.parquet"
            output_path = root / "sampled.parquet"
            records = [
                _record("mol-1", "PubChem", "", canonical_smiles="CCO"),
                _record("mol-2", "PubChem", "", canonical_smiles="CCO"),
                _record("mol-3", "PubChem", "", canonical_smiles="CCN"),
            ]
            config = SamplingConfig(scaffold_caps={"pubchem": 1}, seed=19)

            _write_accepted_fixture(records, accepted_path, seed=config.seed)
            sample_parquet_records(accepted_path, output_path, config)
            sampled = read_curated_parquet(output_path)

        self.assertEqual(len(sampled), 2)
        self.assertLessEqual(
            sum(record.canonical_smiles == "CCO" for record in sampled),
            1,
        )

    def test_rejected_records_are_not_selected(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            accepted_path = root / "accepted.parquet"
            output_path = root / "sampled.parquet"
            records = [
                _record("accepted", status=RecordStatus.ACCEPTED),
                _record("rejected", status=RecordStatus.REJECTED),
            ]
            config = SamplingConfig(target_size=2, seed=23)

            _write_accepted_fixture(records, accepted_path, seed=config.seed)
            sample_parquet_records(accepted_path, output_path, config)
            sampled_ids = [
                record.molecule_id for record in read_curated_parquet(output_path)
            ]

        self.assertEqual(sampled_ids, ["accepted"])


if __name__ == "__main__":
    unittest.main()
