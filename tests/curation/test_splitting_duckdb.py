from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from cumar.config import SplitConfig
from cumar.curation.splitting_duckdb import split_parquet_records
from cumar.io.readers import read_curated_parquet
from cumar.io.writers import write_parquet_chunks
from cumar.schemas import CuratedMoleculeRecord, SplitName


def _record(molecule_id: str, scaffold: str) -> CuratedMoleculeRecord:
    return CuratedMoleculeRecord(
        molecule_id=molecule_id,
        source_membership=("PubChem",),
        primary_source="PubChem",
        canonical_smiles=molecule_id,
        inchikey=molecule_id,
        bemis_murcko_scaffold=scaffold,
        generic_scaffold=scaffold,
    )


def _write_fixture(records: list[CuratedMoleculeRecord], path: Path) -> None:
    write_parquet_chunks(records, path, chunk_size=2)


def _split_counts(records: list[CuratedMoleculeRecord]) -> dict[SplitName, int]:
    counts = {split_name: 0 for split_name in SplitName}
    for record in records:
        counts[record.split] += 1
    return counts


class DuckDbSplittingTests(unittest.TestCase):
    def test_split_ratios_assign_expected_counts_for_singleton_scaffolds(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            input_path = root / "curated.parquet"
            output_path = root / "split.parquet"
            records = [
                _record(f"mol-{index}", f"scaffold-{index}") for index in range(10)
            ]

            _write_fixture(records, input_path)
            metrics = split_parquet_records(
                input_path,
                output_path,
                SplitConfig(train=0.6, valid_random=0.2, valid_scaffold=0.2),
                seed=3,
            )
            split = read_curated_parquet(output_path)

        counts = _split_counts(split)
        self.assertEqual(counts[SplitName.TRAIN], 6)
        self.assertEqual(counts[SplitName.VALID_RANDOM], 2)
        self.assertEqual(counts[SplitName.VALID_SCAFFOLD], 2)
        self.assertEqual(counts[SplitName.TEST], 0)
        self.assertEqual(metrics["output_order"], "hash")

    def test_scaffold_validation_has_no_scaffold_overlap(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            input_path = root / "curated.parquet"
            output_path = root / "split.parquet"
            records = [
                _record("mol-1", "a"),
                _record("mol-2", "a"),
                _record("mol-3", "b"),
                _record("mol-4", "c"),
            ]

            _write_fixture(records, input_path)
            split_parquet_records(
                input_path,
                output_path,
                SplitConfig(train=0.5, valid_random=0.0, valid_scaffold=0.5),
                seed=5,
            )
            split = read_curated_parquet(output_path)

        scaffold_valid = {
            record.bemis_murcko_scaffold
            for record in split
            if record.split == SplitName.VALID_SCAFFOLD
        }
        other = {
            record.bemis_murcko_scaffold
            for record in split
            if record.split != SplitName.VALID_SCAFFOLD
        }
        self.assertFalse(scaffold_valid & other)

    def test_repeated_seed_is_stable(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            input_path = root / "curated.parquet"
            first_output = root / "first.parquet"
            second_output = root / "second.parquet"
            records = [
                _record(f"mol-{index}", f"scaffold-{index}") for index in range(12)
            ]
            config = SplitConfig(train=0.5, valid_random=0.25, valid_scaffold=0.25)

            _write_fixture(records, input_path)
            split_parquet_records(input_path, first_output, config, seed=9)
            split_parquet_records(input_path, second_output, config, seed=9)
            first = read_curated_parquet(first_output)
            second = read_curated_parquet(second_output)

        self.assertEqual(
            [(record.molecule_id, record.split) for record in first],
            [(record.molecule_id, record.split) for record in second],
        )

    def test_different_seeds_can_produce_different_assignments(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            input_path = root / "curated.parquet"
            first_output = root / "first.parquet"
            second_output = root / "second.parquet"
            records = [
                _record(f"mol-{index}", f"scaffold-{index}") for index in range(30)
            ]
            config = SplitConfig(train=0.5, valid_random=0.25, valid_scaffold=0.25)

            _write_fixture(records, input_path)
            split_parquet_records(input_path, first_output, config, seed=9)
            split_parquet_records(input_path, second_output, config, seed=10)
            first = read_curated_parquet(first_output)
            second = read_curated_parquet(second_output)

        self.assertNotEqual(
            [(record.molecule_id, record.split) for record in first],
            [(record.molecule_id, record.split) for record in second],
        )

    def test_empty_scaffold_falls_back_to_molecule_id(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            input_path = root / "curated.parquet"
            output_path = root / "split.parquet"
            records = [_record(f"mol-{index}", "") for index in range(4)]

            _write_fixture(records, input_path)
            split_parquet_records(
                input_path,
                output_path,
                SplitConfig(train=0.5, valid_random=0.0, valid_scaffold=0.5),
                seed=15,
            )
            split = read_curated_parquet(output_path)

        self.assertEqual(
            sum(record.split == SplitName.VALID_SCAFFOLD for record in split),
            2,
        )

    def test_large_scaffold_group_can_overshoot_target(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            input_path = root / "curated.parquet"
            output_path = root / "split.parquet"
            records = [
                _record("mol-1", "large"),
                _record("mol-2", "large"),
                _record("mol-3", "large"),
            ]

            _write_fixture(records, input_path)
            metrics = split_parquet_records(
                input_path,
                output_path,
                SplitConfig(train=0.67, valid_random=0.0, valid_scaffold=0.33),
                seed=21,
            )
            split = read_curated_parquet(output_path)

        self.assertEqual(
            sum(record.split == SplitName.VALID_SCAFFOLD for record in split),
            3,
        )
        self.assertEqual(metrics["split.valid_scaffold_target"], 1)
        self.assertEqual(metrics["split.valid_scaffold_overshoot"], 2)


if __name__ == "__main__":
    unittest.main()
