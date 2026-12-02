import unittest

from cumar.config import SplitConfig
from cumar.curation.splitting import split_records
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


class SplittingTests(unittest.TestCase):
    def test_split_ratios_assign_expected_counts(self) -> None:
        records = [_record(f"mol-{index}", f"scaffold-{index}") for index in range(10)]

        split = list(
            split_records(
                records,
                SplitConfig(train=0.6, valid_random=0.2, valid_scaffold=0.2),
                seed=3,
            )
        )

        counts = {split_name: 0 for split_name in SplitName}
        for record in split:
            counts[record.split] += 1

        self.assertEqual(counts[SplitName.TRAIN], 6)
        self.assertEqual(counts[SplitName.VALID_RANDOM], 2)
        self.assertEqual(counts[SplitName.VALID_SCAFFOLD], 2)
        self.assertEqual(counts[SplitName.TEST], 0)

    def test_scaffold_validation_has_no_scaffold_overlap(self) -> None:
        records = [
            _record("mol-1", "a"),
            _record("mol-2", "a"),
            _record("mol-3", "b"),
            _record("mol-4", "c"),
        ]

        split = list(
            split_records(
                records,
                SplitConfig(train=0.5, valid_random=0.0, valid_scaffold=0.5),
                seed=5,
            )
        )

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
        records = [_record(f"mol-{index}", f"scaffold-{index}") for index in range(8)]
        config = SplitConfig(train=0.5, valid_random=0.25, valid_scaffold=0.25)

        first = list(split_records(records, config, seed=9))
        second = list(split_records(records, config, seed=9))

        self.assertEqual(
            [(record.molecule_id, record.split) for record in first],
            [(record.molecule_id, record.split) for record in second],
        )

    def test_invalid_ratios_raise(self) -> None:
        records = [_record("mol-1", "a")]

        with self.assertRaisesRegex(ValueError, "sum to 1.0"):
            list(
                split_records(
                    records,
                    SplitConfig(train=0.8, valid_random=0.2, valid_scaffold=0.2),
                    seed=1,
                )
            )
