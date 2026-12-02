import unittest

from cumar.config import SamplingConfig
from cumar.curation.sampling import sample_records
from cumar.schemas import CuratedMoleculeRecord, RecordStatus


def _record(
    molecule_id: str,
    source: str,
    scaffold: str,
    status: RecordStatus = RecordStatus.ACCEPTED,
) -> CuratedMoleculeRecord:
    return CuratedMoleculeRecord(
        molecule_id=molecule_id,
        source_membership=(source,),
        primary_source=source,
        canonical_smiles=molecule_id,
        inchikey=molecule_id,
        bemis_murcko_scaffold=scaffold,
        generic_scaffold=scaffold,
        filter_status=status,
    )


class SamplingTests(unittest.TestCase):
    def test_target_size_is_respected(self) -> None:
        records = [_record(f"mol-{index}", "PubChem", f"s-{index}") for index in range(5)]

        sampled = list(sample_records(records, SamplingConfig(target_size=3, seed=7)))

        self.assertEqual(len(sampled), 3)

    def test_source_shares_are_deterministic(self) -> None:
        records = [
            *[_record(f"pub-{index}", "PubChem", f"sp-{index}") for index in range(6)],
            *[_record(f"chem-{index}", "ChEMBL", f"sc-{index}") for index in range(6)],
        ]
        config = SamplingConfig(
            target_size=4,
            source_shares={"pubchem": 0.5, "chembl": 0.5},
            seed=11,
        )

        sampled = list(sample_records(records, config))

        self.assertEqual(len(sampled), 4)
        self.assertEqual(
            {record.primary_source: 0 for record in sampled}.keys(),
            {"PubChem", "ChEMBL"},
        )
        self.assertEqual(
            [record.molecule_id for record in sampled],
            [record.molecule_id for record in sample_records(records, config)],
        )

    def test_take_all_sources_are_selected_before_source_shares(self) -> None:
        records = [
            *[_record(f"pub-{index}", "PubChem", f"sp-{index}") for index in range(6)],
            *[_record(f"ena-{index}", "ZINC", f"se-{index}") for index in range(2)],
            _record("moses-0", "MOSES", "sm-0"),
        ]
        config = SamplingConfig(
            target_size=5,
            take_all_sources=("zinc", "moses"),
            source_shares={"pubchem": 1.0},
            seed=11,
        )

        sampled = list(sample_records(records, config))

        self.assertEqual(len(sampled), 5)
        self.assertEqual(
            {record.molecule_id for record in sampled if record.primary_source != "PubChem"},
            {"ena-0", "ena-1", "moses-0"},
        )
        self.assertEqual(
            sum(record.primary_source == "PubChem" for record in sampled),
            2,
        )

    def test_take_all_sources_cannot_exceed_target_size(self) -> None:
        records = [
            _record(f"ena-{index}", "ZINC", f"se-{index}")
            for index in range(3)
        ]

        with self.assertRaisesRegex(ValueError, "take_all_sources"):
            list(
                sample_records(
                    records,
                    SamplingConfig(
                        target_size=2,
                        take_all_sources=("zinc",),
                    ),
                )
            )

    def test_scaffold_caps_limit_per_source_scaffold_counts(self) -> None:
        records = [
            _record("mol-1", "PubChem", "scaffold-a"),
            _record("mol-2", "PubChem", "scaffold-a"),
            _record("mol-3", "PubChem", "scaffold-b"),
        ]

        sampled = list(
            sample_records(
                records,
                SamplingConfig(scaffold_caps={"pubchem": 1}, seed=1),
            )
        )

        self.assertEqual(len(sampled), 2)
        self.assertLessEqual(
            sum(record.bemis_murcko_scaffold == "scaffold-a" for record in sampled),
            1,
        )

    def test_rejected_records_are_excluded(self) -> None:
        records = [
            _record("accepted", "PubChem", "a"),
            _record("rejected", "PubChem", "b", status=RecordStatus.REJECTED),
        ]

        sampled = list(sample_records(records, SamplingConfig()))

        self.assertEqual([record.molecule_id for record in sampled], ["accepted"])
