import unittest

from cumar.config import DeduplicationConfig
from cumar.curation.deduplicate import deduplicate_records
from cumar.schemas import RecordStatus, StandardizedMoleculeRecord


def _standardized(
    source: str,
    canonical_smiles: str,
    inchikey: str,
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
    )


class DeduplicateTests(unittest.TestCase):
    def test_duplicates_merge_source_membership_and_priority_representative(self) -> None:
        records = [
            _standardized("PubChem", "CCO", "AAAAAAAAAAAAAA-BBBBBBBBBB-C"),
            _standardized("ChEMBL", "OCC", "AAAAAAAAAAAAAA-BBBBBBBBBB-C"),
        ]

        deduplicated = list(deduplicate_records(records, DeduplicationConfig()))

        self.assertEqual(len(deduplicated), 1)
        self.assertEqual(deduplicated[0].source_membership, ("PubChem", "ChEMBL"))
        self.assertEqual(deduplicated[0].primary_source, "ChEMBL")
        self.assertEqual(deduplicated[0].canonical_smiles, "OCC")

    def test_failed_standardized_records_are_skipped(self) -> None:
        records = [
            _standardized(
                "PubChem",
                "",
                "",
                status=RecordStatus.FAILED,
            )
        ]

        self.assertEqual(list(deduplicate_records(records, DeduplicationConfig())), [])

    def test_identity_key_can_be_canonical_smiles(self) -> None:
        records = [
            _standardized("PubChem", "CCO", "AAAAAAAAAAAAAA-BBBBBBBBBB-C"),
            _standardized("ChEMBL", "CCO", "DDDDDDDDDDDDDD-BBBBBBBBBB-C"),
        ]

        deduplicated = list(
            deduplicate_records(
                records,
                DeduplicationConfig(identity_key="canonical_smiles"),
            )
        )

        self.assertEqual(len(deduplicated), 1)
        self.assertEqual(deduplicated[0].molecule_id, "canonical_smiles:CCO")

    def test_unsupported_identity_key_raises(self) -> None:
        records = [_standardized("PubChem", "CCO", "AAAAAAAAAAAAAA-BBBBBBBBBB-C")]

        with self.assertRaisesRegex(ValueError, "Unsupported identity_key"):
            list(
                deduplicate_records(
                    records,
                    DeduplicationConfig(identity_key="source_original_id"),
                )
            )
