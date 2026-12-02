import unittest
from unittest.mock import patch

from cumar.config import StandardizationConfig
from cumar.chemistry.standardize import standardize_record
from cumar.schemas import RawMoleculeRecord, RecordStatus


def _record(smiles: str) -> RawMoleculeRecord:
    return RawMoleculeRecord(
        source="fixture",
        source_original_id="mol-1",
        raw_smiles=smiles,
    )


class StandardizationTests(unittest.TestCase):
    def test_standardize_accepts_valid_smiles(self) -> None:
        result = standardize_record(_record("CCO"), StandardizationConfig())

        self.assertEqual(result.standardization_status, RecordStatus.ACCEPTED)
        self.assertEqual(result.canonical_smiles, "CCO")
        self.assertTrue(result.inchikey_first_block)

    def test_standardize_keeps_largest_organic_fragment(self) -> None:
        result = standardize_record(_record("CCO.[Na+]"), StandardizationConfig())

        self.assertEqual(result.standardization_status, RecordStatus.ACCEPTED)
        self.assertEqual(result.canonical_smiles, "CCO")

    def test_standardize_strips_stereochemistry_by_default(self) -> None:
        result = standardize_record(_record("F[C@H](Cl)Br"), StandardizationConfig())

        self.assertEqual(result.standardization_status, RecordStatus.ACCEPTED)
        self.assertNotIn("@", result.canonical_smiles)

    def test_standardize_rejects_invalid_smiles(self) -> None:
        result = standardize_record(_record("C1CC"), StandardizationConfig())

        self.assertEqual(result.standardization_status, RecordStatus.FAILED)
        self.assertEqual(result.standardization_reason, "parse_failure")

    def test_standardize_rejects_rdkit_parse_exceptions(self) -> None:
        with patch(
            "cumar.chemistry.standardize.Chem.MolFromSmiles",
            side_effect=RuntimeError("bad valence"),
        ):
            result = standardize_record(_record("bad"), StandardizationConfig())

        self.assertEqual(result.standardization_status, RecordStatus.FAILED)
        self.assertEqual(result.standardization_reason, "parse_failure")

    def test_standardize_rejects_reactions(self) -> None:
        result = standardize_record(_record("CCO>>CC=O"), StandardizationConfig())

        self.assertEqual(result.standardization_status, RecordStatus.FAILED)
        self.assertEqual(result.standardization_reason, "reaction_smiles")

    def test_standardize_rejects_radicals(self) -> None:
        result = standardize_record(_record("[CH3]"), StandardizationConfig())

        self.assertEqual(result.standardization_status, RecordStatus.FAILED)
        self.assertEqual(result.standardization_reason, "radical")
