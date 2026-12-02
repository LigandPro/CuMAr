from math import isfinite
import unittest

from rdkit import Chem

from cumar.chemistry.descriptors import (
    DESCRIPTOR_NAMES,
    DESCRIPTOR_REGISTRY,
    calculate_mce18,
    calculate_descriptors,
    calculate_qed,
    calculate_sa_score,
)


class DescriptorTests(unittest.TestCase):
    def test_calculate_descriptors_returns_expected_keys(self) -> None:
        molecule = Chem.MolFromSmiles("CCO")

        descriptors = calculate_descriptors(molecule)

        self.assertEqual(descriptors["heavy_atom_count"], 3)
        self.assertEqual(descriptors["hbd"], 1)
        self.assertEqual(descriptors["hba"], 1)
        self.assertEqual(descriptors["formal_charge"], 0)
        self.assertTrue(isfinite(descriptors["molecular_weight"]))
        self.assertTrue(isfinite(descriptors["logp"]))
        self.assertTrue(isfinite(descriptors["tpsa"]))
        self.assertIn("mce18", descriptors)
        self.assertIn("molar_refractivity", descriptors)
        self.assertNotIn("exact_molecular_weight", descriptors)

    def test_descriptor_registry_names_are_unique(self) -> None:
        self.assertEqual(len(DESCRIPTOR_NAMES), len(set(DESCRIPTOR_NAMES)))
        self.assertEqual(tuple(DESCRIPTOR_REGISTRY), DESCRIPTOR_NAMES)

    def test_calculate_descriptors_skips_disabled_names(self) -> None:
        molecule = Chem.MolFromSmiles("CCO")

        descriptors = calculate_descriptors(
            molecule,
            descriptor_names=("molecular_weight", "mce18"),
        )

        self.assertEqual(set(descriptors), {"molecular_weight", "mce18"})
        self.assertTrue(isfinite(descriptors["mce18"]))

    def test_expanded_descriptors_return_expected_values(self) -> None:
        molecule = Chem.MolFromSmiles("O=C(O)c1ccccc1")

        descriptors = calculate_descriptors(molecule)

        self.assertEqual(descriptors["carbon_count"], 7)
        self.assertEqual(descriptors["oxygen_count"], 2)
        self.assertEqual(descriptors["heteroatom_count"], 2)
        self.assertEqual(descriptors["aromatic_ring_count"], 1)
        self.assertEqual(descriptors["largest_ring_size"], 6)
        self.assertEqual(descriptors["macrocycle_count"], 0)

    def test_mce18_is_finite(self) -> None:
        molecule = Chem.MolFromSmiles("C1CC[C@H](N)CC1")

        self.assertTrue(isfinite(calculate_mce18(molecule)))

    def test_qed_and_sa_score_are_finite(self) -> None:
        molecule = Chem.MolFromSmiles("c1ccccc1O")

        self.assertTrue(isfinite(calculate_qed(molecule)))
        self.assertTrue(isfinite(calculate_sa_score(molecule)))
