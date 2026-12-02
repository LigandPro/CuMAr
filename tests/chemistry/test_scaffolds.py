import unittest

from rdkit import Chem

from cumar.chemistry.scaffolds import bemis_murcko_scaffold, generic_scaffold


class ScaffoldTests(unittest.TestCase):
    def test_scaffold_for_aromatic_ring(self) -> None:
        molecule = Chem.MolFromSmiles("Cc1ccccc1O")

        self.assertEqual(bemis_murcko_scaffold(molecule), "c1ccccc1")
        self.assertEqual(generic_scaffold(molecule), "C1CCCCC1")

    def test_scaffold_for_acyclic_molecule_is_empty(self) -> None:
        molecule = Chem.MolFromSmiles("CCO")

        self.assertEqual(bemis_murcko_scaffold(molecule), "")
        self.assertEqual(generic_scaffold(molecule), "")
