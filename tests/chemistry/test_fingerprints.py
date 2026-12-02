import unittest

from rdkit import Chem

from cumar.chemistry.fingerprints import calculate_ecfp4, tanimoto_similarity


class FingerprintTests(unittest.TestCase):
    def test_identical_fingerprints_have_similarity_one(self) -> None:
        molecule = Chem.MolFromSmiles("CCO")

        fingerprint = calculate_ecfp4(molecule)

        self.assertEqual(tanimoto_similarity(fingerprint, fingerprint), 1.0)

    def test_different_fingerprints_have_bounded_similarity(self) -> None:
        ethanol = calculate_ecfp4(Chem.MolFromSmiles("CCO"))
        benzene = calculate_ecfp4(Chem.MolFromSmiles("c1ccccc1"))

        similarity = tanimoto_similarity(ethanol, benzene)

        self.assertGreaterEqual(similarity, 0.0)
        self.assertLessEqual(similarity, 1.0)
        self.assertLess(similarity, 1.0)
