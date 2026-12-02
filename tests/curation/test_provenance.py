import unittest

from cumar.curation.provenance import choose_primary_source


class ProvenanceTests(unittest.TestCase):
    def test_priority_source_wins_case_insensitively(self) -> None:
        source = choose_primary_source(
            ("PubChem", "ChEMBL"),
            ("chembl", "pubchem"),
        )

        self.assertEqual(source, "ChEMBL")

    def test_fallback_is_first_membership_source(self) -> None:
        source = choose_primary_source(
            ("PubChem", "Other"),
            ("chembl",),
        )

        self.assertEqual(source, "PubChem")

    def test_empty_membership_raises(self) -> None:
        with self.assertRaisesRegex(ValueError, "must not be empty"):
            choose_primary_source((), ("chembl",))
