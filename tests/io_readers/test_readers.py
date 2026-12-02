from pathlib import Path
from tempfile import TemporaryDirectory
import gzip
import unittest

from rdkit import Chem

from cumar.io.readers import read_sdf, read_smiles, read_table


class GenericReaderTests(unittest.TestCase):
    def test_read_smiles_supports_names_blank_lines_and_gzip(self) -> None:
        with TemporaryDirectory() as tmpdir:
            path = Path(tmpdir) / "molecules.smi.gz"
            with gzip.open(path, "wt", encoding="utf-8") as file:
                file.write("CCO ethanol\n\nCCN ethylamine\n")

            records = list(read_smiles(path, "generic"))

        self.assertEqual([record.raw_smiles for record in records], ["CCO", "CCN"])
        self.assertEqual(records[0].raw_record["name"], "ethanol")
        self.assertEqual(records[1].source_original_id, "generic:molecules.smi.gz:3")

    def test_read_table_infers_columns_and_ids(self) -> None:
        with TemporaryDirectory() as tmpdir:
            path = Path(tmpdir) / "molecules.tsv"
            path.write_text(
                "compound_id\tSMILES\tlabel\nmol1\tCCO\tkeep\n\tCCN\tkeep\n",
                encoding="utf-8",
            )

            records = list(read_table(path, "table"))

        self.assertEqual(records[0].source_original_id, "mol1")
        self.assertEqual(records[1].source_original_id, "table:molecules.tsv:3")
        self.assertEqual(records[1].raw_smiles, "CCN")
        self.assertEqual(records[0].raw_record["label"], "keep")

    def test_read_table_rejects_missing_smiles_column(self) -> None:
        with TemporaryDirectory() as tmpdir:
            path = Path(tmpdir) / "bad.csv"
            path.write_text("id,value\nx,1\n", encoding="utf-8")

            with self.assertRaisesRegex(ValueError, "SMILES"):
                list(read_table(path, "table"))

    def test_read_sdf_preserves_properties(self) -> None:
        with TemporaryDirectory() as tmpdir:
            path = Path(tmpdir) / "molecules.sdf"
            molecule = Chem.MolFromSmiles("CCO")
            molecule.SetProp("_Name", "ethanol")
            molecule.SetProp("id", "mol1")
            writer = Chem.SDWriter(str(path))
            writer.write(molecule)
            writer.close()

            records = list(read_sdf(path, "sdf"))

        self.assertEqual(len(records), 1)
        self.assertEqual(records[0].source_original_id, "mol1")
        self.assertEqual(records[0].raw_record["name"], "ethanol")
        self.assertEqual(records[0].raw_record["id"], "mol1")


if __name__ == "__main__":
    unittest.main()
