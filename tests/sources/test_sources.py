from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from cumar.config import SourceConfig
from cumar.sources.chemdiv import ChemdivSource
from cumar.sources.guacamol import GuacamolSource
from cumar.sources.molexp import MolExpSource
from cumar.sources.moses import MosesSource
from cumar.sources.pubchem import PubChemSource


def _config(
    name: str,
    path: Path,
    file_format: str,
    max_records: int | None = None,
) -> SourceConfig:
    metadata = {}
    if max_records is not None:
        metadata["max_records"] = max_records
    return SourceConfig(name=name, path=path, format=file_format, metadata=metadata)


class PubChemSourceTests(unittest.TestCase):
    def test_reads_pubchem_all_from_directory(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            (root / "pubchem_all.smi").write_text("CCO\n\nCCN\n", encoding="utf-8")

            records = list(PubChemSource(_config("pubchem", root, "smiles")).records())

        self.assertEqual([record.raw_smiles for record in records], ["CCO", "CCN"])
        self.assertEqual(records[0].source_original_id, "pubchem:pubchem_all.smi:1")
        self.assertEqual(records[1].source_original_id, "pubchem:pubchem_all.smi:3")
        self.assertEqual(records[0].raw_record["line_number"], 1)

    def test_rejects_non_smiles_file(self) -> None:
        with TemporaryDirectory() as tmpdir:
            path = Path(tmpdir) / "pubchem.csv"
            path.write_text("smiles\nCCO\n", encoding="utf-8")

            with self.assertRaises(ValueError):
                list(PubChemSource(_config("pubchem", path, "csv")).records())


class MosesSourceTests(unittest.TestCase):
    def test_reads_dataset_csv_and_skips_split(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            (root / "dataset_v1.csv").write_text(
                "SMILES,SPLIT\nCCO,train\nCCN,test\n",
                encoding="utf-8",
            )

            records = list(MosesSource(_config("moses", root, "csv")).records())

        self.assertEqual([record.raw_smiles for record in records], ["CCO", "CCN"])
        self.assertEqual(records[0].source_original_id, "moses:dataset_v1.csv:2")
        self.assertNotIn("original_split", records[0].raw_record)

    def test_reads_quoted_dataset_csv_fields(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            (root / "dataset_v1.csv").write_text(
                'SMILES,SPLIT\n"C,C",train\n',
                encoding="utf-8",
            )

            records = list(MosesSource(_config("moses", root, "csv")).records())

        self.assertEqual([record.raw_smiles for record in records], ["C,C"])


class GuacamolSourceTests(unittest.TestCase):
    def test_reads_guacamol_csv_and_takes_second_column(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            (root / "guacamol_splits.csv").write_text(
                "split,smiles\ntrain,CCO\ntest,CCN\n",
                encoding="utf-8",
            )

            records = list(GuacamolSource(_config("guacamol", root, "csv")).records())

        self.assertEqual([record.raw_smiles for record in records], ["CCO", "CCN"])
        self.assertEqual(records[0].source_original_id, "guacamol:guacamol_splits.csv:2")
        self.assertNotIn("original_split", records[0].raw_record)

    def test_reads_quoted_guacamol_csv_fields(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            (root / "guacamol_splits.csv").write_text(
                'split,smiles\ntrain,"C,C"\n',
                encoding="utf-8",
            )

            records = list(GuacamolSource(_config("guacamol", root, "csv")).records())

        self.assertEqual([record.raw_smiles for record in records], ["C,C"])



class ChemdivSourceTests(unittest.TestCase):
    def test_reads_all_split_files_and_optional_names(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            (root / "train_smiles.txt").write_text("CCO\tethanol\n", encoding="utf-8")
            (root / "val_smiles.txt").write_text("CCN\n", encoding="utf-8")
            (root / "test_smiles.txt").write_text("CCC\tpropane\n", encoding="utf-8")

            records = list(ChemdivSource(_config("chemdiv", root, "txt")).records())

        self.assertEqual([record.raw_smiles for record in records], ["CCO", "CCN", "CCC"])
        self.assertEqual([record.raw_record["original_split"] for record in records], ["train", "val", "test"])
        self.assertEqual(records[0].raw_record["name"], "ethanol")
        self.assertNotIn("name", records[1].raw_record)


class MolExpSourceTests(unittest.TestCase):
    def test_reads_all_split_files(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            (root / "molexp_train.smi").write_text("CCO\n", encoding="utf-8")
            (root / "molexp_val.smi").write_text("CCN\n", encoding="utf-8")
            (root / "molexp_test.smi").write_text("CCC\n", encoding="utf-8")

            records = list(MolExpSource(_config("molexp", root, "smiles")).records())

        self.assertEqual([record.raw_smiles for record in records], ["CCO", "CCN", "CCC"])
        self.assertEqual([record.raw_record["original_split"] for record in records], ["train", "val", "test"])
        self.assertEqual(records[2].source_original_id, "molexp:molexp_test.smi:1")


class SourceReaderCommonTests(unittest.TestCase):
    def test_max_records_caps_output_across_split_files(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            (root / "molexp_train.smi").write_text("CCO\nCCN\n", encoding="utf-8")
            (root / "molexp_val.smi").write_text("CCC\n", encoding="utf-8")
            (root / "molexp_test.smi").write_text("CCCC\n", encoding="utf-8")

            records = list(MolExpSource(_config("molexp", root, "smiles", max_records=3)).records())

        self.assertEqual([record.raw_smiles for record in records], ["CCO", "CCN", "CCC"])

    def test_negative_max_records_is_rejected(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            (root / "pubchem_all.smi").write_text("CCO\n", encoding="utf-8")

            with self.assertRaises(ValueError):
                list(PubChemSource(_config("pubchem", root, "smiles", max_records=-1)).records())


if __name__ == "__main__":
    unittest.main()
