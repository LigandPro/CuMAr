import csv
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from cumar.config import SourceConfig
from cumar.sources.zinc import ZINC_COLUMNS, ZincSource, zinc_input_paths


def write_tranche(path: Path, ids: list[str], smiles: str = "CCOc1ccccc1") -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="") as stream:
        writer = csv.writer(stream, delimiter="\t")
        writer.writerow(ZINC_COLUMNS)
        for zinc_id in ids:
            writer.writerow(
                [
                    smiles,
                    zinc_id,
                    "original-key",
                    "122",
                    "2",
                    "0",
                    "20",
                    path.stem,
                    "a,b",
                ]
            )


class ZincReaderTests(unittest.TestCase):
    def test_resolution_metadata_and_caps(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            file = root / "parts" / "CAAA.txt"
            write_tranche(file, ["000123", "456"])
            (root / "zinc_CleanLeads.csv").write_text("ignored")
            (root / "zinc_CleanLeads.smi").write_text("ignored")
            (root / "expected_sizes.txt").write_text(
                f"{file.stat().st_size} CAAA.txt\n"
            )
            for input_path in (root, root / "parts", file):
                rows = list(
                    ZincSource(SourceConfig("zinc", input_path, "tsv")).records()
                )
                self.assertEqual(len(rows), 2)
                self.assertEqual(rows[0].source_original_id, "000123")
                self.assertEqual(rows[0].raw_record["features"], "a,b")
                self.assertEqual(rows[0].raw_record["line_number"], 2)
            for cap in (0, 1):
                self.assertEqual(
                    len(
                        list(
                            ZincSource(
                                SourceConfig(
                                    "zinc", root, "tsv", metadata={"max_records": cap}
                                )
                            ).records()
                        )
                    ),
                    cap,
                )
            with self.assertRaises(ValueError):
                list(
                    ZincSource(
                        SourceConfig("zinc", root, "tsv", metadata={"max_records": -1})
                    ).records()
                )
            (root / "expected_sizes.txt").write_text("1 CAAA.txt\n")
            with self.assertRaises(ValueError):
                zinc_input_paths(root)

    def test_invalid_and_blank_rows(self):
        with TemporaryDirectory() as tmp:
            file = Path(tmp) / "CAAA.txt"
            write_tranche(file, ["1"])
            with file.open("a") as stream:
                stream.write("\n")
            self.assertEqual(
                len(list(ZincSource(SourceConfig("zinc", file, "tsv")).records())), 1
            )
            for contents in ("bad\n", "\t".join(ZINC_COLUMNS) + "\nCCO\t1\n"):
                file.write_text(contents)
                with self.assertRaisesRegex(ValueError, "CAAA.txt"):
                    list(ZincSource(SourceConfig("zinc", file, "tsv")).records())
            write_tranche(file, [""])
            with self.assertRaisesRegex(ValueError, "Missing ZINC ID"):
                list(ZincSource(SourceConfig("zinc", file, "tsv")).records())
