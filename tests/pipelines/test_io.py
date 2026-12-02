from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import pyarrow.parquet as pq

from cumar.io.manifests import DatasetManifest, write_manifest
from cumar.io.readers import (
    read_curated_parquet,
    read_raw_parquet,
    read_standardized_parquet,
)
from cumar.io.writers import write_parquet, write_parquet_chunks, write_split_smiles
from cumar.schemas import (
    CuratedMoleculeRecord,
    RawMoleculeRecord,
    RecordStatus,
    SplitName,
    StandardizedMoleculeRecord,
)


class PipelineIoTests(unittest.TestCase):
    def test_records_round_trip_through_parquet(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            raw_path = root / "raw.parquet"
            standardized_path = root / "standardized.parquet"
            curated_path = root / "curated.parquet"

            raw = RawMoleculeRecord(
                source="pubchem",
                source_original_id="pubchem:1",
                raw_smiles="CCO",
                raw_record={"line_number": 1},
            )
            standardized = StandardizedMoleculeRecord(
                source="pubchem",
                source_original_id="pubchem:1",
                raw_smiles="CCO",
                standardized_smiles="CCO",
                canonical_smiles="CCO",
                inchi="InChI=1S/C2H6O",
                inchikey="LFQSCWFLJHTTHZ-UHFFFAOYSA-N",
                inchikey_first_block="LFQSCWFLJHTTHZ",
                standardization_status=RecordStatus.ACCEPTED,
            )
            curated = CuratedMoleculeRecord(
                molecule_id="inchikey:LFQSCWFLJHTTHZ-UHFFFAOYSA-N",
                source_membership=("pubchem",),
                primary_source="pubchem",
                canonical_smiles="CCO",
                inchikey="LFQSCWFLJHTTHZ-UHFFFAOYSA-N",
                bemis_murcko_scaffold="",
                generic_scaffold="",
                descriptors={"molecular_weight": 46.069, "has_pains": False},
                filter_status=RecordStatus.ACCEPTED,
                split=SplitName.TRAIN,
            )

            write_parquet([raw], raw_path)
            write_parquet([standardized], standardized_path)
            write_parquet([curated], curated_path)
            standardized_columns = set(pq.ParquetFile(standardized_path).schema.names)
            curated_columns = set(pq.ParquetFile(curated_path).schema.names)

            raw_out = read_raw_parquet(raw_path)
            standardized_out = read_standardized_parquet(standardized_path)
            curated_out = read_curated_parquet(curated_path)

        self.assertEqual(raw_out[0].raw_record["line_number"], 1)
        self.assertNotIn("standardized_smiles", standardized_columns)
        self.assertNotIn("standardized_smiles", curated_columns)
        self.assertEqual(standardized_out[0].standardized_smiles, "CCO")
        self.assertEqual(standardized_out[0].standardization_status, RecordStatus.ACCEPTED)
        self.assertEqual(curated_out[0].source_membership, ("pubchem",))
        self.assertEqual(curated_out[0].standardized_smiles, "CCO")
        self.assertEqual(curated_out[0].descriptors["has_pains"], False)
        self.assertEqual(curated_out[0].split, SplitName.TRAIN)

    def test_writes_split_smiles_and_manifest(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            records = [
                CuratedMoleculeRecord(
                    molecule_id="m1",
                    source_membership=("pubchem",),
                    primary_source="pubchem",
                    canonical_smiles="CCO",
                    inchikey="k1",
                    bemis_murcko_scaffold="",
                    generic_scaffold="",
                    split=SplitName.TRAIN,
                ),
                CuratedMoleculeRecord(
                    molecule_id="m2",
                    source_membership=("pubchem",),
                    primary_source="pubchem",
                    canonical_smiles="CCN",
                    inchikey="k2",
                    bemis_murcko_scaffold="",
                    generic_scaffold="",
                    split=SplitName.VALID_RANDOM,
                ),
            ]

            smiles_path = write_split_smiles(records, SplitName.TRAIN, root / "train.smi")
            manifest_path = write_manifest(
                DatasetManifest(
                    name="smoke",
                    output_dir=root,
                    files={"train": smiles_path},
                    counts={"train": 1},
                ),
                root / "manifest.json",
            )
            smiles_text = smiles_path.read_text(encoding="utf-8")
            manifest_text = manifest_path.read_text(encoding="utf-8")

        self.assertEqual(smiles_text, "CCO\n")
        self.assertIn('"train": 1', manifest_text)

    def test_reads_chunked_parquet_directory(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            path = root / "raw.parquet"
            records = [
                RawMoleculeRecord(
                    source="pubchem",
                    source_original_id=f"pubchem:{index}",
                    raw_smiles="CCO",
                    raw_record={"index": index},
                )
                for index in range(3)
            ]

            output_path, record_count, chunk_count = write_parquet_chunks(
                records,
                path,
                chunk_size=2,
            )
            raw_out = read_raw_parquet(output_path)

        self.assertEqual(record_count, 3)
        self.assertEqual(chunk_count, 2)
        self.assertEqual([record.source_original_id for record in raw_out], [
            "pubchem:0",
            "pubchem:1",
            "pubchem:2",
        ])

    def test_chunked_writer_rejects_existing_parts(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            path = root / "raw.parquet"
            records = [
                RawMoleculeRecord(
                    source="pubchem",
                    source_original_id=f"pubchem:{index}",
                    raw_smiles="CCO",
                    raw_record={"index": index},
                )
                for index in range(5)
            ]

            write_parquet_chunks(records[:2], path, chunk_size=2)

            with self.assertRaisesRegex(FileExistsError, "not empty"):
                write_parquet_chunks(records, path, chunk_size=2)

    def test_reads_parquet_directory_in_record_batches(self) -> None:
        with TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            path = root / "raw.parquet"
            records = [
                RawMoleculeRecord(
                    source="pubchem",
                    source_original_id=f"pubchem:{index}",
                    raw_smiles="CCO",
                    raw_record={"index": index},
                )
                for index in range(5)
            ]
            write_parquet_chunks(records, path, chunk_size=3)

            with patch("cumar.io.readers.PARQUET_BATCH_SIZE", 2):
                raw_out = read_raw_parquet(path)

        self.assertEqual(
            [record.source_original_id for record in raw_out],
            [f"pubchem:{index}" for index in range(5)],
        )


if __name__ == "__main__":
    unittest.main()
