"""File readers for molecular source data."""

from __future__ import annotations

import csv
from collections.abc import Iterable
import gzip
import json
from pathlib import Path

from rdkit import Chem
import pyarrow.parquet as pq

from cumar.schemas import (
    ANNOTATION_DESCRIPTOR_COLUMNS,
    CuratedMoleculeRecord,
    RawMoleculeRecord,
    RecordStatus,
    SplitName,
    StandardizedMoleculeRecord,
)

PARQUET_BATCH_SIZE = 8192


def read_smiles(path: str | Path, source: str) -> Iterable[RawMoleculeRecord]:
    """Read a SMILES file into raw molecule records."""

    input_path = Path(path)
    if not input_path.exists():
        raise FileNotFoundError(f"SMILES file does not exist: {input_path}")
    if not _has_suffix(input_path, (".smi", ".smiles")):
        raise ValueError(f"Expected .smi or .smiles file, got: {input_path}")

    with _open_text(input_path) as file:
        for line_number, line in enumerate(file, start=1):
            stripped = line.strip()
            if not stripped:
                continue
            parts = stripped.split(maxsplit=1)
            raw_record: dict[str, object] = {
                "file": str(input_path),
                "line_number": line_number,
            }
            if len(parts) > 1:
                raw_record["name"] = parts[1]
            yield RawMoleculeRecord(
                source=source,
                source_original_id=f"{source}:{input_path.name}:{line_number}",
                raw_smiles=parts[0],
                raw_record=raw_record,
            )


def read_sdf(path: str | Path, source: str) -> Iterable[RawMoleculeRecord]:
    """Read an SDF file into raw molecule records."""

    input_path = Path(path)
    if not input_path.exists():
        raise FileNotFoundError(f"SDF file does not exist: {input_path}")
    if not _has_suffix(input_path, (".sdf",)):
        raise ValueError(f"Expected .sdf file, got: {input_path}")

    if input_path.suffix == ".gz":
        with gzip.open(input_path, "rb") as file:
            yield from _read_sdf_supplier(
                Chem.ForwardSDMolSupplier(file, sanitize=False, removeHs=False),
                input_path,
                source,
            )
    else:
        yield from _read_sdf_supplier(
            Chem.SDMolSupplier(str(input_path), sanitize=False, removeHs=False),
            input_path,
            source,
        )


def read_table(path: str | Path, source: str) -> Iterable[RawMoleculeRecord]:
    """Read a tabular molecular source into raw molecule records."""

    input_path = Path(path)
    if not input_path.exists():
        raise FileNotFoundError(f"Table file does not exist: {input_path}")
    if _has_suffix(input_path, (".tsv", ".txt")):
        dialect = "excel-tab"
    elif _has_suffix(input_path, (".csv",)):
        dialect = "excel"
    else:
        raise ValueError(f"Expected .csv or .tsv table, got: {input_path}")

    with _open_text(input_path) as file:
        reader = csv.DictReader(file, dialect=dialect)
        if reader.fieldnames is None:
            raise ValueError(f"Table has no header: {input_path}")
        smiles_column = _first_present(reader.fieldnames, ("smiles", "SMILES", "canonical_smiles"))
        if smiles_column is None:
            raise ValueError("Table is missing a SMILES column")
        id_column = _first_present(
            reader.fieldnames,
            ("id", "ID", "name", "compound_id", "source_original_id"),
        )
        for row_number, row in enumerate(reader, start=2):
            smiles = (row.get(smiles_column) or "").strip()
            if not smiles:
                continue
            source_original_id = (
                (row.get(id_column) or "").strip()
                if id_column is not None
                else ""
            )
            if not source_original_id:
                source_original_id = f"{source}:{input_path.name}:{row_number}"
            yield RawMoleculeRecord(
                source=source,
                source_original_id=source_original_id,
                raw_smiles=smiles,
                raw_record={
                    "file": str(input_path),
                    "line_number": row_number,
                    **dict(row),
                },
            )


def read_raw_parquet(path: str | Path) -> list[RawMoleculeRecord]:
    """Read raw molecule records from parquet."""

    return [
        RawMoleculeRecord(
            source=str(row["source"]),
            source_original_id=str(row["source_original_id"]),
            raw_smiles=str(row["raw_smiles"]),
            raw_record=_json_dict(row.get("raw_record")),
        )
        for row in _read_rows(path)
    ]


def iter_raw_parquet(path: str | Path) -> Iterable[RawMoleculeRecord]:
    """Iterate raw molecule records from a parquet file or chunked parquet directory."""

    for row in _iter_rows(path):
        yield RawMoleculeRecord(
            source=str(row["source"]),
            source_original_id=str(row["source_original_id"]),
            raw_smiles=str(row["raw_smiles"]),
            raw_record=_json_dict(row.get("raw_record")),
        )


def read_standardized_parquet(path: str | Path) -> list[StandardizedMoleculeRecord]:
    """Read standardized molecule records from parquet."""

    return [
        StandardizedMoleculeRecord(
            source=str(row["source"]),
            source_original_id=str(row["source_original_id"]),
            raw_smiles=str(row["raw_smiles"]),
            standardized_smiles=_standardized_smiles(row),
            canonical_smiles=str(row["canonical_smiles"]),
            inchi=str(row["inchi"]),
            inchikey=str(row["inchikey"]),
            inchikey_first_block=str(row["inchikey_first_block"]),
            standardization_status=RecordStatus(str(row["standardization_status"])),
            standardization_reason=_optional_str(row.get("standardization_reason")),
        )
        for row in _read_rows(path)
    ]


def iter_standardized_parquet(path: str | Path) -> Iterable[StandardizedMoleculeRecord]:
    """Iterate standardized records from a parquet file or chunked parquet directory."""

    for row in _iter_rows(path):
        yield StandardizedMoleculeRecord(
            source=str(row["source"]),
            source_original_id=str(row["source_original_id"]),
            raw_smiles=str(row["raw_smiles"]),
            standardized_smiles=_standardized_smiles(row),
            canonical_smiles=str(row["canonical_smiles"]),
            inchi=str(row["inchi"]),
            inchikey=str(row["inchikey"]),
            inchikey_first_block=str(row["inchikey_first_block"]),
            standardization_status=RecordStatus(str(row["standardization_status"])),
            standardization_reason=_optional_str(row.get("standardization_reason")),
        )


def read_curated_parquet(path: str | Path) -> list[CuratedMoleculeRecord]:
    """Read curated molecule records from parquet."""

    records: list[CuratedMoleculeRecord] = []
    for row in _read_rows(path):
        split_value = _optional_str(row.get("split"))
        records.append(
            CuratedMoleculeRecord(
                molecule_id=str(row["molecule_id"]),
                source_membership=_source_membership(row),
                primary_source=str(row.get("primary_source") or ""),
                canonical_smiles=str(row.get("canonical_smiles") or ""),
                inchikey=str(row.get("inchikey") or ""),
                bemis_murcko_scaffold=str(row.get("bemis_murcko_scaffold") or ""),
                generic_scaffold=str(row.get("generic_scaffold") or ""),
                source=str(row.get("source") or ""),
                source_original_id=str(row.get("source_original_id") or ""),
                raw_smiles=str(row.get("raw_smiles") or ""),
                standardized_smiles=_standardized_smiles(row),
                inchi=str(row.get("inchi") or ""),
                inchikey_first_block=str(row.get("inchikey_first_block") or ""),
                descriptors=_descriptor_dict(row),
                filter_status=RecordStatus(str(row.get("filter_status") or "pending")),
                filter_reason=_optional_str(row.get("filter_reason")),
                split=SplitName(split_value) if split_value else None,
            )
        )
    return records


def iter_curated_parquet(path: str | Path) -> Iterable[CuratedMoleculeRecord]:
    """Iterate curated records from a parquet file or chunked parquet directory."""

    for row in _iter_rows(path):
        split_value = _optional_str(row.get("split"))
        yield CuratedMoleculeRecord(
            molecule_id=str(row["molecule_id"]),
            source_membership=_source_membership(row),
            primary_source=str(row.get("primary_source") or ""),
            canonical_smiles=str(row.get("canonical_smiles") or ""),
            inchikey=str(row.get("inchikey") or ""),
            bemis_murcko_scaffold=str(row.get("bemis_murcko_scaffold") or ""),
            generic_scaffold=str(row.get("generic_scaffold") or ""),
            source=str(row.get("source") or ""),
            source_original_id=str(row.get("source_original_id") or ""),
            raw_smiles=str(row.get("raw_smiles") or ""),
            standardized_smiles=_standardized_smiles(row),
            inchi=str(row.get("inchi") or ""),
            inchikey_first_block=str(row.get("inchikey_first_block") or ""),
            descriptors=_descriptor_dict(row),
            filter_status=RecordStatus(str(row.get("filter_status") or "pending")),
            filter_reason=_optional_str(row.get("filter_reason")),
            split=SplitName(split_value) if split_value else None,
        )


def _read_rows(path: str | Path) -> list[dict[str, object]]:
    return list(_iter_rows(path))


def _iter_rows(path: str | Path) -> Iterable[dict[str, object]]:
    input_path = Path(path)
    if input_path.is_dir():
        for part_path in sorted(input_path.glob("part-*.parquet")):
            yield from _iter_parquet_file_rows(part_path)
        return
    yield from _iter_parquet_file_rows(input_path)


def _iter_parquet_file_rows(path: Path) -> Iterable[dict[str, object]]:
    parquet_file = pq.ParquetFile(path)
    for batch in parquet_file.iter_batches(batch_size=PARQUET_BATCH_SIZE):
        yield from batch.to_pylist()


def _json_dict(value: object) -> dict[str, object]:
    if value in (None, ""):
        return {}
    if isinstance(value, dict):
        return value
    if not isinstance(value, str):
        raise TypeError(f"Expected JSON object string, got {type(value).__name__}")
    loaded = json.loads(value)
    if not isinstance(loaded, dict):
        raise ValueError("Expected JSON object")
    return loaded


def _descriptor_dict(row: dict[str, object]) -> dict[str, object]:
    descriptors = _json_dict(row.get("descriptor_extras"))
    for key in ANNOTATION_DESCRIPTOR_COLUMNS:
        value = row.get(key)
        if value is not None:
            descriptors[key] = value
    return descriptors


def _standardized_smiles(row: dict[str, object]) -> str:
    value = row.get("standardized_smiles")
    if value:
        return str(value)
    return str(row.get("canonical_smiles") or "")


def _source_membership(row: dict[str, object]) -> tuple[str, ...]:
    membership = row.get("source_membership")
    if membership:
        return tuple(str(source) for source in membership)
    primary_source = row.get("primary_source")
    if primary_source:
        return (str(primary_source),)
    return ()


def _optional_str(value: object) -> str | None:
    if value is None:
        return None
    text = str(value)
    return text or None


def _open_text(path: Path):
    if path.suffix == ".gz":
        return gzip.open(path, "rt", encoding="utf-8", newline="")
    return path.open("r", encoding="utf-8", newline="")


def _has_suffix(path: Path, suffixes: tuple[str, ...]) -> bool:
    return any(suffix in path.suffixes for suffix in suffixes)


def _first_present(columns: Iterable[str], candidates: tuple[str, ...]) -> str | None:
    column_set = set(columns)
    for candidate in candidates:
        if candidate in column_set:
            return candidate
    return None


def _read_sdf_supplier(
    supplier: Iterable[Chem.Mol | None],
    path: Path,
    source: str,
) -> Iterable[RawMoleculeRecord]:
    for record_number, molecule in enumerate(supplier, start=1):
        if molecule is None:
            continue
        raw_record: dict[str, object] = {
            "file": str(path),
            "record_number": record_number,
        }
        for prop_name in molecule.GetPropNames():
            raw_record[prop_name] = molecule.GetProp(prop_name)
        if molecule.HasProp("_Name"):
            raw_record["name"] = molecule.GetProp("_Name")
        source_original_id = (
            str(raw_record.get("id") or raw_record.get("ID") or raw_record.get("name") or "")
            .strip()
        )
        if not source_original_id:
            source_original_id = f"{source}:{path.name}:{record_number}"
        yield RawMoleculeRecord(
            source=source,
            source_original_id=source_original_id,
            raw_smiles=Chem.MolToSmiles(molecule, canonical=False, isomericSmiles=True),
            raw_record=raw_record,
        )
