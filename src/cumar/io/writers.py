"""File writers for curated datasets and intermediate artifacts."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import fields, is_dataclass
import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from cumar.schemas import (
    ANNOTATION_DESCRIPTOR_COLUMNS,
    CuratedMoleculeRecord,
    SplitName,
)


class ChunkedParquetWriter:
    """Incrementally write records to a fresh chunked parquet dataset."""

    def __init__(self, path: str | Path, *, chunk_size: int) -> None:
        """Create a writer for a fresh chunked parquet directory."""

        if chunk_size <= 0:
            raise ValueError("chunk_size must be positive")

        self.path = Path(path)
        self.chunk_size = chunk_size
        self.path.mkdir(parents=True, exist_ok=True)
        if any(self.path.iterdir()):
            raise FileExistsError(
                f"Chunked parquet output directory is not empty: {self.path}"
            )

        self._chunk: list[dict[str, object]] = []
        self._chunk_index = 0
        self._total = 0
        self._closed = False

    def write(self, record: object) -> None:
        """Write one record to the current parquet chunk."""

        if self._closed:
            raise RuntimeError("Cannot write to a closed ChunkedParquetWriter")

        self._chunk.append(_to_row(record))
        if len(self._chunk) >= self.chunk_size:
            self._flush()

    def close(self) -> tuple[Path, int, int]:
        """Flush remaining records and return path, row count, and chunk count."""

        if not self._closed:
            self._flush()
            self._closed = True
        return self.path, self._total, self._chunk_index

    def _flush(self) -> None:
        if not self._chunk:
            return
        _write_part(self._chunk, self.path, self._chunk_index)
        self._total += len(self._chunk)
        self._chunk = []
        self._chunk_index += 1


def write_parquet(records: Iterable[object], path: str | Path) -> Path:
    """Write records to parquet."""

    output_path = Path(path)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    rows = [_to_row(record) for record in records]
    table = pa.Table.from_pylist(rows)
    pq.write_table(table, output_path)
    return output_path


def write_parquet_chunks(
    records: Iterable[object],
    path: str | Path,
    *,
    chunk_size: int,
) -> tuple[Path, int, int]:
    """Write records as a fresh chunked parquet dataset directory."""

    writer = ChunkedParquetWriter(path, chunk_size=chunk_size)
    for record in records:
        writer.write(record)
    return writer.close()


def write_smiles(records: Iterable[CuratedMoleculeRecord], path: str | Path) -> Path:
    """Write canonical SMILES records to a `.smi` file."""

    output_path = Path(path)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with output_path.open("w", encoding="utf-8") as file:
        for record in records:
            file.write(f"{record.canonical_smiles}\n")
    return output_path


def write_split_smiles(
    records: Iterable[CuratedMoleculeRecord],
    split: SplitName,
    path: str | Path,
) -> Path:
    """Write canonical SMILES for one split."""

    return write_smiles((record for record in records if record.split == split), path)


def _write_part(
    rows: list[dict[str, object]], output_path: Path, chunk_index: int
) -> None:
    table = pa.Table.from_pylist(rows)
    part_path = output_path / f"part-{chunk_index:06d}.parquet"
    temp_path = output_path / f".{part_path.name}.tmp"
    pq.write_table(table, temp_path)
    temp_path.replace(part_path)


def _to_row(record: object) -> dict[str, object]:
    row = record_to_parquet_row(record)
    return {key: _parquet_value(value) for key, value in row.items()}


def record_to_parquet_row(record: object) -> dict[str, object]:
    """Return a shallow parquet row for a supported record object."""

    if is_dataclass(record):
        row = {field.name: getattr(record, field.name) for field in fields(record)}
    elif isinstance(record, dict):
        row = dict(record)
    else:
        raise TypeError(f"Unsupported parquet record type: {type(record).__name__}")

    descriptors = row.pop("descriptors", None)
    if isinstance(descriptors, dict):
        known_descriptor_keys = set(ANNOTATION_DESCRIPTOR_COLUMNS)
        for key in ANNOTATION_DESCRIPTOR_COLUMNS:
            if key in descriptors:
                row[key] = descriptors.get(key)
        extras = {
            key: value
            for key, value in descriptors.items()
            if key not in known_descriptor_keys
        }
        row["descriptor_extras"] = (
            json.dumps(extras, sort_keys=True) if extras else None
        )
    if row.get("standardized_smiles") in (None, "", row.get("canonical_smiles")):
        row.pop("standardized_smiles", None)
    return row


def _parquet_value(value: object) -> object:
    if hasattr(value, "value"):
        return value.value
    if isinstance(value, tuple):
        return list(value)
    if isinstance(value, dict):
        return json.dumps(value, sort_keys=True)
    return value
