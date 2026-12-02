"""Guacamol source reader.

CuMAr uses only the complete GuacaMol CSV file (`guacamol_splits.csv`). Existing GuacaMol
train/validation/test and scaffold split files are intentionally ignored because CuMAr
creates its own splits after global merge, standardization, deduplication, and sampling.

The reader is streaming. GuacaMol has about 1.59M molecules.
"""

from __future__ import annotations

import csv
from collections.abc import Iterable
from pathlib import Path

from cumar.schemas import RawMoleculeRecord
from cumar.sources.base import MolecularSource


class GuacamolSource(MolecularSource):
    """Read the full GuacaMol CSV file.

    Supported `SourceConfig.path` values:

    - GuacaMol dataset directory containing `guacamol_splits.csv`.
    - Explicit `guacamol_splits.csv` file.

    Supported `SourceConfig.metadata` keys:

    - `max_records`: optional integer cap for smoke tests.
    """

    def records(self) -> Iterable[RawMoleculeRecord]:
        """Yield raw GuacaMol records."""

        max_records = self._max_records()
        yielded = 0
        path = self._input_path()
        for record in self._records_from_csv(path):
            yield record
            yielded += 1
            if max_records is not None and yielded >= max_records:
                return

    def _input_path(self) -> Path:
        """Resolve configured GuacaMol input files."""

        path = self.config.path
        if path.is_file():
            self._validate_csv_file(path)
            return path
        if not path.is_dir():
            raise FileNotFoundError(f"GuacaMol path does not exist: {path}")

        all_file = path / "guacamol_splits.csv"
        if all_file.exists():
            return all_file
        raise FileNotFoundError(f"Expected GuacaMol csv file: {all_file}")

    def _records_from_csv(self, path: Path) -> Iterable[RawMoleculeRecord]:
        """Yield records from the GuacaMol CSV file."""

        self._validate_csv_file(path)
        with path.open("r", encoding="utf-8", newline="") as file:
            reader = csv.reader(file)
            for line_number, row in enumerate(reader, start=1):
                if not row:
                    continue
                if line_number == 1:
                    continue
                if len(row) < 2:
                    raise ValueError(f"Malformed GuacaMol row at line {line_number}: {path}")
                smiles = row[1]

                raw_record: dict[str, str | int] = {
                    "file": str(path),
                    "line_number": line_number,
                }

                yield RawMoleculeRecord(
                    source=self.name,
                    source_original_id=self._source_id(path, line_number),
                    raw_smiles=smiles,
                    raw_record=raw_record,
                )

    def _max_records(self) -> int | None:
        """Return optional record cap for smoke tests."""

        value = self.config.metadata.get("max_records")
        if value is None:
            return None
        max_records = int(value)
        if max_records < 0:
            raise ValueError("GuacaMol max_records must be non-negative")
        return max_records

    def _source_id(self, path: Path, line_number: int) -> str:
        """Build a deterministic source ID from file path and line number."""

        if self.config.path.is_file():
            relative_path = path.name
        else:
            relative_path = path.relative_to(self.config.path)
        return f"{self.name}:{relative_path}:{line_number}"

    @staticmethod
    def _validate_csv_file(path: Path) -> None:
        """Validate that the configured GuacaMol input is a csv file."""

        suffixes = path.suffixes
        if ".csv" not in suffixes:
            raise ValueError(f"GuacaMol only supports .csv files, got: {path}")
