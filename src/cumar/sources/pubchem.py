"""PubChem source reader.

CuMAr uses only the complete PubChem SMILES file (`pubchem_all.smi`). Existing PubChem
raw shards and train/validation/test split files are intentionally ignored because CuMAr
creates its own splits after global merge, standardization, deduplication, and sampling.

The reader is streaming. PubChem-77M is too large to load into memory.
"""

from __future__ import annotations

from collections.abc import Iterable
from pathlib import Path

from cumar.schemas import RawMoleculeRecord
from cumar.sources.base import MolecularSource


class PubChemSource(MolecularSource):
    """Read the full PubChem SMILES file.

    Supported `SourceConfig.path` values:

    - PubChem dataset directory containing `pubchem_all.smi`.
    - Explicit `.smi` file.

    Supported `SourceConfig.metadata` keys:

    - `max_records`: optional integer cap for smoke tests.
    """

    def records(self) -> Iterable[RawMoleculeRecord]:
        """Yield raw PubChem records."""

        max_records = self._max_records()
        yielded = 0
        path = self._input_path()
        for record in self._records_from_smiles(path):
            yield record
            yielded += 1
            if max_records is not None and yielded >= max_records:
                return

    def _input_path(self) -> Path:
        """Resolve configured PubChem input files."""

        path = self.config.path
        if path.is_file():
            self._validate_smiles_file(path)
            return path
        if not path.is_dir():
            raise FileNotFoundError(f"PubChem path does not exist: {path}")

        all_file = path / "pubchem_all.smi"
        if all_file.exists():
            return all_file
        raise FileNotFoundError(f"Expected PubChem full SMILES file: {all_file}")

    def _records_from_smiles(self, path: Path) -> Iterable[RawMoleculeRecord]:
        """Yield records from a plain SMILES file."""

        self._validate_smiles_file(path)
        with path.open("r", encoding="utf-8") as file:
            for line_number, line in enumerate(file, start=1):
                smiles = line.strip()
                if not smiles:
                    continue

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
            raise ValueError("PubChem max_records must be non-negative")
        return max_records

    def _source_id(self, path: Path, line_number: int) -> str:
        """Build a deterministic source ID from file path and line number."""

        if self.config.path.is_file():
            relative_path = path.name
        else:
            relative_path = path.relative_to(self.config.path)
        return f"{self.name}:{relative_path}:{line_number}"

    @staticmethod
    def _validate_smiles_file(path: Path) -> None:
        """Validate that the configured PubChem input is a SMILES file."""

        suffixes = path.suffixes
        if ".smi" not in suffixes and ".smiles" not in suffixes:
            raise ValueError(f"PubChemSource only supports full SMILES files, got: {path}")
