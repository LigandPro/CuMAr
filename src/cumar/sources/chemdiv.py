"""ChemDiv source reader.

ChemDiv is stored as already split text files:

- `train_smiles.txt`
- `val_smiles.txt`
- `test_smiles.txt`

CuMAr reads all three files and ignores the original split for dataset construction. The
original split is kept in `raw_record` only for provenance.
"""

from __future__ import annotations

from collections.abc import Iterable
from pathlib import Path

from cumar.schemas import RawMoleculeRecord
from cumar.sources.base import MolecularSource

CHEMDIV_SPLIT_FILES = (
    ("train", "train_smiles.txt"),
    ("val", "val_smiles.txt"),
    ("test", "test_smiles.txt"),
)


class ChemdivSource(MolecularSource):
    """Read all ChemDiv split files."""

    def records(self) -> Iterable[RawMoleculeRecord]:
        """Yield raw ChemDiv records."""

        max_records = self._max_records()
        yielded = 0
        for split_name, path in self._input_paths():
            for record in self._records_from_file(path, split_name):
                yield record
                yielded += 1
                if max_records is not None and yielded >= max_records:
                    return

    def _input_paths(self) -> tuple[tuple[str, Path], ...]:
        """Resolve configured ChemDiv split files."""

        path = self.config.path
        if path.is_file():
            self._validate_text_file(path)
            return (("unknown", path),)
        if not path.is_dir():
            raise FileNotFoundError(f"ChemDiv path does not exist: {path}")

        paths: list[tuple[str, Path]] = []
        for split_name, filename in CHEMDIV_SPLIT_FILES:
            split_path = path / filename
            if not split_path.exists():
                raise FileNotFoundError(f"Expected ChemDiv split file: {split_path}")
            paths.append((split_name, split_path))
        return tuple(paths)

    def _records_from_file(
        self,
        path: Path,
        split_name: str,
    ) -> Iterable[RawMoleculeRecord]:
        """Yield records from one ChemDiv split file."""

        self._validate_text_file(path)
        with path.open("r", encoding="utf-8") as file:
            for line_number, line in enumerate(file, start=1):
                stripped = line.strip()
                if not stripped:
                    continue

                smiles, name = self._parse_line(stripped)
                raw_record: dict[str, str | int] = {
                    "file": str(path),
                    "line_number": line_number,
                    "original_split": split_name,
                }
                if name:
                    raw_record["name"] = name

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
            raise ValueError("ChemDiv max_records must be non-negative")
        return max_records

    def _source_id(self, path: Path, line_number: int) -> str:
        """Build a deterministic source ID from file path and line number."""

        if self.config.path.is_file():
            relative_path = path.name
        else:
            relative_path = path.relative_to(self.config.path)
        return f"{self.name}:{relative_path}:{line_number}"

    @staticmethod
    def _parse_line(line: str) -> tuple[str, str | None]:
        """Parse a ChemDiv line as `SMILES<TAB>optional_name`."""

        parts = line.split("\t", maxsplit=1)
        smiles = parts[0]
        name = parts[1].strip() if len(parts) == 2 else None
        return smiles, name or None

    @staticmethod
    def _validate_text_file(path: Path) -> None:
        """Validate that the configured ChemDiv input is a text file."""

        suffixes = path.suffixes
        if ".txt" not in suffixes and ".smi" not in suffixes:
            raise ValueError(f"ChemDiv only supports .txt or .smi files, got: {path}")
