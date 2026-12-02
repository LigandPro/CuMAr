"""MolExp source reader.

MolExp is stored as already split SMILES files:

- `molexp_train.smi`
- `molexp_val.smi`
- `molexp_test.smi`

CuMAr reads all three files and ignores the original split for dataset construction. The
original split is kept in `raw_record` only for provenance.
"""

from __future__ import annotations

from collections.abc import Iterable
from pathlib import Path

from cumar.schemas import RawMoleculeRecord
from cumar.sources.base import MolecularSource

MOLEXP_SPLIT_FILES = (
    ("train", "molexp_train.smi"),
    ("val", "molexp_val.smi"),
    ("test", "molexp_test.smi"),
)


class MolExpSource(MolecularSource):
    """Read all MolExp split files."""

    def records(self) -> Iterable[RawMoleculeRecord]:
        """Yield raw MolExp records."""

        max_records = self._max_records()
        yielded = 0
        for split_name, path in self._input_paths():
            for record in self._records_from_file(path, split_name):
                yield record
                yielded += 1
                if max_records is not None and yielded >= max_records:
                    return

    def _input_paths(self) -> tuple[tuple[str, Path], ...]:
        """Resolve configured MolExp split files."""

        path = self.config.path
        if path.is_file():
            self._validate_smiles_file(path)
            return (("unknown", path),)
        if not path.is_dir():
            raise FileNotFoundError(f"MolExp path does not exist: {path}")

        paths: list[tuple[str, Path]] = []
        for split_name, filename in MOLEXP_SPLIT_FILES:
            split_path = path / filename
            if not split_path.exists():
                raise FileNotFoundError(f"Expected MolExp split file: {split_path}")
            paths.append((split_name, split_path))
        return tuple(paths)

    def _records_from_file(
        self,
        path: Path,
        split_name: str,
    ) -> Iterable[RawMoleculeRecord]:
        """Yield records from one MolExp split file."""

        self._validate_smiles_file(path)
        with path.open("r", encoding="utf-8") as file:
            for line_number, line in enumerate(file, start=1):
                smiles = line.strip()
                if not smiles:
                    continue

                raw_record: dict[str, str | int] = {
                    "file": str(path),
                    "line_number": line_number,
                    "original_split": split_name,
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
            raise ValueError("MolExp max_records must be non-negative")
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
        """Validate that the configured MolExp input is a SMILES file."""

        suffixes = path.suffixes
        if ".smi" not in suffixes and ".smiles" not in suffixes:
            raise ValueError(f"MolExp only supports .smi files, got: {path}")
