"""Streaming readers for ZINC CleanLeads tranches and prepared raw subsets."""

from __future__ import annotations

import csv
from collections.abc import Iterable
from itertools import islice
from pathlib import Path

from cumar.io.readers import iter_raw_parquet
from cumar.schemas import RawMoleculeRecord
from cumar.sources.base import MolecularSource

ZINC_COLUMNS = (
    "smiles",
    "zinc_id",
    "inchikey",
    "mwt",
    "logp",
    "reactive",
    "purchasable",
    "tranche_name",
    "features",
)


def zinc_input_paths(path: Path) -> tuple[Path, ...]:
    """Resolve exactly one representation, checking download inventory if present."""
    if path.is_file():
        if path.suffix != ".txt":
            raise ValueError(f"Expected a ZINC tranche .txt file: {path}")
        return (path,)
    if not path.is_dir():
        raise FileNotFoundError(path)
    if (path / "_SUCCESS").exists():
        # Local import avoids the pipeline registry/source import cycle.
        from cumar.pipelines._common import validate_artifact

        metadata = validate_artifact(path, stage_name="zinc-subset")
        if metadata.get("source") != "zinc":
            raise ValueError(f"Not a ZINC subset: {path}")
        return (path,)
    parts = path / "parts" if (path / "parts").is_dir() else path
    files = tuple(sorted(parts.glob("*.txt")))
    if not files:
        raise ValueError(f"No ZINC tranches or completed subset found: {path}")
    sizes_path = parts.parent / "expected_sizes.txt"
    if sizes_path.exists():
        expected = {
            name: int(size)
            for size, name in (
                line.split()
                for line in sizes_path.read_text().splitlines()
                if line.strip()
            )
        }
        actual = {file.name: file.stat().st_size for file in files}
        if actual != expected:
            raise ValueError(
                f"ZINC files do not match expected sizes/inventory: {parts}"
            )
    return files


def tranche_records(path: Path, source: str = "zinc") -> Iterable[RawMoleculeRecord]:
    """Read source metadata without chemistry or molecular deduplication."""
    with path.open(encoding="utf-8", newline="") as stream:
        reader = csv.reader(stream, delimiter="\t", strict=True)
        if tuple(next(reader, ())) != ZINC_COLUMNS:
            raise ValueError(f"Unexpected ZINC header: {path}")
        try:
            for values in reader:
                if not values or (len(values) == 1 and not values[0].strip()):
                    continue
                line = reader.line_num
                if len(values) != len(ZINC_COLUMNS):
                    raise ValueError(f"Malformed ZINC row at {path}:{line}")
                row = dict(zip(ZINC_COLUMNS, values, strict=True))
                if not row["zinc_id"].strip():
                    raise ValueError(f"Missing ZINC ID at {path}:{line}")
                yield RawMoleculeRecord(
                    source=source,
                    source_original_id=row["zinc_id"],
                    raw_smiles=row["smiles"],
                    raw_record={**row, "file": str(path), "line_number": line},
                )
        except csv.Error as error:
            raise ValueError(
                f"Malformed ZINC TSV at {path}:{reader.line_num}: {error}"
            ) from error


class ZincSource(MolecularSource):
    """Read tranches or a completed subset; max_records is only a smoke prefix cap."""

    def records(self) -> Iterable[RawMoleculeRecord]:
        limit = self.config.metadata.get("max_records")
        if limit is not None and (type(limit) is not int or limit < 0):
            raise ValueError("ZINC max_records must be a non-negative integer")
        paths = zinc_input_paths(self.config.path)

        def records() -> Iterable[RawMoleculeRecord]:
            for path in paths:
                if path.is_dir():
                    yield from iter_raw_parquet(path)
                else:
                    yield from tranche_records(path, self.name)

        yield from islice(records(), limit)
