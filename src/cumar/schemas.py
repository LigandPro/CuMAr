"""Shared schemas and pipeline contracts."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import StrEnum
from pathlib import Path
from typing import Any, Protocol

from cumar.chemistry.descriptors import DESCRIPTOR_NAMES

NUMERIC_DESCRIPTOR_COLUMNS = DESCRIPTOR_NAMES
ALERT_DESCRIPTOR_COLUMNS = (
    "has_pains",
    "has_reactive_alert",
    "has_toxicophore_alert",
    "has_unstable_group",
)
ANNOTATION_DESCRIPTOR_COLUMNS = (
    *NUMERIC_DESCRIPTOR_COLUMNS,
    *ALERT_DESCRIPTOR_COLUMNS,
    "annotation_status",
    "disallowed_elements",
)


class RecordStatus(StrEnum):
    """Processing status for molecule records."""

    PENDING = "pending"
    ACCEPTED = "accepted"
    REJECTED = "rejected"
    FAILED = "failed"


class SplitName(StrEnum):
    """Supported final dataset splits."""

    TRAIN = "train"
    VALID_RANDOM = "valid_random"
    VALID_SCAFFOLD = "valid_scaffold"
    TEST = "test"
    TEST_RANDOM = "test_random"
    TEST_SCAFFOLD = "test_scaffold"


@dataclass(frozen=True)
class RawMoleculeRecord:
    """Raw source molecule record before RDKit standardization."""

    source: str
    source_original_id: str
    raw_smiles: str
    raw_record: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class StandardizedMoleculeRecord:
    """Molecule record after deterministic standardization."""

    source: str
    source_original_id: str
    raw_smiles: str
    standardized_smiles: str
    canonical_smiles: str
    inchi: str
    inchikey: str
    inchikey_first_block: str
    standardization_status: RecordStatus
    standardization_reason: str | None = None


@dataclass(frozen=True)
class CuratedMoleculeRecord:
    """Final molecule record with annotations, provenance, and split metadata."""

    molecule_id: str
    source_membership: tuple[str, ...]
    primary_source: str
    canonical_smiles: str
    inchikey: str
    bemis_murcko_scaffold: str
    generic_scaffold: str
    source: str = ""
    source_original_id: str = ""
    raw_smiles: str = ""
    standardized_smiles: str = ""
    inchi: str = ""
    inchikey_first_block: str = ""
    descriptors: dict[str, Any] = field(default_factory=dict)
    filter_status: RecordStatus = RecordStatus.PENDING
    filter_reason: str | None = None
    split: SplitName | None = None


@dataclass(frozen=True)
class StageResult:
    """Summary returned by every pipeline stage."""

    stage_name: str
    output_paths: tuple[Path, ...] = ()
    metrics: dict[str, Any] = field(default_factory=dict)


class PipelineStage(Protocol):
    """Protocol for independently runnable pipeline stages."""

    name: str

    def run(self) -> StageResult:
        """Run the stage and return a structured summary."""


def validate_required_columns(columns: set[str], required: set[str]) -> None:
    """Validate that a tabular boundary contains required columns."""

    missing = required - columns
    if missing:
        missing_text = ", ".join(sorted(missing))
        raise ValueError(f"Missing required columns: {missing_text}")
