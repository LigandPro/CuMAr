"""Global deduplication policies."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass

from cumar.config import DeduplicationConfig
from cumar.curation.provenance import choose_primary_source
from cumar.schemas import CuratedMoleculeRecord, RecordStatus, StandardizedMoleculeRecord


SUPPORTED_IDENTITY_KEYS = {
    "canonical_smiles",
    "inchikey",
    "inchikey_first_block",
}


@dataclass
class _CompactDedupGroup:
    identity: str
    first_index: int
    representative: StandardizedMoleculeRecord
    representative_key: tuple[tuple[int, str], int]
    source_membership: list[str]
    seen_sources: set[str]

    @classmethod
    def create(
        cls,
        *,
        identity: str,
        index: int,
        record: StandardizedMoleculeRecord,
        priority: tuple[str, ...],
    ) -> "_CompactDedupGroup":
        """Create a compact group from the first accepted record for an identity."""

        source_key = record.source.lower()
        return cls(
            identity=identity,
            first_index=index,
            representative=record,
            representative_key=(_source_sort_key(record.source, priority), index),
            source_membership=[record.source],
            seen_sources={source_key},
        )

    def add(
        self,
        *,
        index: int,
        record: StandardizedMoleculeRecord,
        priority: tuple[str, ...],
    ) -> None:
        """Update membership and representative state with one duplicate record."""

        source_key = record.source.lower()
        if source_key not in self.seen_sources:
            self.seen_sources.add(source_key)
            self.source_membership.append(record.source)

        representative_key = (_source_sort_key(record.source, priority), index)
        if representative_key < self.representative_key:
            self.representative = record
            self.representative_key = representative_key

    def to_curated(self, config: DeduplicationConfig) -> CuratedMoleculeRecord:
        """Convert compact deduplication state to a curated molecule record."""

        source_membership = tuple(self.source_membership)
        primary_source = choose_primary_source(
            source_membership,
            config.primary_source_priority,
        )
        representative = self.representative
        return CuratedMoleculeRecord(
            molecule_id=f"{config.identity_key}:{self.identity}",
            source_membership=source_membership,
            primary_source=primary_source,
            canonical_smiles=representative.canonical_smiles,
            inchikey=representative.inchikey,
            bemis_murcko_scaffold="",
            generic_scaffold="",
            source=representative.source,
            source_original_id=representative.source_original_id,
            raw_smiles=representative.raw_smiles,
            standardized_smiles=representative.standardized_smiles,
            inchi=representative.inchi,
            inchikey_first_block=representative.inchikey_first_block,
        )


def _identity_value(record: StandardizedMoleculeRecord, identity_key: str) -> str:
    if identity_key not in SUPPORTED_IDENTITY_KEYS:
        supported = ", ".join(sorted(SUPPORTED_IDENTITY_KEYS))
        raise ValueError(f"Unsupported identity_key '{identity_key}'. Supported: {supported}")

    value = getattr(record, identity_key)
    if not value:
        raise ValueError(f"Record has empty deduplication identity: {identity_key}")
    return value


def _source_sort_key(source: str, priority: tuple[str, ...]) -> tuple[int, str]:
    priority_by_source = {name.lower(): index for index, name in enumerate(priority)}
    return (priority_by_source.get(source.lower(), len(priority)), source.lower())


def deduplicate_records(
    records: Iterable[StandardizedMoleculeRecord],
    config: DeduplicationConfig,
) -> Iterable[CuratedMoleculeRecord]:
    """Deduplicate standardized records globally while preserving provenance."""

    groups: dict[str, _CompactDedupGroup] = {}
    for index, record in enumerate(records):
        if record.standardization_status != RecordStatus.ACCEPTED:
            continue

        identity = _identity_value(record, config.identity_key)
        group = groups.get(identity)
        if group is None:
            groups[identity] = _CompactDedupGroup.create(
                identity=identity,
                index=index,
                record=record,
                priority=config.primary_source_priority,
            )
            continue
        group.add(index=index, record=record, priority=config.primary_source_priority)

    for group in sorted(groups.values(), key=lambda item: item.first_index):
        yield group.to_curated(config)
