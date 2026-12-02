"""Source-balanced and scaffold-aware sampling policies."""

from __future__ import annotations

import random
from collections import defaultdict
from collections.abc import Iterable

from cumar.config import SamplingConfig
from cumar.schemas import CuratedMoleculeRecord, RecordStatus


def _stable_shuffle(
    records: list[CuratedMoleculeRecord],
    seed: int,
) -> list[CuratedMoleculeRecord]:
    keyed_records = sorted(records, key=lambda record: record.molecule_id)
    rng = random.Random(seed)
    rng.shuffle(keyed_records)
    return keyed_records


def _apply_scaffold_caps(
    records: list[CuratedMoleculeRecord],
    config: SamplingConfig,
) -> list[CuratedMoleculeRecord]:
    if not config.scaffold_caps:
        return records

    kept: list[CuratedMoleculeRecord] = []
    counts: dict[tuple[str, str], int] = defaultdict(int)
    for record in _stable_shuffle(records, config.seed):
        source_key = record.primary_source.lower()
        cap = config.scaffold_caps.get(source_key)
        if cap is None:
            kept.append(record)
            continue

        scaffold = record.bemis_murcko_scaffold or record.canonical_smiles
        count_key = (source_key, scaffold)
        if counts[count_key] < cap:
            counts[count_key] += 1
            kept.append(record)
    return sorted(kept, key=lambda record: record.molecule_id)


def _quota_counts(target_size: int, shares: dict[str, float]) -> dict[str, int]:
    if target_size < 0:
        raise ValueError("target_size must be nonnegative")
    if not shares:
        return {}
    if any(share < 0 for share in shares.values()):
        raise ValueError("source_shares must be nonnegative")

    total_share = sum(shares.values())
    if total_share <= 0:
        raise ValueError("source_shares must sum to a positive value")

    normalized = {source.lower(): share / total_share for source, share in shares.items()}
    raw_counts = {
        source: target_size * share
        for source, share in normalized.items()
    }
    quotas = {source: int(count) for source, count in raw_counts.items()}
    remaining = target_size - sum(quotas.values())
    remainders = sorted(
        raw_counts,
        key=lambda source: (raw_counts[source] - quotas[source], source),
        reverse=True,
    )
    for source in remainders[:remaining]:
        quotas[source] += 1
    return quotas


def _apply_source_targets(
    records: list[CuratedMoleculeRecord],
    config: SamplingConfig,
) -> list[CuratedMoleculeRecord]:
    if config.target_size is None:
        return records

    take_all_sources = {source.lower() for source in config.take_all_sources}
    selected = [
        record
        for record in records
        if record.primary_source.lower() in take_all_sources
    ]
    if len(selected) > config.target_size:
        raise ValueError(
            "take_all_sources selected more records than sampling.target_size: "
            f"{len(selected)} > {config.target_size}"
        )
    selected_ids = {record.molecule_id for record in selected}
    remaining_target = config.target_size - len(selected)
    remaining_records = [
        record
        for record in records
        if record.molecule_id not in selected_ids
    ]

    if not config.source_shares:
        selected.extend(
            _stable_shuffle(remaining_records, config.seed)[:remaining_target]
        )
        return sorted(selected, key=lambda record: record.molecule_id)

    quotas = _quota_counts(remaining_target, config.source_shares)
    by_source: dict[str, list[CuratedMoleculeRecord]] = defaultdict(list)
    for record in remaining_records:
        by_source[record.primary_source.lower()].append(record)

    for source, quota in quotas.items():
        source_records = _stable_shuffle(by_source.get(source, []), config.seed)
        for record in source_records[:quota]:
            selected.append(record)
            selected_ids.add(record.molecule_id)

    if len(selected) < config.target_size:
        remaining = [
            record
            for record in remaining_records
            if record.molecule_id not in selected_ids
        ]
        selected.extend(
            _stable_shuffle(remaining, config.seed)[: config.target_size - len(selected)]
        )
    return sorted(selected, key=lambda record: record.molecule_id)


def sample_records(
    records: Iterable[CuratedMoleculeRecord],
    config: SamplingConfig,
) -> Iterable[CuratedMoleculeRecord]:
    """Sample records using source shares, scaffold caps, and descriptor strata."""

    accepted_records = [
        record for record in records if record.filter_status == RecordStatus.ACCEPTED
    ]
    capped_records = _apply_scaffold_caps(accepted_records, config)
    yield from _apply_source_targets(capped_records, config)
