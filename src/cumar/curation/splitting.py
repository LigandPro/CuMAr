"""Train, random-validation, and scaffold-validation split logic."""

from __future__ import annotations

import hashlib
import random
from collections import defaultdict
from collections.abc import Iterable
from dataclasses import replace

from cumar.config import SplitConfig, validate_split_config
from cumar.schemas import CuratedMoleculeRecord, SplitName


def _validate_split_config(config: SplitConfig) -> None:
    validate_split_config(config)


def _target_count(total: int, ratio: float) -> int:
    return int(round(total * ratio))


def _stable_shuffle(
    records: list[CuratedMoleculeRecord],
    seed: int,
) -> list[CuratedMoleculeRecord]:
    keyed_records = sorted(records, key=lambda record: record.molecule_id)
    rng = random.Random(seed)
    rng.shuffle(keyed_records)
    return keyed_records


def _scaffold_groups(
    records: list[CuratedMoleculeRecord],
) -> list[list[CuratedMoleculeRecord]]:
    by_scaffold: dict[str, list[CuratedMoleculeRecord]] = defaultdict(list)
    for record in records:
        scaffold = record.bemis_murcko_scaffold or record.molecule_id
        by_scaffold[scaffold].append(record)
    return list(by_scaffold.values())


def _take_scaffold_validation(
    records: list[CuratedMoleculeRecord],
    target_count: int,
    seed: int,
) -> tuple[list[CuratedMoleculeRecord], list[CuratedMoleculeRecord]]:
    if target_count <= 0:
        return [], records

    groups = _scaffold_groups(records)
    keyed_groups = sorted(
        groups,
        key=lambda group: min(record.molecule_id for record in group),
    )
    rng = random.Random(seed)
    rng.shuffle(keyed_groups)

    selected_ids: set[str] = set()
    selected: list[CuratedMoleculeRecord] = []
    remaining_groups = list(keyed_groups)
    while remaining_groups and len(selected) < target_count:
        remaining_target = target_count - len(selected)
        group_index = next(
            (
                index
                for index, group in enumerate(remaining_groups)
                if len(group) <= remaining_target
            ),
            0,
        )
        group = remaining_groups.pop(group_index)
        if len(selected) >= target_count:
            break
        selected.extend(group)
        selected_ids.update(record.molecule_id for record in group)

    remaining = [record for record in records if record.molecule_id not in selected_ids]
    return selected, remaining


def _assign(
    records: Iterable[CuratedMoleculeRecord], split: SplitName
) -> list[CuratedMoleculeRecord]:
    return [replace(record, split=split) for record in records]


def split_records(
    records: Iterable[CuratedMoleculeRecord],
    config: SplitConfig,
    seed: int,
) -> Iterable[CuratedMoleculeRecord]:
    """Assign final split labels to sampled records."""

    _validate_split_config(config)
    if config.counts is not None:
        yield from _split_absolute(list(records), config.counts, seed)
        return
    ordered_records = sorted(records, key=lambda record: record.molecule_id)
    total = len(ordered_records)

    scaffold_target = _target_count(total, config.valid_scaffold)
    scaffold_records, remaining = _take_scaffold_validation(
        ordered_records,
        scaffold_target,
        seed,
    )

    shuffled_remaining = _stable_shuffle(remaining, seed + 1)
    test_count = _target_count(total, config.test)
    valid_random_count = _target_count(total, config.valid_random)

    test_records = shuffled_remaining[:test_count]
    valid_random_records = shuffled_remaining[
        test_count : test_count + valid_random_count
    ]
    train_records = shuffled_remaining[test_count + valid_random_count :]

    split_records_out = (
        _assign(scaffold_records, SplitName.VALID_SCAFFOLD)
        + _assign(test_records, SplitName.TEST)
        + _assign(valid_random_records, SplitName.VALID_RANDOM)
        + _assign(train_records, SplitName.TRAIN)
    )
    yield from sorted(split_records_out, key=lambda record: record.molecule_id)


def _split_absolute(
    records: list[CuratedMoleculeRecord], counts: dict[str, int], seed: int
) -> Iterable[CuratedMoleculeRecord]:
    def rank(value: str, salt: int) -> str:
        return hashlib.sha256(f"{salt}:{value}".encode()).hexdigest()

    remaining = {record.molecule_id: record for record in records}
    if len(remaining) != len(records):
        raise ValueError("Duplicate molecule IDs before splitting")
    assigned = []
    for split in (SplitName.TEST_SCAFFOLD, SplitName.VALID_SCAFFOLD):
        target = counts.get(split.value, 0)
        groups = defaultdict(list)
        for record in remaining.values():
            if record.bemis_murcko_scaffold:
                groups[record.bemis_murcko_scaffold].append(record)
        selected = 0
        for scaffold in sorted(groups, key=lambda key: (rank(key, seed), key)):
            if selected >= target:
                break
            group = groups[scaffold]
            assigned.extend(_assign(group, split))
            selected += len(group)
            for record in group:
                del remaining[record.molecule_id]
        if selected < target:
            raise ValueError(f"Insufficient nonempty scaffold molecules for {split}")
    ordered = sorted(
        remaining.values(),
        key=lambda record: (rank(record.molecule_id, seed + 1), record.molecule_id),
    )
    offset = 0
    for split in (SplitName.VALID_RANDOM, SplitName.TEST_RANDOM, SplitName.TEST):
        target = counts.get(split.value, 0)
        if offset + target > len(ordered):
            raise ValueError("Insufficient molecules for random holdouts")
        assigned.extend(_assign(ordered[offset : offset + target], split))
        offset += target
    assigned.extend(_assign(ordered[offset:], SplitName.TRAIN))
    yield from sorted(assigned, key=lambda record: record.molecule_id)
