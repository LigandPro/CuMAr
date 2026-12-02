"""Descriptor distribution report helpers."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass, field
from pathlib import Path
import random

import pyarrow.parquet as pq

from cumar.schemas import ANNOTATION_DESCRIPTOR_COLUMNS


QUANTILES = (0.05, 0.25, 0.75, 0.95)
DEFAULT_SAMPLE_LIMIT = 10_000


def summarize_descriptor_distributions(
    records: Iterable[object],
    *,
    sample_limit: int = DEFAULT_SAMPLE_LIMIT,
) -> dict[str, object]:
    """Summarize descriptor distributions for curated molecules."""

    if sample_limit <= 0:
        raise ValueError("sample_limit must be positive")

    summaries: dict[str, _RunningDescriptorSummary] = {}
    for record in records:
        descriptors = getattr(record, "descriptors", {})
        if not isinstance(descriptors, dict):
            continue
        for name, value in descriptors.items():
            if isinstance(value, bool) or not isinstance(value, int | float):
                continue
            if name not in summaries:
                summaries[name] = _RunningDescriptorSummary(sample_limit=sample_limit)
            summaries[name].add(float(value))

    return {
        name: summary.to_dict()
        for name, summary in sorted(summaries.items())
    }


def summarize_descriptor_distributions_parquet(
    path: Path,
    *,
    sample_limit: int = DEFAULT_SAMPLE_LIMIT,
    max_records: int | None = None,
) -> dict[str, object]:
    """Summarize descriptor distributions from parquet without row dataclasses."""

    if sample_limit <= 0:
        raise ValueError("sample_limit must be positive")
    if max_records is not None and max_records <= 0:
        raise ValueError("max_records must be positive")

    summaries: dict[str, _RunningDescriptorSummary] = {}
    records_seen = 0
    for descriptors in _iter_descriptor_dicts(path):
        records_seen += 1
        for name, value in descriptors.items():
            if isinstance(value, bool) or not isinstance(value, int | float):
                continue
            if name not in summaries:
                summaries[name] = _RunningDescriptorSummary(sample_limit=sample_limit)
            summaries[name].add(float(value))
        if max_records is not None and records_seen >= max_records:
            break

    result = {
        name: summary.to_dict()
        for name, summary in sorted(summaries.items())
    }
    if max_records is not None:
        result["_sampling"] = {
            "records_seen": records_seen,
            "max_records": max_records,
            "method": "prefix_sample",
        }
    return result


@dataclass
class _RunningDescriptorSummary:
    count: int = 0
    total: float = 0.0
    minimum: float | None = None
    maximum: float | None = None
    sample_limit: int = DEFAULT_SAMPLE_LIMIT
    sample: list[float] = field(default_factory=list)
    rng: random.Random = field(default_factory=lambda: random.Random(0))

    def add(self, value: float) -> None:
        """Add one descriptor value to the running summary."""

        self.count += 1
        self.total += value
        self.minimum = value if self.minimum is None else min(self.minimum, value)
        self.maximum = value if self.maximum is None else max(self.maximum, value)
        if len(self.sample) < self.sample_limit:
            self.sample.append(value)
            return
        replacement_index = self.rng.randrange(self.count)
        if replacement_index < self.sample_limit:
            self.sample[replacement_index] = value

    def to_dict(self) -> dict[str, float | int | str]:
        """Return a report-friendly descriptor summary."""

        if self.count == 0 or self.minimum is None or self.maximum is None:
            return {"count": 0}
        ordered = sorted(self.sample)
        summary: dict[str, float | int | str] = {
            "count": self.count,
            "min": self.minimum,
            "max": self.maximum,
            "mean": self.total / self.count,
            "median": _quantile(ordered, 0.5),
            "quantile_method": "exact" if self.count <= self.sample_limit else "reservoir_sample",
        }
        if self.count > self.sample_limit:
            summary["sample_size"] = len(self.sample)
        for quantile in QUANTILES:
            summary[f"q{int(quantile * 100):02d}"] = _quantile(ordered, quantile)
        return summary


def _summarize_values(values: list[float]) -> dict[str, float | int | str]:
    summary = _RunningDescriptorSummary(sample_limit=max(len(values), 1))
    for value in values:
        summary.add(value)
    return summary.to_dict()


def _quantile(values: list[float], quantile: float) -> float:
    if len(values) == 1:
        return values[0]
    position = (len(values) - 1) * quantile
    lower = int(position)
    upper = min(lower + 1, len(values) - 1)
    weight = position - lower
    return values[lower] * (1 - weight) + values[upper] * weight


def _iter_descriptor_dicts(path: Path) -> Iterable[dict[str, object]]:
    if not path.exists():
        return
    part_paths = sorted(path.glob("part-*.parquet")) if path.is_dir() else [path]
    for part_path in part_paths:
        parquet_file = pq.ParquetFile(part_path)
        schema_names = set(parquet_file.schema.names)
        flat_columns = [
            name for name in ANNOTATION_DESCRIPTOR_COLUMNS if name in schema_names
        ]
        if flat_columns:
            for batch in parquet_file.iter_batches(
                batch_size=8192,
                columns=flat_columns,
            ):
                rows = batch.to_pylist()
                for row in rows:
                    descriptors = {
                        name: value
                        for name, value in row.items()
                        if value is not None
                    }
                    if descriptors:
                        yield descriptors
            continue

        continue
