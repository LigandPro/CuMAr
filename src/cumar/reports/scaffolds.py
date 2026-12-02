"""Scaffold diversity report helpers."""

from __future__ import annotations

import math
from collections import Counter
from collections.abc import Iterable
from pathlib import Path

import duckdb

from cumar.config import ExecutionConfig
from cumar.curation.duckdb_utils import (
    duckdb_connection,
    has_parquet_parts,
    parquet_glob,
    sql_path,
)


def summarize_scaffold_diversity(records: Iterable[object]) -> dict[str, object]:
    """Summarize scaffold diversity and dominance."""

    counts: Counter[str] = Counter()
    total = 0
    for record in records:
        scaffold = getattr(record, "bemis_murcko_scaffold", "") or "<acyclic>"
        counts[scaffold] += 1
        total += 1
    if total == 0:
        return {
            "molecule_count": 0,
            "unique_scaffolds": 0,
            "scaffold_molecule_ratio": 0.0,
            "scaffold_entropy": 0.0,
            "top_10_scaffolds": [],
            "fraction_in_top_100_scaffolds": 0.0,
        }

    top_counts = counts.most_common()
    entropy = -sum(
        (count / total) * math.log2(count / total)
        for count in counts.values()
    )
    top_100_count = sum(count for _, count in top_counts[:100])
    return {
        "molecule_count": total,
        "unique_scaffolds": len(counts),
        "scaffold_molecule_ratio": len(counts) / total,
        "scaffold_entropy": entropy,
        "top_10_scaffolds": [
            {"scaffold": scaffold, "count": count, "fraction": count / total}
            for scaffold, count in top_counts[:10]
        ],
        "fraction_in_top_100_scaffolds": top_100_count / total,
    }


def summarize_scaffold_diversity_parquet(
    path: Path,
    *,
    execution: ExecutionConfig | None = None,
    mode: str = "standard",
    top_k: int = 100,
) -> dict[str, object]:
    """Summarize scaffold diversity directly from parquet data."""

    if top_k <= 0:
        raise ValueError("top_k must be positive")
    if not has_parquet_parts(path):
        return summarize_scaffold_diversity(())

    with duckdb_connection(
        execution,
        work_dir=path.parent,
        prefix="duckdb-report-scaffolds",
    ) as connection:
        parquet_path = sql_path(parquet_glob(path))
        total = int(
            connection.execute(
                f"SELECT count(*) FROM read_parquet('{parquet_path}')"
            ).fetchone()[0]
        )
        if total == 0:
            return summarize_scaffold_diversity(())

        scaffold_expression = (
            "coalesce(nullif(bemis_murcko_scaffold, ''), '<acyclic>')"
        )
        unique_scaffolds = _unique_scaffold_count(
            connection,
            parquet_path,
            scaffold_expression,
            approximate=mode == "quick",
        )
        top_counts = connection.execute(
            f"""
            SELECT {scaffold_expression} AS scaffold, count(*) AS record_count
            FROM read_parquet('{parquet_path}')
            GROUP BY scaffold
            ORDER BY record_count DESC, scaffold
            LIMIT ?
            """,
            [max(top_k, 100)],
        ).fetchall()
        top_100_count = sum(int(count) for _, count in top_counts[:100])
        summary = {
            "molecule_count": total,
            "unique_scaffolds": unique_scaffolds,
            "unique_scaffolds_method": "approximate" if mode == "quick" else "exact",
            "scaffold_molecule_ratio": unique_scaffolds / total,
            "top_10_scaffolds": [
                {
                    "scaffold": str(scaffold),
                    "count": int(count),
                    "fraction": int(count) / total,
                }
                for scaffold, count in top_counts[:10]
            ],
            "fraction_in_top_100_scaffolds": top_100_count / total,
        }
        if mode == "quick":
            summary["scaffold_entropy"] = None
            summary["scaffold_entropy_method"] = "not_computed_quick"
        else:
            summary["scaffold_entropy"] = _exact_scaffold_entropy(
                connection,
                parquet_path,
                scaffold_expression,
                total=total,
            )
            summary["scaffold_entropy_method"] = "exact"
        return summary


def _unique_scaffold_count(
    connection: duckdb.DuckDBPyConnection,
    parquet_path: str,
    scaffold_expression: str,
    *,
    approximate: bool,
) -> int:
    if approximate:
        query = (
            f"SELECT approx_count_distinct({scaffold_expression}) "
            f"FROM read_parquet('{parquet_path}')"
        )
    else:
        query = (
            f"SELECT count(DISTINCT {scaffold_expression}) "
            f"FROM read_parquet('{parquet_path}')"
        )
    value = connection.execute(query).fetchone()[0]
    return int(value)


def _exact_scaffold_entropy(
    connection: duckdb.DuckDBPyConnection,
    parquet_path: str,
    scaffold_expression: str,
    *,
    total: int,
) -> float:
    value = connection.execute(
        f"""
        WITH scaffold_counts AS (
            SELECT {scaffold_expression} AS scaffold, count(*) AS record_count
            FROM read_parquet('{parquet_path}')
            GROUP BY scaffold
        )
        SELECT sum(-1.0 * (record_count / ?) * log2(record_count / ?))
        FROM scaffold_counts
        """,
        [total, total],
    ).fetchone()[0]
    return float(value or 0.0)
