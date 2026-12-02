"""DuckDB-backed train, validation, and test split assignment."""

from __future__ import annotations

from pathlib import Path

import duckdb

from cumar.config import ExecutionConfig, SplitConfig
from cumar.curation.duckdb_utils import (
    duckdb_connection,
    has_parquet_parts,
    parquet_glob,
    quoted_column,
    sql_path,
)
from cumar.curation.splitting import _target_count, _validate_split_config
from cumar.io.writers import write_parquet_chunks
from cumar.schemas import ANNOTATION_DESCRIPTOR_COLUMNS, SplitName

CURATED_COLUMNS = (
    "molecule_id",
    "source_membership",
    "primary_source",
    "canonical_smiles",
    "inchikey",
    "bemis_murcko_scaffold",
    "generic_scaffold",
    "source",
    "source_original_id",
    "raw_smiles",
    "inchi",
    "inchikey_first_block",
    *ANNOTATION_DESCRIPTOR_COLUMNS,
    "descriptor_extras",
    "filter_status",
    "filter_reason",
)


def split_parquet_records(
    input_path: Path,
    output_path: Path,
    config: SplitConfig,
    seed: int,
    execution: ExecutionConfig | None = None,
) -> dict[str, object]:
    """Assign split labels to a parquet artifact with DuckDB."""

    _validate_split_config(config)
    if not has_parquet_parts(input_path):
        if config.counts and any(config.counts.values()):
            raise ValueError("Insufficient molecules for holdouts")
        write_parquet_chunks((), output_path, chunk_size=1)
        return {}

    output_path.parent.mkdir(parents=True, exist_ok=True)
    with duckdb_connection(
        execution,
        work_dir=output_path.parent,
        prefix="duckdb-split",
    ) as connection:
        total = _record_count(connection, input_path)
        if total == 0:
            if config.counts and any(config.counts.values()):
                raise ValueError("Insufficient molecules for holdouts")
            write_parquet_chunks((), output_path, chunk_size=1)
            return {}

        if config.counts is not None:
            _create_base_key_table(connection, input_path, seed=seed)
            _create_absolute_assignments(connection, config.counts, seed)
            _copy_assigned_records(connection, input_path, output_path)
            counts = _split_counts(connection)
            return {
                **counts,
                "output_order": "hash",
                **{
                    f"split.{name}_{metric}": value
                    for name, target in config.counts.items()
                    for metric, value in (
                        ("target", target),
                        ("overshoot", max(0, counts.get(f"split.{name}", 0) - target)),
                    )
                },
            }
        targets = _split_targets(total, config)
        _create_base_key_table(connection, input_path, seed=seed)
        _create_scaffold_validation_table(
            connection,
            scaffold_target=targets[SplitName.VALID_SCAFFOLD],
            seed=seed,
        )
        _create_assigned_table(connection, targets=targets, seed=seed)
        _copy_assigned_records(connection, input_path, output_path)
        counts = _split_counts(connection)
        scaffold_target = targets[SplitName.VALID_SCAFFOLD]
        scaffold_actual = counts.get(f"split.{SplitName.VALID_SCAFFOLD.value}", 0)
        return {
            **counts,
            "split.valid_scaffold_target": scaffold_target,
            "split.valid_scaffold_overshoot": max(0, scaffold_actual - scaffold_target),
            "output_order": "hash",
        }


def _record_count(connection: duckdb.DuckDBPyConnection, input_path: Path) -> int:
    value = connection.execute(
        f"SELECT count(*) FROM read_parquet('{sql_path(parquet_glob(input_path))}')"
    ).fetchone()[0]
    return int(value)


def _split_targets(total: int, config: SplitConfig) -> dict[SplitName, int]:
    return {
        SplitName.VALID_SCAFFOLD: _target_count(total, config.valid_scaffold),
        SplitName.TEST: _target_count(total, config.test),
        SplitName.VALID_RANDOM: _target_count(total, config.valid_random),
    }


def _create_base_key_table(
    connection: duckdb.DuckDBPyConnection,
    input_path: Path,
    *,
    seed: int,
) -> None:
    connection.execute(
        f"""
        CREATE TEMP TABLE base_keys AS
        SELECT
            molecule_id,
            bemis_murcko_scaffold AS original_scaffold,
            CASE
                WHEN bemis_murcko_scaffold IS NULL OR bemis_murcko_scaffold = ''
                THEN molecule_id
                ELSE bemis_murcko_scaffold
            END AS scaffold_key,
            sha256(? || ':' || molecule_id) AS split_rank,
            hash(? || ':' || molecule_id) AS output_rank
        FROM read_parquet('{sql_path(parquet_glob(input_path))}')
        """,
        [str(seed + 1), str(seed + 2)],
    )


def _create_scaffold_validation_table(
    connection: duckdb.DuckDBPyConnection,
    *,
    scaffold_target: int,
    seed: int,
) -> None:
    if scaffold_target <= 0:
        connection.execute(
            "CREATE TEMP TABLE scaffold_validation(scaffold_key VARCHAR)"
        )
        return

    connection.execute(
        """
        CREATE TEMP TABLE scaffold_validation AS
        WITH scaffold_groups AS (
            SELECT
                scaffold_key,
                count(*) AS record_count,
                sha256(? || ':' || scaffold_key) AS scaffold_rank
            FROM base_keys
            GROUP BY scaffold_key
        ),
        fitting_groups AS (
            SELECT *
            FROM scaffold_groups
            WHERE record_count <= ?
        ),
        ranked_fitting AS (
            SELECT
                scaffold_key,
                coalesce(
                    sum(record_count) OVER (
                        ORDER BY scaffold_rank, scaffold_key
                        ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
                    ),
                    0
                ) AS records_before_group
            FROM fitting_groups
        ),
        selected_fitting AS (
            SELECT scaffold_key
            FROM ranked_fitting
            WHERE records_before_group < ?
        ),
        fallback_group AS (
            SELECT scaffold_key
            FROM scaffold_groups
            WHERE NOT EXISTS (SELECT 1 FROM selected_fitting)
            ORDER BY scaffold_rank, scaffold_key
            LIMIT 1
        )
        SELECT scaffold_key
        FROM selected_fitting
        UNION ALL
        SELECT scaffold_key
        FROM fallback_group
        """,
        [str(seed), scaffold_target, scaffold_target],
    )


def _create_assigned_table(
    connection: duckdb.DuckDBPyConnection,
    *,
    targets: dict[SplitName, int],
    seed: int,
) -> None:
    connection.execute(
        """
        CREATE TEMP TABLE assigned_keys AS
        WITH remaining AS (
            SELECT
                base_keys.molecule_id,
                base_keys.output_rank,
                row_number() OVER (
                    ORDER BY base_keys.split_rank, base_keys.molecule_id
                ) AS remaining_rank
            FROM base_keys
            LEFT JOIN scaffold_validation USING (scaffold_key)
            WHERE scaffold_validation.scaffold_key IS NULL
        ),
        split_remaining AS (
            SELECT
                molecule_id,
                output_rank,
                CASE
                    WHEN remaining_rank <= ? THEN ?
                    WHEN remaining_rank <= ? THEN ?
                    ELSE ?
                END AS assigned_split
            FROM remaining
        ),
        scaffold_split AS (
            SELECT
                base_keys.molecule_id,
                base_keys.output_rank,
                ? AS assigned_split
            FROM base_keys
            INNER JOIN scaffold_validation USING (scaffold_key)
        )
        SELECT molecule_id, output_rank, assigned_split
        FROM scaffold_split
        UNION ALL
        SELECT molecule_id, output_rank, assigned_split
        FROM split_remaining
        """,
        [
            targets[SplitName.TEST],
            SplitName.TEST.value,
            targets[SplitName.TEST] + targets[SplitName.VALID_RANDOM],
            SplitName.VALID_RANDOM.value,
            SplitName.TRAIN.value,
            SplitName.VALID_SCAFFOLD.value,
        ],
    )


def _copy_assigned_records(
    connection: duckdb.DuckDBPyConnection,
    input_path: Path,
    output_path: Path,
) -> None:
    columns = ", ".join(
        f"records.{quoted_column(column)}"
        for column in _present_columns(connection, input_path, CURATED_COLUMNS)
    )
    connection.execute(
        f"""
        COPY (
            SELECT
                {columns},
                assigned_keys.assigned_split AS split
            FROM read_parquet('{sql_path(parquet_glob(input_path))}') AS records
            INNER JOIN assigned_keys USING (molecule_id)
            ORDER BY assigned_keys.output_rank, records.molecule_id
        )
        TO '{sql_path(output_path)}'
        (FORMAT PARQUET, PER_THREAD_OUTPUT TRUE, FILENAME_PATTERN 'part-{{i}}')
        """
    )


def _split_counts(connection: duckdb.DuckDBPyConnection) -> dict[str, int]:
    rows = connection.execute(
        """
        SELECT assigned_split, count(*)
        FROM assigned_keys
        GROUP BY assigned_split
        """
    ).fetchall()
    return {
        f"split.{str(split_value)}": int(count)
        for split_value, count in sorted(rows, key=lambda row: str(row[0]))
    }


def _present_columns(
    connection: duckdb.DuckDBPyConnection,
    parquet_path: Path,
    preferred_columns: tuple[str, ...],
) -> tuple[str, ...]:
    rows = connection.execute(
        f"DESCRIBE SELECT * FROM read_parquet('{sql_path(parquet_glob(parquet_path))}')"
    ).fetchall()
    available = {str(row[0]) for row in rows}
    return tuple(column for column in preferred_columns if column in available)


def _create_absolute_assignments(
    connection: duckdb.DuckDBPyConnection, counts: dict[str, int], seed: int
) -> None:
    connection.execute(
        "CREATE TEMP TABLE held_scaffolds(scaffold_key VARCHAR, assigned_split VARCHAR)"
    )
    for split in ("test_scaffold", "valid_scaffold"):
        target = counts.get(split, 0)
        if not target:
            continue
        connection.execute(
            """
            INSERT INTO held_scaffolds
            WITH groups AS (
                SELECT scaffold_key, count(*) AS n, sha256(? || ':' || scaffold_key) AS rank
                FROM base_keys WHERE original_scaffold IS NOT NULL AND original_scaffold <> ''
                AND scaffold_key NOT IN (SELECT scaffold_key FROM held_scaffolds)
                GROUP BY scaffold_key
            ), ranked AS (
                SELECT *, coalesce(sum(n) OVER (ORDER BY rank, scaffold_key
                    ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING), 0) AS before_count
                FROM groups
            ) SELECT scaffold_key, ? FROM ranked WHERE before_count < ?
        """,
            [str(seed), split, target],
        )
        selected = connection.execute(
            "SELECT count(*) FROM base_keys JOIN held_scaffolds USING(scaffold_key) WHERE assigned_split=?",
            [split],
        ).fetchone()[0]
        if selected < target:
            raise ValueError(f"Insufficient nonempty scaffold molecules for {split}")
    remaining = connection.execute(
        "SELECT count(*) FROM base_keys WHERE scaffold_key NOT IN (SELECT scaffold_key FROM held_scaffolds)"
    ).fetchone()[0]
    valid, test_random, test = (
        counts.get(name, 0) for name in ("valid_random", "test_random", "test")
    )
    if remaining < valid + test_random + test:
        raise ValueError("Insufficient molecules for random holdouts")
    connection.execute(
        """
        CREATE TEMP TABLE assigned_keys AS
        WITH remaining AS (
            SELECT molecule_id, output_rank, row_number() OVER (ORDER BY split_rank, molecule_id) AS rn
            FROM base_keys WHERE scaffold_key NOT IN (SELECT scaffold_key FROM held_scaffolds)
        )
        SELECT molecule_id, output_rank, CASE
            WHEN rn <= ? THEN 'valid_random' WHEN rn <= ? THEN 'test_random'
            WHEN rn <= ? THEN 'test' ELSE 'train' END AS assigned_split FROM remaining
        UNION ALL
        SELECT molecule_id, output_rank, assigned_split FROM base_keys JOIN held_scaffolds USING(scaffold_key)
    """,
        [valid, valid + test_random, valid + test_random + test],
    )
