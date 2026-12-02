"""DuckDB-backed sampling for disk-backed curation artifacts."""

from __future__ import annotations

from pathlib import Path

import duckdb

from cumar.config import ExecutionConfig, SamplingConfig
from cumar.curation.duckdb_utils import (
    duckdb_connection,
    has_parquet_parts,
    parquet_glob,
    quoted_column,
    sql_path,
)
from cumar.curation.sampling import _quota_counts
from cumar.io.writers import write_parquet_chunks
from cumar.schemas import ANNOTATION_DESCRIPTOR_COLUMNS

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
    "split",
)


def sample_parquet_records(
    accepted_path: Path,
    output_path: Path,
    config: SamplingConfig,
    execution: ExecutionConfig | None = None,
) -> Path:
    """Sample accepted curation records with DuckDB and write a parquet artifact."""

    if not has_parquet_parts(accepted_path):
        write_parquet_chunks((), output_path, chunk_size=1)
        return output_path

    output_path.parent.mkdir(parents=True, exist_ok=True)
    with duckdb_connection(
        execution,
        work_dir=output_path.parent,
        prefix="duckdb-sampling",
    ) as connection:
        _create_capped_key_table(connection, accepted_path, config)
        _create_selected_table(connection, config)
        _copy_selected_records(connection, accepted_path, output_path)
    return output_path


def summarize_sampling_result(
    path: Path,
    config: SamplingConfig,
    execution: ExecutionConfig | None = None,
) -> dict[str, object]:
    """Summarize final source shares and unmet configured quotas."""

    if not has_parquet_parts(path):
        return {
            "requested_source_quotas": {},
            "final_source_counts": {},
            "final_source_shares": {},
            "unmet_source_quotas": {},
            "output_order": "hash",
        }

    with duckdb_connection(
        execution,
        work_dir=path.parent,
        prefix="duckdb-sampling-summary",
    ) as connection:
        rows = connection.execute(
            f"""
            SELECT lower(primary_source) AS source_key, count(*) AS record_count
            FROM read_parquet('{sql_path(parquet_glob(path))}')
            GROUP BY source_key
            """
        ).fetchall()

    final_counts = {
        str(source_key): int(record_count)
        for source_key, record_count in sorted(rows, key=lambda row: str(row[0]))
    }
    total = sum(final_counts.values())
    final_shares = {
        source: count / total
        for source, count in final_counts.items()
        if total > 0
    }
    requested_quotas = (
        _quota_counts(
            max(
                0,
                config.target_size
                - sum(
                    final_counts.get(source.lower(), 0)
                    for source in config.take_all_sources
                ),
            ),
            config.source_shares,
        )
        if config.target_size is not None and config.source_shares
        else {}
    )
    unmet_quotas = {
        source: max(0, quota - final_counts.get(source, 0))
        for source, quota in requested_quotas.items()
    }
    unmet_quotas = {
        source: unmet
        for source, unmet in unmet_quotas.items()
        if unmet > 0
    }
    if config.strict_source_shares and unmet_quotas:
        raise ValueError(f"Unable to satisfy strict source shares: {unmet_quotas}")

    return {
        "take_all_sources": tuple(source.lower() for source in config.take_all_sources),
        "take_all_source_counts": {
            source.lower(): final_counts.get(source.lower(), 0)
            for source in config.take_all_sources
        },
        "requested_source_quotas": requested_quotas,
        "final_source_counts": final_counts,
        "final_source_shares": final_shares,
        "unmet_source_quotas": unmet_quotas,
        "output_order": "hash",
    }


def _create_capped_key_table(
    connection: duckdb.DuckDBPyConnection,
    accepted_path: Path,
    config: SamplingConfig,
) -> None:
    connection.execute(
        "CREATE TEMP TABLE scaffold_caps(source_key VARCHAR, cap INTEGER)"
    )
    if config.scaffold_caps:
        connection.executemany(
            "INSERT INTO scaffold_caps VALUES (?, ?)",
            [(source.lower(), cap) for source, cap in config.scaffold_caps.items()],
        )

    connection.execute(
        f"""
        CREATE TEMP TABLE accepted_keys AS
        SELECT molecule_id, source_key, scaffold_key, sampling_rank
        FROM read_parquet('{sql_path(parquet_glob(accepted_path))}')
        WHERE filter_status = 'accepted'
        """
    )
    connection.execute(
        """
        CREATE TEMP TABLE capped_keys AS
        WITH ranked AS (
            SELECT
                accepted_keys.*,
                scaffold_caps.cap AS scaffold_cap,
                row_number() OVER (
                    PARTITION BY accepted_keys.source_key, accepted_keys.scaffold_key
                    ORDER BY accepted_keys.sampling_rank, accepted_keys.molecule_id
                ) AS scaffold_rank
            FROM accepted_keys
            LEFT JOIN scaffold_caps USING (source_key)
        )
        SELECT molecule_id, source_key, scaffold_key, sampling_rank
        FROM ranked
        WHERE scaffold_cap IS NULL OR scaffold_rank <= scaffold_cap
        """
    )


def _create_selected_table(
    connection: duckdb.DuckDBPyConnection,
    config: SamplingConfig,
) -> None:
    if config.target_size is None:
        connection.execute(
            """
            CREATE TEMP TABLE selected_keys AS
            SELECT molecule_id, sampling_rank AS output_rank
            FROM capped_keys
            """
        )
        return

    _create_take_all_table(connection, config)
    take_all_count = _selected_count(connection, "take_all_selected_keys")
    if take_all_count > config.target_size:
        raise ValueError(
            "take_all_sources selected more records than sampling.target_size: "
            f"{take_all_count} > {config.target_size}"
        )
    remaining_target = max(0, config.target_size - take_all_count)

    if not config.source_shares:
        connection.execute(
            """
            CREATE TEMP TABLE selected_keys AS
            SELECT *
            FROM take_all_selected_keys
            """,
        )
        _fill_remaining_selected_keys(connection, remaining_target)
        return

    _create_quota_table(connection, config, remaining_target)
    connection.execute(
        """
        CREATE TEMP TABLE quota_selected_keys AS
        WITH ranked AS (
            SELECT
                capped_keys.molecule_id,
                capped_keys.source_key,
                capped_keys.sampling_rank,
                quotas.quota,
                row_number() OVER (
                    PARTITION BY capped_keys.source_key
                    ORDER BY capped_keys.sampling_rank, capped_keys.molecule_id
                ) AS source_rank
            FROM capped_keys
            INNER JOIN quotas USING (source_key)
            LEFT JOIN take_all_selected_keys
                ON capped_keys.molecule_id = take_all_selected_keys.molecule_id
            WHERE take_all_selected_keys.molecule_id IS NULL
        )
        SELECT molecule_id, sampling_rank AS output_rank
        FROM ranked
        WHERE source_rank <= quota
        """
    )
    connection.execute(
        """
        CREATE TEMP TABLE selected_keys AS
        SELECT *
        FROM take_all_selected_keys
        UNION ALL
        SELECT *
        FROM quota_selected_keys
        """
    )
    selected_count = _selected_count(connection, "selected_keys")
    _fill_remaining_selected_keys(
        connection,
        max(0, config.target_size - selected_count),
    )


def _create_take_all_table(
    connection: duckdb.DuckDBPyConnection,
    config: SamplingConfig,
) -> None:
    connection.execute("CREATE TEMP TABLE take_all_sources(source_key VARCHAR)")
    if config.take_all_sources:
        connection.executemany(
            "INSERT INTO take_all_sources VALUES (?)",
            [(source.lower(),) for source in config.take_all_sources],
        )
    connection.execute(
        """
        CREATE TEMP TABLE take_all_selected_keys AS
        SELECT molecule_id, sampling_rank AS output_rank
        FROM capped_keys
        WHERE source_key IN (SELECT source_key FROM take_all_sources)
        """
    )


def _fill_remaining_selected_keys(
    connection: duckdb.DuckDBPyConnection,
    remaining: int,
) -> None:
    if remaining <= 0:
        return
    connection.execute(
        """
        INSERT INTO selected_keys
        SELECT capped_keys.molecule_id, capped_keys.sampling_rank AS output_rank
        FROM capped_keys
        LEFT JOIN selected_keys
            ON capped_keys.molecule_id = selected_keys.molecule_id
        WHERE selected_keys.molecule_id IS NULL
        ORDER BY capped_keys.sampling_rank, capped_keys.molecule_id
        LIMIT ?
        """,
        [remaining],
    )


def _create_quota_table(
    connection: duckdb.DuckDBPyConnection,
    config: SamplingConfig,
    target_size: int,
) -> None:
    if config.target_size is None:
        raise ValueError("target_size is required when source_shares are configured")

    quotas = _quota_counts(target_size, config.source_shares)
    connection.execute("CREATE TEMP TABLE quotas(source_key VARCHAR, quota INTEGER)")
    connection.executemany(
        "INSERT INTO quotas VALUES (?, ?)",
        sorted(quotas.items()),
    )


def _copy_selected_records(
    connection: duckdb.DuckDBPyConnection,
    accepted_path: Path,
    output_path: Path,
) -> None:
    columns = ", ".join(
        f"records.{quoted_column(column)}"
        for column in _present_columns(connection, accepted_path, CURATED_COLUMNS)
    )
    connection.execute(
        f"""
        COPY (
            SELECT {columns}
            FROM read_parquet('{sql_path(parquet_glob(accepted_path))}') AS records
            INNER JOIN selected_keys USING (molecule_id)
            ORDER BY selected_keys.output_rank, records.molecule_id
        )
        TO '{sql_path(output_path)}'
        (FORMAT PARQUET, PER_THREAD_OUTPUT TRUE, FILENAME_PATTERN 'part-{{i}}')
        """
    )


def _selected_count(connection: duckdb.DuckDBPyConnection, table_name: str) -> int:
    value = connection.execute(f"SELECT count(*) FROM {table_name}").fetchone()[0]
    return int(value)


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
