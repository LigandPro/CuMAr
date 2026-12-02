"""Shared DuckDB helpers for disk-backed curation stages."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
import shutil
import tempfile

import duckdb

from cumar.config import ExecutionConfig


@contextmanager
def duckdb_connection(
    execution: ExecutionConfig | None,
    *,
    work_dir: Path,
    prefix: str,
) -> Iterator[duckdb.DuckDBPyConnection]:
    """Open a temporary on-disk DuckDB connection with configured resources."""

    active_execution = execution or ExecutionConfig()
    root = active_execution.duckdb_temp_dir or work_dir
    root.mkdir(parents=True, exist_ok=True)
    temp_dir = Path(tempfile.mkdtemp(prefix=f".{prefix}.", dir=root))
    spill_dir = temp_dir / "spill"
    spill_dir.mkdir()
    database_path = temp_dir / "work.duckdb"
    connection = duckdb.connect(database=str(database_path))
    try:
        configure_duckdb_connection(connection, active_execution, temp_directory=spill_dir)
        yield connection
    finally:
        connection.close()
        shutil.rmtree(temp_dir, ignore_errors=True)


def configure_duckdb_connection(
    connection: duckdb.DuckDBPyConnection,
    execution: ExecutionConfig | None = None,
    *,
    temp_directory: Path | None = None,
) -> None:
    """Apply deterministic and resource-related DuckDB settings."""

    active_execution = execution or ExecutionConfig()
    connection.execute("SET preserve_insertion_order = false")
    if temp_directory is not None:
        connection.execute(f"SET temp_directory = '{sql_path(temp_directory)}'")
    if active_execution.duckdb_memory_limit is not None:
        memory_limit = active_execution.duckdb_memory_limit.replace("'", "''")
        connection.execute(f"SET memory_limit = '{memory_limit}'")
    if active_execution.duckdb_threads is not None:
        connection.execute(f"SET threads = {active_execution.duckdb_threads}")


def duckdb_settings_summary(execution: ExecutionConfig) -> dict[str, object]:
    """Return configured DuckDB resource settings for stage summaries."""

    return {
        "database": "temporary_file",
        "temp_dir": str(execution.duckdb_temp_dir) if execution.duckdb_temp_dir else None,
        "memory_limit": execution.duckdb_memory_limit,
        "threads": execution.duckdb_threads,
        "preserve_insertion_order": False,
    }


def has_parquet_parts(path: Path) -> bool:
    """Return whether a parquet file or chunked parquet directory has data files."""

    if path.is_dir():
        return any(path.glob("part-*.parquet"))
    return path.exists()


def parquet_glob(path: Path) -> Path:
    """Return a DuckDB-readable parquet path or glob."""

    if path.is_dir():
        return path / "part-*.parquet"
    return path


def quoted_column(column: str) -> str:
    """Return a safely quoted SQL column identifier."""

    return f'"{column}"'


def sql_path(path: Path) -> str:
    """Escape a filesystem path for use in DuckDB SQL strings."""

    return str(path).replace("'", "''")
