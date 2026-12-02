"""Logging helpers for pipeline runs."""

from __future__ import annotations

from contextlib import contextmanager
import logging
import os
from pathlib import Path
import sys
from collections.abc import Iterator

from rdkit import rdBase

from cumar.config import load_config


def get_logger(name: str = "cumar") -> logging.Logger:
    """Return a package logger."""

    return logging.getLogger(name)


def configure_logging(
    *,
    config_path: str | Path | None = None,
    command: str | None = None,
    console_level: int = logging.ERROR,
    file_level: int = logging.INFO,
) -> Path | None:
    """Configure CLI logging.

    Console output is intentionally quiet for long pipeline runs. Detailed messages,
    including RDKit warnings, are written to a run-specific log file when a config path
    is available.
    """

    root_logger = logging.getLogger()
    for handler in list(root_logger.handlers):
        root_logger.removeHandler(handler)
        handler.close()

    root_logger.setLevel(logging.DEBUG)
    formatter = logging.Formatter(
        fmt="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    console_handler = logging.StreamHandler(sys.stdout)
    console_handler.setLevel(console_level)
    console_handler.setFormatter(formatter)
    root_logger.addHandler(console_handler)

    log_path = _log_path(config_path, command)
    if log_path is not None:
        log_path.parent.mkdir(parents=True, exist_ok=True)
        file_handler = logging.FileHandler(log_path, encoding="utf-8")
        file_handler.setLevel(file_level)
        file_handler.setFormatter(formatter)
        root_logger.addHandler(file_handler)

    rdBase.LogToPythonLogger()
    return log_path


@contextmanager
def redirect_stderr_to_log(log_path: Path | None) -> Iterator[None]:
    """Redirect process stderr to the run log while preserving stdout progress."""

    if log_path is None:
        yield
        return

    sys.stderr.flush()
    original_stderr_fd = os.dup(2)
    with log_path.open("a", encoding="utf-8") as log_file:
        try:
            os.dup2(log_file.fileno(), 2)
            yield
        finally:
            sys.stderr.flush()
            os.dup2(original_stderr_fd, 2)
            os.close(original_stderr_fd)


def _log_path(config_path: str | Path | None, command: str | None) -> Path | None:
    if config_path is None:
        return None
    config = load_config(config_path)
    log_name = command or "cumar"
    return config.run.output_dir / "logs" / f"{log_name}.log"
