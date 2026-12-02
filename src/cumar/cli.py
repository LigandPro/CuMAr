"""Command-line interface for CuMAr pipeline stages."""

from __future__ import annotations

import argparse
from collections.abc import Callable, Sequence
import sys

from cumar.logging import configure_logging, get_logger, redirect_stderr_to_log
from cumar.pipelines import (
    annotate,
    curate,
    deduplicate,
    export,
    full,
    ingest,
    preflight,
    split,
    standardize,
)
from cumar.reports import generate_reports

LOGGER = get_logger(__name__)


StageCommand = Callable[..., None]


def _run_stage(
    stage_name: str,
    config_path: str,
    command: StageCommand,
    *,
    force: bool,
    progress: bool,
    workers: int | None,
) -> None:
    LOGGER.info("Running %s with config %s", stage_name, config_path)
    command(config_path, force=force, progress=progress, workers=workers)


def build_parser() -> argparse.ArgumentParser:
    """Build the CuMAr CLI parser."""

    parser = argparse.ArgumentParser(prog="cumar")
    subparsers = parser.add_subparsers(dest="command", required=True)

    for command in (
        "zinc-subset",
        "ingest",
        "preflight",
        "standardize",
        "deduplicate",
        "annotate",
        "curate",
        "split",
        "export",
        "report",
        "run",
    ):
        stage_parser = subparsers.add_parser(command)
        stage_parser.add_argument("--config", required=True, help="Path to pipeline YAML config.")
        stage_parser.add_argument(
            "--force",
            action="store_true",
            help="Rebuild existing stage artifacts instead of resuming.",
        )
        stage_parser.add_argument(
            "--yes",
            action="store_true",
            help="Confirm destructive --force rebuilds without an interactive prompt.",
        )
        stage_parser.add_argument(
            "--no-progress",
            action="store_true",
            help="Disable tqdm progress bars.",
        )
        stage_parser.add_argument(
            "--workers",
            type=int,
            default=None,
            help="Override worker count for CPU-bound stages.",
        )

    return parser


def _confirm_force(command: str, config_path: str) -> bool:
    """Ask the user to confirm a destructive forced rebuild."""

    if not sys.stdin.isatty():
        print(
            "--force requires interactive confirmation. Re-run with --yes to confirm.",
            file=sys.stderr,
        )
        return False

    response = input(
        "Are you sure you want to rebuild existing outputs with --force "
        f"for '{command}' using {config_path}? Type 'yes' to continue: "
    )
    return response.strip().lower() == "yes"


def main(argv: Sequence[str] | None = None) -> int:
    """Run the CuMAr CLI."""

    args = build_parser().parse_args(argv)
    if args.force and not args.yes and args.command != "report":
        if not _confirm_force(args.command, args.config):
            return 2

    if args.command == "zinc-subset":
        from cumar.pipelines.zinc_subset import run_zinc_subset

        run_zinc_subset(args.config, force=args.force, progress=not args.no_progress, workers=args.workers)
        return 0

    log_path = configure_logging(config_path=args.config, command=args.command)

    commands: dict[str, StageCommand] = {
        "ingest": ingest.run_ingest,
        "preflight": preflight.run_preflight,
        "standardize": standardize.run_standardization,
        "deduplicate": deduplicate.run_deduplication,
        "annotate": annotate.run_annotation,
        "curate": curate.run_curation,
        "split": split.run_splitting,
        "export": export.run_export,
        "report": generate_reports,
        "run": full.run_full_pipeline,
    }
    with redirect_stderr_to_log(log_path):
        if args.command == "report":
            LOGGER.info("Running report with config %s; log=%s", args.config, log_path)
            generate_reports(args.config)
        else:
            LOGGER.info("Running %s with config %s; log=%s", args.command, args.config, log_path)
            _run_stage(
                args.command,
                args.config,
                commands[args.command],
                force=args.force,
                progress=not args.no_progress,
                workers=args.workers,
            )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
