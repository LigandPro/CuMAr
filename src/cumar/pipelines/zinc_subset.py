"""Reproducible, bounded-memory raw ZINC subsets, resumable by tranche."""

from __future__ import annotations

from concurrent.futures import ProcessPoolExecutor, as_completed
from dataclasses import dataclass
from decimal import Decimal
import hashlib
import json
import multiprocessing
import os
from pathlib import Path
import re
import shutil
import time
import traceback

import yaml
from tqdm import tqdm

from cumar.io.writers import ChunkedParquetWriter
from cumar.pipelines._common import (
    _inspect_parts,
    artifact_fingerprint,
    mark_complete,
    validate_artifact,
)
from cumar.sources.zinc import tranche_records, zinc_input_paths

from cumar.pipelines.zinc_progress import (
    ProgressLog,
    emit_progress,
    initialize_progress,
    progress_interval,
)

ALGORITHM = "blake2b-64-zinc-v1"


@dataclass(frozen=True)
class ZincSubsetConfig:
    input_path: Path
    output_dir: Path
    fractions: dict[str, str]
    seed: int = 42
    chunk_size: int = 100_000
    workers: int = 4
    resume: bool = True
    log_dir: Path | None = None
    log_interval_seconds: float = 30.0
    estimated_records: int | None = None


def load_subset_config(path: str | Path) -> ZincSubsetConfig:
    """Load an independent sampler configuration; paths resolve against the YAML."""
    config_path = Path(path).resolve()
    data = yaml.safe_load(config_path.read_text())
    if not isinstance(data, dict):
        raise ValueError("ZINC subset config must be a mapping")
    if data.get("log_dir") is not None:
        data["log_dir"] = (config_path.parent / data["log_dir"]).resolve()
    config = ZincSubsetConfig(
        **{
            **data,
            "input_path": (config_path.parent / data["input_path"]).resolve(),
            "output_dir": (config_path.parent / data["output_dir"]).resolve(),
            "fractions": {
                name: str(value) for name, value in data["fractions"].items()
            },
        }
    )
    if not config.fractions:
        raise ValueError("At least one named sampling fraction is required")
    for name, value in config.fractions.items():
        if (
            name == "tranches"
            or not isinstance(name, str)
            or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]*", name)
        ):
            raise ValueError(f"Invalid subset name: {name!r}")
        fraction = Decimal(value)
        if not fraction.is_finite() or not 0 <= fraction <= 1:
            raise ValueError(f"Sampling fraction must be between 0 and 1: {value}")
    for name in ("workers", "chunk_size"):
        value = getattr(config, name)
        if type(value) is not int or value <= 0:
            raise ValueError(f"{name} must be a positive integer")
    if type(config.seed) is not int or type(config.resume) is not bool:
        raise ValueError("seed must be an integer and resume must be boolean")
    if not 0 < config.log_interval_seconds <= 3600:
        raise ValueError("log_interval_seconds must be positive and at most 3600")
    if config.estimated_records is not None and (
        type(config.estimated_records) is not int or config.estimated_records <= 0
    ):
        raise ValueError("estimated_records must be a positive integer")
    return config


def zinc_hash(zinc_id: str, seed: int) -> int:
    """Versioned hash: UTF-8 decimal seed, NUL, exact string ID; big-endian digest."""
    return int.from_bytes(
        hashlib.blake2b(
            f"{seed}\0{zinc_id}".encode(), digest_size=8, person=b"cumar-zinc-v1"
        ).digest(),
        "big",
    )


def _complete(path: Path, settings_hash: str, extra: dict[str, object]) -> None:
    parts = _inspect_parts(path)
    mark_complete(
        path,
        {
            "metadata_version": 1,
            "stage_name": "zinc-subset",
            "source": "zinc",
            "config_hash": settings_hash,
            "parts": parts,
            "chunks": len(parts),
            "records": sum(int(part["rows"]) for part in parts),
            **extra,
        },
    )


def _sample_tranche(task: tuple) -> dict[str, object]:
    input_path, destination, fractions, seed, chunk_size, settings_hash, fingerprint = (
        task
    )
    temp = destination.with_name(destination.name + ".tmp")
    if temp.exists():
        shutil.rmtree(temp)
    temp.mkdir(parents=True)
    started = time.monotonic()
    writers = {
        name: ChunkedParquetWriter(temp / name, chunk_size=chunk_size)
        for name in fractions
    }
    thresholds = {
        name: int(Decimal(value) * (1 << 64)) for name, value in fractions.items()
    }
    scanned = 0
    selected = {name: 0 for name in fractions}
    last_report = started
    emit_progress(
        "tranche_start",
        tranche=input_path.name,
        pid=os.getpid(),
        scanned=0,
        selected=dict(selected),
    )
    for record in tranche_records(input_path):
        scanned += 1
        value = zinc_hash(record.source_original_id, seed)
        for name, threshold in thresholds.items():
            if value < threshold:
                writers[name].write(record)
                selected[name] += 1
        if (
            scanned % 1000 == 0
            and time.monotonic() - last_report >= progress_interval()
        ):
            elapsed = time.monotonic() - started
            emit_progress(
                "tranche_progress",
                tranche=input_path.name,
                pid=os.getpid(),
                scanned=scanned,
                selected=dict(selected),
                elapsed_seconds=elapsed,
                records_per_second=scanned / elapsed,
            )
            last_report = time.monotonic()
    for name, writer in writers.items():
        _, selected[name], _ = writer.close()
        _complete(
            temp / name, settings_hash, {"fraction": fractions[name], "seed": seed}
        )
    if artifact_fingerprint(input_path) != fingerprint:
        raise ValueError(f"ZINC input changed while sampling: {input_path}")
    result = {
        "scanned": scanned,
        "selected": selected,
        "seconds": time.monotonic() - started,
    }
    (temp / "tranche.json").write_text(json.dumps(result, sort_keys=True))
    temp.rename(destination)
    emit_progress(
        "tranche_complete", tranche=input_path.name, pid=os.getpid(), **result
    )
    return result


def _run_zinc_subset(
    config_path: str,
    *,
    force: bool = False,
    progress: bool = True,
    workers: int | None = None,
    event_queue: object = None,
) -> dict[str, object]:
    """Prepare all fractions in one scan and publish reusable raw artifacts."""
    config = load_subset_config(config_path)
    worker_count = workers if workers is not None else config.workers
    if worker_count <= 0:
        raise ValueError("workers must be positive")
    inputs = zinc_input_paths(config.input_path)
    if any(path.is_dir() for path in inputs):
        raise ValueError("Subset preparation requires original TSV tranches")
    output = config.output_dir
    if (
        output == config.input_path
        or output in config.input_path.parents
        or config.input_path in output.parents
    ):
        raise ValueError("Subset output must be separate from the input dataset")
    emit_progress(
        "run_start",
        total_tranches=len(inputs),
        workers=worker_count,
        pid=os.getpid(),
        input_path=str(config.input_path),
        output_dir=str(output),
        fractions=config.fractions,
        seed=config.seed,
    )
    inventory = {str(path): artifact_fingerprint(path) for path in inputs}
    settings = {
        "algorithm": ALGORITHM,
        "seed": config.seed,
        "fractions": config.fractions,
        "inputs": inventory,
    }
    settings_hash = hashlib.sha256(
        json.dumps(settings, sort_keys=True).encode()
    ).hexdigest()
    manifest_path = output / "sampling.json"
    if output.exists():
        if not manifest_path.exists():
            raise ValueError(f"Refusing unmanaged output directory: {output}")
        if force:
            shutil.rmtree(output)
        elif not config.resume or json.loads(manifest_path.read_text()) != settings:
            raise ValueError(
                "Subset settings/inputs changed or resume disabled; rebuild with --force"
            )
    output.mkdir(parents=True, exist_ok=True)
    manifest_temp = output / ".sampling.json.tmp"
    manifest_temp.write_text(json.dumps(settings, sort_keys=True, indent=2) + "\n")
    manifest_temp.replace(manifest_path)
    work = output / "tranches"
    work.mkdir(exist_ok=True)
    tasks = []
    results = {}
    started = time.monotonic()
    for path in inputs:
        destination = work / path.stem
        if destination.exists():
            for name in config.fractions:
                metadata = validate_artifact(
                    destination / name, stage_name="zinc-subset"
                )
                if metadata["config_hash"] != settings_hash:
                    raise ValueError(f"Stale tranche: {destination}")
            results[path.name] = json.loads((destination / "tranche.json").read_text())
            emit_progress("tranche_resumed", tranche=path.name, **results[path.name])
        else:
            tasks.append(
                (
                    path,
                    destination,
                    config.fractions,
                    config.seed,
                    config.chunk_size,
                    settings_hash,
                    inventory[str(path)],
                )
            )
    if worker_count == 1:
        for task in tqdm(tasks, disable=not progress, desc="ZINC tranches"):
            results[task[0].name] = _sample_tranche(task)
    elif tasks:
        with ProcessPoolExecutor(
            max_workers=worker_count,
            mp_context=multiprocessing.get_context("spawn"),
            initializer=initialize_progress,
            initargs=(event_queue, config.log_interval_seconds),
        ) as pool:
            futures = {
                pool.submit(_sample_tranche, task): task[0].name for task in tasks
            }
            for future in tqdm(
                as_completed(futures),
                total=len(tasks),
                disable=not progress,
                desc="ZINC tranches",
            ):
                name = futures[future]
                try:
                    results[name] = future.result()
                except BaseException:
                    emit_progress(
                        "tranche_failed", tranche=name, error=traceback.format_exc()
                    )
                    for pending in futures:
                        pending.cancel()
                    raise
    if inventory != {
        str(path): artifact_fingerprint(path)
        for path in zinc_input_paths(config.input_path)
    }:
        raise ValueError("ZINC input inventory changed during sampling")
    for name in config.fractions:
        emit_progress("subset_publication", subset=name)
        final = output / name
        if final.exists():
            metadata = validate_artifact(final, stage_name="zinc-subset")
            if metadata["config_hash"] != settings_hash:
                raise ValueError(f"Stale subset: {final}")
            continue
        temp = output / f".{name}.tmp"
        if temp.exists():
            shutil.rmtree(temp)
        temp.mkdir()
        index = 0
        for path in inputs:
            for part in sorted((work / path.stem / name).glob("part-*.parquet")):
                os.link(part, temp / f"part-{index:06d}.parquet")
                index += 1
        _complete(
            temp,
            settings_hash,
            {**settings, "fraction": config.fractions[name], "tranches": results},
        )
        validate_artifact(temp, stage_name="zinc-subset")
        temp.rename(final)
    scanned = sum(int(result["scanned"]) for result in results.values())
    seconds = time.monotonic() - started
    newly_scanned = sum(int(results[task[0].name]["scanned"]) for task in tasks)
    summary = {
        "scanned": scanned,
        "newly_scanned": newly_scanned,
        "tranches": results,
        "seconds": seconds,
        "records_per_second": newly_scanned / max(seconds, 1e-9),
        "selected": {
            name: sum(result["selected"][name] for result in results.values())
            for name in config.fractions
        },
    }
    temp_summary = output / ".summary.json.tmp"
    temp_summary.write_text(json.dumps(summary, indent=2, sort_keys=True) + "\n")
    temp_summary.replace(output / "summary.json")
    return summary


def run_zinc_subset(
    config_path: str,
    *,
    force: bool = False,
    progress: bool = True,
    workers: int | None = None,
) -> dict[str, object]:
    """Run sampling with persistent parent-owned logs, including on failure."""
    config = load_subset_config(config_path)
    log_dir = config.log_dir or config.output_dir.with_name(
        config.output_dir.name + "_run"
    )
    if (
        log_dir == config.output_dir
        or config.output_dir in log_dir.parents
        or log_dir == config.input_path
        or config.input_path in log_dir.parents
    ):
        raise ValueError("log_dir must be outside sampler output and input directories")
    queue = multiprocessing.get_context("spawn").Queue()
    monitor = ProgressLog(log_dir, queue, config.estimated_records)
    initialize_progress(queue, config.log_interval_seconds)
    try:
        result = _run_zinc_subset(
            config_path,
            force=force,
            progress=progress,
            workers=workers,
            event_queue=queue,
        )
        emit_progress("run_complete", summary=result)
        return result
    except BaseException:
        emit_progress("run_failed", error=traceback.format_exc())
        raise
    finally:
        monitor.close()
        initialize_progress(None, 30.0)
        queue.close()
        queue.join_thread()
