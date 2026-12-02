"""MANGO-compatible export pipeline stage."""

from __future__ import annotations

from collections.abc import Iterable
from pathlib import Path
import shutil
import tempfile
from typing import TextIO

from cumar.config import PipelineConfig
from cumar.io.manifests import DatasetManifest, write_manifest
from cumar.io.readers import iter_curated_parquet
from cumar.io.writers import write_parquet_chunks
from cumar.pipelines._common import (
    artifact_metadata,
    config_from_path,
    mark_complete,
    manifest_path,
    metadata_path,
    prepare_output_path,
    progress_bar,
    publish_completed_dir,
    split_path,
    stage_started_at,
    temporary_artifact_dir,
    validate_artifact,
    write_stage_summary,
)
from cumar.schemas import CuratedMoleculeRecord, SplitName, StageResult


def run_export(
    config_path: str,
    *,
    force: bool | None = None,
    progress: bool | None = None,
    workers: int | None = None,
) -> StageResult:
    """Export final SMILES files, metadata, and manifest."""

    started_at = stage_started_at()
    config = config_from_path(config_path, force=force, progress=progress, workers=workers)
    metadata_output = metadata_path(config)
    input_path = split_path(config)
    should_write_metadata = prepare_output_path(
        metadata_output,
        config,
        stage_name="export_metadata",
        upstream_paths=(input_path,),
    )

    curated_dir = config.run.output_dir / "curated"
    split_files = {
        SplitName.TRAIN: curated_dir / "train.smi",
        SplitName.VALID_RANDOM: curated_dir / "valid_random.smi",
        SplitName.VALID_SCAFFOLD: curated_dir / "valid_scaffold.smi",
        SplitName.TEST: curated_dir / "test.smi",
        SplitName.TEST_RANDOM: curated_dir / "test_random.smi",
        SplitName.TEST_SCAFFOLD: curated_dir / "test_scaffold.smi",
    }
    if config.splitting.counts is not None:
        split_files = {split: path for split, path in split_files.items() if split == SplitName.TRAIN or config.splitting.counts.get(split.value, 0)}
    output_paths = [metadata_output]
    files = {"metadata": metadata_output}
    if should_write_metadata:
        metadata_count, metadata_chunks, split_counts = _write_metadata_and_split_smiles(
            progress_bar(iter_curated_parquet(input_path), config, desc="export"),
            metadata_output,
            split_files,
            config,
            input_path,
        )
    else:
        metadata = validate_artifact(
            metadata_output,
            config=config,
            stage_name="export_metadata",
            upstream_paths=(input_path,),
        )
        metadata_count = int(metadata["records"])
        metadata_chunks = int(metadata["chunks"])
        split_counts = _write_split_smiles_files(
            progress_bar(iter_curated_parquet(input_path), config, desc="export:smiles"),
            split_files,
            temp_dir=config.execution.scratch_dir,
        )
    counts: dict[str, int] = {
        "metadata_records": metadata_count,
        "metadata_chunks": metadata_chunks,
    }
    for split, path in split_files.items():
        if split_counts.get(split, 0) or split not in (SplitName.TEST, SplitName.TEST_RANDOM, SplitName.TEST_SCAFFOLD):
            output_paths.append(path)
            files[split.value] = path
            counts[split.value] = split_counts.get(split, 0)

    manifest = DatasetManifest(
        name=config.run.name,
        output_dir=config.run.output_dir,
        files=files,
        counts=counts,
        config_path=Path(config_path),
    )
    manifest_output = write_manifest(manifest, manifest_path(config))
    output_paths.append(manifest_output)
    return write_stage_summary(config, StageResult(
        stage_name="export",
        output_paths=tuple(output_paths),
        metrics={
            **counts,
            "_started_at": started_at,
            "_throughput_records": metadata_count,
            "_input_paths": (input_path,),
        },
    ))


def _write_metadata_and_split_smiles(
    records: Iterable[CuratedMoleculeRecord],
    metadata_output: Path,
    split_files: dict[SplitName, Path],
    config: PipelineConfig,
    input_path: Path,
) -> tuple[int, int, dict[SplitName, int]]:
    for path in split_files.values():
        path.parent.mkdir(parents=True, exist_ok=True)
    temp_metadata_path = temporary_artifact_dir(metadata_output, config)
    temp_split_paths, handles = _open_temporary_split_files(
        split_files,
        temp_dir=config.execution.scratch_dir,
    )
    counts = {split: 0 for split in split_files}
    try:
        metadata_records = _write_split_smiles_while_streaming(records, handles, counts)
        _, metadata_count, metadata_chunks = write_parquet_chunks(
            metadata_records,
            temp_metadata_path,
            chunk_size=config.execution.chunk_size,
        )
        _close_split_handles(handles)
        metadata = artifact_metadata(
            temp_metadata_path,
            config,
            stage_name="export_metadata",
            records=metadata_count,
            chunks=metadata_chunks,
            upstream_paths=(input_path,),
        )
        mark_complete(temp_metadata_path, metadata)
        validate_artifact(
            temp_metadata_path,
            config=config,
            stage_name="export_metadata",
            upstream_paths=(input_path,),
        )
        publish_completed_dir(temp_metadata_path, metadata_output)
        _publish_split_smiles_files(split_files, temp_split_paths, counts)
    except Exception:
        _close_split_handles(handles)
        _remove_temp_files(temp_split_paths.values())
        if temp_metadata_path.exists():
            shutil.rmtree(temp_metadata_path)
        raise
    return metadata_count, metadata_chunks, counts


def _write_split_smiles_while_streaming(
    records: Iterable[CuratedMoleculeRecord],
    handles: dict[SplitName, TextIO],
    counts: dict[SplitName, int],
) -> Iterable[CuratedMoleculeRecord]:
    for record in records:
        _write_record_to_split(record, handles, counts)
        yield record


def _write_split_smiles_files(
    records: Iterable[CuratedMoleculeRecord],
    split_files: dict[SplitName, Path],
    *,
    temp_dir: Path | None,
) -> dict[SplitName, int]:
    for path in split_files.values():
        path.parent.mkdir(parents=True, exist_ok=True)
    temp_paths, handles = _open_temporary_split_files(split_files, temp_dir=temp_dir)
    counts = {split: 0 for split in split_files}
    try:
        for record in records:
            _write_record_to_split(record, handles, counts)
        _close_split_handles(handles)
    except Exception:
        _close_split_handles(handles)
        _remove_temp_files(temp_paths.values())
        raise
    _publish_split_smiles_files(split_files, temp_paths, counts)
    return counts


def _write_record_to_split(
    record: CuratedMoleculeRecord,
    handles: dict[SplitName, TextIO],
    counts: dict[SplitName, int],
) -> None:
    if record.split is None:
        return
    handles[record.split].write(f"{record.canonical_smiles}\n")
    counts[record.split] += 1


def _open_temporary_split_files(
    split_files: dict[SplitName, Path],
    *,
    temp_dir: Path | None,
) -> tuple[dict[SplitName, Path], dict[SplitName, TextIO]]:
    active_temp_dir = temp_dir
    if active_temp_dir is not None:
        active_temp_dir.mkdir(parents=True, exist_ok=True)
    temp_paths: dict[SplitName, Path] = {}
    handles: dict[SplitName, TextIO] = {}
    for split, path in split_files.items():
        handle = tempfile.NamedTemporaryFile(
            "w",
            encoding="utf-8",
            delete=False,
            dir=active_temp_dir or path.parent,
            prefix=f".{path.name}.",
            suffix=".tmp",
        )
        temp_paths[split] = Path(handle.name)
        handles[split] = handle
    return temp_paths, handles


def _close_split_handles(handles: dict[SplitName, TextIO]) -> None:
    for handle in handles.values():
        if not handle.closed:
            handle.close()


def _remove_temp_files(paths: Iterable[Path]) -> None:
    for path in paths:
        path.unlink(missing_ok=True)


def _publish_split_smiles_files(
    split_files: dict[SplitName, Path],
    temp_paths: dict[SplitName, Path],
    counts: dict[SplitName, int],
) -> None:
    for split, path in split_files.items():
        temp_path = temp_paths[split]
        if split in (SplitName.TEST, SplitName.TEST_RANDOM, SplitName.TEST_SCAFFOLD) and counts[split] == 0:
            temp_path.unlink(missing_ok=True)
            path.unlink(missing_ok=True)
            continue
        _publish_split_file(temp_path, path)


def _publish_split_file(temp_path: Path, path: Path) -> None:
    try:
        temp_path.replace(path)
    except OSError:
        try:
            shutil.copy2(temp_path, path)
        except Exception:
            path.unlink(missing_ok=True)
            raise
        finally:
            temp_path.unlink(missing_ok=True)
