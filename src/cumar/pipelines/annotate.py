"""Feature annotation pipeline stage."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import replace
from typing import Any

from rdkit import Chem

from cumar.chemistry.alerts import (
    alert_summary_descriptor_extras,
    detect_alert_summary,
    prewarm_alert_rules,
)
from cumar.chemistry.descriptors import (
    calculate_descriptors,
)
from cumar.chemistry.scaffolds import bemis_murcko_scaffold, generic_scaffold
from cumar.config import DescriptorConfig, FilterConfig, PipelineConfig
from cumar.execution import parallel_batch_records
from cumar.io.readers import iter_curated_parquet
from cumar.pipelines._common import (
    annotated_path,
    config_from_path,
    deduplicated_path,
    prepare_output_path,
    progress_bar,
    stage_started_at,
    write_chunked_artifact,
    worker_count,
    write_stage_summary,
)
from cumar.schemas import CuratedMoleculeRecord, StageResult

_WORKER_FILTER_CONFIG: FilterConfig | None = None
_WORKER_DESCRIPTOR_CONFIG: DescriptorConfig | None = None


def run_annotation(
    config_path: str,
    *,
    force: bool | None = None,
    progress: bool | None = None,
    workers: int | None = None,
) -> StageResult:
    """Run descriptor, scaffold, and alert annotation."""

    started_at = stage_started_at()
    config = config_from_path(config_path, force=force, progress=progress, workers=workers)
    path = annotated_path(config)
    input_path = deduplicated_path(config)
    if not prepare_output_path(
        path,
        config,
        stage_name="annotate",
        upstream_paths=(input_path,),
    ):
        return write_stage_summary(config, StageResult(
            stage_name="annotate",
            output_paths=(path,),
            metrics={
                "resumed": True,
                "_started_at": started_at,
                "_input_paths": (input_path,),
            },
        ))

    annotated = _annotated_records(
        iter_curated_parquet(input_path),
        config,
        config.filters,
        config.descriptors,
        batch_size=config.execution.batch_size,
        workers=worker_count(config),
    )
    annotated = progress_bar(annotated, config, desc="annotate")
    _, record_count, chunk_count = write_chunked_artifact(
        annotated,
        path,
        config,
        stage_name="annotate",
        upstream_paths=(input_path,),
    )
    return write_stage_summary(config, StageResult(
        stage_name="annotate",
        output_paths=(path,),
        metrics={
            "annotated_records": record_count,
            "annotated_chunks": chunk_count,
            "_started_at": started_at,
            "_throughput_records": record_count,
            "_input_paths": (input_path,),
        },
    ))


def _annotated_records(
    records: Iterable[CuratedMoleculeRecord],
    pipeline_config: PipelineConfig,
    filter_config: FilterConfig,
    descriptor_config: DescriptorConfig,
    *,
    batch_size: int,
    workers: int,
) -> Iterable[CuratedMoleculeRecord]:
    yield from parallel_batch_records(
        records,
        _annotate_batch,
        config=pipeline_config,
        batch_size=batch_size,
        workers=workers,
        initializer=_initialize_annotation_worker,
        initargs=(filter_config, descriptor_config),
    )


def _initialize_annotation_worker(
    filter_config: FilterConfig,
    descriptor_config: DescriptorConfig,
) -> None:
    """Initialize process-local annotation settings and RDKit alert catalogs."""

    global _WORKER_DESCRIPTOR_CONFIG, _WORKER_FILTER_CONFIG
    _WORKER_FILTER_CONFIG = filter_config
    _WORKER_DESCRIPTOR_CONFIG = descriptor_config
    prewarm_alert_rules(filter_config)


def _annotate_batch(
    records: list[CuratedMoleculeRecord],
) -> list[CuratedMoleculeRecord]:
    filter_config = _active_filter_config()
    descriptor_config = _active_descriptor_config()
    return [
        _annotate_record(record, filter_config, descriptor_config)
        for record in records
    ]


def _active_filter_config() -> FilterConfig:
    if _WORKER_FILTER_CONFIG is None:
        raise RuntimeError("Annotation worker was not initialized")
    return _WORKER_FILTER_CONFIG


def _active_descriptor_config() -> DescriptorConfig:
    if _WORKER_DESCRIPTOR_CONFIG is None:
        raise RuntimeError("Annotation worker was not initialized")
    return _WORKER_DESCRIPTOR_CONFIG


def _annotate_record(
    record: CuratedMoleculeRecord,
    filter_config: FilterConfig,
    descriptor_config: DescriptorConfig,
) -> CuratedMoleculeRecord:
    try:
        molecule = Chem.MolFromSmiles(record.canonical_smiles, sanitize=True)
        if molecule is None:
            return replace(record, descriptors={"annotation_status": "parse_failure"})

        allowed = set(filter_config.allowed_elements)
        disallowed_elements = sorted(
            {
                atom.GetSymbol()
                for atom in molecule.GetAtoms()
                if atom.GetSymbol() not in allowed
            }
        )
        alert_summary = detect_alert_summary(molecule, filter_config)
        alert_flags = alert_summary.flags

        descriptors: dict[str, Any] = {
            **calculate_descriptors(molecule, descriptor_config.active_names),
            "has_pains": alert_flags.has_pains,
            "has_reactive_alert": alert_flags.has_reactive_alert,
            "has_toxicophore_alert": alert_flags.has_toxicophore_alert,
            "has_unstable_group": alert_flags.has_unstable_group,
            "annotation_status": "ok",
            "disallowed_elements": ",".join(disallowed_elements),
        }
        if filter_config.emit_alert_metadata:
            descriptors.update(alert_summary_descriptor_extras(alert_summary))
        return replace(
            record,
            bemis_murcko_scaffold=bemis_murcko_scaffold(molecule),
            generic_scaffold=generic_scaffold(molecule),
            descriptors=descriptors,
        )
    except Exception:
        return replace(record, descriptors={"annotation_status": "parse_failure"})
