"""Markdown report writer and report-stage entry point."""

from __future__ import annotations

import json
from pathlib import Path

from cumar.config import PipelineConfig, load_config
from cumar.io.readers import iter_curated_parquet, iter_standardized_parquet
from cumar.pipelines._common import (
    annotated_path,
    curated_path,
    deduplicated_path,
    enabled_sources,
    rejected_path,
    split_path,
    standardized_path,
)
from cumar.reports.counts import summarize_record_counts
from cumar.reports.distributions import (
    summarize_descriptor_distributions,
    summarize_descriptor_distributions_parquet,
)
from cumar.reports.html import write_html_report
from cumar.reports.scaffolds import (
    summarize_scaffold_diversity,
    summarize_scaffold_diversity_parquet,
)

STAGE_TIME_ORDER = (
    "preflight",
    "ingest",
    "standardize",
    "deduplicate",
    "annotate",
    "curate",
    "split",
    "export",
)
REPORT_FILES = (
    "filter_report.md",
    "source_composition.md",
    "descriptor_distributions.md",
    "scaffold_diversity.md",
    "deduplication_report.md",
    "sampling_report.md",
    "time_report.md",
)


def write_markdown_report(report: dict[str, object], path: str | Path) -> Path:
    """Write a Markdown report."""

    output_path = Path(path)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    lines = ["# CuMAr Pipeline Report", ""]
    for key, value in report.items():
        lines.extend([f"## {key}", "", _format_value(value), ""])
    output_path.write_text("\n".join(lines), encoding="utf-8")
    return output_path


def generate_reports(config_path: str) -> dict[str, Path]:
    """Generate all configured reports."""

    config = load_config(config_path)
    reports_dir = config.run.output_dir / "reports"
    reports_dir.mkdir(parents=True, exist_ok=True)
    manifest_path = config.run.output_dir / "manifest.json"
    manifest: dict[str, object] = {}
    if manifest_path.exists():
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    stages = _read_stage_summaries(reports_dir / "stages")
    time_report = build_time_report(stages)
    if config.reporting.mode == "quick":
        report_payloads = _quick_report_payloads(config, manifest, stages, time_report)
        return _write_report_payloads(report_payloads, reports_dir)

    standardized_summary = summarize_record_counts(_iter_standardized_outputs(config))
    deduplicated_summary = summarize_record_counts(
        _iter_curated_if_exists(deduplicated_path(config))
    )
    annotated_summary = summarize_record_counts(_iter_curated_if_exists(annotated_path(config)))
    curated_summary = summarize_record_counts(_iter_curated_if_exists(curated_path(config)))
    rejected_summary = summarize_record_counts(_iter_curated_if_exists(rejected_path(config)))
    split_summary = summarize_record_counts(_iter_curated_if_exists(split_path(config)))

    report_payloads: dict[str, dict[str, object]] = {
        "filter_report": {
            "standardization_status": standardized_summary["by_status"],
            "standardization_reasons": standardized_summary["by_reason"],
            "standardization_rejection_summary": standardized_summary["rejection_summary"],
            "filter_status": _merge_counts(
                curated_summary["by_status"],
                rejected_summary["by_status"],
            ),
            "filter_reasons": rejected_summary["by_reason"],
            "curation_rejection_summary": rejected_summary["rejection_summary"],
        },
        "source_composition": {
            "raw_sources": {
                source.name: str(source.path)
                for source in enabled_sources(config)
            },
            "standardized_by_source": standardized_summary["by_source"],
            "deduplicated_by_primary_source": deduplicated_summary["by_primary_source"],
            "curated_by_primary_source": curated_summary["by_primary_source"],
            "split_counts": split_summary["by_split"],
        },
        "descriptor_distributions": summarize_descriptor_distributions(
            _preferred_curated_iter(annotated_path(config), curated_path(config))
        ),
        "scaffold_diversity": summarize_scaffold_diversity(
            _preferred_curated_iter(curated_path(config), split_path(config))
        ),
        "deduplication_report": {
            "standardized_accepted": standardized_summary["by_status"].get("accepted", 0),
            "deduplicated_records": deduplicated_summary["total"],
            "deduplicated_by_primary_source": deduplicated_summary["by_primary_source"],
        },
        "sampling_report": {
            "annotated_records": annotated_summary["total"],
            "curated_records": curated_summary["total"],
            "rejected_records": rejected_summary["total"],
            "curation_rejection_summary": rejected_summary["rejection_summary"],
            "split_counts": split_summary["by_split"],
            "curation_stage_metrics": _stage_metrics(stages, "curate"),
            "split_stage_metrics": _stage_metrics(stages, "split"),
        },
        "time_report": time_report,
        "pipeline_report": {
            "run": config.run.name,
            "output_dir": str(config.run.output_dir),
            "manifest": manifest,
            "stages": stages,
            "time_report": time_report,
            "reports": list(REPORT_FILES),
        },
    }

    return _write_report_payloads(report_payloads, reports_dir)


def _write_report_payloads(
    report_payloads: dict[str, dict[str, object]],
    reports_dir: Path,
) -> dict[str, Path]:
    outputs: dict[str, Path] = {}
    for name, payload in report_payloads.items():
        outputs[f"{name}.md"] = write_markdown_report(payload, reports_dir / f"{name}.md")
    outputs["pipeline_report.html"] = write_html_report(
        {
            **report_payloads["pipeline_report"],
            "filter_report": report_payloads["filter_report"],
            "source_composition": report_payloads["source_composition"],
            "descriptor_distributions": report_payloads["descriptor_distributions"],
            "scaffold_diversity": report_payloads["scaffold_diversity"],
            "deduplication_report": report_payloads["deduplication_report"],
            "sampling_report": report_payloads["sampling_report"],
            "time_report": report_payloads["time_report"],
        },
        reports_dir / "pipeline_report.html",
    )
    return outputs


def _quick_report_payloads(
    config: PipelineConfig,
    manifest: dict[str, object],
    stages: dict[str, object],
    time_report: dict[str, object],
) -> dict[str, dict[str, object]]:
    standardized_summary = _quick_standardized_summary(stages)
    curated_summary = _quick_stage_count_summary(stages, "curate", "curated_records")
    rejected_summary = _quick_stage_count_summary(stages, "curate", "rejected_records")
    split_summary = _quick_split_summary(stages)
    descriptor_path = _preferred_existing_path(annotated_path(config), curated_path(config))
    scaffold_path = _preferred_existing_path(curated_path(config), split_path(config))

    return {
        "filter_report": {
            "standardization_status": standardized_summary["by_status"],
            "standardization_reasons": {},
            "standardization_rejection_summary": {},
            "filter_status": {
                "accepted": curated_summary["total"],
                "rejected": rejected_summary["total"],
            },
            "filter_reasons": {},
            "curation_rejection_summary": _stage_metric(
                stages,
                "curate",
                "rejection_summary",
                {},
            ),
            "report_mode": "quick",
        },
        "source_composition": {
            "raw_sources": {
                source.name: str(source.path)
                for source in enabled_sources(config)
            },
            "standardized_by_source": standardized_summary["by_source"],
            "deduplicated_by_primary_source": _stage_metric(
                stages,
                "deduplicate",
                "deduplicate.primary_source_counts",
                {},
            ),
            "curated_by_primary_source": _stage_metric(
                stages,
                "curate",
                "sampling_summary",
                {},
            ),
            "split_counts": split_summary["by_split"],
            "report_mode": "quick",
        },
        "descriptor_distributions": (
            summarize_descriptor_distributions_parquet(
                descriptor_path,
                sample_limit=config.reporting.descriptor_sample_limit,
                max_records=config.reporting.quick_descriptor_records,
            )
            if descriptor_path is not None
            else {}
        ),
        "scaffold_diversity": (
            summarize_scaffold_diversity_parquet(
                scaffold_path,
                execution=config.execution,
                mode="quick",
                top_k=config.reporting.scaffold_top_k,
            )
            if scaffold_path is not None
            else summarize_scaffold_diversity(())
        ),
        "deduplication_report": {
            "standardized_accepted": standardized_summary["by_status"].get("accepted", 0),
            "deduplicated_records": _stage_metric(
                stages,
                "deduplicate",
                "deduplicated_records",
                0,
            ),
            "report_mode": "quick",
        },
        "sampling_report": {
            "annotated_records": _stage_metric(stages, "annotate", "annotated_records", 0),
            "curated_records": curated_summary["total"],
            "rejected_records": rejected_summary["total"],
            "curation_rejection_summary": _stage_metric(
                stages,
                "curate",
                "rejection_summary",
                {},
            ),
            "split_counts": split_summary["by_split"],
            "curation_stage_metrics": _stage_metrics(stages, "curate"),
            "split_stage_metrics": _stage_metrics(stages, "split"),
            "report_mode": "quick",
        },
        "time_report": time_report,
        "pipeline_report": {
            "run": config.run.name,
            "output_dir": str(config.run.output_dir),
            "manifest": manifest,
            "stages": stages,
            "time_report": time_report,
            "report_mode": "quick",
            "reports": list(REPORT_FILES),
        },
    }


def build_time_report(stages: dict[str, object]) -> dict[str, object]:
    """Build a compact wall-time report from stage summary JSON payloads."""

    stage_rows: list[dict[str, object]] = []
    total_wall_time_seconds = 0.0
    for stage_name in _ordered_stage_names(stages):
        metrics = _stage_metrics(stages, stage_name)
        telemetry = _as_mapping(metrics.get("telemetry"))
        wall_time = telemetry.get("wall_time_seconds")
        if not isinstance(wall_time, int | float):
            continue
        wall_time_seconds = float(wall_time)
        total_wall_time_seconds += wall_time_seconds
        row: dict[str, object] = {
            "stage": stage_name,
            "wall_time_seconds": wall_time_seconds,
            "wall_time": _format_duration(wall_time_seconds),
        }
        throughput_records = telemetry.get("throughput_records")
        if isinstance(throughput_records, int | float):
            row["throughput_records"] = int(throughput_records)
        records_per_second = telemetry.get("records_per_second")
        if isinstance(records_per_second, int | float):
            row["records_per_second"] = float(records_per_second)
        if "resumed" in metrics:
            row["resumed"] = bool(metrics["resumed"])
        stage_rows.append(row)

    return {
        "total_wall_time_seconds": total_wall_time_seconds,
        "total_wall_time": _format_duration(total_wall_time_seconds),
        "stages": stage_rows,
    }


def _iter_standardized_outputs(config):
    for source in enabled_sources(config):
        path = standardized_path(config, source.name)
        if path.exists():
            yield from iter_standardized_parquet(path)


def _iter_curated_if_exists(path: Path):
    if not path.exists():
        return iter(())
    return iter_curated_parquet(path)


def _preferred_curated_iter(primary_path: Path, fallback_path: Path):
    if primary_path.exists():
        return iter_curated_parquet(primary_path)
    return _iter_curated_if_exists(fallback_path)


def _preferred_existing_path(primary_path: Path, fallback_path: Path) -> Path | None:
    if primary_path.exists():
        return primary_path
    if fallback_path.exists():
        return fallback_path
    return None


def _quick_standardized_summary(stages: dict[str, object]) -> dict[str, object]:
    metrics = _stage_metrics(stages, "standardize")
    by_source: dict[str, int] = {}
    accepted = 0
    failed = 0
    total = 0
    for key, value in metrics.items():
        if not isinstance(value, int):
            continue
        if key.endswith(".standardized_records"):
            source = key.removesuffix(".standardized_records")
            by_source[source] = value
            total += value
        elif key.endswith(".standardized_accepted"):
            accepted += value
        elif key.endswith(".standardized_failed"):
            failed += value
    return {
        "total": total,
        "by_source": dict(sorted(by_source.items())),
        "by_status": {
            "accepted": accepted,
            "failed": failed,
        },
    }


def _quick_stage_count_summary(
    stages: dict[str, object],
    stage_name: str,
    count_key: str,
) -> dict[str, object]:
    return {
        "total": int(_stage_metric(stages, stage_name, count_key, 0)),
        "by_source": {},
        "by_status": {},
        "by_primary_source": {},
        "by_split": {},
        "by_reason": {},
        "rejection_summary": _stage_metric(
            stages,
            stage_name,
            "rejection_summary",
            {},
        ),
    }


def _quick_split_summary(stages: dict[str, object]) -> dict[str, object]:
    metrics = _stage_metrics(stages, "split")
    split_counts = {
        key.removeprefix("split."): int(value)
        for key, value in metrics.items()
        if key.startswith("split.") and isinstance(value, int)
    }
    return {
        "total": sum(split_counts.values()),
        "by_split": dict(sorted(split_counts.items())),
    }


def _ordered_stage_names(stages: dict[str, object]) -> tuple[str, ...]:
    known = tuple(stage for stage in STAGE_TIME_ORDER if stage in stages)
    extra = tuple(sorted(set(stages) - set(STAGE_TIME_ORDER)))
    return (*known, *extra)


def _as_mapping(value: object) -> dict[str, object]:
    if isinstance(value, dict):
        return value
    return {}


def _format_duration(seconds: float) -> str:
    whole_seconds = max(0, int(round(seconds)))
    hours, remainder = divmod(whole_seconds, 3600)
    minutes, seconds = divmod(remainder, 60)
    return f"{hours:02d}:{minutes:02d}:{seconds:02d}"


def _merge_counts(*counts: object) -> dict[str, int]:
    merged: dict[str, int] = {}
    for count_mapping in counts:
        if not isinstance(count_mapping, dict):
            continue
        for key, value in count_mapping.items():
            merged[str(key)] = merged.get(str(key), 0) + int(value)
    return dict(sorted(merged.items()))


def _read_stage_summaries(stages_dir: Path) -> dict[str, object]:
    if not stages_dir.exists():
        return {}
    summaries: dict[str, object] = {}
    for path in sorted(stages_dir.glob("*.json")):
        summaries[path.stem] = json.loads(path.read_text(encoding="utf-8"))
    return summaries


def _stage_metrics(stages: dict[str, object], stage_name: str) -> dict[str, object]:
    stage = stages.get(stage_name)
    if not isinstance(stage, dict):
        return {}
    metrics = stage.get("metrics")
    if not isinstance(metrics, dict):
        return {}
    return metrics


def _stage_metric(
    stages: dict[str, object],
    stage_name: str,
    metric_name: str,
    default: object,
) -> object:
    return _stage_metrics(stages, stage_name).get(metric_name, default)


def _format_value(value: object) -> str:
    if isinstance(value, dict | list | tuple):
        return "```json\n" + json.dumps(value, indent=2, sort_keys=True) + "\n```"
    return str(value)
