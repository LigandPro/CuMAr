"""HTML report writer."""

from __future__ import annotations

from html import escape
from pathlib import Path


def write_html_report(report: dict[str, object], path: str | Path) -> Path:
    """Write an HTML report."""

    output_path = Path(path)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    sections = [
        "<!doctype html>",
        "<html lang=\"en\">",
        "<head>",
        "<meta charset=\"utf-8\">",
        "<meta name=\"viewport\" content=\"width=device-width, initial-scale=1\">",
        "<title>CuMAr Pipeline Report</title>",
        "<style>",
        _STYLE,
        "</style>",
        "</head>",
        "<body>",
        "<main>",
        "<header class=\"page-header\">",
        "<div>",
        "<p class=\"eyebrow\">CuMAr dataset curation</p>",
        "<h1>Pipeline Report</h1>",
        f"<p class=\"subtle\">Run: {escape(str(report.get('run', 'unknown')))}</p>",
        "</div>",
        "</header>",
    ]
    sections.append(_overview(report))
    sections.append(_wall_time_section(_as_dict(report.get("time_report"))))
    sections.append(_stage_section(_as_dict(report.get("stages"))))
    sections.append(_rejection_section(report))
    sections.append(_composition_section(report))
    sections.append(_scaffold_section(_as_dict(report.get("scaffold_diversity"))))
    sections.append(_descriptor_section(_as_dict(report.get("descriptor_distributions"))))
    sections.append(_artifact_section(report))
    sections.extend(["</main>", "</body>", "</html>"])
    output_path.write_text("\n".join(sections) + "\n", encoding="utf-8")
    return output_path


def _overview(report: dict[str, object]) -> str:
    manifest = _as_dict(report.get("manifest"))
    counts = _as_dict(manifest.get("counts"))
    sampling = _as_dict(report.get("sampling_report"))
    deduplication = _as_dict(report.get("deduplication_report"))
    filter_report = _as_dict(report.get("filter_report"))
    curation_summary = _as_dict(filter_report.get("curation_rejection_summary"))
    cards = {
        "Metadata records": counts.get("metadata_records", 0),
        "Curated records": sampling.get("curated_records", 0),
        "Rejected by curation": curation_summary.get("total_rejected", 0),
        "Deduplicated records": deduplication.get("deduplicated_records", 0),
    }
    return _section(
        "Overview",
        "<div class=\"cards\">" + "".join(
            f"<article class=\"card\"><span>{escape(label)}</span><strong>{_fmt(value)}</strong></article>"
            for label, value in cards.items()
        ) + "</div>",
    )


def _wall_time_section(time_report: dict[str, object]) -> str:
    stages = time_report.get("stages")
    if not isinstance(stages, list) or not stages:
        return _section("Wall Time", "<p class=\"subtle\">No stage timing data available.</p>")

    rows = []
    for item in stages:
        row = _as_dict(item)
        rows.append(
            "<tr>"
            f"<td>{escape(str(row.get('stage', '')))}</td>"
            f"<td>{escape(str(row.get('wall_time', '')))}</td>"
            f"<td>{_fmt(row.get('wall_time_seconds', 0))}</td>"
            f"<td>{_fmt(row.get('throughput_records', ''))}</td>"
            f"<td>{_fmt(row.get('records_per_second', ''))}</td>"
            f"<td>{_fmt(row.get('resumed', ''))}</td>"
            "</tr>"
        )
    total = (
        "<p><strong>Total measured stage time:</strong> "
        f"{escape(str(time_report.get('total_wall_time', '00:00:00')))} "
        f"({_fmt(time_report.get('total_wall_time_seconds', 0))} seconds)</p>"
    )
    table = (
        "<table><thead><tr><th>Stage</th><th>Wall Time</th>"
        "<th>Seconds</th><th>Records</th><th>Records/sec</th><th>Resumed</th>"
        f"</tr></thead><tbody>{''.join(rows)}</tbody></table>"
    )
    return _section("Wall Time", total + table)


def _stage_section(stages: dict[str, object]) -> str:
    if not stages:
        return _section("Pipeline Stages", "<p class=\"subtle\">No stage summaries found.</p>")
    order = ("ingest", "standardize", "deduplicate", "annotate", "curate", "split", "export")
    rows = []
    for stage_name in order:
        stage = _as_dict(stages.get(stage_name))
        if not stage:
            continue
        metrics = _as_dict(stage.get("metrics"))
        outputs = stage.get("output_paths") or []
        rows.append(
            "<article class=\"stage\">"
            f"<h3>{escape(stage_name.title())}</h3>"
            f"{_metric_grid(metrics)}"
            f"{_path_list(outputs)}"
            "</article>"
        )
    return _section("Pipeline Stages", "<div class=\"stage-grid\">" + "".join(rows) + "</div>")


def _rejection_section(report: dict[str, object]) -> str:
    filter_report = _as_dict(report.get("filter_report"))
    curation = _as_dict(filter_report.get("curation_rejection_summary"))
    standardization = _as_dict(filter_report.get("standardization_rejection_summary"))
    if not curation and not standardization:
        return _section(
            "Rejection Statistics",
            "<p class=\"subtle\">No rejection summary available.</p>",
        )

    parts = [
        "<div class=\"two-column\">",
        "<article>",
        "<h3>Curation Rejections</h3>",
        _metric_grid(
            {
                "total_rejected": curation.get("total_rejected", 0),
                **_as_dict(curation.get("by_category")),
            }
        ),
        "<h4>Reasons</h4>",
        _table(_as_dict(curation.get("by_reason"))),
        "<h4>Descriptor filters</h4>",
        _table(_as_dict(curation.get("descriptor_filters"))),
        "<h4>Structural alert filters</h4>",
        _table(_as_dict(curation.get("structural_alert_filters"))),
        "<h4>Allowed element filter</h4>",
        _allowed_elements(_as_dict(curation.get("allowed_element_filter"))),
        "</article>",
        "<article>",
        "<h3>Standardization Failures</h3>",
        _metric_grid({"total_rejected": standardization.get("total_rejected", 0)}),
        _table(_as_dict(standardization.get("by_reason"))),
        "</article>",
        "</div>",
    ]
    return _section("Rejection Statistics", "".join(parts))


def _composition_section(report: dict[str, object]) -> str:
    source = _as_dict(report.get("source_composition"))
    sampling = _as_dict(report.get("sampling_report"))
    return _section(
        "Composition",
        "<div class=\"two-column\">"
        "<article><h3>Sources</h3>"
        f"<h4>Standardized by source</h4>{_table(_as_dict(source.get('standardized_by_source')))}"
        f"<h4>Curated by primary source</h4>{_table(_as_dict(source.get('curated_by_primary_source')))}"
        "</article>"
        "<article><h3>Splits</h3>"
        f"{_table(_as_dict(sampling.get('split_counts') or source.get('split_counts')))}"
        "</article>"
        "</div>",
    )


def _scaffold_section(scaffold: dict[str, object]) -> str:
    if not scaffold:
        return ""
    top = scaffold.get("top_10_scaffolds") or []
    rows = []
    if isinstance(top, list):
        for item in top:
            entry = _as_dict(item)
            rows.append(
                "<tr>"
                f"<td><code>{escape(str(entry.get('scaffold', '')))}</code></td>"
                f"<td>{_fmt(entry.get('count', 0))}</td>"
                f"<td>{_fmt_pct(entry.get('fraction', 0))}</td>"
                "</tr>"
            )
    body = (
        _metric_grid(
            {
                "molecule_count": scaffold.get("molecule_count", 0),
                "unique_scaffolds": scaffold.get("unique_scaffolds", 0),
                "scaffold_molecule_ratio": scaffold.get("scaffold_molecule_ratio", 0),
                "scaffold_entropy": scaffold.get("scaffold_entropy", 0),
                "fraction_in_top_100_scaffolds": scaffold.get("fraction_in_top_100_scaffolds", 0),
            }
        )
        + "<h3>Top 10 Scaffolds</h3>"
        + "<table><thead><tr><th>Scaffold</th><th>Count</th><th>Fraction</th></tr></thead>"
        + f"<tbody>{''.join(rows)}</tbody></table>"
    )
    return _section("Scaffold Diversity", body)


def _descriptor_section(distributions: dict[str, object]) -> str:
    if not distributions:
        return ""
    rows = []
    for name, raw_summary in distributions.items():
        summary = _as_dict(raw_summary)
        rows.append(
            "<tr>"
            f"<td>{escape(name)}</td>"
            f"<td>{_fmt(summary.get('count', 0))}</td>"
            f"<td>{_fmt(summary.get('min', 0))}</td>"
            f"<td>{_fmt(summary.get('median', 0))}</td>"
            f"<td>{_fmt(summary.get('mean', 0))}</td>"
            f"<td>{_fmt(summary.get('max', 0))}</td>"
            "</tr>"
        )
    return _section(
        "Descriptor Distributions",
        "<table><thead><tr><th>Descriptor</th><th>N</th><th>Min</th>"
        "<th>Median</th><th>Mean</th><th>Max</th></tr></thead>"
        f"<tbody>{''.join(rows)}</tbody></table>",
    )


def _artifact_section(report: dict[str, object]) -> str:
    manifest = _as_dict(report.get("manifest"))
    files = _as_dict(manifest.get("files"))
    reports = report.get("reports") or []
    output_dir = report.get("output_dir", "")
    body = (
        f"<p><strong>Output directory:</strong> <code>{escape(str(output_dir))}</code></p>"
        "<h3>Exported Files</h3>"
        f"{_path_table(files)}"
        "<h3>Report Files</h3>"
        f"{_simple_list(reports)}"
    )
    return _section("Artifacts", body)


def _section(title: str, body: str) -> str:
    if not body:
        return ""
    return f"<section><h2>{escape(title)}</h2>{body}</section>"


def _metric_grid(metrics: dict[str, object]) -> str:
    if not metrics:
        return "<p class=\"subtle\">No metrics available.</p>"
    simple_metrics = {
        key: value
        for key, value in metrics.items()
        if not isinstance(value, dict | list | tuple)
    }
    if not simple_metrics:
        return "<p class=\"subtle\">Nested metrics shown below.</p>"
    return "<div class=\"metrics\">" + "".join(
        f"<div><span>{escape(str(key).replace('_', ' '))}</span><strong>{_fmt(value)}</strong></div>"
        for key, value in sorted(simple_metrics.items())
    ) + "</div>"


def _table(values: dict[str, object]) -> str:
    if not values:
        return "<p class=\"subtle\">None.</p>"
    rows = "".join(
        f"<tr><td>{escape(str(key))}</td><td>{_fmt(value)}</td></tr>"
        for key, value in sorted(values.items())
    )
    return f"<table><thead><tr><th>Item</th><th>Count</th></tr></thead><tbody>{rows}</tbody></table>"


def _allowed_elements(summary: dict[str, object]) -> str:
    return (
        _metric_grid({"total": summary.get("total", 0)})
        + _table(_as_dict(summary.get("disallowed_elements")))
    )


def _path_list(paths: object) -> str:
    if not isinstance(paths, list | tuple) or not paths:
        return ""
    return "<details><summary>Outputs</summary>" + _simple_list(paths) + "</details>"


def _path_table(paths: dict[str, object]) -> str:
    if not paths:
        return "<p class=\"subtle\">No exported files listed.</p>"
    rows = "".join(
        f"<tr><td>{escape(str(name))}</td><td><code>{escape(str(path))}</code></td></tr>"
        for name, path in sorted(paths.items())
    )
    return f"<table><thead><tr><th>Name</th><th>Path</th></tr></thead><tbody>{rows}</tbody></table>"


def _simple_list(items: object) -> str:
    if not isinstance(items, list | tuple) or not items:
        return "<p class=\"subtle\">None.</p>"
    return "<ul>" + "".join(f"<li><code>{escape(str(item))}</code></li>" for item in items) + "</ul>"


def _as_dict(value: object) -> dict[str, object]:
    if isinstance(value, dict):
        return value
    return {}


def _fmt(value: object) -> str:
    if isinstance(value, float):
        return f"{value:,.4g}"
    if isinstance(value, int):
        return f"{value:,}"
    return escape(str(value))


def _fmt_pct(value: object) -> str:
    if isinstance(value, int | float):
        return f"{value * 100:.2f}%"
    return escape(str(value))


_STYLE = """
:root {
  color-scheme: light;
  --bg: #f6f7f9;
  --panel: #ffffff;
  --text: #18202a;
  --muted: #617083;
  --line: #d9e0e8;
  --accent: #0f766e;
  --accent-soft: #e6f4f1;
}
* { box-sizing: border-box; }
body {
  margin: 0;
  background: var(--bg);
  color: var(--text);
  font: 14px/1.5 system-ui, -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif;
}
main { width: min(1180px, calc(100% - 32px)); margin: 0 auto 48px; }
.page-header {
  padding: 32px 0 18px;
  border-bottom: 1px solid var(--line);
  margin-bottom: 20px;
}
.eyebrow {
  margin: 0 0 4px;
  color: var(--accent);
  font-weight: 700;
  text-transform: uppercase;
  font-size: 12px;
  letter-spacing: .04em;
}
h1 { margin: 0; font-size: 34px; line-height: 1.1; }
h2 { margin: 0 0 14px; font-size: 22px; }
h3 { margin: 0 0 10px; font-size: 16px; }
h4 { margin: 16px 0 8px; font-size: 13px; color: var(--muted); text-transform: uppercase; }
section {
  background: var(--panel);
  border: 1px solid var(--line);
  border-radius: 8px;
  padding: 18px;
  margin: 16px 0;
}
.subtle { color: var(--muted); margin: 4px 0; }
.cards, .metrics {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(160px, 1fr));
  gap: 10px;
}
.card, .metrics div {
  border: 1px solid var(--line);
  border-radius: 8px;
  padding: 12px;
  background: #fbfcfd;
}
.card span, .metrics span {
  display: block;
  color: var(--muted);
  font-size: 12px;
  text-transform: capitalize;
}
.card strong, .metrics strong {
  display: block;
  margin-top: 4px;
  font-size: 20px;
}
.stage-grid {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(280px, 1fr));
  gap: 12px;
}
.stage, .two-column article {
  border: 1px solid var(--line);
  border-radius: 8px;
  padding: 14px;
  background: #fbfcfd;
}
.two-column {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(300px, 1fr));
  gap: 14px;
}
table {
  width: 100%;
  border-collapse: collapse;
  margin-top: 8px;
}
th, td {
  border-bottom: 1px solid var(--line);
  padding: 8px 6px;
  text-align: left;
  vertical-align: top;
}
th { color: var(--muted); font-size: 12px; text-transform: uppercase; }
code {
  background: var(--accent-soft);
  color: #164e46;
  border-radius: 4px;
  padding: 1px 4px;
  overflow-wrap: anywhere;
}
details { margin-top: 12px; }
summary { color: var(--accent); cursor: pointer; font-weight: 650; }
ul { margin: 8px 0 0; padding-left: 20px; }
"""
