# Pipeline Stage: Report

The report command generates human-readable summaries from completed stage artifacts and
stage JSON summaries. It can also be run automatically at the end of `cumar run`.

## Command

```bash
uv run cumar report --config configs/pipeline_smoke.yaml
```

`uv run cumar run --config ...` runs report generation after export.

## Inputs

Reports read whichever completed artifacts are available under `run.output_dir`,
including:

```text
standardized/{source}.parquet
merged/curated_deduplicated.parquet
curated/curated_annotated.parquet
curated/curated_all.parquet
curated/rejected.parquet
curated/curated_split.parquet
manifest.json
reports/stages/*.json
```

Relevant config section:

```yaml
reporting:
  mode: quick
  descriptor_sample_limit: 10000
  quick_descriptor_records: 10000
  scaffold_top_k: 100
```

Supported report modes are `quick`, `standard`, and `full`.

## Outputs

```text
{run.output_dir}/reports/filter_report.md
{run.output_dir}/reports/source_composition.md
{run.output_dir}/reports/descriptor_distributions.md
{run.output_dir}/reports/scaffold_diversity.md
{run.output_dir}/reports/deduplication_report.md
{run.output_dir}/reports/sampling_report.md
{run.output_dir}/reports/pipeline_report.md
{run.output_dir}/reports/pipeline_report.html
```

## Quick Mode

Quick mode prefers stage JSON summaries and bounded Parquet scans. It is the preferred
mode for large 50M-scale runs because exact descriptor and scaffold reports can be full
data jobs.

## Standard And Full Modes

Standard and full modes compute more summaries directly from molecule artifacts. They are
useful for smaller runs and final audits but can consume substantially more time and
memory on very large datasets.

## Contents

Reports cover:

- standardization status and failure reasons;
- filter status and rejection reasons;
- source composition before and after curation;
- descriptor distributions;
- scaffold diversity and dominant scaffolds;
- deduplication counts;
- sampling and split counts;
- manifest and stage telemetry.
