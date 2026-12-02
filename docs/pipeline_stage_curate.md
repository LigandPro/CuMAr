# Pipeline Stage: Curate

The curation stage applies global chemistry filters, writes rejected records with
reasons, and applies configured scaffold/source sampling to accepted records.

## Command

```bash
uv run cumar curate --config configs/pipeline_smoke.yaml
```

## Inputs

```text
{run.output_dir}/curated/curated_annotated.parquet
```

Relevant config sections:

- `filters`
- `sampling.target_size`
- `sampling.take_all_sources`
- `sampling.source_shares`
- `sampling.scaffold_caps`
- `sampling.strict_source_shares`
- `sampling.seed`
- `curation.rejected_record_columns`
- `execution.duckdb_temp_dir`
- `execution.duckdb_memory_limit`
- `execution.duckdb_threads`

## Filtering

Filtering uses `src/cumar/curation/filters.py`. It validates allowed elements,
descriptor bounds from the active descriptor config, annotation completeness, and hard
alert settings.

Current policy:

- records missing active bounded descriptor metadata are rejected;
- enabled descriptors with both bounds set to `null` are not hard filters;
- disabled descriptors are ignored by curation;
- records missing required alert flags are rejected when the corresponding hard filter
  is enabled;
- reactive and unstable groups are hard filters when configured;
- PAINS are tagged but not rejected by default;
- filter status and reason are stored on rejected records.

## Sampling

Accepted records are written to a temporary artifact with deterministic helper columns:

```text
sampling_rank
source_key
scaffold_key
```

If scaffold caps or `sampling.target_size` are configured, the stage uses DuckDB-backed
sampling from `src/cumar/curation/sampling_duckdb.py`. Sampling applies
per-primary-source scaffold caps, then selects all records from
`sampling.take_all_sources`, then fills remaining target-size slots with deterministic
source-share selection. Source-share and take-all keys match `primary_source`
case-insensitively; broad source-group aliases are not yet implemented.

If no scaffold caps and no target size are configured, the accepted temporary artifact is
published directly.

## Outputs

```text
{run.output_dir}/curated/curated_all.parquet
{run.output_dir}/curated/rejected.parquet
{run.output_dir}/reports/stages/curate.json
```

`curated_all.parquet` contains sampled accepted records. `rejected.parquet` contains only
the columns configured by `curation.rejected_record_columns`.

## Resume Behavior

The accepted and rejected outputs must be complete together. If only one output can be
resumed, the stage raises and asks for a forced rebuild.

## Metrics

Metrics include annotated count, filtered accepted/rejected counts, final curated count,
rejected count, rejection summaries, sampling summaries, DuckDB settings, chunk counts,
and telemetry.
