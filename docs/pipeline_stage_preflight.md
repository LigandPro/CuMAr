# Pipeline Stage: Preflight

The preflight stage validates whether a configured run is safe to start. It does not
write molecule artifacts and is intended to fail early before a long curation job spends
time on missing sources or insufficient storage.

## Command

```bash
uv run cumar preflight --config configs/pipeline_smoke.yaml
```

`uv run cumar run --config ...` also runs preflight first when
`execution.preflight_enabled` is true.

## Inputs

Preflight reads only the YAML pipeline config. The relevant sections are:

- `run.output_dir`
- `execution.scratch_dir`
- `execution.duckdb_temp_dir`
- `execution.preflight_min_free_bytes`
- `execution.preflight_artifact_multiplier`
- enabled `sources`
- `sampling.target_size`

## Checks

For each enabled source, the stage records whether the configured path exists, its byte
size, and any source-level `metadata.max_records` cap.

For storage, the stage estimates curated output size from either the configured
`sampling.target_size` or the input source bytes. It multiplies that estimate by
`execution.preflight_artifact_multiplier`, then compares the required bytes with the free
space under the output, scratch, and DuckDB temp locations.

## Outputs

The stage writes only:

```text
{run.output_dir}/reports/stages/preflight.json
```

The summary includes:

- pass/fail status;
- missing source names, if any;
- source path existence and byte counts;
- estimated curated and temporary bytes;
- required and available free bytes;
- effective scratch and DuckDB temp settings;
- telemetry such as wall time and peak RSS.

## Failure Behavior

If any enabled source path is missing or the smallest relevant free-space value is below
the required threshold, the stage writes the JSON summary and raises `RuntimeError`.

## Notes

Preflight is a capacity guard, not a guarantee that a large run will finish. It cannot
predict exact RDKit failure rates, deduplication ratios, scaffold-cap reductions, or
DuckDB spill volume.
