# Pipeline Stage: Ingest

The ingest stage reads source-specific raw molecule files and writes a common raw-record
schema. It preserves provenance and source metadata but deliberately avoids chemistry
standardization, filtering, canonicalization, deduplication, and splitting.

## Command

```bash
uv run cumar ingest --config configs/pipeline_smoke.yaml
```

## Inputs

The stage reads enabled entries from `sources` in the pipeline config. Source names are
resolved through the registry in `src/cumar/pipelines/_common.py`.

Currently implemented source readers:

- `pubchem`
- `zinc`
- `moses`
- `guacamol`
- `chemdiv`
- `molexp`

Each reader emits `RawMoleculeRecord` values with:

```text
source
source_original_id
raw_smiles
raw_record
```

Readers support `SourceConfig.metadata["max_records"]` for smoke tests and capped runs.

## Outputs

For each enabled source:

```text
{run.output_dir}/raw/{source}.parquet/
  part-000000.parquet
  ...
  _SUCCESS
```

Artifacts are chunked by `execution.chunk_size`. The `_SUCCESS` file stores artifact
metadata, including stage name, config hash, record count, chunk count, and part
fingerprints.

The stage summary is written to:

```text
{run.output_dir}/reports/stages/ingest.json
```

## Resume And Force

If an output already exists and `execution.resume` is true, CuMAr validates the artifact
metadata and skips rewriting it. Use CLI `--force --yes` to rebuild existing outputs.

## Metrics

The stage records per-source raw record counts and chunk counts:

```text
{source}.raw_records
{source}.raw_chunks
```

It also records telemetry such as wall time, output bytes, output parquet parts, free
space, and throughput.

## Boundary Rule

Ingest should stay source-specific and provenance-focused. If a change needs RDKit,
filtering, canonical identifiers, deduplication, or split logic, it belongs in a later
stage.
