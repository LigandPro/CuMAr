# Pipeline Stage: Export

The export stage writes MANGO-compatible SMILES files, final metadata, and a manifest for
the completed curated dataset.

## Command

```bash
uv run cumar export --config configs/pipeline_smoke.yaml
```

## Inputs

```text
{run.output_dir}/curated/curated_split.parquet
```

## Outputs

```text
{run.output_dir}/curated/metadata.parquet
{run.output_dir}/curated/train.smi
{run.output_dir}/curated/valid_random.smi
{run.output_dir}/curated/valid_scaffold.smi
{run.output_dir}/curated/test.smi
{run.output_dir}/manifest.json
{run.output_dir}/reports/stages/export.json
```

`test.smi` is omitted or removed when the configured test split has zero records.

The metadata artifact is chunked Parquet with `_SUCCESS` metadata. Split SMILES files are
plain text with one canonical SMILES per line.

## Atomic Writes

The stage writes metadata and split SMILES through temporary files/directories and then
publishes them atomically. If metadata already exists and validates for the current
config/upstream artifact, the stage can resume metadata and regenerate split SMILES from
`curated_split.parquet`.

## Manifest

`manifest.json` contains:

- run name;
- output directory;
- paths to metadata and split files;
- per-split and metadata counts;
- config path.

## MANGO Boundary

MANGO should train its tokenizer only on `curated/train.smi`. Validation and test SMILES
must not be used for tokenizer fitting or randomized SMILES augmentation.
