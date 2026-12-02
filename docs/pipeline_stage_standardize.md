# Pipeline Stage: Standardize

The standardization stage converts raw SMILES into deterministic canonical chemistry
records with RDKit. Failed records are preserved with failure status and reason so the
pipeline can report losses rather than silently dropping molecules.

## Command

```bash
uv run cumar standardize --config configs/pipeline_smoke.yaml
```

## Inputs

For each enabled source, the stage reads:

```text
{run.output_dir}/raw/{source}.parquet
```

Relevant config sections:

- `standardization.tautomer_canonicalization`
- `standardization.keep_largest_fragment`
- `standardization.neutralization`
- `execution.batch_size`
- `execution.workers`

## Chemistry Behavior

The underlying standardization function lives in `src/cumar/chemistry/standardize.py`.
Current behavior:

- reject empty strings and reaction SMILES;
- parse and sanitize with RDKit;
- reject parse failures, empty molecules, radicals, and non-organic standardized
  molecules;
- clear isotope labels;
- apply RDKit `MolStandardize.Cleanup`;
- optionally keep the largest organic fragment;
- optionally neutralize with RDKit `Uncharger`;
- optionally canonicalize tautomers;
- remove stereochemistry;
- emit standardized SMILES, canonical SMILES, InChI, InChIKey, and first InChIKey block.

CuMAr currently does not emit isomeric canonical SMILES and has no
`keep_stereochemistry` switch.

## Outputs

For each enabled source:

```text
{run.output_dir}/standardized/{source}.parquet
```

Rows use `StandardizedMoleculeRecord` fields:

```text
source
source_original_id
raw_smiles
standardized_smiles
canonical_smiles
inchi
inchikey
inchikey_first_block
standardization_status
standardization_reason
```

The stage summary is:

```text
{run.output_dir}/reports/stages/standardize.json
```

## Parallelism

When more than one worker is configured, the stage uses the shared execution layer in
`src/cumar/execution.py`. Work is batched by `execution.batch_size`, pending batches are
bounded, and records are emitted in input order. The multiprocessing start method defaults
to `execution.mp_start_method: spawn`. Each worker stores the standardization config in a
process-local cache during initialization.

## Metrics

Metrics include per-source total standardized records, accepted records, failed records,
chunk counts, and stage telemetry.
