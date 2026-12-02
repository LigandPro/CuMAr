# Pipeline Stage: Split

The split stage assigns curated accepted molecules to train, random validation, scaffold
validation, and optional test splits.

## Command

```bash
uv run cumar split --config configs/pipeline_smoke.yaml
```

## Inputs

```text
{run.output_dir}/curated/curated_all.parquet
```

Relevant config sections:

```yaml
run:
  seed: 42

splitting:
  train: 0.95
  valid_random: 0.025
  valid_scaffold: 0.025
  test: 0.0
```

Split ratios must be nonnegative and sum to `1.0`.

## Behavior

Splitting is implemented in `src/cumar/curation/splitting_duckdb.py` and uses DuckDB over
Parquet artifacts. It assigns scaffold validation by whole Bemis-Murcko scaffold groups
to avoid scaffold leakage into the scaffold-validation split. Remaining molecules are
assigned deterministically to train, random validation, and optional test splits using
the configured seed.

For acyclic molecules with empty Bemis-Murcko scaffolds, the curation and split helpers
use molecule-level fallback keys where needed rather than treating all acyclic molecules
as one scaffold group.

## Outputs

```text
{run.output_dir}/curated/curated_split.parquet
{run.output_dir}/reports/stages/split.json
```

The output is the curated record schema with the `split` field populated.

## Metrics

Metrics include total split record count, chunk count, per-split counts, DuckDB settings,
and telemetry.

## Leakage Rule

Do not randomize or augment SMILES before this stage. Randomized SMILES variants of the
same molecule must be generated only during MANGO training, after CuMAr has fixed molecule
identity and split membership.
