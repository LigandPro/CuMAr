# Nested ZINC training datasets (2M / 10M / 50M)

The paper workflow builds nested **2M**, **10M**, and **50M** training populations such that
`2M вЉ‚ 10M вЉ‚ 50M`. All three exports share the exact same **100k random-validation**,
**100k random-test**, and **~100k scaffold-test** cohorts (whole nonempty BemisвЂ“Murcko
scaffold groups reserved for `test_scaffold`). Random validation is used for MANGO model
selection.

## 1. Prepare the 31M ZINC subset

Set `input_path` in [`configs/zinc_subset_31m.yaml`](../configs/zinc_subset_31m.yaml) and
sample the deterministic ~9% ZINC15 Clean Leads subset:

```bash
uv run cumar zinc-subset --config configs/zinc_subset_31m.yaml
```

## 2. Build the 51M parent corpus

Configure your local paths for the six paper sources (`pubchem`, `zinc`, `moses`,
`guacamol`, `chemdiv`, `molexp`) in
[`configs/pipeline_zinc_parent_51m.yaml`](../configs/pipeline_zinc_parent_51m.yaml).

Run preflight checks and the full curation pipeline:

```bash
uv run cumar preflight --config configs/pipeline_zinc_parent_51m.yaml
uv run cumar run --config configs/pipeline_zinc_parent_51m.yaml
```

This produces the 51M curated parent pool and fixed holdout splits under
`outputs/zinc_parent_51m/`.

## 3. Derive nested 2M, 10M, and 50M splits

Validate prerequisites and export the nested training sets with
[`configs/nested_subsets_zinc_50m.yaml`](../configs/nested_subsets_zinc_50m.yaml):

```bash
uv run python scripts/run_cumar_nested_subsets.py   --config configs/nested_subsets_zinc_50m.yaml --check-only

uv run python scripts/run_cumar_nested_subsets.py   --config configs/nested_subsets_zinc_50m.yaml --local
```

Alternatively, orchestrate parent execution, holdout validation, and nested export together
using [`scripts/run_zinc_nested_workflow.py`](../scripts/run_zinc_nested_workflow.py) or the
Slurm template [`scripts/run_zinc_nested_slurm.sh`](../scripts/run_zinc_nested_slurm.sh):

```bash
sbatch scripts/run_zinc_nested_slurm.sh
```

Set `CUMAR_OUTPUT_BASE` (default: `outputs`) if you store run directories elsewhere.

## Automated validation checks

Parent validation verifies minimum training pool capacity, exact random holdout counts,
unique molecule IDs / InChIKeys / canonical SMILES, surviving ZINC provenance, and zero
BemisвЂ“Murcko scaffold overlap between `test_scaffold` and all other splits. The nested
export runner verifies exact 2M / 10M / 50M training counts, containment (`2M вЉ‚ 10M вЉ‚ 50M`),
identical holdout checksums across all three sizes, and writes
`outputs/scaling_zinc_50m/comparison_manifest.json` upon completion.
