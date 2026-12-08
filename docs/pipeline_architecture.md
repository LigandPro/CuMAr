# CuMAr Pipeline Architecture

This document describes a modular architecture for building curated molecular
pretraining datasets for decoder-only molecular generators. The design is optimized for
reproducibility, auditability, and compatibility with MANGO.

## High-Level Block Scheme

```text
                           configs/
                              |
                              v
                    +--------------------+
                    | Pipeline Orchestr. |
                    | CLI / workflow DAG |
                    +---------+----------+
                              |
          +-------------------+-------------------+
          |                   |                   |
          v                   v                   v
  +---------------+   +---------------+   +---------------+
  | Source        |   | Run Metadata  |   | Shared Schema |
  | Registry      |   | & Logging     |   | Validation    |
  +-------+-------+   +-------+-------+   +-------+-------+
          |                   |                   |
          v                   v                   v
  +-------------------------------------------------------+
  | 1. Ingestion                                          |
  | - source readers: SMILES, SDF, CSV, parquet, gz       |
  | - preserve source_original_id and raw source metadata |
  +---------------------------+---------------------------+
                              |
                              v
  +-------------------------------------------------------+
  | 2. Parsing & Standardization                          |
  | - RDKit parse / sanitize                              |
  | - salt cleanup / largest organic fragment             |
  | - normalize, neutralize or reionize                   |
  | - canonical SMILES, InChI, InChIKey                   |
  +---------------------------+---------------------------+
                              |
                              v
  +-------------------------------------------------------+
  | 3. Source-Level QC                                    |
  | - hard validity filters                               |
  | - broad descriptor filters                            |
  | - rejection reason tracking                           |
  | - write standardized/{source}.parquet                 |
  +---------------------------+---------------------------+
                              |
                              v
  +-------------------------------------------------------+
  | 4. Global Merge & Deduplication                       |
  | - merge all standardized sources                      |
  | - global molecule identity deduplication              |
  | - retain source_membership and primary_source         |
  | - write merged/merged_standardized.parquet            |
  +---------------------------+---------------------------+
                              |
                              v
  +-------------------------------------------------------+
  | 5. Feature Annotation                                 |
  | - descriptors, QED, SA score                          |
  | - PAINS / reactive / toxicophore / unstable alerts    |
  | - Bemis-Murcko and generic scaffolds                  |
  | - optional ECFP fingerprints or cluster IDs           |
  +---------------------------+---------------------------+
                              |
                              v
  +-------------------------------------------------------+
  | 6. Global Filtering                                   |
  | - hard chemistry filters                              |
  | - soft alert tagging                                  |
  | - source-specific policies                            |
  | - write curated/curated_all.parquet                   |
  +---------------------------+---------------------------+
                              |
                              v
  +-------------------------------------------------------+
  | 7. Scaffold & Descriptor-Aware Sampling               |
  | - source target shares                                |
  | - source-specific scaffold caps                       |
  | - descriptor-stratified sampling inside scaffolds     |
  | - optional ECFP cluster caps                          |
  +---------------------------+---------------------------+
                              |
                              v
  +-------------------------------------------------------+
  | 8. Splitting                                          |
  | - train split                                         |
  | - random validation split                             |
  | - scaffold validation split                           |
  | - optional test split                                 |
  | - no molecule leakage, no scaffold-val leakage        |
  +---------------------------+---------------------------+
                              |
                              v
  +-------------------------------------------------------+
  | 9. Export & Reports                                   |
  | - train.smi, valid_random.smi, valid_scaffold.smi     |
  | - metadata.parquet                                    |
  | - filter, deduplication, sampling, scaffold reports   |
  | - MANGO-compatible dataset manifest                    |
  +---------------------------+---------------------------+
                              |
                              v
                    +--------------------+
                    | MANGO Consumption   |
                    | tokenizer/training |
                    +--------------------+
```

## Implemented Package Layout

```text
src/cumar/
  __init__.py
  cli.py
  config.py
  execution.py
  logging.py
  schemas.py

  data/
    all_smarts.csv

  io/
    __init__.py
    readers.py
    writers.py
    manifests.py

  sources/
    __init__.py
    base.py
    guacamol.py
    moses.py
    pubchem.py
    zinc.py
    chemdiv.py
    molexp.py

  chemistry/
    __init__.py
    standardize.py
    descriptors.py
    scaffolds.py
    alerts.py
    alerts_table.py
    fingerprints.py

  curation/
    __init__.py
    filters.py
    deduplicate.py
    duckdb_utils.py
    provenance.py
    sampling.py
    sampling_duckdb.py
    splitting.py
    splitting_duckdb.py

  reports/
    __init__.py
    counts.py
    distributions.py
    scaffolds.py
    html.py
    markdown.py

  pipelines/
    __init__.py
    _common.py
    preflight.py
    ingest.py
    standardize.py
    deduplicate.py
    annotate.py
    curate.py
    split.py
    export.py
    full.py
    zinc_subset.py
    zinc_progress.py
```

## Module Responsibilities

`config.py`

- Load YAML configs.
- Validate required paths, source names, thresholds, and seeds.
- Keep all curation thresholds configurable.

`schemas.py`

- Define canonical column names and record contracts.
- Validate required columns at each pipeline boundary.
- Prevent silent schema drift between stages.

`io/`

- Read and write SMILES, SDF, CSV, parquet, and compressed files.
- Keep file-format details out of chemistry and curation logic.
- Write manifests containing source versions, paths, row counts, and checksums when
  feasible.

`sources/`

- Encapsulate source-specific parsing and metadata extraction.
- Convert each source into one common raw-record schema.
- Avoid putting chemistry standardization rules here.

`chemistry/`

- Own all RDKit-dependent molecule transformations and feature calculations.
- Keep functions deterministic and mostly pure: input record or molecule, output record
  with added fields.
- Centralize stereochemistry, tautomer, neutralization, and salt policies.

`curation/`

- Apply hard filters, soft tags, deduplication, source-priority logic, sampling, and
  splitting.
- Track `filter_status` and `filter_reason` for every rejected molecule.
- Preserve `source_membership` during deduplication.

`reports/`

- Generate human-readable and machine-readable summaries.
- Report counts globally and by source for every stage.
- Report descriptor distributions, scaffold dominance, and sampling composition.

`pipelines/`

- Compose lower-level modules into runnable stages.
- Avoid embedding chemistry rules directly in orchestration code.
- Make every stage resumable from its parquet input files.

`cli.py`

- Expose stable commands for agents and humans.
- Keep the command line thin: parse config, call pipeline, exit with clear status.

## Data Contracts Between Blocks

### Raw Source Record

Created by ingestion.

```text
source
source_original_id
raw_smiles
raw_record
```

`raw_record` can hold source-specific metadata as JSON-like data, but essential fields
should be promoted to typed columns as early as possible.

### Standardized Record

Created by parsing and standardization.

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

### V1 Artifact Layout

When `run.output_dir` is omitted, CuMAr writes to
`outputs`. Named configs should use a subdirectory
under that root.

```text
{output_dir}/raw/{source}.parquet
{output_dir}/standardized/{source}.parquet
{output_dir}/merged/curated_deduplicated.parquet
{output_dir}/curated/curated_annotated.parquet
{output_dir}/curated/curated_all.parquet
{output_dir}/curated/rejected.parquet
{output_dir}/curated/curated_split.parquet
{output_dir}/curated/metadata.parquet
{output_dir}/curated/train.smi
{output_dir}/curated/valid_random.smi
{output_dir}/curated/valid_scaffold.smi
{output_dir}/curated/test.smi
{output_dir}/manifest.json
{output_dir}/reports/*.md
{output_dir}/reports/pipeline_report.html
{output_dir}/reports/stages/{stage}.json
```

V1 remains a single-machine parquet pipeline, but heavy stages write parquet artifacts as
resumable chunked datasets. The public artifact paths keep their historical names, such as
`standardized/{source}.parquet`, but those paths may be directories containing
`part-000000.parquet` files plus a `_SUCCESS` marker. Readers support both legacy
single-file parquet artifacts and the chunked directory layout.

The `execution` config section controls operational behavior:

```yaml
execution:
  resume: true
  force: false
  chunk_size: 100000
  batch_size: 1000
  workers: null
  mp_start_method: spawn
  progress: true
```

`resume: true` skips completed artifacts, `--force` or `force: true` rebuilds them, and
`workers: null` auto-selects a CPU worker count for RDKit-heavy stages. Worker resolution
uses explicit CLI/config workers first, then `CUMAR_WORKERS`, then
`SLURM_CPUS_PER_TASK`, then CPU affinity/count minus one. Standardization and annotation
use the shared execution layer in `src/cumar/execution.py`: they submit `batch_size`
records per worker task, bound pending batches, preserve input order, and default to the
`spawn` multiprocessing context. `mp_start_method` may be set to `spawn`, `forkserver`, or
`fork`; use non-default methods only for controlled runs where the RDKit/PyArrow process
model has been checked. Descriptor-stratified sampling, distributed processing, and broad
source-group aliases are still planned future extensions rather than current behavior.

Invalid records should not disappear silently. Either write rejected records separately or
keep them with failure status in a stage report.

### Annotated Curated Record

Created by feature annotation and filtering.

```text
molecule_id
source_membership
primary_source
canonical_smiles
inchikey
bemis_murcko_scaffold
generic_scaffold
molecular_weight
heavy_atom_count
logp
tpsa
hbd
hba
rotatable_bonds
ring_count
aromatic_ring_count
fraction_csp3
formal_charge
sa_score
qed
has_pains
has_reactive_alert
has_toxicophore_alert
has_unstable_group
filter_status
filter_reason
split
```

### Export Contract For MANGO

```text
data/curated/train.smi
data/curated/valid_random.smi
data/curated/valid_scaffold.smi
data/curated/test.smi
data/curated/metadata.parquet
data/curated/dataset_manifest.yaml
```

Each `.smi` file should contain one canonical training SMILES per line unless a config
explicitly requests another representation.

## Configuration Structure

Prefer one top-level experiment config that references source paths and policy sections:

```yaml
run:
  name: mixed_10m_pilot_v1
  seed: 42
  output_dir: outputs/mixed_10m_pilot_v1

sources:
  chembl:
    enabled: true
    path: /path/to/chembl.sdf.gz
    format: sdf
  pubchem:
    enabled: true
    path: /path/to/pubchem.smi.gz
    format: smiles
  zinc:
    enabled: true
    path: path/to/datasets/zinc_CleanLeads/
    format: parquet

standardization:
  tautomer_canonicalization: false
  keep_largest_fragment: true
  neutralization: true

filters:
  allowed_elements: [C, H, B, N, O, F, Si, P, S, Cl, Br, I]
  alert_rules_path: all_smarts.csv
  alert_metadata_max_reasons: 5
  alert_rule_categories:
    pains: [PAINS]
    reactive: ["Glaxo:R*"]
    toxicophore: [Toxicophore, Genotoxic-Carcinogenicity]
    unstable:
      - "Glaxo:I4"
      - "Glaxo:I5"
      - "Glaxo:I6"
      - "Glaxo:I9"
      - "Glaxo:I10"
      - "Glaxo:I11"
      - "Glaxo:I12"
      - "Glaxo:I13"
      - "Glaxo:I14"
      - "Glaxo:I15"
      - "Glaxo:I16"
  remove_reactive_alerts: true
  remove_unstable_groups: true
  tag_pains: true

descriptors:
  rules_path: descriptors_all.yaml
  overrides:
    mce18: {enabled: true, lower: null, upper: null}
    macrocycle_count: {enabled: true, lower: null, upper: null}

deduplication:
  identity_key: inchikey
  primary_source_priority: [chembl, zinc, pubchem, natural_products]

sampling:
  target_size: 10000000
  take_all_sources: [chembl]
  source_shares:
    broad: 0.60
    vendor: 0.25
    natural_products: 0.05
  scaffold_caps:
    chembl: 500
    broad: 200
    vendor: 100
    natural_products: 200

splitting:
  train: 0.95
  valid_random: 0.025
  valid_scaffold: 0.025
```

The alert config is table-driven. `alert_rules_path` points at the SMARTS table,
`alert_rule_categories` maps curation categories to rule-set selectors, and
`emit_alert_metadata` controls whether annotation stores compact alert audit metadata
alongside the boolean flags used by curation.

Descriptor config is registry-driven. `descriptors.rules_path` points at the descriptor
rule file; each descriptor has `enabled`, `lower`, and `upper`. Disabled descriptors are
not calculated or emitted. A `null` bound means no hard-filter limit on that side.

Sampling can reserve sources with `sampling.take_all_sources`. Those sources are selected
first after filtering and scaffold caps; `sampling.source_shares` is then applied only to
the remaining target-size slots. Use this when small curated sources should be kept in
full and a large source should fill the rest.

## CLI Shape

The CLI should mirror pipeline stages so each block can be tested and rerun:

```bash
uv run cumar ingest --config configs/mixed_10m.yaml
uv run cumar standardize --config configs/mixed_10m.yaml
uv run cumar deduplicate --config configs/mixed_10m.yaml
uv run cumar annotate --config configs/mixed_10m.yaml
uv run cumar curate --config configs/mixed_10m.yaml
uv run cumar split --config configs/mixed_10m.yaml
uv run cumar export --config configs/mixed_10m.yaml
uv run cumar report --config configs/mixed_10m.yaml
uv run cumar run --config configs/mixed_10m.yaml
```

Implementation detail: `run` should call the same stage functions as the individual
commands. Do not maintain separate logic for full and partial runs.

## Coding Practices

- Use pure functions for molecule transformations where possible.
- Keep RDKit molecule objects inside chemistry functions; serialize records as plain
  Python dicts, dataclasses, or dataframe rows.
- Use explicit dataclasses or typed config objects for thresholds and policies.
- Keep all random operations seeded through one run-level seed.
- Make every output path deterministic from `run.output_dir`.
- Write rejected molecules and rejection counts for debugging.
- Avoid broad exception swallowing. Convert expected chemistry failures into structured
  status and reason fields.
- Keep source-specific hacks isolated in `sources/`, not spread through the pipeline.
- Add unit tests around standardization, filtering, deduplication, scaffold split, and
  sampling policies.

## Minimal Implementation Order

1. Define schemas and config loader.
2. Implement SMILES reader and parquet writer.
3. Implement RDKit standardization for a small SMILES fixture.
4. Implement hard filters with rejection reasons.
5. Implement global deduplication with source membership.
6. Implement descriptor and scaffold annotation.
7. Implement random and scaffold splits.
8. Implement MANGO `.smi` export.
9. Add reports and source-balanced scaffold sampling.
10. Add source-specific readers for PubChem, ZINC, GuacaMol, MOSES, ChemDiv, and MolExp
    products.

## Design Rule

Each block should be independently testable and independently resumable. The pipeline
should never require rerunning raw ingestion just because a sampling policy changed, and
it should never require rerunning RDKit standardization just because an export format
changed.
