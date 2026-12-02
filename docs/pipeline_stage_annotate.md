# Pipeline Stage: Annotate

The annotation stage adds descriptors, scaffolds, alert flags, and annotation status to
globally deduplicated molecules.

## Command

```bash
uv run cumar annotate --config configs/pipeline_smoke.yaml
```

## Inputs

```text
{run.output_dir}/merged/curated_deduplicated.parquet
```

Relevant config sections:

- `descriptors.rules_path`
- `descriptors.overrides`
- `filters.allowed_elements`
- `filters.alert_rules_path`
- `filters.alert_rule_categories`
- `filters.alert_metadata_max_reasons`
- `filters.emit_alert_metadata`
- `execution.batch_size`
- `execution.workers`
- `execution.mp_start_method`

## Annotations

The stage parses each `canonical_smiles` with RDKit and computes:

- all enabled descriptors from `src/cumar/chemistry/descriptors.py`;
- MCE-18 when enabled in descriptor config;
- PAINS, reactive, toxicophore, and unstable alert flags;
- optional compact alert metadata: total hit count, per-category hit counts,
  per-rule-set hit counts, and bounded first reasons when
  `filters.emit_alert_metadata` is true;
- annotation status;
- comma-separated disallowed element symbols;
- Bemis-Murcko scaffold;
- generic scaffold.

Descriptor calculation is registry-driven. `descriptors.rules_path` points to a YAML file
such as `configs/descriptors_all.yaml`; each descriptor has `enabled`, `lower`, and
`upper` fields. Disabled descriptors are skipped during annotation and omitted from
parquet artifacts. `lower: null` and `upper: null` mean the descriptor is calculated and
reported but not used as a hard filter.

Alert matching uses the table-driven SMARTS engine in
`src/cumar/chemistry/alerts_table.py`. By default the engine reads `all_smarts.csv`
and uses this category mapping:

- `pains`: `PAINS`;
- `reactive`: `Glaxo:R*`;
- `toxicophore`: `Toxicophore`, `Genotoxic-Carcinogenicity`;
- `unstable`: selected Glaxo instability codes.

Use `filters.alert_rule_categories` to override category membership explicitly. Selectors
can name a full rule set, such as `PAINS`, or a rule-set/code selector, such as
`Glaxo:R*`. Broader rule sets such as `Electrophilic`,
`Reactive-Unstable-Toxic`, `graph`, and `bredt` are available for explicit opt-in
experiments, but are not hard-filtered by default.

## Failure Handling

If a record cannot be parsed or annotation raises, the stage keeps the molecule row and
sets:

```text
descriptors.annotation_status = parse_failure
```

The curation stage then fails closed on missing required descriptor or alert metadata.

## Outputs

```text
{run.output_dir}/curated/curated_annotated.parquet
{run.output_dir}/reports/stages/annotate.json
```

## Parallelism

With multiple workers, annotation uses the shared execution layer in
`src/cumar/execution.py`. Work is batched by `execution.batch_size`, pending batches are
bounded, and records are emitted in input order. The multiprocessing start method defaults
to `execution.mp_start_method: spawn`. Worker initialization caches the active filter
config and precompiles configured SMARTS alert rules so molecule-level annotation can
reuse process-local state.

## Metrics

Metrics include annotated record count, chunk count, throughput, input bytes, output
bytes, and worker/runtime telemetry.
