# Pipeline Stage: Deduplicate

The deduplication stage globally merges accepted standardized records across all enabled
sources. It retains source membership and chooses one deterministic representative
record for each molecule identity.

## Command

```bash
uv run cumar deduplicate --config configs/pipeline_smoke.yaml
```

## Inputs

The stage reads all enabled source artifacts:

```text
{run.output_dir}/standardized/{source}.parquet
```

Only records with `standardization_status == accepted` participate in deduplication.
Failed standardized records remain available in the standardized source artifacts for
reporting.

Relevant config section:

```yaml
deduplication:
  identity_key: inchikey
  partitions: 512
  target_records_per_partition: 500000
  max_records_per_partition: 1000000
  max_writer_buffered_rows: 5000000
  partition_write_chunk_size: 100000
  workers: 16
  primary_source_priority: [chembl, zinc, pubchem]
```

Supported identity keys are `inchikey`, `inchikey_first_block`, and
`canonical_smiles`.

## Algorithm

The file-backed stage uses hash partitioning:

1. Optionally prescan standardized artifacts to choose an adaptive partition count.
2. Stream accepted records into temporary partition parquet files by stable SHA-256 hash
   of the configured identity value.
3. Deduplicate each partition independently with compact per-identity state.
4. Merge partition outputs by first global input index to preserve deterministic output
   order.
5. Publish a validated chunked final artifact.
6. Remove temporary partition directories after success or failure.

## Provenance

The output row is a `CuratedMoleculeRecord` with:

```text
molecule_id
source_membership
primary_source
canonical_smiles
inchikey
source
source_original_id
raw_smiles
standardized_smiles
inchi
inchikey_first_block
```

`source_membership` retains all sources contributing the same identity. `primary_source`
is selected by `deduplication.primary_source_priority`, case-insensitively, with a
fallback to first membership source.

## Outputs

```text
{run.output_dir}/merged/curated_deduplicated.parquet
{run.output_dir}/reports/stages/deduplicate.json
```

## Metrics

Metrics include standardized total/accepted counts, unique deduplicated count,
partition count, non-empty partitions, largest partition, writer-buffer metrics, and
deduplicated chunk count.
