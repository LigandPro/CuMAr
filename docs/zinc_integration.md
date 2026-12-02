# ZINC15 Clean Leads integration

CuMAr includes a streaming reader and deterministic subset sampler for ZINC15 Clean Leads
tranches, used in the paper's 51M parent corpus and nested 2M / 10M / 50M training sets.

## Input snapshot and reader

Configure source name `zinc` with format `tsv` (raw ZINC15 tranche files under `parts/` or
an explicit tranche `.txt` file) or `parquet` (pre-sampled ZINC Parquet subsets produced by
`cumar zinc-subset`).

For TSV tranches, the reader scans tranche `.txt` files while ignoring non-tranche helper
files such as `README.md` or log files. Each row is parsed as `SMILES<TAB>zinc_id`, retaining
tranche and source provenance in `raw_record`.

## Deterministic ~9% raw subset (~31M records)

Because the full ZINC15 Clean Leads snapshot contains ~344.55M records across 228 tranches,
the paper workflow first draws a deterministic ~9% subset (~31.01M records) using hash-based
per-record selection:

```bash
uv run cumar zinc-subset --config configs/zinc_subset_31m.yaml
```

Edit `input_path` in [`configs/zinc_subset_31m.yaml`](../configs/zinc_subset_31m.yaml) to
point at your local ZINC15 Clean Leads directory. Outputs are written to
`outputs/zinc_subsets_31m/31m` as chunked Parquet files with completion metadata and resume
validation.

## Downstream curation

Sampled ZINC records pass through the full CuMAr pipeline alongside the other five sources:
RDKit standardization, global InChIKey deduplication, descriptor and alert annotation,
filtering, source-quota and scaffold-capped sampling, and molecule-level splitting. SMILES
augmentation and tokenizer fitting remain downstream MANGO responsibilities.

## Usage terms

ZINC's [official open-data policy](https://wiki.docking.org/index.php?title=Open_data) and
[terms and conditions](https://wiki.docking.org/index.php/Terms_And_Conditions) permit local
research use while requiring written authorization to redistribute substantial subsets.
Local training and public corpus redistribution are therefore separate decisions; preserve
acquisition date and sampling provenance when reporting experiments.
