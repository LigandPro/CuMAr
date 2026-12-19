<div align="center">

# CuMAr

**Cu**rated **M**olecular **Ar**rays — reproducible dataset curation for [MANGO](https://github.com/LigandPro/MANGO) molecular priors

[![Python 3.12–3.13](https://img.shields.io/badge/python-3.12%E2%80%933.13-3776AB?style=flat-square&logo=python&logoColor=white)](pyproject.toml)
[![RDKit](https://img.shields.io/badge/RDKit-2026.3%2B-1E88E5?style=flat-square)](pyproject.toml)
[![DuckDB](https://img.shields.io/badge/DuckDB-1.5%2B-FFF000?style=flat-square&logo=duckdb&logoColor=black)](pyproject.toml)
[![License: MIT](https://img.shields.io/badge/license-MIT-2ea44f?style=flat-square)](LICENSE)
[![Preprint: ChemRxiv](https://img.shields.io/badge/preprint-ChemRxiv-B31B1B?style=flat-square)](https://doi.org/10.26434/chemrxiv.15013432/v1)
[![Weights: Zenodo](https://img.shields.io/badge/weights-Zenodo-024DAD?style=flat-square)](https://doi.org/10.5281/zenodo.25414407)
[![LigandPro](https://img.shields.io/badge/LigandPro-ligandpro.ru%2Fen-0A66C2?style=flat-square)](https://ligandpro.ru/en)

[Install](#install) · [Quickstart](#quickstart-bundled-smoke-run) · [Data Sources](#paper-data-sources) · [Paper Workflow](#paper-nested-corpus-workflow-2m--10m--50m) · [Docs](#documentation) · [Citation](#citation)

</div>

---

**CuMAr** is the controlled data-curation pipeline behind [MANGO](https://github.com/LigandPro/MANGO), developed at [LigandPro](https://ligandpro.ru/en). It ingests heterogeneous molecular collections, standardizes structures with RDKit, performs partitioned global deduplication by InChIKey, annotates descriptors and structural alerts, applies configurable filters and source/scaffold sampling controls, creates leakage-aware random and Bemis–Murcko scaffold splits, and exports MANGO-ready SMILES files with auditable Markdown/HTML reports.

```mermaid
flowchart LR
    A["Sources<br/>(PubChem, ZINC15, GuacaMol,<br/>MOSES, MolExp, ChemDiv)"] --> B["Ingest &amp; Standardize<br/>RDKit cleanup + neutralization"]
    B --> C["Global Deduplicate<br/>Partitioned InChIKey merge"]
    C --> D["Annotate &amp; Curate<br/>Descriptors, alerts, quotas &amp; caps"]
    D --> E["Split &amp; Export<br/>Random + scaffold splits (.smi)"]
    E --> F["MANGO Pretraining<br/>+ Audit Reports (MD/HTML)"]
```

## Key capabilities

- **Six paper-aligned source readers:** streaming ingestion for PubChem, ZINC15 Clean Leads, GuacaMol, MOSES, MolExp, and ChemDiv with preserved provenance.
- **Resumable chunked Parquet pipeline:** atomic chunk outputs, stage manifests, disk/config preflight checks, and safe restart support.
- **Chemistry standardization & filtering:** organic-preferred largest-fragment selection, neutralization, isotope/stereochemistry stripping (without tautomer canonicalization), physicochemical bounds (`configs/descriptors_all.yaml`), and table-driven SMARTS alerts (`src/cumar/data/all_smarts.csv`).
- **Scalable deduplication, sampling & splitting:** partitioned InChIKey deduplication and DuckDB-backed source-quota sampling, scaffold caps, and nested 2M/10M/50M split construction with shared validation and test cohorts.
- **Leakage safeguard:** molecule-level train/validation/test partitions are fixed before any SMILES randomization during MANGO training.

## Install

Requires Python 3.12+ and [`uv`](https://docs.astral.sh/uv/):

```bash
uv sync
uv run cumar --help
```

## Quickstart (bundled smoke run)

CuMAr ships with a small self-contained public toy dataset under [`examples/smoke_data/`](examples/smoke_data/) wired into [`configs/pipeline_smoke.yaml`](configs/pipeline_smoke.yaml), so you can run the full pipeline immediately after `uv sync`:

```bash
uv run cumar preflight --config configs/pipeline_smoke.yaml
uv run cumar run --config configs/pipeline_smoke.yaml
```

Outputs are written under `outputs/smoke/`, including MANGO-ready splits and reports:

- `curated/train.smi`, `curated/valid_random.smi`, `curated/valid_scaffold.smi` (and `curated/test_random.smi` / `curated/test_scaffold.smi` when configured)
- `curated/metadata.parquet` and `manifest.json`
- `reports/pipeline_report.md` and `reports/pipeline_report.html`

You can also run individual stages manually (`ingest`, `standardize`, `deduplicate`, `annotate`, `curate`, `split`, `export`, `report`) and pass `--force --yes` to rebuild a stage or `--no-progress` for non-interactive logs.

## Paper data sources

The MANGO manuscript constructs its nested CuMAr corpora from six sources. **Five of the six sources are openly available**; the ChemDiv libraries (3D-Biodiversity, ChemoGenomic Annotated, and Protease) were collected with company approval.

| Source | Config key | Access | Upstream link / reference |
| --- | --- | --- | --- |
| PubChem-77M (v1) | `pubchem` | Open | [Kaggle PubChem-77M](https://www.kaggle.com/datasets/rjr5357/pubchem77m) ([PubChem](https://pubchem.ncbi.nlm.nih.gov/)) |
| ZINC15 Clean Leads | `zinc` | Open | [ZINC15](https://zinc15.docking.org/) (lead-like, Clean reactivity) |
| GuacaMol | `guacamol` | Open | [BenevolentAI/guacamol](https://github.com/BenevolentAI/guacamol) |
| MOSES | `moses` | Open | [molecularsets/moses](https://github.com/molecularsets/moses) |
| MolExp (ChEMBL 34) | `molexp` | Open | [MolScore MolExp dataset](https://github.com/MorganCThomas/MolScore/tree/ea072e4340ed5aea7ed6ab4a814cdaf6d34cedfe/datasets/molexp) |
| ChemDiv libraries | `chemdiv` | Company approval | [ChemDiv compound libraries](https://www.chemdiv.com/catalog/complete-list-of-compounds-libraries/) |

## Paper nested corpus workflow (2M / 10M / 50M)

To reproduce the nested 2M ⊂ 10M ⊂ 50M training populations with shared random-validation, random-test, and scaffold-test cohorts:

1. **Sample the deterministic ~9% ZINC15 Clean Leads subset (~31M records):** edit `input_path` in [`configs/zinc_subset_31m.yaml`](configs/zinc_subset_31m.yaml) and run:
   ```bash
   uv run cumar zinc-subset --config configs/zinc_subset_31m.yaml
   ```
2. **Build the 51M parent corpus:** set your local dataset directories in [`configs/pipeline_zinc_parent_51m.yaml`](configs/pipeline_zinc_parent_51m.yaml) and run `cumar run` (or submit via [`scripts/run_cumar_slurm.sh`](scripts/run_cumar_slurm.sh)).
3. **Export nested 2M, 10M, and 50M training splits:** run [`scripts/run_cumar_nested_subsets.py`](scripts/run_cumar_nested_subsets.py) with [`configs/nested_subsets_zinc_50m.yaml`](configs/nested_subsets_zinc_50m.yaml), or orchestrate steps 2–3 with [`scripts/run_zinc_nested_workflow.py`](scripts/run_zinc_nested_workflow.py) / [`scripts/run_zinc_nested_slurm.sh`](scripts/run_zinc_nested_slurm.sh).

See [ZINC integration](docs/zinc_integration.md) and [ZINC nested workflow](docs/run_zinc_nested.md) for full details.

## Documentation

| Topic | Guide |
| --- | --- |
| Overall architecture & artifacts | [Pipeline architecture](docs/pipeline_architecture.md) |
| Physicochemical descriptors & rules | [Descriptors](docs/pipeline_descriptors.md) |
| ZINC15 Clean Leads streaming & subsetting | [ZINC integration](docs/zinc_integration.md) |
| Nested 2M / 10M / 50M export workflow | [ZINC nested workflow](docs/run_zinc_nested.md) |
| Per-stage references | [Preflight](docs/pipeline_stage_preflight.md) · [Ingest](docs/pipeline_stage_ingest.md) · [Standardize](docs/pipeline_stage_standardize.md) · [Deduplicate](docs/pipeline_stage_deduplicate.md) · [Annotate](docs/pipeline_stage_annotate.md) · [Curate](docs/pipeline_stage_curate.md) · [Split](docs/pipeline_stage_split.md) · [Export](docs/pipeline_stage_export.md) · [Report](docs/pipeline_stage_report.md) |

## Curated datasets and MANGO weights

Open-benchmark pretrained MANGO priors (GuacaMol and MOSES, weights-only) and matching ChEMBL 33 tokenizers are publicly available on Zenodo at [https://doi.org/10.5281/zenodo.25414407](https://doi.org/10.5281/zenodo.25414407) (CC BY-SA 4.0).

Pre-built CuMAr curated datasets and CuMAr-trained MANGO priors (2M, 10M, and 50M) are excluded from the public Zenodo release due to ChemDiv licensing restrictions and may be provided upon direct request to [p.gurevich@ligandpro.ru](mailto:p.gurevich@ligandpro.ru), subject to the licensing and redistribution terms of the underlying sources.

## Citation

If you use CuMAr in your research, please cite the accompanying MANGO manuscript (also available via GitHub's **Cite this repository** button from [`CITATION.cff`](CITATION.cff)):

```bibtex
@article{gurevich2026mango,
  title   = {MANGO: A Modular Autoregressive Transformer for Molecular Generation and Optimization},
  author  = {Gurevich, Pavel E. and Kholmanskikh, Daniil D. and Schneider, Mark Yu. and Ryabchenko, Daria A. and Fedisheva, Kseniia A. and Kadyrov, Shamil D. and Oseledets, Ivan V. and Nikolenko, Sergei A. and Pak, Marina A.},
  journal = {ChemRxiv},
  year    = {2026},
  doi     = {10.26434/chemrxiv.15013432/v1},
  url     = {https://doi.org/10.26434/chemrxiv.15013432/v1}
}
```

## License and links

- Released under the [MIT License](LICENSE). Third-party notices and alert-catalog attributions are listed in [NOTICE](NOTICE).
- Companion generative modeling framework: [LigandPro/MANGO](https://github.com/LigandPro/MANGO).
- Companion benchmark suite: [LigandPro/MANGO-benchmark](https://github.com/LigandPro/MANGO-benchmark).
- Developed at [LigandPro](https://ligandpro.ru/en).
