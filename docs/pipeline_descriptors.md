# Pipeline Descriptor Reference

This document describes the numeric descriptors computed during the annotation stage.
The implemented registry lives in `src/cumar/chemistry/descriptors.py`, and the default
enabled descriptors and filtering bounds live in `configs/descriptors_all.yaml`.

CuMAr uses descriptors for two different purposes:

- **Hard filtering:** broad bounds that remove obvious outliers while keeping a large,
  diverse Prior-training corpus.
- **Metadata, reporting, and sampling:** descriptors that should usually be retained but
  not used as hard exclusion rules.

The intervals below reflect the active rule table in `configs/descriptors_all.yaml`,
used by the paper and bundled pipeline configurations. If a configuration does not load an
external descriptor YAML file, `cumar.config.default_descriptor_rules()` falls back to
broader programmatic defaults (e.g., MW 100–800 Da, heavy atoms 5–80, formal charge -2 to +2).
"Normal interval" means a practical small-organic-molecule range where values are commonly
interpretable, not a strict chemical limit.

## Summary Table

| Descriptor | Normal interval | Drug-like interval | `configs/descriptors_all.yaml` |
|---|---:|---:|---:|
| `molecular_weight` | 50-1000 Da | 150-500 Da, Lipinski upper 500 | 100-700 |
| `heavy_atom_count` | 3-100 | 10-45 | 10-60 |
| `logp` | -5 to 10 | -1 to 5, Lipinski upper 5 | -3 to 8 |
| `tpsa` | 0-250 A^2 | 20-140 A^2 | 3-170 |
| `hbd` | 0-10 | 0-5 | 0-5 |
| `hba` | 0-20 | 0-10 | 0-12 |
| `rotatable_bonds` | 0-30 | 0-10 | 0-14 |
| `ring_count` | 0-12 | 1-5 | 0-10 |
| `aromatic_ring_count` | 0-8 | 0-4 | 0-8 |
| `fraction_csp3` | 0-1 | usually 0.2-0.8, task-dependent | 0-1 |
| `formal_charge` | -3 to +3 | -1 to +1 | 0 |
| `sa_score` | 1-10 | usually <=6, lower is easier | 0-7 |
| `qed` | 0-1 | often >=0.3-0.4 | 0-1 |
| `molar_refractivity` | 10-250 | about 40-130 | Metadata only (unbounded) |
| `heteroatom_count` | 0-40 | 2-15 | 1-20 |
| `carbon_count` | 1-80 | 8-35 | Disabled (`enabled: false`) |
| `nitrogen_count` | 0-15 | 0-6 | 0-15 |
| `oxygen_count` | 0-20 | 0-8 | Metadata only (unbounded) |
| `sulfur_count` | 0-6 | 0-2 | Metadata only (unbounded) |
| `halogen_count` | 0-10 | 0-4 | Metadata only (unbounded) |
| `aliphatic_ring_count` | 0-8 | 0-3 | Metadata only (unbounded) |
| `saturated_ring_count` | 0-8 | 0-3 | Metadata only (unbounded) |
| `heterocycle_count` | 0-8 | 0-4 | Metadata only (unbounded) |
| `aromatic_heterocycle_count` | 0-6 | 0-3 | Metadata only (unbounded) |
| `saturated_heterocycle_count` | 0-6 | 0-2 | Metadata only (unbounded) |
| `bridgehead_atom_count` | 0-8 | 0-2 | Metadata only (unbounded) |
| `spiro_atom_count` | 0-4 | 0-1 | Metadata only (unbounded) |
| `largest_ring_size` | 0-18 | 5-7 for most rings; macrocycles are special | Metadata only (unbounded) |
| `macrocycle_count` | 0-3 | usually 0; macrocycle datasets differ | Metadata only (unbounded) |
| `lipinski_violations` | 0-4 | 0-1, sometimes 2 | Metadata only (unbounded) |
| `veber_violations` | 0-2 | 0 | Metadata only (unbounded) |
| `mce18` | task- and implementation-dependent | no universal cutoff | >= 1 (upper unbounded) |

## Size Descriptors

### `molecular_weight`

Molecular weight is the RDKit `MolWt` value in Daltons. It estimates total molecular
mass from the standardized structure and includes implicit hydrogens.

Normal small-molecule values usually sit around 50-1000 Da. Classical oral drug-like
space often uses 150-500 Da, with 500 Da as the Lipinski rule-of-five upper bound.
`configs/descriptors_all.yaml` uses **100-700** to exclude small fragments and very large
structures without restricting the Prior corpus to classical oral-drug space.

### `heavy_atom_count`

Heavy atom count is the number of non-hydrogen atoms. It is a robust size descriptor
that is less sensitive than molecular weight to element identity.

Normal values for this pipeline are roughly 3-100. Drug-like molecules commonly fall
around 10-45 heavy atoms. `configs/descriptors_all.yaml` uses **10-60**, which keeps
small training-valid molecules and larger pretraining examples while removing extreme
structures.

## Physicochemical Descriptors

### `logp`

`logp` is RDKit Crippen cLogP, an estimate of octanol/water partitioning. Higher values
mean more hydrophobic molecules; very low values are highly polar or ionic.

Normal interpretable values are roughly -5 to 10. Drug-like ranges are often -1 to 5,
with Lipinski using 5 as an upper bound. `configs/descriptors_all.yaml` uses **-3 to 8**
because a Prior-training corpus should include broader polarity and hydrophobicity than a
final lead-selection set.

### `tpsa`

Topological polar surface area estimates polar surface from fragment contributions,
reported in A^2. It is commonly used as a permeability and oral-availability proxy.

Normal small-molecule values are about 0-250 A^2. Oral drug-like space often uses
20-140 A^2, while CNS-oriented work is usually stricter. `configs/descriptors_all.yaml`
uses **3-170** to exclude completely apolar hydrocarbons and extreme polar outliers while
retaining broad chemistry.

### `hbd`

Hydrogen bond donor count is the number of donor groups recognized by RDKit Lipinski
rules. It contributes to solubility, permeability, and target-binding patterns.

Normal values are usually 0-10. Drug-like rules commonly use **0-5**, which
`configs/descriptors_all.yaml` adopts (**0-5**).

### `hba`

Hydrogen bond acceptor count is the number of acceptor atoms/groups recognized by RDKit
Lipinski rules.

Normal values are usually 0-20. Drug-like rules commonly use **0-10**.
`configs/descriptors_all.yaml` uses **0-12** to keep a broader pretraining distribution
while excluding highly polar outliers.

### `qed`

QED is RDKit's quantitative estimate of drug-likeness. It combines multiple properties
into a value from 0 to 1, where higher values are more similar to known oral drugs.

The normal interval is exactly **0-1**. Drug-like molecules often have QED above
0.3-0.4, but QED is a ranking/metadata descriptor, not a reliable universal hard filter.
CuMAr currently keeps **0-1**, which records QED but does not narrow the dataset.

### `molar_refractivity`

Molar refractivity is RDKit Crippen `MolMR`, a fragment-based estimate related to
molecular volume and polarizability.

Normal values for small molecules are roughly 10-250, and many drug-like molecules fall
around 40-130. CuMAr should **not hard-filter by default** on molar refractivity because
it is strongly correlated with size and hydrophobic atom content. Keep it for analysis,
sampling, and detecting distribution drift.

## Hydrogen-Bonding And Flexibility

### `rotatable_bonds`

Rotatable bond count estimates molecular flexibility. Very high flexibility can reduce
oral bioavailability and increase conformational entropy costs.

Normal values are roughly 0-30. Veber-style drug-like filtering often uses **0-10**.
`configs/descriptors_all.yaml` uses **0-14** because the pretraining corpus can include
more flexible molecules than final lead-like subsets.

### `veber_violations`

This is a compact count of two Veber-style violations implemented in CuMAr:
`rotatable_bonds > 10` and `tpsa > 140`.

The possible interval is **0-2**. Drug-like molecules usually have **0** violations.
CuMAr should **not hard-filter by default** on this aggregate because TPSA and rotatable
bonds are already available as separate bounded descriptors. Keep it as convenient
metadata for reporting and optional subset creation.

## Topology And Ring Descriptors

### `ring_count`

Ring count is the total number of rings in the RDKit ring information. It captures
cyclic complexity but does not distinguish aromatic, aliphatic, fused, bridged, or
macrocyclic systems.

Normal small-molecule values are roughly 0-12. Drug-like molecules commonly contain
1-5 rings. `configs/descriptors_all.yaml` uses **0-10** to remove extreme ring-rich
structures while preserving complex scaffold chemistry.

### `aromatic_ring_count`

Aromatic ring count is the number of aromatic rings. It helps track aromaticity and
flatness, both important for medicinal chemistry and dataset bias.

Normal values are roughly 0-8. Many drug-like molecules have 0-4 aromatic rings.
`configs/descriptors_all.yaml` uses **0-8**, which mainly removes extreme polyaromatic
structures.

### `fraction_csp3`

Fraction Csp3 is the fraction of carbon atoms that are sp3-hybridized. Higher values
usually indicate more three-dimensional, saturated character; lower values indicate
more unsaturation or aromaticity.

The mathematical interval is **0-1**. Drug-like use is task-dependent, but values around
0.2-0.8 are often considered a useful range for balanced collections. CuMAr uses **0-1**
because Fsp3 should guide reporting and stratified sampling, not hard rejection.

### `aliphatic_ring_count`

Aliphatic ring count is the number of non-aromatic rings. It helps identify saturated
and partially saturated cyclic content.

Normal values are roughly 0-8; many drug-like molecules have 0-3. CuMAr should
**not hard-filter by default** on this descriptor. It is useful for ensuring the dataset
does not collapse into overly flat aromatic chemistry.

### `saturated_ring_count`

Saturated ring count is the number of fully saturated rings. It is a more specific
measure of saturated cyclic topology than aliphatic ring count.

Normal values are roughly 0-8; many drug-like molecules have 0-3. CuMAr should
**not hard-filter by default**. Use it for distribution monitoring and optional
descriptor-stratified sampling.

### `heterocycle_count`

Heterocycle count is the number of rings containing at least one heteroatom. Heterocycles
are central in medicinal chemistry and heavily influence polarity, binding, and
synthetic patterns.

Normal values are roughly 0-8; drug-like molecules often have 0-4. CuMAr should
**not hard-filter by default** because heterocycle frequency is source-dependent and
important for training distribution control.

### `aromatic_heterocycle_count`

This counts aromatic heterocycles, such as pyridines, imidazoles, and related ring
systems.

Normal values are roughly 0-6; drug-like molecules often have 0-3. CuMAr should
**not hard-filter by default**. Keep it to monitor medicinal-chemistry signal and
heteroaromatic bias.

### `saturated_heterocycle_count`

This counts saturated heterocycles, such as morpholine-like and piperazine-like rings.
It captures a different part of chemical space from aromatic heterocycles.

Normal values are roughly 0-6; drug-like molecules often have 0-2. CuMAr should
**not hard-filter by default**. It is useful for balancing three-dimensional and
medicinally common saturated ring systems.

### `bridgehead_atom_count`

Bridgehead atom count identifies atoms shared by bridged ring systems. Higher values
often indicate compact, complex, or natural-product-like topology.

Normal values are usually 0-8, and many drug-like molecules have 0-2. CuMAr should
**not hard-filter by default**. The descriptor is valuable for complexity reporting,
but hard filtering would remove legitimate complex scaffolds.

### `spiro_atom_count`

Spiro atom count identifies atoms shared by two rings through a single atom. Spiro
motifs are important for three-dimensionality and scaffold diversity.

Normal values are usually 0-4, and most drug-like molecules have 0-1. CuMAr should
**not hard-filter by default**. Keep it for structural diversity analysis.

### `largest_ring_size`

Largest ring size is the atom count of the largest ring in the molecule. Acyclic
molecules have value 0.

Normal values are roughly 0-18 for broad small-molecule collections. Most classical
drug-like rings are 5-7 atoms, but macrocycles are a legitimate separate regime. CuMAr
should **not hard-filter by default** on this descriptor; macrocycle handling should be
source- and project-specific.

### `macrocycle_count`

Macrocycle count is the number of rings with at least 12 atoms in the current
implementation.

Normal values are usually 0-3; most oral drug-like collections are dominated by 0.
CuMAr should **not hard-filter by default**. Macrocycles may be rare but useful for
chemical diversity, and separate source controls are safer than a global exclusion.

## Composition Descriptors

### `formal_charge`

Formal charge is the sum of atom formal charges after standardization. It is useful for
excluding extreme ionic structures and salts that survived cleanup.

Normal values are roughly -3 to +3. Drug-like neutral or zwitterionic molecules often
fall between -1 and +1. `configs/descriptors_all.yaml` enforces **0** (strictly neutral
standardized molecules after salt removal and neutralization).

### `heteroatom_count`

Heteroatom count is the number of non-carbon, non-hydrogen atoms. In the current allowed
element set this mainly covers B, N, O, F, Si, P, S, Cl, Br, and I.

Normal values are roughly 0-40; drug-like molecules often have 2-15.
`configs/descriptors_all.yaml` uses **1-20** to ensure at least one heteroatom while
excluding extreme heteroatom-dense structures.

### `carbon_count`

Carbon count is the number of carbon atoms. It tracks hydrocarbon skeleton size and is
closely related to molecular weight and heavy atom count.

Normal values are roughly 1-80; drug-like molecules often have 8-35.
`configs/descriptors_all.yaml` disables `carbon_count` (`enabled: false`) because
molecular weight and heavy-atom bounds already control size extremes.

### `nitrogen_count`

Nitrogen count tracks amines, amides, heteroaromatics, nitriles, and related groups.
It is important for basicity, hydrogen bonding, and medicinal-chemistry patterns.

Normal values are roughly 0-15; drug-like molecules often have 0-6.
`configs/descriptors_all.yaml` uses **0-15** to exclude extreme poly-nitrogen outliers
while retaining broad medicinal chemistry.

### `oxygen_count`

Oxygen count tracks alcohols, ethers, carbonyls, acids, esters, and related groups.
It is important for polarity and hydrogen bonding.

Normal values are roughly 0-20; drug-like molecules often have 0-8. CuMAr should
**not hard-filter by default** because TPSA, HBA, HBD, and charge already capture the
main filtering risk.

### `sulfur_count`

Sulfur count tracks thioethers, sulfones, sulfonamides, thiophenes, and related groups.

Normal values are roughly 0-6; drug-like molecules often have 0-2. CuMAr should
**not hard-filter by default**. Very unusual sulfur chemistry is better handled by
allowed elements and structural-alert rules.

### `halogen_count`

Halogen count covers F, Cl, Br, and I. Halogens affect lipophilicity, molecular weight,
binding interactions, and vendor-space bias.

Normal values are roughly 0-10; drug-like molecules often have 0-4. CuMAr should
**not hard-filter by default**. Use logP, molecular weight, and structural alerts for
hard filtering; keep halogen count for reporting and sampling.

## Synthetic Accessibility And Drug-Likeness Rules

### `sa_score`

SA score is RDKit's contributed synthetic-accessibility score. Lower values are easier
to synthesize; higher values are harder. The score is heuristic and should not be treated
as proof of synthesizability.

The usual interval is approximately **1-10**. Many purchasable or medicinal-chemistry
molecules are below about 6, but natural products and complex scaffolds can be higher.
`configs/descriptors_all.yaml` uses **0-7** to remove the most synthetically intractable
outliers while retaining broad chemical diversity.

### `lipinski_violations`

This is the count of Lipinski rule-of-five violations implemented in CuMAr:
`molecular_weight > 500`, `logp > 5`, `hbd > 5`, and `hba > 10`.

The possible interval is **0-4**. Classical oral drug-like molecules usually have 0-1
violations, and sometimes 2 are accepted depending on target class. CuMAr should
**not hard-filter by default** on this aggregate because the underlying properties are
already configurable individually and the Prior dataset should be broader than oral
lead-like space.

## Complexity Descriptor

### `mce18`

MCE-18 is a medicinal-chemistry evolution descriptor intended to reward structural
complexity features such as aromatic rings, non-aromatic rings, chirality, spiro atoms,
and carbon saturation patterns, scaled by a topological index.

MCE-18 does not have a universal "normal" or "drug-like" cutoff that is appropriate
across all source mixtures. Values are implementation-dependent and should be compared
within a fixed RDKit/CuMAr version. `configs/descriptors_all.yaml` applies a minimal
lower bound of **1** (`lower: 1`, `upper: null`) to filter out trivial zero-complexity
structures while retaining all higher-complexity chemistry for reporting and analysis.

## Configuration Notes

Descriptors can be disabled in the descriptor config. Disabled descriptors are not
calculated during annotation and are ignored by filtering. Descriptors with `lower: null`
and `upper: null` are calculated as metadata but are not used as hard filters.

The default broad filtering policy is:

```yaml
descriptors:
  rules_path: descriptors_all.yaml
```

Per-run overrides should be used when building specialized subsets. For Prior pretraining,
prefer broad descriptor bounds plus scaffold/source controls over narrow drug-like
filtering.
