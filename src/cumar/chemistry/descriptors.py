"""Descriptor registry and calculation functions."""

from __future__ import annotations

from collections.abc import Callable, Iterable
from dataclasses import dataclass

from rdkit import Chem
from rdkit.Chem import Crippen, Descriptors, Lipinski, QED, rdMolDescriptors
from rdkit.Contrib.SA_Score import sascorer

DescriptorValue = float | int
DescriptorCalculator = Callable[[Chem.Mol], DescriptorValue]


@dataclass(frozen=True)
class DescriptorDefinition:
    """One registered numeric descriptor."""

    name: str
    value_type: type[int] | type[float]
    category: str
    label: str
    calculator: DescriptorCalculator


def calculate_descriptors(
    molecule: Chem.Mol,
    descriptor_names: Iterable[str] | None = None,
) -> dict[str, DescriptorValue]:
    """Calculate selected registered descriptors for one RDKit molecule."""

    selected_names = (
        DESCRIPTOR_NAMES if descriptor_names is None else tuple(descriptor_names)
    )
    unknown = sorted(set(selected_names) - set(DESCRIPTOR_REGISTRY))
    if unknown:
        unknown_text = ", ".join(unknown)
        raise ValueError(f"Unknown descriptor(s): {unknown_text}")
    return {
        name: DESCRIPTOR_REGISTRY[name].calculator(molecule)
        for name in selected_names
    }


def calculate_qed(molecule: Chem.Mol) -> float:
    """Calculate QED for one RDKit molecule."""

    return float(QED.qed(molecule))


def calculate_sa_score(molecule: Chem.Mol) -> float:
    """Calculate synthetic accessibility score for one RDKit molecule."""

    return float(sascorer.calculateScore(molecule))


def calculate_mce18(molecule: Chem.Mol) -> float:
    """Calculate the MCE-18 medicinal chemistry evolution descriptor."""

    aromatic_ring_present = int(rdMolDescriptors.CalcNumAromaticRings(molecule) > 0)
    non_aromatic_ring_present = int(rdMolDescriptors.CalcNumAliphaticRings(molecule) > 0)
    chiral_center_present = int(
        bool(Chem.FindMolChiralCenters(molecule, includeUnassigned=True))
    )
    spiro_present = int(rdMolDescriptors.CalcNumSpiroAtoms(molecule) > 0)

    carbon_atoms = [
        atom for atom in molecule.GetAtoms() if atom.GetAtomicNum() == 6
    ]
    carbon_count = len(carbon_atoms)
    sp3_carbons = [
        atom
        for atom in carbon_atoms
        if atom.GetHybridization() == Chem.rdchem.HybridizationType.SP3
    ]
    if carbon_count:
        sp3_fraction = len(sp3_carbons) / carbon_count
        cyclic_sp3_fraction = sum(atom.IsInRing() for atom in sp3_carbons) / carbon_count
        acyclic_sp3_fraction = (
            sum(not atom.IsInRing() for atom in sp3_carbons) / carbon_count
        )
    else:
        sp3_fraction = 0.0
        cyclic_sp3_fraction = 0.0
        acyclic_sp3_fraction = 0.0

    complexity_term = (
        aromatic_ring_present
        + non_aromatic_ring_present
        + chiral_center_present
        + spiro_present
        + (
            (sp3_fraction + cyclic_sp3_fraction - acyclic_sp3_fraction)
            / (1.0 + sp3_fraction)
        )
    )
    return complexity_term * _normalized_quadratic_index_1(molecule)


def _normalized_quadratic_index_1(molecule: Chem.Mol) -> float:
    heavy_atoms = [atom for atom in molecule.GetAtoms() if atom.GetAtomicNum() > 1]
    heavy_atom_count = len(heavy_atoms)
    first_zagreb_index = sum(
        _heavy_atom_degree(atom) ** 2
        for atom in heavy_atoms
    )
    return 3.0 - (2.0 * heavy_atom_count) + (first_zagreb_index / 2.0)


def _heavy_atom_degree(atom: Chem.Atom) -> int:
    return sum(
        neighbor.GetAtomicNum() > 1
        for neighbor in atom.GetNeighbors()
    )


def _formal_charge(molecule: Chem.Mol) -> int:
    return sum(atom.GetFormalCharge() for atom in molecule.GetAtoms())


def _atom_count(molecule: Chem.Mol, atomic_num: int) -> int:
    return sum(atom.GetAtomicNum() == atomic_num for atom in molecule.GetAtoms())


def _heteroatom_count(molecule: Chem.Mol) -> int:
    return sum(
        atom.GetAtomicNum() not in {1, 6}
        for atom in molecule.GetAtoms()
    )


def _halogen_count(molecule: Chem.Mol) -> int:
    return sum(
        atom.GetAtomicNum() in {9, 17, 35, 53}
        for atom in molecule.GetAtoms()
    )


def _largest_ring_size(molecule: Chem.Mol) -> int:
    atom_rings = molecule.GetRingInfo().AtomRings()
    if not atom_rings:
        return 0
    return max(len(ring) for ring in atom_rings)


def _macrocycle_count(molecule: Chem.Mol) -> int:
    return sum(len(ring) >= 12 for ring in molecule.GetRingInfo().AtomRings())


def _lipinski_violations(molecule: Chem.Mol) -> int:
    return sum(
        (
            Descriptors.MolWt(molecule) > 500.0,
            Crippen.MolLogP(molecule) > 5.0,
            Lipinski.NumHDonors(molecule) > 5,
            Lipinski.NumHAcceptors(molecule) > 10,
        )
    )


def _veber_violations(molecule: Chem.Mol) -> int:
    return sum(
        (
            Lipinski.NumRotatableBonds(molecule) > 10,
            rdMolDescriptors.CalcTPSA(molecule) > 140.0,
        )
    )


DESCRIPTOR_DEFINITIONS = (
    DescriptorDefinition(
        "molecular_weight",
        float,
        "size",
        "Molecular weight",
        lambda molecule: float(Descriptors.MolWt(molecule)),
    ),
    DescriptorDefinition(
        "heavy_atom_count",
        int,
        "size",
        "Heavy atom count",
        lambda molecule: int(molecule.GetNumHeavyAtoms()),
    ),
    DescriptorDefinition(
        "logp",
        float,
        "physchem",
        "cLogP",
        lambda molecule: float(Crippen.MolLogP(molecule)),
    ),
    DescriptorDefinition(
        "tpsa",
        float,
        "physchem",
        "TPSA",
        lambda molecule: float(rdMolDescriptors.CalcTPSA(molecule)),
    ),
    DescriptorDefinition(
        "hbd",
        int,
        "physchem",
        "Hydrogen bond donors",
        lambda molecule: int(Lipinski.NumHDonors(molecule)),
    ),
    DescriptorDefinition(
        "hba",
        int,
        "physchem",
        "Hydrogen bond acceptors",
        lambda molecule: int(Lipinski.NumHAcceptors(molecule)),
    ),
    DescriptorDefinition(
        "rotatable_bonds",
        int,
        "topology",
        "Rotatable bonds",
        lambda molecule: int(Lipinski.NumRotatableBonds(molecule)),
    ),
    DescriptorDefinition(
        "ring_count",
        int,
        "topology",
        "Ring count",
        lambda molecule: int(molecule.GetRingInfo().NumRings()),
    ),
    DescriptorDefinition(
        "aromatic_ring_count",
        int,
        "topology",
        "Aromatic rings",
        lambda molecule: int(rdMolDescriptors.CalcNumAromaticRings(molecule)),
    ),
    DescriptorDefinition(
        "fraction_csp3",
        float,
        "topology",
        "Fraction Csp3",
        lambda molecule: float(rdMolDescriptors.CalcFractionCSP3(molecule)),
    ),
    DescriptorDefinition(
        "formal_charge",
        int,
        "composition",
        "Formal charge",
        _formal_charge,
    ),
    DescriptorDefinition(
        "sa_score",
        float,
        "synthesis",
        "SA score",
        calculate_sa_score,
    ),
    DescriptorDefinition(
        "qed",
        float,
        "physchem",
        "QED",
        calculate_qed,
    ),
    DescriptorDefinition(
        "molar_refractivity",
        float,
        "physchem",
        "Molar refractivity",
        lambda molecule: float(Crippen.MolMR(molecule)),
    ),
    DescriptorDefinition(
        "heteroatom_count",
        int,
        "composition",
        "Heteroatom count",
        _heteroatom_count,
    ),
    DescriptorDefinition(
        "carbon_count",
        int,
        "composition",
        "Carbon count",
        lambda molecule: _atom_count(molecule, 6),
    ),
    DescriptorDefinition(
        "nitrogen_count",
        int,
        "composition",
        "Nitrogen count",
        lambda molecule: _atom_count(molecule, 7),
    ),
    DescriptorDefinition(
        "oxygen_count",
        int,
        "composition",
        "Oxygen count",
        lambda molecule: _atom_count(molecule, 8),
    ),
    DescriptorDefinition(
        "sulfur_count",
        int,
        "composition",
        "Sulfur count",
        lambda molecule: _atom_count(molecule, 16),
    ),
    DescriptorDefinition(
        "halogen_count",
        int,
        "composition",
        "Halogen count",
        _halogen_count,
    ),
    DescriptorDefinition(
        "aliphatic_ring_count",
        int,
        "topology",
        "Aliphatic rings",
        lambda molecule: int(rdMolDescriptors.CalcNumAliphaticRings(molecule)),
    ),
    DescriptorDefinition(
        "saturated_ring_count",
        int,
        "topology",
        "Saturated rings",
        lambda molecule: int(rdMolDescriptors.CalcNumSaturatedRings(molecule)),
    ),
    DescriptorDefinition(
        "heterocycle_count",
        int,
        "topology",
        "Heterocycles",
        lambda molecule: int(rdMolDescriptors.CalcNumHeterocycles(molecule)),
    ),
    DescriptorDefinition(
        "aromatic_heterocycle_count",
        int,
        "topology",
        "Aromatic heterocycles",
        lambda molecule: int(rdMolDescriptors.CalcNumAromaticHeterocycles(molecule)),
    ),
    DescriptorDefinition(
        "saturated_heterocycle_count",
        int,
        "topology",
        "Saturated heterocycles",
        lambda molecule: int(rdMolDescriptors.CalcNumSaturatedHeterocycles(molecule)),
    ),
    DescriptorDefinition(
        "bridgehead_atom_count",
        int,
        "topology",
        "Bridgehead atoms",
        lambda molecule: int(rdMolDescriptors.CalcNumBridgeheadAtoms(molecule)),
    ),
    DescriptorDefinition(
        "spiro_atom_count",
        int,
        "topology",
        "Spiro atoms",
        lambda molecule: int(rdMolDescriptors.CalcNumSpiroAtoms(molecule)),
    ),
    DescriptorDefinition(
        "largest_ring_size",
        int,
        "topology",
        "Largest ring size",
        _largest_ring_size,
    ),
    DescriptorDefinition(
        "macrocycle_count",
        int,
        "topology",
        "Macrocycle count",
        _macrocycle_count,
    ),
    DescriptorDefinition(
        "lipinski_violations",
        int,
        "rules",
        "Lipinski violations",
        _lipinski_violations,
    ),
    DescriptorDefinition(
        "veber_violations",
        int,
        "rules",
        "Veber violations",
        _veber_violations,
    ),
    DescriptorDefinition(
        "mce18",
        float,
        "complexity",
        "MCE-18",
        calculate_mce18,
    ),
)

DESCRIPTOR_REGISTRY = {
    descriptor.name: descriptor
    for descriptor in DESCRIPTOR_DEFINITIONS
}
DESCRIPTOR_NAMES = tuple(descriptor.name for descriptor in DESCRIPTOR_DEFINITIONS)
