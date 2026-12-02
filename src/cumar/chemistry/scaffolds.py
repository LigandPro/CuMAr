"""Scaffold calculation functions."""

from __future__ import annotations

from rdkit import Chem
from rdkit.Chem.Scaffolds import MurckoScaffold


def bemis_murcko_scaffold(molecule: Chem.Mol) -> str:
    """Calculate the Bemis-Murcko scaffold SMILES."""

    scaffold = MurckoScaffold.GetScaffoldForMol(molecule)
    if scaffold.GetNumAtoms() == 0:
        return ""
    return Chem.MolToSmiles(scaffold, canonical=True, isomericSmiles=False)


def generic_scaffold(molecule: Chem.Mol) -> str:
    """Calculate the generic scaffold SMILES."""

    scaffold = MurckoScaffold.GetScaffoldForMol(molecule)
    if scaffold.GetNumAtoms() == 0:
        return ""
    generic = MurckoScaffold.MakeScaffoldGeneric(scaffold)
    return Chem.MolToSmiles(generic, canonical=True, isomericSmiles=False)
