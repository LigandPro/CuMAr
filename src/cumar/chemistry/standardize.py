"""RDKit-based molecule standardization."""

from __future__ import annotations

from rdkit import Chem
from rdkit.Chem.MolStandardize import rdMolStandardize

from cumar.config import StandardizationConfig
from cumar.schemas import RawMoleculeRecord, RecordStatus, StandardizedMoleculeRecord


def _failed_record(record: RawMoleculeRecord, reason: str) -> StandardizedMoleculeRecord:
    return StandardizedMoleculeRecord(
        source=record.source,
        source_original_id=record.source_original_id,
        raw_smiles=record.raw_smiles,
        standardized_smiles="",
        canonical_smiles="",
        inchi="",
        inchikey="",
        inchikey_first_block="",
        standardization_status=RecordStatus.FAILED,
        standardization_reason=reason,
    )


def _has_radicals(molecule: Chem.Mol) -> bool:
    return any(atom.GetNumRadicalElectrons() for atom in molecule.GetAtoms())


def _has_carbon(molecule: Chem.Mol) -> bool:
    return any(atom.GetAtomicNum() == 6 for atom in molecule.GetAtoms())


def _clear_isotopes(molecule: Chem.Mol) -> None:
    for atom in molecule.GetAtoms():
        atom.SetIsotope(0)


def parse_smiles(smiles: str) -> Chem.Mol | None:
    """Parse and sanitize a SMILES string."""

    try:
        return Chem.MolFromSmiles(smiles, sanitize=True)
    except Exception:
        return None


def standardize_molecule(
    molecule: Chem.Mol,
    config: StandardizationConfig,
) -> Chem.Mol:
    """Apply deterministic RDKit standardization to a molecule."""

    standardized = Chem.Mol(molecule)
    _clear_isotopes(standardized)
    standardized = rdMolStandardize.Cleanup(standardized)

    if config.keep_largest_fragment:
        standardized = rdMolStandardize.LargestFragmentChooser(
            preferOrganic=True,
        ).choose(standardized)

    if config.neutralization:
        standardized = rdMolStandardize.Uncharger().uncharge(standardized)

    if config.tautomer_canonicalization:
        standardized = rdMolStandardize.TautomerEnumerator().Canonicalize(standardized)

    Chem.RemoveStereochemistry(standardized)

    Chem.SanitizeMol(standardized)
    return standardized


def standardize_record(
    record: RawMoleculeRecord,
    config: StandardizationConfig,
) -> StandardizedMoleculeRecord:
    """Standardize one raw molecule record."""

    raw_smiles = record.raw_smiles.strip()
    if not raw_smiles:
        return _failed_record(record, "empty_smiles")
    if ">" in raw_smiles:
        return _failed_record(record, "reaction_smiles")

    molecule = parse_smiles(raw_smiles)
    if molecule is None:
        return _failed_record(record, "parse_failure")

    if molecule.GetNumAtoms() == 0:
        return _failed_record(record, "empty_molecule")
    if _has_radicals(molecule):
        return _failed_record(record, "radical")

    try:
        standardized = standardize_molecule(molecule, config)
    except (RuntimeError, ValueError) as error:
        return _failed_record(record, f"standardization_failure:{error}")

    if standardized.GetNumAtoms() == 0:
        return _failed_record(record, "empty_standardized_molecule")
    if not _has_carbon(standardized):
        return _failed_record(record, "non_organic")
    if _has_radicals(standardized):
        return _failed_record(record, "radical")

    canonical_smiles = Chem.MolToSmiles(
        standardized,
        canonical=True,
        isomericSmiles=False,
    )
    try:
        inchi = Chem.MolToInchi(standardized)
        inchikey = Chem.InchiToInchiKey(inchi)
    except (RuntimeError, ValueError) as error:
        return _failed_record(record, f"inchi_failure:{error}")

    return StandardizedMoleculeRecord(
        source=record.source,
        source_original_id=record.source_original_id,
        raw_smiles=record.raw_smiles,
        standardized_smiles=canonical_smiles,
        canonical_smiles=canonical_smiles,
        inchi=inchi,
        inchikey=inchikey,
        inchikey_first_block=inchikey.split("-", maxsplit=1)[0],
        standardization_status=RecordStatus.ACCEPTED,
        standardization_reason=None,
    )
