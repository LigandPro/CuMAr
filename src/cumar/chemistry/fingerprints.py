"""Fingerprint and clustering helpers."""

from __future__ import annotations

from rdkit import Chem, DataStructs
from rdkit.Chem import rdFingerprintGenerator


def calculate_ecfp4(
    molecule: Chem.Mol,
    radius: int = 2,
    n_bits: int = 2048,
) -> DataStructs.ExplicitBitVect:
    """Calculate an ECFP4/Morgan fingerprint."""

    generator = rdFingerprintGenerator.GetMorganGenerator(
        radius=radius,
        fpSize=n_bits,
    )
    return generator.GetFingerprint(molecule)


def tanimoto_similarity(
    left: DataStructs.ExplicitBitVect,
    right: DataStructs.ExplicitBitVect,
) -> float:
    """Calculate Tanimoto similarity between two fingerprints."""

    return DataStructs.TanimotoSimilarity(left, right)
