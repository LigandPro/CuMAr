"""Base classes for molecular data sources."""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Iterable

from cumar.config import SourceConfig
from cumar.schemas import RawMoleculeRecord


class MolecularSource(ABC):
    """Abstract source reader for raw molecular datasets."""

    def __init__(self, config: SourceConfig) -> None:
        self.config = config

    @property
    def name(self) -> str:
        """Return the configured source name."""

        return self.config.name

    @abstractmethod
    def records(self) -> Iterable[RawMoleculeRecord]:
        """Yield raw records from the source."""

