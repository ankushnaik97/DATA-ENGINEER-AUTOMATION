"""Base ingestor interface."""

from __future__ import annotations

import abc
from dataclasses import dataclass, field
from typing import Any

import pandas as pd


@dataclass
class IngestionResult:
    """Result of an ingestion operation."""
    success: bool
    rows_ingested: int = 0
    source: str = ""
    destination: str = ""
    error: str | None = None
    metadata: dict[str, Any] = field(default_factory=dict)


class BaseIngestor(abc.ABC):
    """Abstract base class for all data ingestors."""

    @abc.abstractmethod
    async def test_connection(self) -> bool:
        """Test if the data source is reachable."""
        ...

    @abc.abstractmethod
    async def extract(self, **kwargs) -> pd.DataFrame:
        """Extract data from the source."""
        ...

    @abc.abstractmethod
    async def load(self, df: pd.DataFrame, **kwargs) -> IngestionResult:
        """Load data into the target."""
        ...

    async def extract_and_load(self, **kwargs) -> IngestionResult:
        """Full extract-load cycle."""
        df = await self.extract(**kwargs)
        return await self.load(df, **kwargs)

    @abc.abstractmethod
    async def get_schema(self, table_name: str | None = None) -> dict[str, Any]:
        """Get schema information from the source."""
        ...

    @abc.abstractmethod
    async def list_tables(self) -> list[str]:
        """List available tables/datasets."""
        ...
