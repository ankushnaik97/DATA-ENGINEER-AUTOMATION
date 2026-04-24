"""File-based data ingestor - CSV, JSON, Parquet, Excel."""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

import pandas as pd
from loguru import logger

from app.services.ingestion.base import BaseIngestor, IngestionResult


class FileIngestor(BaseIngestor):
    """Ingest data from local/remote files."""

    SUPPORTED_FORMATS = {"csv", "json", "parquet", "excel", "xlsx", "xls", "tsv", "jsonl"}

    def __init__(self, base_path: str = "./storage/uploads"):
        self.base_path = Path(base_path)
        self.base_path.mkdir(parents=True, exist_ok=True)

    async def test_connection(self) -> bool:
        return self.base_path.exists()

    async def extract(self, **kwargs) -> pd.DataFrame:
        file_path = kwargs.get("file_path", "")
        file_format = kwargs.get("format") or self._detect_format(file_path)
        options = kwargs.get("options", {})

        def _read():
            path = Path(file_path) if Path(file_path).is_absolute() else self.base_path / file_path
            if not path.exists():
                raise FileNotFoundError(f"File not found: {path}")

            # Ensure file is within allowed base path for absolute paths
            resolved = path.resolve()
            if not str(resolved).startswith(str(self.base_path.resolve())) and not Path(file_path).is_absolute():
                raise PermissionError("Access denied: file outside allowed directory")

            match file_format:
                case "csv":
                    return pd.read_csv(path, **options)
                case "tsv":
                    return pd.read_csv(path, sep="\t", **options)
                case "json":
                    return pd.read_json(path, **options)
                case "jsonl":
                    return pd.read_json(path, lines=True, **options)
                case "parquet":
                    return pd.read_parquet(path, **options)
                case "excel" | "xlsx" | "xls":
                    return pd.read_excel(path, **options)
                case _:
                    raise ValueError(f"Unsupported format: {file_format}")

        return await asyncio.to_thread(_read)

    async def load(self, df: pd.DataFrame, **kwargs) -> IngestionResult:
        file_path = kwargs.get("file_path", kwargs.get("output_path", ""))
        file_format = kwargs.get("format") or self._detect_format(file_path)
        options = kwargs.get("options", {})

        try:
            def _write():
                path = self.base_path / file_path if not Path(file_path).is_absolute() else Path(file_path)
                path.parent.mkdir(parents=True, exist_ok=True)

                match file_format:
                    case "csv":
                        df.to_csv(path, index=False, **options)
                    case "tsv":
                        df.to_csv(path, sep="\t", index=False, **options)
                    case "json":
                        df.to_json(path, orient="records", indent=2, **options)
                    case "jsonl":
                        df.to_json(path, orient="records", lines=True, **options)
                    case "parquet":
                        df.to_parquet(path, index=False, **options)
                    case "excel" | "xlsx":
                        df.to_excel(path, index=False, **options)
                    case _:
                        raise ValueError(f"Unsupported format: {file_format}")
                return len(df)

            rows = await asyncio.to_thread(_write)
            return IngestionResult(
                success=True,
                rows_ingested=rows,
                source="dataframe",
                destination=str(file_path),
            )
        except Exception as e:
            logger.error(f"File write failed: {e}")
            return IngestionResult(success=False, error=str(e))

    async def get_schema(self, table_name: str | None = None) -> dict[str, Any]:
        """Infer schema from file by reading a sample."""
        if not table_name:
            return {}
        df = await self.extract(file_path=table_name, options={"nrows": 100})
        return {
            "file": table_name,
            "columns": [
                {"name": col, "type": str(df[col].dtype), "null_count": int(df[col].isna().sum())}
                for col in df.columns
            ],
            "row_count_sample": len(df),
        }

    async def list_tables(self) -> list[str]:
        """List files in the base directory."""
        return [
            str(f.relative_to(self.base_path))
            for f in self.base_path.rglob("*")
            if f.is_file() and f.suffix.lstrip(".") in self.SUPPORTED_FORMATS
        ]

    @staticmethod
    def _detect_format(file_path: str) -> str:
        suffix = Path(file_path).suffix.lstrip(".").lower()
        return suffix if suffix else "csv"
