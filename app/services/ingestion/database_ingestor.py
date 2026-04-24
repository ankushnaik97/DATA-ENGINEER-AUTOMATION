"""Database ingestor - supports PostgreSQL, MySQL, SQLite, MSSQL."""

from __future__ import annotations

import asyncio
from typing import Any

import pandas as pd
from sqlalchemy import create_engine, text, inspect

from app.services.ingestion.base import BaseIngestor, IngestionResult
from loguru import logger


class DatabaseIngestor(BaseIngestor):
    """Ingest data from relational databases."""

    def __init__(self, connection_string: str, schema: str | None = None):
        self.connection_string = connection_string
        self.schema = schema
        # Use sync engine for pandas compatibility
        self._engine = create_engine(connection_string)

    async def test_connection(self) -> bool:
        try:
            def _test():
                with self._engine.connect() as conn:
                    conn.execute(text("SELECT 1"))
                return True
            return await asyncio.to_thread(_test)
        except Exception as e:
            logger.error(f"Connection test failed: {e}")
            return False

    async def extract(self, **kwargs) -> pd.DataFrame:
        table = kwargs.get("table")
        query = kwargs.get("query")
        chunk_size = kwargs.get("chunk_size")
        limit = kwargs.get("limit")

        def _extract():
            if query:
                return pd.read_sql(text(query), self._engine)
            elif table:
                sql = f"SELECT * FROM {self._quote_identifier(table)}"
                if limit:
                    sql += f" LIMIT {int(limit)}"
                return pd.read_sql(text(sql), self._engine)
            else:
                raise ValueError("Either 'table' or 'query' must be provided")

        return await asyncio.to_thread(_extract)

    async def load(self, df: pd.DataFrame, **kwargs) -> IngestionResult:
        target_table = kwargs.get("target_table", kwargs.get("table", "output"))
        if_exists = kwargs.get("if_exists", "append")  # append, replace, fail

        try:
            def _load():
                df.to_sql(
                    target_table,
                    self._engine,
                    if_exists=if_exists,
                    index=False,
                    schema=self.schema,
                )
                return len(df)

            rows = await asyncio.to_thread(_load)
            return IngestionResult(
                success=True,
                rows_ingested=rows,
                source="dataframe",
                destination=target_table,
            )
        except Exception as e:
            logger.error(f"Load failed: {e}")
            return IngestionResult(success=False, error=str(e))

    async def get_schema(self, table_name: str | None = None) -> dict[str, Any]:
        def _get_schema():
            inspector = inspect(self._engine)
            if table_name:
                columns = inspector.get_columns(table_name, schema=self.schema)
                pk = inspector.get_pk_constraint(table_name, schema=self.schema)
                indexes = inspector.get_indexes(table_name, schema=self.schema)
                fks = inspector.get_foreign_keys(table_name, schema=self.schema)
                return {
                    "table": table_name,
                    "columns": [
                        {
                            "name": c["name"],
                            "type": str(c["type"]),
                            "nullable": c.get("nullable", True),
                            "default": str(c.get("default")) if c.get("default") else None,
                        }
                        for c in columns
                    ],
                    "primary_key": pk.get("constrained_columns", []) if pk else [],
                    "indexes": [
                        {"name": idx["name"], "columns": idx["column_names"], "unique": idx["unique"]}
                        for idx in indexes
                    ],
                    "foreign_keys": [
                        {
                            "columns": fk["constrained_columns"],
                            "referred_table": fk["referred_table"],
                            "referred_columns": fk["referred_columns"],
                        }
                        for fk in fks
                    ],
                }
            else:
                tables = inspector.get_table_names(schema=self.schema)
                result = {}
                for t in tables:
                    cols = inspector.get_columns(t, schema=self.schema)
                    result[t] = [{"name": c["name"], "type": str(c["type"])} for c in cols]
                return result

        return await asyncio.to_thread(_get_schema)

    async def list_tables(self) -> list[str]:
        def _list():
            inspector = inspect(self._engine)
            return inspector.get_table_names(schema=self.schema)
        return await asyncio.to_thread(_list)

    async def execute_sql(self, sql: str, params: dict | None = None) -> pd.DataFrame:
        """Execute arbitrary SQL and return results."""
        def _exec():
            with self._engine.connect() as conn:
                result = conn.execute(text(sql), params or {})
                if result.returns_rows:
                    return pd.DataFrame(result.fetchall(), columns=result.keys())
                conn.commit()
                return pd.DataFrame()
        return await asyncio.to_thread(_exec)

    async def get_row_count(self, table: str) -> int:
        def _count():
            with self._engine.connect() as conn:
                result = conn.execute(text(f"SELECT COUNT(*) FROM {self._quote_identifier(table)}"))
                return result.scalar()
        return await asyncio.to_thread(_count)

    @staticmethod
    def _quote_identifier(name: str) -> str:
        """Safely quote a SQL identifier to prevent injection."""
        if not all(c.isalnum() or c in ('_', '.') for c in name):
            raise ValueError(f"Invalid identifier: {name}")
        return f'"{name}"'
