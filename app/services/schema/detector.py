"""Schema detector - auto-detect schema from data sources and files."""

from __future__ import annotations

import asyncio
import hashlib
import json
from typing import Any

import pandas as pd
from loguru import logger


class SchemaDetector:
    """Automatically detect and track schemas from data sources."""

    # Mapping of pandas dtypes to SQL types
    DTYPE_TO_SQL = {
        "int64": "BIGINT",
        "int32": "INTEGER",
        "int16": "SMALLINT",
        "float64": "DOUBLE PRECISION",
        "float32": "REAL",
        "bool": "BOOLEAN",
        "datetime64[ns]": "TIMESTAMP",
        "datetime64[ns, UTC]": "TIMESTAMP WITH TIME ZONE",
        "object": "TEXT",
        "string": "TEXT",
        "category": "TEXT",
    }

    async def detect_from_dataframe(self, df: pd.DataFrame, table_name: str = "detected") -> dict[str, Any]:
        """Detect schema from a pandas DataFrame."""
        def _detect():
            columns = []
            for col in df.columns:
                dtype = str(df[col].dtype)
                sql_type = self._infer_sql_type(df[col], dtype)
                nullable = bool(df[col].isna().any())

                col_info = {
                    "name": col,
                    "pandas_type": dtype,
                    "sql_type": sql_type,
                    "nullable": nullable,
                    "max_length": None,
                }

                # For string columns, detect max length
                if dtype in ("object", "string"):
                    non_null = df[col].dropna().astype(str)
                    if len(non_null) > 0:
                        col_info["max_length"] = int(non_null.str.len().max())

                columns.append(col_info)

            schema = {
                "table_name": table_name,
                "columns": columns,
                "row_count": len(df),
            }
            schema["checksum"] = self._compute_checksum(schema)
            return schema

        return await asyncio.to_thread(_detect)

    def _infer_sql_type(self, series: pd.Series, dtype: str) -> str:
        """Infer the best SQL type for a column."""
        if dtype in self.DTYPE_TO_SQL:
            return self.DTYPE_TO_SQL[dtype]

        if dtype == "object":
            # Try to detect more specific types
            non_null = series.dropna()
            if len(non_null) == 0:
                return "TEXT"

            sample = non_null.head(100)

            # Check if it's actually numeric
            try:
                pd.to_numeric(sample)
                return "NUMERIC"
            except (ValueError, TypeError):
                pass

            # Check if it's a date
            try:
                pd.to_datetime(sample)
                return "TIMESTAMP"
            except (ValueError, TypeError):
                pass

            # Check if it's boolean-like
            unique = set(sample.str.lower().unique())
            if unique.issubset({"true", "false", "yes", "no", "1", "0", "t", "f"}):
                return "BOOLEAN"

            # String with length detection
            max_len = int(sample.astype(str).str.len().max())
            if max_len <= 50:
                return f"VARCHAR({max(max_len * 2, 50)})"
            elif max_len <= 255:
                return "VARCHAR(255)"
            else:
                return "TEXT"

        return "TEXT"

    @staticmethod
    def _compute_checksum(schema: dict) -> str:
        """Compute a checksum for schema comparison."""
        relevant = json.dumps(
            [{"name": c["name"], "sql_type": c["sql_type"], "nullable": c["nullable"]}
             for c in schema["columns"]],
            sort_keys=True,
        )
        return hashlib.sha256(relevant.encode()).hexdigest()[:16]

    async def generate_create_table_sql(
        self, schema: dict[str, Any], dialect: str = "postgresql"
    ) -> str:
        """Generate CREATE TABLE SQL from detected schema."""
        table_name = schema["table_name"]
        columns = schema["columns"]

        col_defs = []
        for col in columns:
            name = col["name"]
            sql_type = col["sql_type"]
            nullable = "NULL" if col.get("nullable", True) else "NOT NULL"
            col_defs.append(f'    "{name}" {sql_type} {nullable}')

        sql = f'CREATE TABLE IF NOT EXISTS "{table_name}" (\n'
        sql += ",\n".join(col_defs)
        sql += "\n);"
        return sql

    async def compare_schemas(
        self, old_schema: dict[str, Any], new_schema: dict[str, Any]
    ) -> dict[str, Any]:
        """Compare two schemas and detect changes."""
        old_cols = {c["name"]: c for c in old_schema.get("columns", [])}
        new_cols = {c["name"]: c for c in new_schema.get("columns", [])}

        added = [new_cols[c] for c in new_cols if c not in old_cols]
        removed = [old_cols[c] for c in old_cols if c not in new_cols]
        modified = []

        for name in old_cols:
            if name in new_cols:
                old = old_cols[name]
                new = new_cols[name]
                changes = {}
                if old.get("sql_type") != new.get("sql_type"):
                    changes["type_change"] = {"from": old["sql_type"], "to": new["sql_type"]}
                if old.get("nullable") != new.get("nullable"):
                    changes["nullable_change"] = {"from": old["nullable"], "to": new["nullable"]}
                if changes:
                    changes["column"] = name
                    modified.append(changes)

        return {
            "has_changes": bool(added or removed or modified),
            "added_columns": added,
            "removed_columns": removed,
            "modified_columns": modified,
            "old_checksum": old_schema.get("checksum"),
            "new_checksum": new_schema.get("checksum"),
        }

    async def generate_migration_sql(
        self, diff: dict[str, Any], table_name: str, dialect: str = "postgresql"
    ) -> dict[str, str]:
        """Generate migration SQL from a schema diff."""
        up_statements = []
        down_statements = []

        for col in diff.get("added_columns", []):
            nullable = "" if col.get("nullable", True) else " NOT NULL"
            up_statements.append(
                f'ALTER TABLE "{table_name}" ADD COLUMN "{col["name"]}" {col["sql_type"]}{nullable};'
            )
            down_statements.append(
                f'ALTER TABLE "{table_name}" DROP COLUMN "{col["name"]}";'
            )

        for col in diff.get("removed_columns", []):
            up_statements.append(
                f'ALTER TABLE "{table_name}" DROP COLUMN "{col["name"]}";'
            )
            nullable = "" if col.get("nullable", True) else " NOT NULL"
            down_statements.append(
                f'ALTER TABLE "{table_name}" ADD COLUMN "{col["name"]}" {col["sql_type"]}{nullable};'
            )

        for mod in diff.get("modified_columns", []):
            if "type_change" in mod:
                up_statements.append(
                    f'ALTER TABLE "{table_name}" ALTER COLUMN "{mod["column"]}" '
                    f'TYPE {mod["type_change"]["to"]};'
                )
                down_statements.append(
                    f'ALTER TABLE "{table_name}" ALTER COLUMN "{mod["column"]}" '
                    f'TYPE {mod["type_change"]["from"]};'
                )

        return {
            "up": "\n".join(up_statements),
            "down": "\n".join(down_statements),
        }
