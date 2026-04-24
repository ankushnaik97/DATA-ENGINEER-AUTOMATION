"""Tests for schema detection."""

import pytest
import pandas as pd
import asyncio
from app.services.schema.detector import SchemaDetector


@pytest.fixture
def detector():
    return SchemaDetector()


@pytest.fixture
def sample_df():
    return pd.DataFrame({
        "id": [1, 2, 3],
        "name": ["Alice", "Bob", "Charlie"],
        "age": [30, 25, 35],
        "salary": [70000.50, 60000.0, 80000.75],
        "is_active": [True, False, True],
        "created_at": pd.to_datetime(["2024-01-01", "2024-02-01", "2024-03-01"]),
    })


class TestSchemaDetector:
    def test_detect_basic(self, detector, sample_df):
        schema = asyncio.get_event_loop().run_until_complete(
            detector.detect_from_dataframe(sample_df, "users")
        )
        assert schema["table_name"] == "users"
        assert len(schema["columns"]) == 6
        assert schema["checksum"]

    def test_detect_types(self, detector, sample_df):
        schema = asyncio.get_event_loop().run_until_complete(
            detector.detect_from_dataframe(sample_df, "users")
        )
        col_map = {c["name"]: c for c in schema["columns"]}
        assert "INT" in col_map["id"]["sql_type"].upper() or "BIGINT" in col_map["id"]["sql_type"].upper()
        assert "DOUBLE" in col_map["salary"]["sql_type"].upper() or "FLOAT" in col_map["salary"]["sql_type"].upper() or "PRECISION" in col_map["salary"]["sql_type"].upper()

    def test_generate_create_sql(self, detector, sample_df):
        schema = asyncio.get_event_loop().run_until_complete(
            detector.detect_from_dataframe(sample_df, "users")
        )
        sql = asyncio.get_event_loop().run_until_complete(
            detector.generate_create_table_sql(schema)
        )
        assert "CREATE TABLE" in sql
        assert '"users"' in sql
        assert '"name"' in sql

    def test_compare_schemas_no_change(self, detector, sample_df):
        schema = asyncio.get_event_loop().run_until_complete(
            detector.detect_from_dataframe(sample_df, "users")
        )
        diff = asyncio.get_event_loop().run_until_complete(
            detector.compare_schemas(schema, schema)
        )
        assert diff["has_changes"] is False

    def test_compare_schemas_with_changes(self, detector):
        df1 = pd.DataFrame({"a": [1], "b": ["x"]})
        df2 = pd.DataFrame({"a": [1], "c": [3.14]})

        s1 = asyncio.get_event_loop().run_until_complete(detector.detect_from_dataframe(df1, "t"))
        s2 = asyncio.get_event_loop().run_until_complete(detector.detect_from_dataframe(df2, "t"))

        diff = asyncio.get_event_loop().run_until_complete(detector.compare_schemas(s1, s2))
        assert diff["has_changes"] is True
        assert any(c["name"] == "c" for c in diff["added_columns"])
        assert any(c["name"] == "b" for c in diff["removed_columns"])

    def test_generate_migration(self, detector):
        df1 = pd.DataFrame({"a": [1], "b": ["x"]})
        df2 = pd.DataFrame({"a": [1], "b": ["x"], "c": [3.14]})

        s1 = asyncio.get_event_loop().run_until_complete(detector.detect_from_dataframe(df1, "t"))
        s2 = asyncio.get_event_loop().run_until_complete(detector.detect_from_dataframe(df2, "t"))

        diff = asyncio.get_event_loop().run_until_complete(detector.compare_schemas(s1, s2))
        migration = asyncio.get_event_loop().run_until_complete(
            detector.generate_migration_sql(diff, "t")
        )
        assert "ADD COLUMN" in migration["up"]
        assert "DROP COLUMN" in migration["down"]
