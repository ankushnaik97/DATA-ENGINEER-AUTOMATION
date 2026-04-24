"""Tests for the transformation engine."""

import pytest
import pandas as pd
import asyncio
from app.services.transformation.engine import TransformationEngine


@pytest.fixture
def engine():
    return TransformationEngine()


@pytest.fixture
def sample_df():
    return pd.DataFrame({
        "name": ["Alice", "Bob", "Charlie", "Alice", "Eve"],
        "age": [30, 25, 35, 30, 28],
        "city": ["NYC", "LA", "NYC", "NYC", "LA"],
        "salary": [70000, 60000, 80000, 70000, 65000],
        "email": ["alice@test.com", "bob@test.com", None, "alice@test.com", "eve@test.com"],
    })


class TestTransformations:
    def test_filter_rows(self, engine, sample_df):
        result = asyncio.get_event_loop().run_until_complete(
            engine.apply_transformations(sample_df, [
                {"type": "filter_rows", "params": {"condition": "age > 28"}}
            ])
        )
        assert len(result) == 3
        assert all(result["age"] > 28)

    def test_select_columns(self, engine, sample_df):
        result = asyncio.get_event_loop().run_until_complete(
            engine.apply_transformations(sample_df, [
                {"type": "select_columns", "params": {"columns": ["name", "age"]}}
            ])
        )
        assert list(result.columns) == ["name", "age"]

    def test_drop_columns(self, engine, sample_df):
        result = asyncio.get_event_loop().run_until_complete(
            engine.apply_transformations(sample_df, [
                {"type": "drop_columns", "params": {"columns": ["email", "salary"]}}
            ])
        )
        assert "email" not in result.columns
        assert "salary" not in result.columns

    def test_rename_columns(self, engine, sample_df):
        result = asyncio.get_event_loop().run_until_complete(
            engine.apply_transformations(sample_df, [
                {"type": "rename_columns", "params": {"mapping": {"name": "full_name", "city": "location"}}}
            ])
        )
        assert "full_name" in result.columns
        assert "location" in result.columns

    def test_deduplicate(self, engine, sample_df):
        result = asyncio.get_event_loop().run_until_complete(
            engine.apply_transformations(sample_df, [
                {"type": "deduplicate", "params": {"subset": ["name"]}}
            ])
        )
        assert len(result) == 4  # Alice appears twice

    def test_fill_nulls(self, engine, sample_df):
        result = asyncio.get_event_loop().run_until_complete(
            engine.apply_transformations(sample_df, [
                {"type": "fill_nulls", "params": {"strategy": "fill_value", "value": "unknown", "columns": ["email"]}}
            ])
        )
        assert result["email"].isna().sum() == 0

    def test_sort(self, engine, sample_df):
        result = asyncio.get_event_loop().run_until_complete(
            engine.apply_transformations(sample_df, [
                {"type": "sort", "params": {"by": ["age"], "ascending": True}}
            ])
        )
        assert list(result["age"]) == sorted(result["age"])

    def test_aggregate(self, engine, sample_df):
        result = asyncio.get_event_loop().run_until_complete(
            engine.apply_transformations(sample_df, [
                {"type": "aggregate", "params": {"group_by": ["city"], "aggregations": {"salary": "mean"}}}
            ])
        )
        assert len(result) == 2  # NYC and LA

    def test_string_transform(self, engine, sample_df):
        result = asyncio.get_event_loop().run_until_complete(
            engine.apply_transformations(sample_df, [
                {"type": "string_transform", "params": {"column": "name", "operation": "upper"}}
            ])
        )
        assert result["name"].iloc[0] == "ALICE"

    def test_chain_transformations(self, engine, sample_df):
        result = asyncio.get_event_loop().run_until_complete(
            engine.apply_transformations(sample_df, [
                {"type": "filter_rows", "params": {"condition": "age >= 28"}},
                {"type": "select_columns", "params": {"columns": ["name", "age", "salary"]}},
                {"type": "sort", "params": {"by": ["salary"], "ascending": False}},
                {"type": "deduplicate", "params": {"subset": ["name"]}},
            ])
        )
        assert len(result.columns) == 3
        assert len(result) <= 4

    def test_sql_transform(self, engine, sample_df):
        result = asyncio.get_event_loop().run_until_complete(
            engine.apply_sql_transform(sample_df, "SELECT city, AVG(salary) as avg_salary FROM source GROUP BY city")
        )
        assert "avg_salary" in result.columns
        assert len(result) == 2
