"""Tests for data quality validation."""

import pytest
import pandas as pd
import asyncio
from app.services.quality.validator import DataQualityValidator
from app.services.quality.profiler import DataProfiler


@pytest.fixture
def validator():
    return DataQualityValidator()


@pytest.fixture
def profiler():
    return DataProfiler()


@pytest.fixture
def sample_df():
    return pd.DataFrame({
        "id": [1, 2, 3, 4, 5],
        "name": ["Alice", "Bob", None, "Dave", "Eve"],
        "email": ["a@test.com", "b@test.com", "c@test.com", "invalid", "e@test.com"],
        "age": [30, 25, 35, -5, 28],
        "score": [90.5, 85.0, 92.0, 88.0, 91.5],
    })


class TestValidator:
    def test_not_null_pass(self, validator, sample_df):
        results = asyncio.get_event_loop().run_until_complete(
            validator.validate_dataframe(sample_df, [
                {"type": "not_null", "column": "id", "name": "id_not_null"}
            ])
        )
        assert results[0]["passed"] is True

    def test_not_null_fail(self, validator, sample_df):
        results = asyncio.get_event_loop().run_until_complete(
            validator.validate_dataframe(sample_df, [
                {"type": "not_null", "column": "name", "name": "name_not_null"}
            ])
        )
        assert results[0]["passed"] is False
        assert results[0]["null_count"] == 1

    def test_unique_pass(self, validator, sample_df):
        results = asyncio.get_event_loop().run_until_complete(
            validator.validate_dataframe(sample_df, [
                {"type": "unique", "column": "id", "name": "id_unique"}
            ])
        )
        assert results[0]["passed"] is True

    def test_range_check(self, validator, sample_df):
        results = asyncio.get_event_loop().run_until_complete(
            validator.validate_dataframe(sample_df, [
                {"type": "range", "column": "age", "min": 0, "max": 120, "name": "age_range"}
            ])
        )
        assert results[0]["passed"] is False  # -5 is out of range
        assert results[0]["out_of_range_count"] == 1

    def test_row_count(self, validator, sample_df):
        results = asyncio.get_event_loop().run_until_complete(
            validator.validate_dataframe(sample_df, [
                {"type": "row_count", "min": 1, "max": 10, "name": "row_count_check"}
            ])
        )
        assert results[0]["passed"] is True

    def test_schema_match(self, validator, sample_df):
        results = asyncio.get_event_loop().run_until_complete(
            validator.validate_dataframe(sample_df, [
                {"type": "schema_match", "columns": ["id", "name", "email", "age", "score"], "name": "schema_check"}
            ])
        )
        assert results[0]["passed"] is True

    def test_multiple_rules(self, validator, sample_df):
        results = asyncio.get_event_loop().run_until_complete(
            validator.validate_dataframe(sample_df, [
                {"type": "not_null", "column": "id"},
                {"type": "unique", "column": "id"},
                {"type": "range", "column": "score", "min": 0, "max": 100},
                {"type": "row_count", "min": 1},
            ])
        )
        assert len(results) == 4


class TestProfiler:
    def test_profile_basic(self, profiler, sample_df):
        profile = asyncio.get_event_loop().run_until_complete(
            profiler.profile_dataframe(sample_df)
        )
        assert profile["row_count"] == 5
        assert profile["column_count"] == 5
        assert "columns" in profile
        assert "id" in profile["columns"]

    def test_profile_numeric_stats(self, profiler, sample_df):
        profile = asyncio.get_event_loop().run_until_complete(
            profiler.profile_dataframe(sample_df)
        )
        age_profile = profile["columns"]["age"]
        assert "mean" in age_profile
        assert "min" in age_profile
        assert "max" in age_profile

    def test_profile_null_detection(self, profiler, sample_df):
        profile = asyncio.get_event_loop().run_until_complete(
            profiler.profile_dataframe(sample_df)
        )
        name_profile = profile["columns"]["name"]
        assert name_profile["null_count"] == 1
        assert name_profile["null_percentage"] == 20.0

    def test_compare_profiles(self, profiler):
        df1 = pd.DataFrame({"a": [1, 2, 3], "b": ["x", "y", "z"]})
        df2 = pd.DataFrame({"a": [1, 2, 3, 4], "b": ["x", "y", "z", "w"], "c": [10, 20, 30, 40]})

        profile1 = asyncio.get_event_loop().run_until_complete(profiler.profile_dataframe(df1))
        profile2 = asyncio.get_event_loop().run_until_complete(profiler.profile_dataframe(df2))

        changes = asyncio.get_event_loop().run_until_complete(
            profiler.compare_profiles(profile1, profile2)
        )
        assert changes["row_count_change"] == 1
        assert "c" in changes["column_changes"]["added"]
