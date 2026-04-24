"""Data quality validator - runs validation rules against datasets."""

from __future__ import annotations

import re
import asyncio
from typing import Any

import pandas as pd
from loguru import logger


class DataQualityValidator:
    """Validates data against a set of quality rules."""

    async def validate_dataframe(
        self, df: pd.DataFrame | None, rules: list[dict[str, Any]]
    ) -> list[dict[str, Any]]:
        """Run all validation rules against a DataFrame."""
        if df is None or df.empty:
            return [{"rule": "dataframe_exists", "passed": df is not None, "message": "DataFrame is empty or None"}]

        results = []
        for rule in rules:
            result = await self._execute_rule(df, rule)
            results.append(result)

        return results

    async def _execute_rule(self, df: pd.DataFrame, rule: dict[str, Any]) -> dict[str, Any]:
        """Execute a single validation rule."""
        rule_type = rule.get("type")
        column = rule.get("column")
        name = rule.get("name", f"{rule_type}_{column or 'all'}")

        try:
            match rule_type:
                case "not_null":
                    return await self._check_not_null(df, column, name, rule)
                case "unique":
                    return await self._check_unique(df, column, name, rule)
                case "range":
                    return await self._check_range(df, column, name, rule)
                case "regex":
                    return await self._check_regex(df, column, name, rule)
                case "row_count":
                    return await self._check_row_count(df, name, rule)
                case "custom_sql":
                    return {"rule": name, "passed": True, "message": "SQL checks run separately"}
                case "freshness":
                    return await self._check_freshness(df, column, name, rule)
                case "schema_match":
                    return await self._check_schema(df, name, rule)
                case "statistical":
                    return await self._check_statistical(df, column, name, rule)
                case "referential":
                    return await self._check_referential(df, column, name, rule)
                case _:
                    return {"rule": name, "passed": False, "message": f"Unknown rule type: {rule_type}"}
        except Exception as e:
            return {"rule": name, "passed": False, "message": f"Rule execution error: {str(e)}"}

    async def _check_not_null(self, df, column, name, rule):
        null_count = int(df[column].isna().sum())
        threshold = rule.get("threshold", 0)  # max allowed nulls
        passed = null_count <= threshold
        return {
            "rule": name, "passed": passed, "column": column,
            "null_count": null_count, "total_rows": len(df),
            "message": f"{null_count} nulls found" + ("" if passed else f" (threshold: {threshold})"),
        }

    async def _check_unique(self, df, column, name, rule):
        dup_count = int(df[column].duplicated().sum())
        threshold = rule.get("threshold", 0)
        passed = dup_count <= threshold
        return {
            "rule": name, "passed": passed, "column": column,
            "duplicate_count": dup_count,
            "message": f"{dup_count} duplicates found",
        }

    async def _check_range(self, df, column, name, rule):
        min_val = rule.get("min")
        max_val = rule.get("max")
        series = pd.to_numeric(df[column], errors="coerce")

        out_of_range = 0
        if min_val is not None:
            out_of_range += int((series < min_val).sum())
        if max_val is not None:
            out_of_range += int((series > max_val).sum())

        passed = out_of_range == 0
        return {
            "rule": name, "passed": passed, "column": column,
            "out_of_range_count": out_of_range,
            "message": f"{out_of_range} values out of range [{min_val}, {max_val}]",
        }

    async def _check_regex(self, df, column, name, rule):
        pattern = rule.get("pattern", ".*")
        series = df[column].dropna().astype(str)
        non_matching = int(~series.str.match(pattern, na=False)).sum() if len(series) > 0 else 0
        # Fix: properly count non-matching
        matches = series.str.match(pattern, na=False)
        non_matching = int((~matches).sum())
        passed = non_matching == 0
        return {
            "rule": name, "passed": passed, "column": column,
            "non_matching_count": non_matching,
            "message": f"{non_matching} values don't match pattern '{pattern}'",
        }

    async def _check_row_count(self, df, name, rule):
        count = len(df)
        min_rows = rule.get("min", 0)
        max_rows = rule.get("max", float("inf"))
        passed = min_rows <= count <= max_rows
        return {
            "rule": name, "passed": passed,
            "row_count": count,
            "message": f"Row count: {count} (expected: {min_rows}-{max_rows})",
        }

    async def _check_freshness(self, df, column, name, rule):
        max_age_hours = rule.get("max_age_hours", 24)
        series = pd.to_datetime(df[column], errors="coerce")
        latest = series.max()

        if pd.isna(latest):
            return {"rule": name, "passed": False, "message": "No valid dates found"}

        from datetime import datetime, timezone
        age_hours = (datetime.now(timezone.utc) - latest.to_pydatetime().replace(tzinfo=timezone.utc)).total_seconds() / 3600
        passed = age_hours <= max_age_hours
        return {
            "rule": name, "passed": passed, "column": column,
            "age_hours": round(age_hours, 1),
            "message": f"Data age: {round(age_hours, 1)}h (max: {max_age_hours}h)",
        }

    async def _check_schema(self, df, name, rule):
        expected_columns = rule.get("columns", [])
        expected_types = rule.get("types", {})

        missing = [c for c in expected_columns if c not in df.columns]
        extra = [c for c in df.columns if c not in expected_columns] if expected_columns else []

        type_mismatches = []
        for col, expected_type in expected_types.items():
            if col in df.columns and str(df[col].dtype) != expected_type:
                type_mismatches.append({"column": col, "expected": expected_type, "actual": str(df[col].dtype)})

        passed = len(missing) == 0 and len(type_mismatches) == 0
        return {
            "rule": name, "passed": passed,
            "missing_columns": missing, "extra_columns": extra,
            "type_mismatches": type_mismatches,
            "message": f"Missing: {missing}, Type mismatches: {len(type_mismatches)}",
        }

    async def _check_statistical(self, df, column, name, rule):
        """Check statistical properties (mean, std within expected range)."""
        series = pd.to_numeric(df[column], errors="coerce").dropna()
        check_type = rule.get("check", "mean_range")

        if check_type == "mean_range":
            mean = float(series.mean())
            expected_min = rule.get("min_mean", float("-inf"))
            expected_max = rule.get("max_mean", float("inf"))
            passed = expected_min <= mean <= expected_max
            return {"rule": name, "passed": passed, "mean": mean,
                    "message": f"Mean: {mean:.4f} (expected: {expected_min}-{expected_max})"}

        elif check_type == "std_range":
            std = float(series.std())
            expected_max = rule.get("max_std", float("inf"))
            passed = std <= expected_max
            return {"rule": name, "passed": passed, "std": std,
                    "message": f"Std: {std:.4f} (max: {expected_max})"}

        return {"rule": name, "passed": True, "message": "Unknown statistical check"}

    async def _check_referential(self, df, column, name, rule):
        """Check referential integrity against a set of allowed values."""
        allowed_values = set(rule.get("allowed_values", []))
        if not allowed_values:
            return {"rule": name, "passed": True, "message": "No allowed values specified"}

        invalid = df[~df[column].isin(allowed_values) & df[column].notna()]
        passed = len(invalid) == 0
        return {
            "rule": name, "passed": passed, "column": column,
            "invalid_count": len(invalid),
            "sample_invalid": invalid[column].head(5).tolist(),
            "message": f"{len(invalid)} invalid references found",
        }
