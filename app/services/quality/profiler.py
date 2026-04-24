"""Data profiler - automated statistical profiling of datasets."""

from __future__ import annotations

import asyncio
from typing import Any

import pandas as pd
from loguru import logger


class DataProfiler:
    """Automatically profile datasets to understand their structure and quality."""

    async def profile_dataframe(self, df: pd.DataFrame) -> dict[str, Any]:
        """Generate a comprehensive profile of a DataFrame."""
        def _profile():
            profile = {
                "row_count": len(df),
                "column_count": len(df.columns),
                "memory_usage_mb": round(df.memory_usage(deep=True).sum() / 1024 / 1024, 2),
                "duplicate_rows": int(df.duplicated().sum()),
                "columns": {},
            }

            for col in df.columns:
                col_profile = self._profile_column(df[col])
                profile["columns"][col] = col_profile

            # Overall completeness
            total_cells = len(df) * len(df.columns)
            total_nulls = df.isna().sum().sum()
            profile["overall_completeness"] = round((1 - total_nulls / total_cells) * 100, 2) if total_cells > 0 else 100

            return profile

        return await asyncio.to_thread(_profile)

    def _profile_column(self, series: pd.Series) -> dict[str, Any]:
        """Profile a single column."""
        profile = {
            "dtype": str(series.dtype),
            "count": int(series.count()),
            "null_count": int(series.isna().sum()),
            "null_percentage": round(series.isna().mean() * 100, 2),
            "unique_count": int(series.nunique()),
            "unique_percentage": round(series.nunique() / len(series) * 100, 2) if len(series) > 0 else 0,
        }

        # Determine if column looks like an ID
        if profile["unique_percentage"] > 95:
            profile["likely_id"] = True

        # Numeric stats
        if pd.api.types.is_numeric_dtype(series):
            desc = series.describe()
            profile.update({
                "min": float(desc.get("min", 0)),
                "max": float(desc.get("max", 0)),
                "mean": round(float(desc.get("mean", 0)), 4),
                "std": round(float(desc.get("std", 0)), 4),
                "median": float(series.median()) if series.count() > 0 else None,
                "q25": float(desc.get("25%", 0)),
                "q75": float(desc.get("75%", 0)),
                "skewness": round(float(series.skew()), 4) if series.count() > 2 else None,
                "zeros_count": int((series == 0).sum()),
                "negative_count": int((series < 0).sum()),
            })

        # String stats
        elif pd.api.types.is_string_dtype(series) or pd.api.types.is_object_dtype(series):
            non_null = series.dropna().astype(str)
            if len(non_null) > 0:
                lengths = non_null.str.len()
                profile.update({
                    "min_length": int(lengths.min()),
                    "max_length": int(lengths.max()),
                    "avg_length": round(float(lengths.mean()), 1),
                    "empty_string_count": int((non_null == "").sum()),
                })

                # Pattern detection
                profile["patterns"] = self._detect_patterns(non_null)

        # Datetime stats
        elif pd.api.types.is_datetime64_any_dtype(series):
            non_null = series.dropna()
            if len(non_null) > 0:
                profile.update({
                    "min_date": str(non_null.min()),
                    "max_date": str(non_null.max()),
                    "date_range_days": (non_null.max() - non_null.min()).days,
                })

        # Most common values (top 5)
        if series.count() > 0:
            top_values = series.value_counts().head(5)
            profile["top_values"] = [
                {"value": str(val), "count": int(cnt), "percentage": round(cnt / len(series) * 100, 2)}
                for val, cnt in top_values.items()
            ]

        return profile

    @staticmethod
    def _detect_patterns(series: pd.Series) -> dict[str, Any]:
        """Detect common patterns in string data."""
        patterns = {}
        sample = series.head(1000)

        # Check for email-like patterns
        email_match = sample.str.match(r'^[^@]+@[^@]+\.[^@]+$', na=False)
        if email_match.mean() > 0.5:
            patterns["likely_email"] = True

        # Check for phone-like patterns
        phone_match = sample.str.match(r'^[\+]?[\d\s\-\(\)]{7,15}$', na=False)
        if phone_match.mean() > 0.5:
            patterns["likely_phone"] = True

        # Check for URL-like patterns
        url_match = sample.str.match(r'^https?://', na=False)
        if url_match.mean() > 0.5:
            patterns["likely_url"] = True

        # Check for date-like patterns
        date_match = sample.str.match(r'^\d{4}[-/]\d{2}[-/]\d{2}', na=False)
        if date_match.mean() > 0.5:
            patterns["likely_date"] = True

        return patterns

    async def compare_profiles(
        self, profile_a: dict[str, Any], profile_b: dict[str, Any]
    ) -> dict[str, Any]:
        """Compare two data profiles to detect drift."""
        changes = {
            "row_count_change": profile_b["row_count"] - profile_a["row_count"],
            "column_changes": {"added": [], "removed": [], "modified": []},
        }

        cols_a = set(profile_a.get("columns", {}).keys())
        cols_b = set(profile_b.get("columns", {}).keys())

        changes["column_changes"]["added"] = list(cols_b - cols_a)
        changes["column_changes"]["removed"] = list(cols_a - cols_b)

        for col in cols_a & cols_b:
            a = profile_a["columns"][col]
            b = profile_b["columns"][col]
            mods = {}

            if a.get("dtype") != b.get("dtype"):
                mods["dtype_changed"] = {"from": a.get("dtype"), "to": b.get("dtype")}
            if abs(a.get("null_percentage", 0) - b.get("null_percentage", 0)) > 5:
                mods["null_drift"] = {
                    "from": a.get("null_percentage"), "to": b.get("null_percentage")
                }
            if a.get("mean") and b.get("mean"):
                if a["mean"] != 0 and abs((b["mean"] - a["mean"]) / a["mean"]) > 0.1:
                    mods["mean_drift"] = {"from": a["mean"], "to": b["mean"]}

            if mods:
                mods["column"] = col
                changes["column_changes"]["modified"].append(mods)

        return changes
