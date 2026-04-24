"""Data transformation engine - applies chains of transformations to DataFrames."""

from __future__ import annotations

import asyncio
from typing import Any

import pandas as pd
import duckdb
from loguru import logger


class TransformationEngine:
    """Engine for applying data transformations."""

    # Registry of available transformation functions
    TRANSFORMS = {}

    @classmethod
    def register(cls, name: str):
        """Decorator to register a transformation function."""
        def wrapper(func):
            cls.TRANSFORMS[name] = func
            return func
        return wrapper

    async def apply_transformations(
        self, df: pd.DataFrame, transformations: list[dict[str, Any]]
    ) -> pd.DataFrame:
        """Apply a chain of transformations to a DataFrame."""
        result = df.copy()

        for i, transform in enumerate(transformations):
            t_type = transform.get("type")
            params = transform.get("params", {})

            logger.debug(f"  Applying transform [{i+1}/{len(transformations)}]: {t_type}")

            if t_type in self.TRANSFORMS:
                result = await asyncio.to_thread(self.TRANSFORMS[t_type], result, **params)
            elif t_type == "sql":
                result = await self.apply_sql_transform(result, params.get("query", ""))
            elif t_type == "custom":
                result = await self.apply_custom_transform(result, params.get("code", ""))
            else:
                raise ValueError(f"Unknown transformation type: {t_type}")

        return result

    async def apply_sql_transform(self, df: pd.DataFrame, query: str) -> pd.DataFrame:
        """Apply a SQL transformation using DuckDB."""
        def _run():
            conn = duckdb.connect()
            conn.register("source", df)
            result = conn.execute(query).fetchdf()
            conn.close()
            return result
        return await asyncio.to_thread(_run)

    async def apply_custom_transform(self, df: pd.DataFrame, code: str) -> pd.DataFrame:
        """Apply a custom Python transformation in a subprocess sandbox."""
        import subprocess
        import tempfile
        import os

        if len(code) > 50_000:
            raise ValueError("Custom transform code exceeds 50KB limit")

        with tempfile.TemporaryDirectory() as tmpdir:
            input_path = os.path.join(tmpdir, "input.parquet")
            output_path = os.path.join(tmpdir, "output.parquet")

            def _run():
                df.to_parquet(input_path, index=False)
                wrapper = (
                    "import pandas as pd\nimport json\nfrom datetime import datetime\n"
                    f"df = pd.read_parquet('{input_path}')\n"
                    f"{code}\n"
                    f"result = result if 'result' in dir() else df\n"
                    f"result.to_parquet('{output_path}', index=False)\n"
                )
                script_path = os.path.join(tmpdir, "transform.py")
                with open(script_path, "w") as f:
                    f.write(wrapper)

                proc = subprocess.run(
                    ["python", script_path],
                    capture_output=True, text=True, timeout=120, cwd=tmpdir,
                )
                if proc.returncode != 0:
                    raise RuntimeError(f"Custom transform failed:\n{proc.stderr[-2000:]}")
                return pd.read_parquet(output_path)

            return await asyncio.to_thread(_run)

    async def preview_transformation(
        self, df: pd.DataFrame, transformations: list[dict], sample_size: int = 100
    ) -> dict[str, Any]:
        """Preview the result of transformations on a sample."""
        sample = df.head(sample_size)
        result = await self.apply_transformations(sample, transformations)
        return {
            "input_shape": list(df.shape),
            "output_shape": list(result.shape),
            "input_columns": list(df.columns),
            "output_columns": list(result.columns),
            "sample_data": result.head(10).to_dict(orient="records"),
            "dtypes": {col: str(dtype) for col, dtype in result.dtypes.items()},
        }


# ── Built-in Transformations ────────────────────────────

@TransformationEngine.register("filter_rows")
def filter_rows(df: pd.DataFrame, condition: str, **kwargs) -> pd.DataFrame:
    """Filter rows using a pandas query expression."""
    return df.query(condition)


@TransformationEngine.register("select_columns")
def select_columns(df: pd.DataFrame, columns: list[str], **kwargs) -> pd.DataFrame:
    """Select specific columns."""
    return df[columns]


@TransformationEngine.register("drop_columns")
def drop_columns(df: pd.DataFrame, columns: list[str], **kwargs) -> pd.DataFrame:
    """Drop specific columns."""
    return df.drop(columns=columns, errors="ignore")


@TransformationEngine.register("rename_columns")
def rename_columns(df: pd.DataFrame, mapping: dict[str, str], **kwargs) -> pd.DataFrame:
    """Rename columns."""
    return df.rename(columns=mapping)


@TransformationEngine.register("cast_types")
def cast_types(df: pd.DataFrame, type_map: dict[str, str], **kwargs) -> pd.DataFrame:
    """Cast column types."""
    result = df.copy()
    for col, dtype in type_map.items():
        if col in result.columns:
            if dtype == "datetime":
                result[col] = pd.to_datetime(result[col], errors="coerce")
            elif dtype == "numeric":
                result[col] = pd.to_numeric(result[col], errors="coerce")
            else:
                result[col] = result[col].astype(dtype)
    return result


@TransformationEngine.register("fill_nulls")
def fill_nulls(df: pd.DataFrame, strategy: str = "drop", value: Any = None, columns: list[str] | None = None, **kwargs) -> pd.DataFrame:
    """Handle null values."""
    result = df.copy()
    target_cols = columns or result.columns.tolist()

    match strategy:
        case "drop":
            result = result.dropna(subset=target_cols)
        case "fill_value":
            result[target_cols] = result[target_cols].fillna(value)
        case "fill_mean":
            for col in target_cols:
                if result[col].dtype in ["float64", "int64"]:
                    result[col] = result[col].fillna(result[col].mean())
        case "fill_median":
            for col in target_cols:
                if result[col].dtype in ["float64", "int64"]:
                    result[col] = result[col].fillna(result[col].median())
        case "fill_mode":
            for col in target_cols:
                mode = result[col].mode()
                if len(mode) > 0:
                    result[col] = result[col].fillna(mode[0])
        case "forward_fill":
            result[target_cols] = result[target_cols].ffill()
        case "backward_fill":
            result[target_cols] = result[target_cols].bfill()

    return result


@TransformationEngine.register("deduplicate")
def deduplicate(df: pd.DataFrame, subset: list[str] | None = None, keep: str = "first", **kwargs) -> pd.DataFrame:
    """Remove duplicate rows."""
    return df.drop_duplicates(subset=subset, keep=keep)


@TransformationEngine.register("sort")
def sort_data(df: pd.DataFrame, by: list[str], ascending: bool | list[bool] = True, **kwargs) -> pd.DataFrame:
    """Sort data by columns."""
    return df.sort_values(by=by, ascending=ascending)


@TransformationEngine.register("add_column")
def add_column(df: pd.DataFrame, name: str, expression: str, **kwargs) -> pd.DataFrame:
    """Add a computed column using a pandas eval expression."""
    result = df.copy()
    result[name] = result.eval(expression)
    return result


@TransformationEngine.register("aggregate")
def aggregate(df: pd.DataFrame, group_by: list[str], aggregations: dict[str, str | list[str]], **kwargs) -> pd.DataFrame:
    """Group by and aggregate."""
    return df.groupby(group_by).agg(aggregations).reset_index()


@TransformationEngine.register("pivot")
def pivot_data(df: pd.DataFrame, index: str, columns: str, values: str, aggfunc: str = "sum", **kwargs) -> pd.DataFrame:
    """Pivot table transformation."""
    return pd.pivot_table(df, index=index, columns=columns, values=values, aggfunc=aggfunc).reset_index()


@TransformationEngine.register("unpivot")
def unpivot_data(df: pd.DataFrame, id_vars: list[str], value_vars: list[str] | None = None,
                 var_name: str = "variable", value_name: str = "value", **kwargs) -> pd.DataFrame:
    """Unpivot/melt transformation."""
    return pd.melt(df, id_vars=id_vars, value_vars=value_vars, var_name=var_name, value_name=value_name)


@TransformationEngine.register("join")
def join_data(df: pd.DataFrame, right_data: list[dict], on: str | list[str],
              how: str = "inner", **kwargs) -> pd.DataFrame:
    """Join with another dataset."""
    right_df = pd.DataFrame(right_data)
    return df.merge(right_df, on=on, how=how)


@TransformationEngine.register("string_transform")
def string_transform(df: pd.DataFrame, column: str, operation: str, **kwargs) -> pd.DataFrame:
    """Apply string operations to a column."""
    result = df.copy()
    match operation:
        case "lower":
            result[column] = result[column].str.lower()
        case "upper":
            result[column] = result[column].str.upper()
        case "strip":
            result[column] = result[column].str.strip()
        case "title":
            result[column] = result[column].str.title()
        case "replace":
            result[column] = result[column].str.replace(
                kwargs.get("pattern", ""), kwargs.get("replacement", ""), regex=kwargs.get("regex", False)
            )
        case "extract":
            result[kwargs.get("new_column", f"{column}_extracted")] = result[column].str.extract(
                kwargs.get("pattern", "(.*)")
            )
        case "split":
            split_result = result[column].str.split(kwargs.get("delimiter", ","), expand=True)
            for i, col in enumerate(split_result.columns):
                result[f"{column}_part_{i}"] = split_result[col]
    return result


@TransformationEngine.register("date_transform")
def date_transform(df: pd.DataFrame, column: str, operation: str, **kwargs) -> pd.DataFrame:
    """Apply date operations to a column."""
    result = df.copy()
    result[column] = pd.to_datetime(result[column], errors="coerce")

    match operation:
        case "extract_year":
            result[f"{column}_year"] = result[column].dt.year
        case "extract_month":
            result[f"{column}_month"] = result[column].dt.month
        case "extract_day":
            result[f"{column}_day"] = result[column].dt.day
        case "extract_hour":
            result[f"{column}_hour"] = result[column].dt.hour
        case "extract_dayofweek":
            result[f"{column}_dayofweek"] = result[column].dt.dayofweek
        case "date_diff":
            other_col = kwargs.get("other_column")
            if other_col:
                result[kwargs.get("new_column", "date_diff")] = (
                    result[column] - pd.to_datetime(result[other_col], errors="coerce")
                ).dt.days
        case "format":
            fmt = kwargs.get("format", "%Y-%m-%d")
            result[column] = result[column].dt.strftime(fmt)

    return result


@TransformationEngine.register("window_function")
def window_function(df: pd.DataFrame, column: str, function: str,
                    partition_by: list[str] | None = None, order_by: str | None = None,
                    window_size: int = 3, new_column: str | None = None, **kwargs) -> pd.DataFrame:
    """Apply window functions."""
    result = df.copy()
    target_name = new_column or f"{column}_{function}"

    if order_by:
        result = result.sort_values(order_by)

    if partition_by:
        grouped = result.groupby(partition_by)[column]
    else:
        grouped = result[column]

    match function:
        case "rolling_mean":
            result[target_name] = grouped.transform(lambda x: x.rolling(window_size).mean())
        case "rolling_sum":
            result[target_name] = grouped.transform(lambda x: x.rolling(window_size).sum())
        case "cumsum":
            result[target_name] = grouped.transform("cumsum")
        case "rank":
            result[target_name] = grouped.transform("rank")
        case "lag":
            periods = kwargs.get("periods", 1)
            result[target_name] = grouped.transform(lambda x: x.shift(periods))
        case "lead":
            periods = kwargs.get("periods", 1)
            result[target_name] = grouped.transform(lambda x: x.shift(-periods))
        case "pct_change":
            result[target_name] = grouped.transform(lambda x: x.pct_change())

    return result
