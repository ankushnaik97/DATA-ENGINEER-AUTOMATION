"""Data transformation API routes."""

from __future__ import annotations

import json
from typing import Any
from fastapi import APIRouter, Depends, HTTPException, UploadFile, File
from sqlalchemy.ext.asyncio import AsyncSession
import pandas as pd
import io

from app.core.database import get_db
from app.core.auth import get_current_user
from app.schemas.schemas import TransformationRequest
from app.models.user import User
from app.services.transformation.engine import TransformationEngine
from app.services.ingestion.factory import create_ingestor
from app.models.connection import Connection

router = APIRouter(prefix="/transformations", tags=["Transformations"])

_engine = TransformationEngine()


@router.get("/available")
async def list_available_transformations(user: User = Depends(get_current_user)):
    """List all available transformation types with descriptions."""
    return {
        "transformations": [
            {"type": "filter_rows", "description": "Filter rows using a condition expression", "params": ["condition"]},
            {"type": "select_columns", "description": "Select specific columns", "params": ["columns"]},
            {"type": "drop_columns", "description": "Drop specific columns", "params": ["columns"]},
            {"type": "rename_columns", "description": "Rename columns", "params": ["mapping"]},
            {"type": "cast_types", "description": "Cast column types", "params": ["type_map"]},
            {"type": "fill_nulls", "description": "Handle null values", "params": ["strategy", "value", "columns"]},
            {"type": "deduplicate", "description": "Remove duplicate rows", "params": ["subset", "keep"]},
            {"type": "sort", "description": "Sort data by columns", "params": ["by", "ascending"]},
            {"type": "add_column", "description": "Add a computed column", "params": ["name", "expression"]},
            {"type": "aggregate", "description": "Group by and aggregate", "params": ["group_by", "aggregations"]},
            {"type": "pivot", "description": "Pivot table", "params": ["index", "columns", "values", "aggfunc"]},
            {"type": "unpivot", "description": "Unpivot/melt data", "params": ["id_vars", "value_vars"]},
            {"type": "join", "description": "Join with another dataset", "params": ["right_data", "on", "how"]},
            {"type": "string_transform", "description": "String operations", "params": ["column", "operation"]},
            {"type": "date_transform", "description": "Date operations", "params": ["column", "operation"]},
            {"type": "window_function", "description": "Window functions", "params": ["column", "function", "partition_by"]},
            {"type": "sql", "description": "SQL transformation using DuckDB", "params": ["query"]},
        ]
    }


@router.post("/preview")
async def preview_transformation(
    request: TransformationRequest,
    user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    """Preview transformation results on a sample of data."""
    conn = await db.get(Connection, request.source_connection_id)
    if not conn:
        raise HTTPException(404, "Source connection not found")

    config = json.loads(conn.extra_config) if conn.extra_config else {}
    ingestor = create_ingestor(conn.connection_type, connection_string=conn.connection_string, config=config)

    # Extract sample data
    extract_params = {}
    if request.source_table:
        extract_params["table"] = request.source_table
        extract_params["limit"] = 100
    elif request.source_query:
        extract_params["query"] = request.source_query

    df = await ingestor.extract(**extract_params)
    result = await _engine.preview_transformation(df, request.transformations)
    return result


@router.post("/execute")
async def execute_transformation(
    request: TransformationRequest,
    user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    """Execute transformations and optionally save results."""
    conn = await db.get(Connection, request.source_connection_id)
    if not conn:
        raise HTTPException(404, "Source connection not found")

    config = json.loads(conn.extra_config) if conn.extra_config else {}
    ingestor = create_ingestor(conn.connection_type, connection_string=conn.connection_string, config=config)

    # Extract
    extract_params = {}
    if request.source_table:
        extract_params["table"] = request.source_table
    elif request.source_query:
        extract_params["query"] = request.source_query

    df = await ingestor.extract(**extract_params)
    input_rows = len(df)

    # Transform
    result_df = await _engine.apply_transformations(df, request.transformations)
    output_rows = len(result_df)

    # Load if target specified
    load_result = None
    if request.target_connection_id:
        target_conn = await db.get(Connection, request.target_connection_id)
        if target_conn:
            target_config = json.loads(target_conn.extra_config) if target_conn.extra_config else {}
            target_ingestor = create_ingestor(
                target_conn.connection_type, connection_string=target_conn.connection_string, config=target_config
            )
            load_result = await target_ingestor.load(
                result_df,
                target_table=request.output_table or "transformed_output",
                format=request.output_format,
            )

    return {
        "input_rows": input_rows,
        "output_rows": output_rows,
        "columns": list(result_df.columns),
        "dtypes": {col: str(dtype) for col, dtype in result_df.dtypes.items()},
        "load_success": load_result.success if load_result else None,
        "sample": result_df.head(5).to_dict(orient="records"),
    }


@router.post("/upload-and-transform")
async def upload_and_transform(
    file: UploadFile = File(...),
    transformations: str = "[]",
    user: User = Depends(get_current_user),
):
    """Upload a file and apply transformations."""
    content = await file.read()
    filename = file.filename or "upload.csv"

    # Detect format and read
    if filename.endswith(".csv"):
        df = pd.read_csv(io.BytesIO(content))
    elif filename.endswith(".json"):
        df = pd.read_json(io.BytesIO(content))
    elif filename.endswith((".xlsx", ".xls")):
        df = pd.read_excel(io.BytesIO(content))
    elif filename.endswith(".parquet"):
        df = pd.read_parquet(io.BytesIO(content))
    else:
        raise HTTPException(400, f"Unsupported file format: {filename}")

    # Parse and apply transformations
    transforms = json.loads(transformations)
    if transforms:
        result_df = await _engine.apply_transformations(df, transforms)
    else:
        result_df = df

    return {
        "filename": filename,
        "input_rows": len(df),
        "output_rows": len(result_df),
        "columns": list(result_df.columns),
        "dtypes": {col: str(dtype) for col, dtype in result_df.dtypes.items()},
        "sample": result_df.head(10).to_dict(orient="records"),
    }


@router.post("/sql")
async def sql_transform(query: str, source_connection_id: int, user: User = Depends(get_current_user), db: AsyncSession = Depends(get_db)):
    """Execute a SQL transformation using DuckDB."""
    conn = await db.get(Connection, source_connection_id)
    if not conn:
        raise HTTPException(404, "Connection not found")

    config = json.loads(conn.extra_config) if conn.extra_config else {}
    ingestor = create_ingestor(conn.connection_type, connection_string=conn.connection_string, config=config)

    df = await ingestor.extract(query=f"SELECT * FROM ({query}) sub LIMIT 1000")
    return {
        "rows": len(df),
        "columns": list(df.columns),
        "data": df.head(100).to_dict(orient="records"),
    }
