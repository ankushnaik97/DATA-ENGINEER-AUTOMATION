"""Data quality API routes."""

from __future__ import annotations

import json
import io
from fastapi import APIRouter, Depends, HTTPException, UploadFile, File
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
import pandas as pd

from app.core.database import get_db
from app.core.auth import get_current_user
from app.models.data_quality import QualityRule, QualityCheckResult, DataProfile, RuleType, Severity
from app.models.user import User
from app.schemas.schemas import QualityRuleCreate, QualityRuleResponse, QualityCheckResponse
from app.services.quality.validator import DataQualityValidator
from app.services.quality.profiler import DataProfiler
from app.services.ingestion.factory import create_ingestor
from app.models.connection import Connection

router = APIRouter(prefix="/quality", tags=["Data Quality"])

_validator = DataQualityValidator()
_profiler = DataProfiler()


@router.get("/rules", response_model=list[QualityRuleResponse])
async def list_rules(user: User = Depends(get_current_user), db: AsyncSession = Depends(get_db)):
    """List all quality rules."""
    result = await db.execute(select(QualityRule).order_by(QualityRule.created_at.desc()))
    return result.scalars().all()


@router.post("/rules", response_model=QualityRuleResponse, status_code=201)
async def create_rule(data: QualityRuleCreate, user: User = Depends(get_current_user), db: AsyncSession = Depends(get_db)):
    """Create a new quality rule."""
    rule = QualityRule(
        name=data.name,
        rule_type=RuleType(data.rule_type),
        severity=Severity(data.severity),
        description=data.description,
        table_name=data.table_name,
        column_name=data.column_name,
        rule_config=json.dumps(data.rule_config) if data.rule_config else None,
        connection_id=data.connection_id,
    )
    db.add(rule)
    await db.commit()
    await db.refresh(rule)
    return rule


@router.delete("/rules/{rule_id}")
async def delete_rule(rule_id: int, user: User = Depends(get_current_user), db: AsyncSession = Depends(get_db)):
    """Delete a quality rule."""
    rule = await db.get(QualityRule, rule_id)
    if not rule:
        raise HTTPException(404, "Rule not found")
    await db.delete(rule)
    await db.commit()
    return {"status": "deleted", "id": rule_id}


@router.post("/rules/{rule_id}/run")
async def run_single_rule(rule_id: int, user: User = Depends(get_current_user), db: AsyncSession = Depends(get_db)):
    """Run a single quality rule against its configured data source."""
    rule = await db.get(QualityRule, rule_id)
    if not rule:
        raise HTTPException(404, "Rule not found")

    if not rule.connection_id:
        raise HTTPException(400, "Rule has no connection configured")

    conn = await db.get(Connection, rule.connection_id)
    if not conn:
        raise HTTPException(404, "Connection not found")

    config = json.loads(conn.extra_config) if conn.extra_config else {}
    ingestor = create_ingestor(conn.connection_type, connection_string=conn.connection_string, config=config)

    df = await ingestor.extract(table=rule.table_name)

    rule_config = json.loads(rule.rule_config) if rule.rule_config else {}
    rules = [{
        "type": rule.rule_type.value,
        "column": rule.column_name,
        "name": rule.name,
        **rule_config,
    }]

    results = await _validator.validate_dataframe(df, rules)

    # Store result
    for r in results:
        check = QualityCheckResult(
            rule_id=rule_id,
            passed=r["passed"],
            actual_value=json.dumps(r.get("actual_value")),
            rows_checked=r.get("total_rows", r.get("rows_checked", len(df))),
            rows_failed=r.get("null_count", r.get("duplicate_count", r.get("out_of_range_count", 0))),
            details=json.dumps(r),
        )
        db.add(check)

    await db.commit()
    return results


@router.post("/validate-data")
async def validate_data(
    connection_id: int,
    table_name: str,
    rules: list[dict],
    user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    """Run ad-hoc quality checks against a data source."""
    conn = await db.get(Connection, connection_id)
    if not conn:
        raise HTTPException(404, "Connection not found")

    config = json.loads(conn.extra_config) if conn.extra_config else {}
    ingestor = create_ingestor(conn.connection_type, connection_string=conn.connection_string, config=config)

    df = await ingestor.extract(table=table_name)
    results = await _validator.validate_dataframe(df, rules)

    passed = sum(1 for r in results if r["passed"])
    failed = sum(1 for r in results if not r["passed"])

    return {
        "total_rules": len(results),
        "passed": passed,
        "failed": failed,
        "pass_rate": round(passed / len(results) * 100, 1) if results else 0,
        "results": results,
    }


@router.post("/profile/{connection_id}/{table_name}")
async def profile_table(connection_id: int, table_name: str, user: User = Depends(get_current_user), db: AsyncSession = Depends(get_db)):
    """Generate a data profile for a table."""
    conn = await db.get(Connection, connection_id)
    if not conn:
        raise HTTPException(404, "Connection not found")

    config = json.loads(conn.extra_config) if conn.extra_config else {}
    ingestor = create_ingestor(conn.connection_type, connection_string=conn.connection_string, config=config)

    df = await ingestor.extract(table=table_name)
    profile = await _profiler.profile_dataframe(df)

    # Store column profiles
    for col_name, col_data in profile.get("columns", {}).items():
        db_profile = DataProfile(
            connection_id=connection_id,
            table_name=table_name,
            column_name=col_name,
            data_type=col_data.get("dtype", ""),
            row_count=profile.get("row_count", 0),
            null_count=col_data.get("null_count", 0),
            null_percentage=col_data.get("null_percentage", 0),
            distinct_count=col_data.get("unique_count", 0),
            min_value=str(col_data.get("min", "")) if col_data.get("min") is not None else None,
            max_value=str(col_data.get("max", "")) if col_data.get("max") is not None else None,
            mean_value=col_data.get("mean"),
            std_dev=col_data.get("std"),
            most_common_values=json.dumps(col_data.get("top_values", [])),
        )
        db.add(db_profile)

    await db.commit()
    return profile


@router.post("/profile-upload")
async def profile_upload(file: UploadFile = File(...), user: User = Depends(get_current_user)):
    """Profile an uploaded file."""
    content = await file.read()
    filename = file.filename or "upload.csv"

    if filename.endswith(".csv"):
        df = pd.read_csv(io.BytesIO(content))
    elif filename.endswith(".json"):
        df = pd.read_json(io.BytesIO(content))
    elif filename.endswith((".xlsx", ".xls")):
        df = pd.read_excel(io.BytesIO(content))
    elif filename.endswith(".parquet"):
        df = pd.read_parquet(io.BytesIO(content))
    else:
        raise HTTPException(400, f"Unsupported format: {filename}")

    return await _profiler.profile_dataframe(df)


@router.get("/check-results", response_model=list[QualityCheckResponse])
async def list_check_results(
    rule_id: int | None = None,
    limit: int = 50,
    user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    """List quality check results."""
    query = select(QualityCheckResult).order_by(QualityCheckResult.executed_at.desc()).limit(limit)
    if rule_id:
        query = query.where(QualityCheckResult.rule_id == rule_id)
    result = await db.execute(query)
    return result.scalars().all()


@router.post("/auto-generate-rules/{connection_id}/{table_name}")
async def auto_generate_rules(connection_id: int, table_name: str, user: User = Depends(get_current_user), db: AsyncSession = Depends(get_db)):
    """Auto-generate quality rules based on data profiling."""
    conn = await db.get(Connection, connection_id)
    if not conn:
        raise HTTPException(404, "Connection not found")

    config = json.loads(conn.extra_config) if conn.extra_config else {}
    ingestor = create_ingestor(conn.connection_type, connection_string=conn.connection_string, config=config)

    df = await ingestor.extract(table=table_name, limit=10000)
    profile = await _profiler.profile_dataframe(df)

    generated_rules = []
    for col_name, col_data in profile.get("columns", {}).items():
        # Not-null rule for columns with low null rate
        if col_data.get("null_percentage", 0) < 1:
            generated_rules.append({
                "name": f"{table_name}_{col_name}_not_null",
                "type": "not_null",
                "column": col_name,
                "table": table_name,
            })

        # Unique rule for likely ID columns
        if col_data.get("likely_id"):
            generated_rules.append({
                "name": f"{table_name}_{col_name}_unique",
                "type": "unique",
                "column": col_name,
                "table": table_name,
            })

        # Range rules for numeric columns
        if col_data.get("min") is not None and col_data.get("max") is not None:
            margin = abs(col_data["max"] - col_data["min"]) * 0.1
            generated_rules.append({
                "name": f"{table_name}_{col_name}_range",
                "type": "range",
                "column": col_name,
                "table": table_name,
                "min": col_data["min"] - margin,
                "max": col_data["max"] + margin,
            })

    return {
        "table": table_name,
        "rules_generated": len(generated_rules),
        "rules": generated_rules,
    }
