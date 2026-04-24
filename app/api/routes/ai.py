"""AI-powered data engineering routes.

Every endpoint calls the user's connected AI provider to automate DE tasks:
schema analysis, SQL generation, pipeline building, anomaly detection, etc.
"""

from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field
from typing import Any
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import get_db
from app.core.auth import get_current_user
from app.core.encryption import decrypt_credentials
from app.models.user import User
from app.models.tool_credential import ToolCredential
from app.services.ai.engine import AIEngine
from app.services.tools.connectors import create_connector

router = APIRouter(prefix="/ai", tags=["AI"])

AI_PROVIDER_IDS = {"openai", "anthropic", "google_ai", "ollama"}


# ── Helpers ───────────────────────────────────────────────

async def _get_ai_engine(db: AsyncSession) -> AIEngine:
    """Get the connected AI provider and return an AIEngine instance."""
    result = await db.execute(
        select(ToolCredential).where(
            ToolCredential.tool_id.in_(AI_PROVIDER_IDS),
            ToolCredential.is_connected == True,
        )
    )
    tc = result.scalars().first()
    if not tc:
        raise HTTPException(
            400,
            "No AI provider connected. Go to All Tools → AI Providers and connect OpenAI, Anthropic, Google AI, or Ollama."
        )
    creds = decrypt_credentials(tc.credentials_encrypted)
    return AIEngine(provider=tc.tool_id, credentials=creds)


async def _get_tool_data(tool_id: str, action: str, params: dict, db: AsyncSession) -> dict:
    """Execute an action on a connected tool to gather context for AI."""
    result = await db.execute(select(ToolCredential).where(ToolCredential.tool_id == tool_id))
    tc = result.scalar_one_or_none()
    if not tc or not tc.is_connected:
        return {"error": f"Tool '{tool_id}' not connected"}
    creds = decrypt_credentials(tc.credentials_encrypted)
    connector = create_connector(tool_id, creds)
    return await connector.execute_action(action, params)


# ── Schemas ───────────────────────────────────────────────

class AIChatRequest(BaseModel):
    message: str = Field(..., description="Your question or request")
    context: dict[str, Any] = Field(default_factory=dict, description="Optional context data")


class AISchemaAnalysis(BaseModel):
    tool_id: str = Field(..., description="Connected database tool to analyze (postgresql, mysql, sqlite, etc.)")
    table: str = Field(default="", description="Specific table to analyze (empty for all tables)")


class AISQLRequest(BaseModel):
    description: str = Field(..., description="Describe what SQL you need in plain English")
    tool_id: str = Field(default="", description="Target database tool for dialect awareness")
    schema_context: str = Field(default="", description="Table/column info to reference")


class AITransformRequest(BaseModel):
    source_description: str = Field(..., description="Describe your source data")
    target_description: str = Field(..., description="Describe what you want the data to look like")
    sample_data: dict[str, Any] = Field(default_factory=dict, description="Optional sample data")


class AIAnomalyRequest(BaseModel):
    tool_id: str = Field(..., description="Connected tool to analyze")
    table: str = Field(default="", description="Table to check")
    data_profile: dict[str, Any] = Field(default_factory=dict, description="Pre-computed data profile")


class AIPipelineRequest(BaseModel):
    description: str = Field(..., description="Describe the pipeline you want to build")
    source_tools: list[str] = Field(default_factory=list, description="Source tool IDs")
    target_tools: list[str] = Field(default_factory=list, description="Target tool IDs")


class AIFixRequest(BaseModel):
    error_message: str = Field(..., description="The error message or stack trace")
    code: str = Field(default="", description="The code that caused the error")
    context: str = Field(default="", description="What you were trying to do")


class AIOptimizeRequest(BaseModel):
    sql: str = Field(..., description="SQL query to optimize")
    tool_id: str = Field(default="", description="Database tool for dialect-specific optimization")
    table_info: str = Field(default="", description="Table structure info")


class AICodegenRequest(BaseModel):
    description: str = Field(..., description="Describe what code you need")
    language: str = Field(default="python", description="Target language (python, sql, dbt, airflow, spark)")
    context: dict[str, Any] = Field(default_factory=dict, description="Additional context")


class AIAutoRunRequest(BaseModel):
    instruction: str = Field(..., description="Plain English instruction of what to do end-to-end")
    auto_execute: bool = Field(default=False, description="Actually execute the steps (not just plan)")


# ── Status ────────────────────────────────────────────────

@router.get("/status")
async def ai_status(user: User = Depends(get_current_user), db: AsyncSession = Depends(get_db)):
    """Check if an AI provider is connected and which one."""
    result = await db.execute(
        select(ToolCredential).where(
            ToolCredential.tool_id.in_(AI_PROVIDER_IDS),
            ToolCredential.is_connected == True,
        )
    )
    providers = []
    active = None
    for tc in result.scalars().all():
        providers.append({"tool_id": tc.tool_id, "tool_name": tc.tool_name, "connected": tc.is_connected})
        if active is None:
            active = tc.tool_id
    return {
        "ai_enabled": len(providers) > 0,
        "active_provider": active,
        "providers": providers,
        "capabilities": [
            "chat", "analyze_schema", "generate_sql", "suggest_transforms",
            "detect_anomalies", "build_pipeline", "fix_errors", "optimize_query",
            "explain_data", "generate_code", "auto_run",
        ],
    }


# ── General Chat ──────────────────────────────────────────

@router.post("/chat")
async def ai_chat(body: AIChatRequest, user: User = Depends(get_current_user), db: AsyncSession = Depends(get_db)):
    """General AI chat - ask anything about data engineering."""
    engine = await _get_ai_engine(db)
    result = await engine.chat("default", body.message, body.context if body.context else None)
    return result


# ── Schema Analysis ───────────────────────────────────────

@router.post("/analyze-schema")
async def ai_analyze_schema(body: AISchemaAnalysis, user: User = Depends(get_current_user), db: AsyncSession = Depends(get_db)):
    """AI analyzes a database schema and provides recommendations."""
    engine = await _get_ai_engine(db)

    context = {"tool_id": body.tool_id}

    # Auto-fetch schema from connected tool
    if body.table:
        schema_data = await _get_tool_data(body.tool_id, "get_schema", {"table": body.table}, db)
        context["table_schema"] = schema_data
    else:
        tables_data = await _get_tool_data(body.tool_id, "list_tables", {}, db)
        context["tables"] = tables_data

    result = await engine.chat(
        "analyze_schema",
        f"Analyze the schema for tool '{body.tool_id}'" + (f", table '{body.table}'" if body.table else " (all tables)"),
        context,
    )
    return {"task": "analyze_schema", **result}


# ── SQL Generation ────────────────────────────────────────

@router.post("/generate-sql")
async def ai_generate_sql(body: AISQLRequest, user: User = Depends(get_current_user), db: AsyncSession = Depends(get_db)):
    """Generate SQL from plain English description."""
    engine = await _get_ai_engine(db)

    context = {}
    if body.tool_id:
        context["database_type"] = body.tool_id
        # Fetch table list for context
        tables = await _get_tool_data(body.tool_id, "list_tables", {}, db)
        context["available_tables"] = tables
    if body.schema_context:
        context["schema"] = body.schema_context

    result = await engine.chat("generate_sql", body.description, context)
    return {"task": "generate_sql", **result}


# ── Transformation Suggestions ────────────────────────────

@router.post("/suggest-transforms")
async def ai_suggest_transforms(body: AITransformRequest, user: User = Depends(get_current_user), db: AsyncSession = Depends(get_db)):
    """AI suggests the optimal transformation pipeline."""
    engine = await _get_ai_engine(db)

    context = {}
    if body.sample_data:
        context["sample_data"] = body.sample_data

    msg = f"Source: {body.source_description}\nTarget: {body.target_description}"
    result = await engine.chat("suggest_transforms", msg, context)
    return {"task": "suggest_transforms", **result}


# ── Anomaly Detection ─────────────────────────────────────

@router.post("/detect-anomalies")
async def ai_detect_anomalies(body: AIAnomalyRequest, user: User = Depends(get_current_user), db: AsyncSession = Depends(get_db)):
    """AI analyzes data for anomalies and quality issues."""
    engine = await _get_ai_engine(db)

    context = {"tool_id": body.tool_id}
    if body.data_profile:
        context["data_profile"] = body.data_profile
    elif body.table:
        # Auto-fetch some stats
        schema = await _get_tool_data(body.tool_id, "get_schema", {"table": body.table}, db)
        context["schema"] = schema
        # Try to get row count
        count_data = await _get_tool_data(
            body.tool_id, "query",
            {"sql": f"SELECT COUNT(*) as row_count FROM {body.table}"}, db,
        )
        context["stats"] = count_data

    result = await engine.chat(
        "detect_anomalies",
        f"Analyze data in '{body.table}' on '{body.tool_id}' for anomalies",
        context,
    )
    return {"task": "detect_anomalies", **result}


# ── Pipeline Builder ──────────────────────────────────────

@router.post("/build-pipeline")
async def ai_build_pipeline(body: AIPipelineRequest, user: User = Depends(get_current_user), db: AsyncSession = Depends(get_db)):
    """AI designs a complete data pipeline."""
    engine = await _get_ai_engine(db)

    # Gather context about connected tools
    context = {"source_tools": body.source_tools, "target_tools": body.target_tools}

    # Auto-fetch schemas from source tools
    for tool_id in body.source_tools:
        tables = await _get_tool_data(tool_id, "list_tables", {}, db)
        context[f"{tool_id}_tables"] = tables

    result = await engine.chat("build_pipeline", body.description, context)
    return {"task": "build_pipeline", **result}


# ── Error Fixing ──────────────────────────────────────────

@router.post("/fix-error")
async def ai_fix_error(body: AIFixRequest, user: User = Depends(get_current_user), db: AsyncSession = Depends(get_db)):
    """AI diagnoses and fixes data engineering errors."""
    engine = await _get_ai_engine(db)

    context = {}
    if body.code:
        context["code"] = body.code
    if body.context:
        context["user_context"] = body.context

    result = await engine.chat("fix_errors", body.error_message, context)
    return {"task": "fix_errors", **result}


# ── Query Optimization ────────────────────────────────────

@router.post("/optimize-query")
async def ai_optimize_query(body: AIOptimizeRequest, user: User = Depends(get_current_user), db: AsyncSession = Depends(get_db)):
    """AI optimizes SQL queries for performance."""
    engine = await _get_ai_engine(db)

    context = {}
    if body.tool_id:
        context["database_type"] = body.tool_id
    if body.table_info:
        context["table_info"] = body.table_info

    result = await engine.chat("optimize_query", body.sql, context)
    return {"task": "optimize_query", **result}


# ── Code Generation ───────────────────────────────────────

@router.post("/generate-code")
async def ai_generate_code(body: AICodegenRequest, user: User = Depends(get_current_user), db: AsyncSession = Depends(get_db)):
    """AI generates data engineering code."""
    engine = await _get_ai_engine(db)

    context = {"language": body.language}
    if body.context:
        context.update(body.context)

    result = await engine.chat("generate_code", body.description, context)
    return {"task": "generate_code", **result}


# ── Data Explanation ──────────────────────────────────────

@router.post("/explain-data")
async def ai_explain_data(body: AIChatRequest, user: User = Depends(get_current_user), db: AsyncSession = Depends(get_db)):
    """AI explains data patterns, statistics, and meaning."""
    engine = await _get_ai_engine(db)
    result = await engine.chat("explain_data", body.message, body.context if body.context else None)
    return {"task": "explain_data", **result}


# ── AUTO RUN: End-to-end autonomous execution ─────────────

@router.post("/auto-run")
async def ai_auto_run(body: AIAutoRunRequest, user: User = Depends(get_current_user), db: AsyncSession = Depends(get_db)):
    """AI plans AND executes a full data engineering workflow end-to-end.

    1. AI analyzes the instruction
    2. AI creates a step-by-step plan using connected tools
    3. If auto_execute=True, each step is actually executed
    4. AI validates results at each step
    5. Returns complete execution log
    """
    engine = await _get_ai_engine(db)

    # Step 1: Get connected tools for context
    tool_result = await db.execute(
        select(ToolCredential).where(ToolCredential.is_connected == True)
    )
    connected = []
    for tc in tool_result.scalars().all():
        connected.append({"tool_id": tc.tool_id, "tool_name": tc.tool_name, "category": tc.category})

    # Step 2: Ask AI to plan
    plan_context = {"connected_tools": connected, "auto_execute": body.auto_execute}
    plan_prompt = (
        f"User instruction: {body.instruction}\n\n"
        "Create a detailed step-by-step execution plan. For each step specify:\n"
        "- step_number, description, tool_id to use, action to call, params\n"
        "- validation check after each step\n"
        "Respond with JSON: {\"plan\": [{\"step\": 1, \"description\": \"...\", "
        "\"tool_id\": \"...\", \"action\": \"...\", \"params\": {...}, \"validation\": \"...\"}], "
        "\"summary\": \"...\"}"
    )

    plan_result = await engine.chat("auto_pipeline", plan_prompt, plan_context)

    execution_log = []
    plan = plan_result.get("parsed") or {}
    steps = plan.get("plan", [])

    if not body.auto_execute:
        return {
            "task": "auto_run",
            "mode": "plan_only",
            "plan": plan,
            "ai_response": plan_result["response"],
            "provider": plan_result["provider"],
        }

    # Step 3: Execute each step
    for step in steps:
        step_log = {"step": step.get("step"), "description": step.get("description"), "status": "pending"}
        tool_id = step.get("tool_id", "")
        action = step.get("action", "")
        params = step.get("params", {})

        if not tool_id or not action:
            step_log["status"] = "skipped"
            step_log["reason"] = "Missing tool_id or action"
            execution_log.append(step_log)
            continue

        try:
            exec_result = await _get_tool_data(tool_id, action, params, db)
            step_log["status"] = "success" if exec_result.get("success", True) else "failed"
            step_log["result"] = exec_result

            # AI validates the result
            validation = step.get("validation", "")
            if validation:
                val_result = await engine.chat(
                    "default",
                    f"Validate this step result. Expected: {validation}\nActual: {json.dumps(exec_result, default=str)[:2000]}\nIs this correct? Respond briefly.",
                )
                step_log["ai_validation"] = val_result["response"]
        except Exception as e:
            step_log["status"] = "error"
            step_log["error"] = str(e)

            # AI tries to fix
            fix = await engine.chat("fix_errors", str(e), {"step": step, "tool_id": tool_id})
            step_log["ai_fix_suggestion"] = fix["response"]

        execution_log.append(step_log)

    # Step 4: AI summary
    summary = await engine.chat(
        "default",
        f"Summarize the execution of this automated pipeline. Steps: {len(steps)}, "
        f"Succeeded: {sum(1 for s in execution_log if s['status'] == 'success')}, "
        f"Failed: {sum(1 for s in execution_log if s['status'] in ('failed', 'error'))}",
    )

    return {
        "task": "auto_run",
        "mode": "executed",
        "plan": plan,
        "execution_log": execution_log,
        "summary": summary["response"],
        "provider": plan_result["provider"],
    }


# need json import for auto_run
import json
