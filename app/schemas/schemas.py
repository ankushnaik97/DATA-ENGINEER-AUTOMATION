"""Pydantic schemas for API request/response models."""

from __future__ import annotations

from datetime import datetime
from pydantic import BaseModel, Field
from typing import Any


# ── Connections ──────────────────────────────────────────

class ConnectionCreate(BaseModel):
    name: str = Field(..., min_length=1, max_length=255)
    connection_type: str
    host: str | None = None
    port: int | None = None
    database: str | None = None
    username: str | None = None
    password: str | None = None
    connection_string: str | None = None
    extra_config: dict[str, Any] | None = None


class ConnectionUpdate(BaseModel):
    name: str | None = None
    host: str | None = None
    port: int | None = None
    database: str | None = None
    username: str | None = None
    password: str | None = None
    connection_string: str | None = None
    extra_config: dict[str, Any] | None = None
    is_active: bool | None = None


class ConnectionResponse(BaseModel):
    id: int
    name: str
    connection_type: str
    host: str | None
    port: int | None
    database: str | None
    username: str | None
    is_active: bool
    last_tested_at: datetime | None
    last_test_success: bool | None
    created_at: datetime

    class Config:
        from_attributes = True


# ── Pipelines ────────────────────────────────────────────

class TaskConfig(BaseModel):
    name: str
    task_type: str
    task_config: dict[str, Any] = {}
    depends_on: list[str] = []
    source_connection_id: int | None = None
    target_connection_id: int | None = None
    is_enabled: bool = True


class PipelineCreate(BaseModel):
    name: str = Field(..., min_length=1, max_length=255)
    description: str | None = None
    schedule_cron: str | None = None
    max_retries: int = 3
    retry_delay_seconds: int = 60
    timeout_seconds: int = 3600
    tags: list[str] = []
    tasks: list[TaskConfig] = []


class PipelineUpdate(BaseModel):
    name: str | None = None
    description: str | None = None
    status: str | None = None
    schedule_cron: str | None = None
    max_retries: int | None = None
    tags: list[str] | None = None
    tasks: list[TaskConfig] | None = None


class PipelineResponse(BaseModel):
    id: int
    name: str
    description: str | None
    status: str
    schedule_cron: str | None
    max_retries: int
    timeout_seconds: int
    tags: list[str] | None = None
    created_at: datetime
    updated_at: datetime

    class Config:
        from_attributes = True


class PipelineRunResponse(BaseModel):
    id: int
    pipeline_id: int
    status: str
    triggered_by: str
    started_at: datetime | None
    completed_at: datetime | None
    duration_seconds: float | None
    rows_processed: int
    error_message: str | None
    created_at: datetime

    class Config:
        from_attributes = True


# ── Data Quality ─────────────────────────────────────────

class QualityRuleCreate(BaseModel):
    name: str
    rule_type: str
    severity: str = "error"
    description: str | None = None
    table_name: str | None = None
    column_name: str | None = None
    rule_config: dict[str, Any] = {}
    connection_id: int | None = None


class QualityRuleResponse(BaseModel):
    id: int
    name: str
    rule_type: str
    severity: str
    table_name: str | None
    column_name: str | None
    is_active: bool
    created_at: datetime

    class Config:
        from_attributes = True


class QualityCheckResponse(BaseModel):
    id: int
    rule_id: int
    passed: bool
    actual_value: str | None
    expected_value: str | None
    rows_checked: int
    rows_failed: int
    failure_percentage: float
    executed_at: datetime

    class Config:
        from_attributes = True


# ── Schema & Catalog ────────────────────────────────────

class CatalogEntryResponse(BaseModel):
    id: int
    connection_id: int
    database_name: str | None
    schema_name: str | None
    table_name: str
    table_type: str
    row_count: int | None
    description: str | None
    tags: list[str] | None = None
    last_synced_at: datetime | None

    class Config:
        from_attributes = True


class SchemaSnapshotResponse(BaseModel):
    id: int
    connection_id: int
    table_name: str
    version: int
    checksum: str
    captured_at: datetime

    class Config:
        from_attributes = True


# ── Transformation ───────────────────────────────────────

class TransformationRequest(BaseModel):
    source_connection_id: int
    target_connection_id: int | None = None
    source_table: str | None = None
    source_query: str | None = None
    transformations: list[dict[str, Any]] = []
    output_table: str | None = None
    output_format: str = "parquet"  # parquet, csv, json, table


# ── Code Generation ─────────────────────────────────────

class CodeGenRequest(BaseModel):
    template_type: str  # pipeline, ingestion, transformation, quality_check
    params: dict[str, Any] = {}
    output_format: str = "python"  # python, sql, yaml


# ── Common ───────────────────────────────────────────────

class StatusResponse(BaseModel):
    status: str
    message: str


class PaginatedResponse(BaseModel):
    items: list[Any]
    total: int
    page: int
    page_size: int
    pages: int
