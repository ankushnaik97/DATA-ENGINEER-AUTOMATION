"""Data quality rule and check result models."""

from __future__ import annotations

import enum
from datetime import datetime, timezone
from sqlalchemy import String, Text, Enum, DateTime, Boolean, Integer, Float, ForeignKey
from sqlalchemy.orm import Mapped, mapped_column
from app.core.database import Base


class RuleType(str, enum.Enum):
    NOT_NULL = "not_null"
    UNIQUE = "unique"
    RANGE = "range"
    REGEX = "regex"
    REFERENTIAL = "referential"
    CUSTOM_SQL = "custom_sql"
    CUSTOM_PYTHON = "custom_python"
    FRESHNESS = "freshness"
    ROW_COUNT = "row_count"
    SCHEMA_MATCH = "schema_match"
    STATISTICAL = "statistical"


class Severity(str, enum.Enum):
    INFO = "info"
    WARNING = "warning"
    ERROR = "error"
    CRITICAL = "critical"


class QualityRule(Base):
    __tablename__ = "quality_rules"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    name: Mapped[str] = mapped_column(String(255), nullable=False)
    rule_type: Mapped[RuleType] = mapped_column(Enum(RuleType), nullable=False)
    severity: Mapped[Severity] = mapped_column(Enum(Severity), default=Severity.ERROR)
    description: Mapped[str | None] = mapped_column(Text)
    table_name: Mapped[str | None] = mapped_column(String(255))
    column_name: Mapped[str | None] = mapped_column(String(255))
    rule_config: Mapped[str | None] = mapped_column(Text)  # JSON
    connection_id: Mapped[int | None] = mapped_column(Integer, ForeignKey("connections.id"))
    is_active: Mapped[bool] = mapped_column(Boolean, default=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=lambda: datetime.now(timezone.utc)
    )


class QualityCheckResult(Base):
    __tablename__ = "quality_check_results"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    rule_id: Mapped[int] = mapped_column(Integer, ForeignKey("quality_rules.id"), nullable=False)
    pipeline_run_id: Mapped[int | None] = mapped_column(Integer, ForeignKey("pipeline_runs.id"))
    passed: Mapped[bool] = mapped_column(Boolean, nullable=False)
    actual_value: Mapped[str | None] = mapped_column(Text)
    expected_value: Mapped[str | None] = mapped_column(Text)
    rows_checked: Mapped[int] = mapped_column(Integer, default=0)
    rows_failed: Mapped[int] = mapped_column(Integer, default=0)
    failure_percentage: Mapped[float] = mapped_column(Float, default=0.0)
    details: Mapped[str | None] = mapped_column(Text)  # JSON
    executed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=lambda: datetime.now(timezone.utc)
    )


class DataProfile(Base):
    __tablename__ = "data_profiles"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    connection_id: Mapped[int] = mapped_column(Integer, ForeignKey("connections.id"), nullable=False)
    table_name: Mapped[str] = mapped_column(String(255), nullable=False)
    column_name: Mapped[str] = mapped_column(String(255), nullable=False)
    data_type: Mapped[str] = mapped_column(String(100))
    row_count: Mapped[int] = mapped_column(Integer, default=0)
    null_count: Mapped[int] = mapped_column(Integer, default=0)
    null_percentage: Mapped[float] = mapped_column(Float, default=0.0)
    distinct_count: Mapped[int] = mapped_column(Integer, default=0)
    min_value: Mapped[str | None] = mapped_column(Text)
    max_value: Mapped[str | None] = mapped_column(Text)
    mean_value: Mapped[float | None] = mapped_column(Float)
    std_dev: Mapped[float | None] = mapped_column(Float)
    most_common_values: Mapped[str | None] = mapped_column(Text)  # JSON
    sample_values: Mapped[str | None] = mapped_column(Text)  # JSON
    profiled_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=lambda: datetime.now(timezone.utc)
    )
