"""Custom exceptions for the platform."""

from __future__ import annotations


class DataAutomationError(Exception):
    """Base exception."""
    pass


class ConnectionError(DataAutomationError):
    """Failed to connect to a data source."""
    pass


class PipelineError(DataAutomationError):
    """Pipeline execution failure."""
    pass


class TransformationError(DataAutomationError):
    """Data transformation failure."""
    pass


class ValidationError(DataAutomationError):
    """Data quality validation failure."""
    pass


class SchemaError(DataAutomationError):
    """Schema detection or migration failure."""
    pass


class IngestionError(DataAutomationError):
    """Data ingestion failure."""
    pass


class ScheduleError(DataAutomationError):
    """Scheduling failure."""
    pass


class CodeGenError(DataAutomationError):
    """Code generation failure."""
    pass
