"""Ingestor factory - creates the right ingestor based on connection type."""

from __future__ import annotations

from typing import Any

from app.models.connection import ConnectionType
from app.services.ingestion.base import BaseIngestor
from app.services.ingestion.database_ingestor import DatabaseIngestor
from app.services.ingestion.file_ingestor import FileIngestor
from app.services.ingestion.api_ingestor import APIIngestor
from app.services.ingestion.stream_ingestor import StreamIngestor


DB_TYPES = {ConnectionType.POSTGRESQL, ConnectionType.MYSQL, ConnectionType.SQLITE, ConnectionType.MSSQL,
            ConnectionType.SNOWFLAKE, ConnectionType.BIGQUERY, ConnectionType.REDSHIFT}
API_TYPES = {ConnectionType.REST_API, ConnectionType.GRAPHQL}
FILE_TYPES = {ConnectionType.LOCAL_FILE, ConnectionType.S3, ConnectionType.GCS}
STREAM_TYPES = {ConnectionType.KAFKA, ConnectionType.REDIS}


def create_ingestor(
    connection_type: ConnectionType,
    connection_string: str | None = None,
    config: dict[str, Any] | None = None,
) -> BaseIngestor:
    """Factory to create the appropriate ingestor."""
    config = config or {}

    if connection_type in DB_TYPES:
        if not connection_string:
            raise ValueError("connection_string is required for database connections")
        return DatabaseIngestor(connection_string=connection_string, schema=config.get("schema"))

    elif connection_type in FILE_TYPES:
        return FileIngestor(base_path=config.get("base_path", "./storage/uploads"))

    elif connection_type in API_TYPES:
        if not connection_string:
            raise ValueError("base_url is required for API connections")
        return APIIngestor(
            base_url=connection_string,
            headers=config.get("headers"),
            auth=config.get("auth"),
            timeout=config.get("timeout", 30),
        )

    elif connection_type in STREAM_TYPES:
        return StreamIngestor(
            stream_type=connection_type.value,
            config={"url": connection_string, **config},
        )

    else:
        raise ValueError(f"Unsupported connection type: {connection_type}")
