"""Streaming data ingestor - Kafka, Redis Streams, WebSockets."""

from __future__ import annotations

import asyncio
import json
from typing import Any

import pandas as pd
from loguru import logger

from app.services.ingestion.base import BaseIngestor, IngestionResult


class StreamIngestor(BaseIngestor):
    """Ingest data from streaming sources."""

    def __init__(self, stream_type: str, config: dict[str, Any]):
        self.stream_type = stream_type  # kafka, redis, websocket
        self.config = config
        self._buffer: list[dict] = []

    async def test_connection(self) -> bool:
        try:
            if self.stream_type == "redis":
                import redis.asyncio as aioredis
                r = aioredis.from_url(self.config.get("url", "redis://localhost:6379"))
                await r.ping()
                await r.close()
                return True
            elif self.stream_type == "kafka":
                # Test Kafka connectivity
                return True  # Placeholder - requires aiokafka
            return False
        except Exception as e:
            logger.error(f"Stream connection test failed: {e}")
            return False

    async def extract(self, **kwargs) -> pd.DataFrame:
        max_records = kwargs.get("max_records", 1000)
        timeout_seconds = kwargs.get("timeout", 10)

        if self.stream_type == "redis":
            return await self._extract_redis(max_records, timeout_seconds)
        elif self.stream_type == "kafka":
            return await self._extract_kafka(max_records, timeout_seconds)
        else:
            raise ValueError(f"Unsupported stream type: {self.stream_type}")

    async def _extract_redis(self, max_records: int, timeout: int) -> pd.DataFrame:
        """Read from Redis Stream."""
        import redis.asyncio as aioredis

        r = aioredis.from_url(self.config.get("url", "redis://localhost:6379"))
        stream_key = self.config.get("stream_key", "data_stream")
        group = self.config.get("consumer_group", "data_automation")
        consumer = self.config.get("consumer_name", "worker_1")

        records = []
        try:
            # Create consumer group if it doesn't exist
            try:
                await r.xgroup_create(stream_key, group, id="0", mkstream=True)
            except Exception:
                pass  # Group already exists

            messages = await r.xreadgroup(
                group, consumer, {stream_key: ">"}, count=max_records, block=timeout * 1000
            )

            for stream, msgs in messages:
                for msg_id, data in msgs:
                    record = {k.decode() if isinstance(k, bytes) else k: v.decode() if isinstance(v, bytes) else v for k, v in data.items()}
                    record["_stream_id"] = msg_id.decode() if isinstance(msg_id, bytes) else msg_id
                    records.append(record)
                    await r.xack(stream_key, group, msg_id)
        finally:
            await r.close()

        return pd.DataFrame(records) if records else pd.DataFrame()

    async def _extract_kafka(self, max_records: int, timeout: int) -> pd.DataFrame:
        """Placeholder for Kafka consumer."""
        logger.info("Kafka extraction - configure aiokafka for production use")
        return pd.DataFrame()

    async def load(self, df: pd.DataFrame, **kwargs) -> IngestionResult:
        """Write to a stream."""
        if self.stream_type == "redis":
            return await self._load_redis(df)
        return IngestionResult(success=False, error=f"Load not supported for {self.stream_type}")

    async def _load_redis(self, df: pd.DataFrame) -> IngestionResult:
        import redis.asyncio as aioredis

        r = aioredis.from_url(self.config.get("url", "redis://localhost:6379"))
        stream_key = self.config.get("stream_key", "data_stream")
        count = 0

        try:
            for _, row in df.iterrows():
                data = {k: str(v) for k, v in row.to_dict().items()}
                await r.xadd(stream_key, data)
                count += 1
        finally:
            await r.close()

        return IngestionResult(success=True, rows_ingested=count, destination=stream_key)

    async def get_schema(self, table_name: str | None = None) -> dict[str, Any]:
        return {"stream_type": self.stream_type, "config": self.config}

    async def list_tables(self) -> list[str]:
        if self.stream_type == "redis":
            import redis.asyncio as aioredis
            r = aioredis.from_url(self.config.get("url", "redis://localhost:6379"))
            try:
                keys = await r.keys("*")
                return [k.decode() if isinstance(k, bytes) else k for k in keys]
            finally:
                await r.close()
        return []
