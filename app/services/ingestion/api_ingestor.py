"""REST API data ingestor."""

from __future__ import annotations

import asyncio
from typing import Any

import httpx
import pandas as pd
from loguru import logger

from app.services.ingestion.base import BaseIngestor, IngestionResult


class APIIngestor(BaseIngestor):
    """Ingest data from REST APIs."""

    def __init__(
        self,
        base_url: str,
        headers: dict[str, str] | None = None,
        auth: tuple[str, str] | None = None,
        timeout: int = 30,
    ):
        self.base_url = base_url.rstrip("/")
        self.headers = headers or {}
        self.auth = auth
        self.timeout = timeout

    async def test_connection(self) -> bool:
        try:
            async with httpx.AsyncClient(timeout=self.timeout) as client:
                resp = await client.get(self.base_url, headers=self.headers)
                return resp.status_code < 500
        except Exception as e:
            logger.error(f"API connection test failed: {e}")
            return False

    async def extract(self, **kwargs) -> pd.DataFrame:
        endpoint = kwargs.get("endpoint", "")
        method = kwargs.get("method", "GET").upper()
        params = kwargs.get("params", {})
        body = kwargs.get("body")
        json_path = kwargs.get("json_path")  # dot-notation path to data array
        pagination = kwargs.get("pagination")  # {"type": "offset", "limit_param": "limit", "offset_param": "offset", "page_size": 100}

        all_records = []

        async with httpx.AsyncClient(timeout=self.timeout) as client:
            if pagination:
                all_records = await self._paginated_extract(
                    client, endpoint, method, params, body, json_path, pagination
                )
            else:
                url = f"{self.base_url}/{endpoint}" if endpoint else self.base_url
                if method == "GET":
                    resp = await client.get(url, headers=self.headers, params=params)
                else:
                    resp = await client.request(method, url, headers=self.headers, params=params, json=body)

                resp.raise_for_status()
                data = resp.json()

                if json_path:
                    for key in json_path.split("."):
                        data = data[key] if isinstance(data, dict) else data
                all_records = data if isinstance(data, list) else [data]

        return pd.DataFrame(all_records)

    async def _paginated_extract(
        self, client, endpoint, method, params, body, json_path, pagination
    ) -> list[dict]:
        """Handle paginated API responses."""
        records = []
        page_size = pagination.get("page_size", 100)
        max_pages = pagination.get("max_pages", 100)
        pag_type = pagination.get("type", "offset")

        for page in range(max_pages):
            request_params = {**params}

            if pag_type == "offset":
                request_params[pagination.get("limit_param", "limit")] = page_size
                request_params[pagination.get("offset_param", "offset")] = page * page_size
            elif pag_type == "page":
                request_params[pagination.get("page_param", "page")] = page + 1
                request_params[pagination.get("limit_param", "per_page")] = page_size

            url = f"{self.base_url}/{endpoint}" if endpoint else self.base_url
            if method == "GET":
                resp = await client.get(url, headers=self.headers, params=request_params)
            else:
                resp = await client.request(method, url, headers=self.headers, params=request_params, json=body)

            resp.raise_for_status()
            data = resp.json()

            if json_path:
                for key in json_path.split("."):
                    data = data[key] if isinstance(data, dict) else data

            page_records = data if isinstance(data, list) else [data]
            if not page_records:
                break

            records.extend(page_records)
            if len(page_records) < page_size:
                break

        return records

    async def load(self, df: pd.DataFrame, **kwargs) -> IngestionResult:
        """POST data to an API endpoint."""
        endpoint = kwargs.get("endpoint", "")
        batch_size = kwargs.get("batch_size", 100)

        url = f"{self.base_url}/{endpoint}" if endpoint else self.base_url
        records = df.to_dict(orient="records")
        total_sent = 0

        try:
            async with httpx.AsyncClient(timeout=self.timeout) as client:
                for i in range(0, len(records), batch_size):
                    batch = records[i : i + batch_size]
                    resp = await client.post(url, headers=self.headers, json=batch)
                    resp.raise_for_status()
                    total_sent += len(batch)

            return IngestionResult(success=True, rows_ingested=total_sent, destination=url)
        except Exception as e:
            logger.error(f"API load failed: {e}")
            return IngestionResult(success=False, rows_ingested=total_sent, error=str(e))

    async def get_schema(self, table_name: str | None = None) -> dict[str, Any]:
        """Infer schema from a sample API response."""
        df = await self.extract(endpoint=table_name or "", params={"limit": 1})
        return {
            "endpoint": table_name,
            "columns": [{"name": col, "type": str(df[col].dtype)} for col in df.columns],
        }

    async def list_tables(self) -> list[str]:
        return []  # APIs don't have discoverable tables by default
