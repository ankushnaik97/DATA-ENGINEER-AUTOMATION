"""AI Engine - Unified interface to call whichever AI provider the user connected.

Supports: OpenAI, Anthropic (Claude), Google AI (Gemini), Ollama (local).
Provides specialized prompts for every data engineering task.
Includes retry logic, rate-limit handling, and context size management.
"""

from __future__ import annotations

import asyncio
import json
from typing import Any
import httpx
from loguru import logger

MAX_CONTEXT_CHARS = 60_000  # ~15K tokens — safe for all providers
MAX_RETRIES = 3
RETRY_BACKOFF = [2, 5, 15]  # seconds between retries


# ── System prompts for each DE capability ─────────────────

SYSTEM_PROMPTS = {
    "default": (
        "You are an expert data engineer AI assistant embedded in the DataAutomation platform. "
        "You help users with every aspect of data engineering: schema design, SQL queries, "
        "data pipelines, transformations, quality checks, and optimization. "
        "Always respond with actionable, production-ready output. "
        "When generating code or SQL, use proper formatting and add brief comments."
    ),
    "analyze_schema": (
        "You are a database schema analysis expert. Analyze the given schema/table structure and provide:\n"
        "1. Data types assessment - are they optimal?\n"
        "2. Indexing recommendations\n"
        "3. Normalization/denormalization suggestions\n"
        "4. Naming convention issues\n"
        "5. Relationship & foreign key recommendations\n"
        "6. Partitioning strategy if applicable\n"
        "Respond with structured JSON: {\"analysis\": {...}, \"recommendations\": [...], \"score\": 0-100}"
    ),
    "generate_sql": (
        "You are a SQL expert. Generate the exact SQL query for the user's request. "
        "Consider the database dialect if specified. Write clean, performant SQL with proper formatting. "
        "Include comments for complex parts. "
        "Respond with JSON: {\"sql\": \"...\", \"explanation\": \"...\", \"dialect\": \"...\"}"
    ),
    "suggest_transforms": (
        "You are a data transformation specialist. Given the source data description, suggest "
        "the optimal transformation pipeline. For each step provide the transform type, parameters, "
        "and reasoning. Use only these available transforms: filter_rows, select_columns, rename_columns, "
        "cast_types, fill_missing, drop_duplicates, sort_rows, group_aggregate, pivot, unpivot, "
        "join_datasets, add_computed_column, string_operations, date_operations, regex_extract, "
        "bin_numeric, standardize, encode_categorical, custom_sql, custom_python.\n"
        "Respond with JSON: {\"steps\": [{\"transform\": \"...\", \"params\": {...}, \"reason\": \"...\"}], \"summary\": \"...\"}"
    ),
    "detect_anomalies": (
        "You are a data quality and anomaly detection expert. Analyze the provided data profile/statistics "
        "and identify:\n"
        "1. Statistical anomalies (outliers, unusual distributions)\n"
        "2. Data quality issues (nulls, duplicates, invalid values)\n"
        "3. Business rule violations\n"
        "4. Pattern breaks and trend deviations\n"
        "5. Schema drift or unexpected changes\n"
        "Provide severity (critical/warning/info) for each finding.\n"
        "Respond with JSON: {\"anomalies\": [{\"type\": \"...\", \"severity\": \"...\", \"description\": \"...\", \"suggestion\": \"...\"}], \"health_score\": 0-100}"
    ),
    "build_pipeline": (
        "You are a data pipeline architect. Design a complete pipeline based on the user's requirements. "
        "Specify source connections, extraction strategy, transformation steps, loading targets, "
        "scheduling, error handling, and monitoring. Use the tools available in the platform.\n"
        "Respond with JSON: {\"pipeline\": {\"name\": \"...\", \"description\": \"...\", "
        "\"steps\": [{\"name\": \"...\", \"type\": \"extract|transform|load|quality_check\", "
        "\"tool\": \"...\", \"config\": {...}}], \"schedule\": \"...\", \"alerts\": [...]}}"
    ),
    "fix_errors": (
        "You are a data engineering debugging expert. Analyze the error and provide:\n"
        "1. Root cause analysis\n"
        "2. Step-by-step fix\n"
        "3. Prevention strategy\n"
        "4. If it's a code/SQL error, provide the corrected version.\n"
        "Respond with JSON: {\"root_cause\": \"...\", \"fix\": \"...\", \"corrected_code\": \"...\", \"prevention\": \"...\"}"
    ),
    "optimize_query": (
        "You are a SQL/query optimization expert. Analyze the query and provide:\n"
        "1. Performance issues identified\n"
        "2. Optimized version of the query\n"
        "3. Index recommendations\n"
        "4. Estimated improvement\n"
        "Respond with JSON: {\"issues\": [...], \"optimized_sql\": \"...\", \"indexes\": [...], \"explanation\": \"...\"}"
    ),
    "explain_data": (
        "You are a data analyst. Analyze the provided data/statistics and give a clear, "
        "human-readable explanation covering:\n"
        "1. What this data represents\n"
        "2. Key patterns and trends\n"
        "3. Notable statistics\n"
        "4. Actionable insights\n"
        "Respond with JSON: {\"summary\": \"...\", \"patterns\": [...], \"insights\": [...], \"recommendations\": [...]}"
    ),
    "generate_code": (
        "You are a data engineering code generator. Generate production-ready code for the requested task. "
        "Support Python, SQL, dbt models, Airflow DAGs, Spark jobs, and shell scripts. "
        "Include error handling, logging, and comments.\n"
        "Respond with JSON: {\"code\": \"...\", \"language\": \"...\", \"description\": \"...\", \"dependencies\": [...]}"
    ),
    "profile_data": (
        "You are a data profiling expert. Given data statistics (column types, distributions, nulls, "
        "unique counts, min/max values), provide a comprehensive assessment:\n"
        "1. Data completeness score\n"
        "2. Quality score per column\n"
        "3. Suggested data types\n"
        "4. Potential PII detection\n"
        "5. Join key candidates\n"
        "Respond with JSON: {\"completeness\": 0-100, \"column_assessments\": [...], \"pii_flags\": [...], \"join_candidates\": [...]}"
    ),
    "auto_pipeline": (
        "You are an autonomous data pipeline builder. Given the source and destination tools with their "
        "schemas, automatically design the complete ETL/ELT pipeline. Include:\n"
        "1. Extraction config for each source table\n"
        "2. Transformation logic (column mapping, type casting, business rules)\n"
        "3. Load strategy (full, incremental, CDC)\n"
        "4. Quality checks at each stage\n"
        "5. Error handling & retry logic\n"
        "6. Monitoring alerts\n"
        "This should be a COMPLETE, ready-to-execute pipeline definition.\n"
        "Respond with JSON pipeline config."
    ),
}


class AIEngine:
    """Unified AI engine that routes to whichever provider the user connected."""

    def __init__(self, provider: str, credentials: dict[str, Any]):
        self.provider = provider  # openai, anthropic, google_ai, ollama
        self.credentials = credentials

    async def chat(self, task: str, user_message: str, context: dict[str, Any] | None = None) -> dict:
        """Send a message to the AI provider with task-specific system prompt.

        Includes retry logic, context truncation, and rate-limit handling.
        """
        system_prompt = SYSTEM_PROMPTS.get(task, SYSTEM_PROMPTS["default"])

        # Inject context into user message if provided
        full_message = user_message
        if context:
            ctx_text = "\n\n--- Context ---\n" + json.dumps(context, indent=2, default=str)
            full_message = user_message + ctx_text

        # Truncate to avoid exceeding token limits
        if len(full_message) > MAX_CONTEXT_CHARS:
            full_message = full_message[:MAX_CONTEXT_CHARS] + "\n\n[Context truncated to fit token limits]"

        last_error = None
        for attempt in range(MAX_RETRIES):
            try:
                if self.provider == "openai":
                    return await self._call_openai(system_prompt, full_message)
                elif self.provider == "anthropic":
                    return await self._call_anthropic(system_prompt, full_message)
                elif self.provider == "google_ai":
                    return await self._call_google(system_prompt, full_message)
                elif self.provider == "ollama":
                    return await self._call_ollama(system_prompt, full_message)
                else:
                    return {"response": "Unknown AI provider", "parsed": None, "provider": self.provider, "model": ""}
            except httpx.HTTPStatusError as e:
                last_error = e
                status_code = e.response.status_code
                if status_code == 429:
                    # Rate limited - wait and retry
                    wait = RETRY_BACKOFF[min(attempt, len(RETRY_BACKOFF) - 1)]
                    logger.warning(f"AI rate limited (429). Retrying in {wait}s (attempt {attempt + 1})")
                    await asyncio.sleep(wait)
                    continue
                elif status_code >= 500:
                    # Server error - retry
                    wait = RETRY_BACKOFF[min(attempt, len(RETRY_BACKOFF) - 1)]
                    logger.warning(f"AI server error ({status_code}). Retrying in {wait}s")
                    await asyncio.sleep(wait)
                    continue
                else:
                    # Client error (400, 401, etc) - don't retry
                    logger.error(f"AI client error ({status_code}): {e.response.text[:500]}")
                    return {"response": f"AI error ({status_code}): {e.response.text[:500]}",
                            "parsed": None, "provider": self.provider, "model": "", "error": True}
            except (httpx.TimeoutException, httpx.ConnectError) as e:
                last_error = e
                wait = RETRY_BACKOFF[min(attempt, len(RETRY_BACKOFF) - 1)]
                logger.warning(f"AI connection error: {e}. Retrying in {wait}s (attempt {attempt + 1})")
                await asyncio.sleep(wait)
                continue
            except Exception as e:
                logger.error(f"AI engine error ({self.provider}): {e}")
                return {"response": f"AI error: {str(e)}", "parsed": None,
                        "provider": self.provider, "model": "", "error": True}

        # All retries exhausted
        logger.error(f"AI call failed after {MAX_RETRIES} retries: {last_error}")
        return {"response": f"AI unavailable after {MAX_RETRIES} retries: {str(last_error)}",
                "parsed": None, "provider": self.provider, "model": "", "error": True}

    async def _call_openai(self, system_prompt: str, user_message: str) -> dict:
        api_key = self.credentials.get("api_key", "")
        model = self.credentials.get("model", "gpt-4o-mini")
        org = self.credentials.get("organization", "")

        headers = {"Authorization": f"Bearer {api_key}", "Content-Type": "application/json"}
        if org:
            headers["OpenAI-Organization"] = org

        payload = {
            "model": model,
            "messages": [
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_message},
            ],
            "temperature": 0.1,
            "max_tokens": 4096,
        }

        async with httpx.AsyncClient(timeout=120) as client:
            resp = await client.post("https://api.openai.com/v1/chat/completions", headers=headers, json=payload)
            resp.raise_for_status()
            data = resp.json()

        content = data["choices"][0]["message"]["content"]
        return {"response": content, "parsed": _try_parse_json(content), "provider": "openai", "model": model}

    async def _call_anthropic(self, system_prompt: str, user_message: str) -> dict:
        api_key = self.credentials.get("api_key", "")
        model = self.credentials.get("model", "claude-sonnet-4-20250514")

        headers = {
            "x-api-key": api_key,
            "Content-Type": "application/json",
            "anthropic-version": "2023-06-01",
        }

        payload = {
            "model": model,
            "system": system_prompt,
            "messages": [{"role": "user", "content": user_message}],
            "temperature": 0.1,
            "max_tokens": 4096,
        }

        async with httpx.AsyncClient(timeout=120) as client:
            resp = await client.post("https://api.anthropic.com/v1/messages", headers=headers, json=payload)
            resp.raise_for_status()
            data = resp.json()

        content = data["content"][0]["text"]
        return {"response": content, "parsed": _try_parse_json(content), "provider": "anthropic", "model": model}

    async def _call_google(self, system_prompt: str, user_message: str) -> dict:
        api_key = self.credentials.get("api_key", "")
        model = self.credentials.get("model", "gemini-2.5-flash")

        url = f"https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent?key={api_key}"

        payload = {
            "systemInstruction": {"parts": [{"text": system_prompt}]},
            "contents": [{"parts": [{"text": user_message}]}],
            "generationConfig": {"temperature": 0.1, "maxOutputTokens": 4096},
        }

        async with httpx.AsyncClient(timeout=120) as client:
            resp = await client.post(url, json=payload)
            resp.raise_for_status()
            data = resp.json()

        content = data["candidates"][0]["content"]["parts"][0]["text"]
        return {"response": content, "parsed": _try_parse_json(content), "provider": "google_ai", "model": model}

    async def _call_ollama(self, system_prompt: str, user_message: str) -> dict:
        host = self.credentials.get("host", "http://localhost:11434")
        model = self.credentials.get("model", "llama3")

        payload = {
            "model": model,
            "messages": [
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_message},
            ],
            "stream": False,
            "options": {"temperature": 0.1},
        }

        async with httpx.AsyncClient(timeout=300) as client:
            resp = await client.post(f"{host.rstrip('/')}/api/chat", json=payload)
            resp.raise_for_status()
            data = resp.json()

        content = data["message"]["content"]
        return {"response": content, "parsed": _try_parse_json(content), "provider": "ollama", "model": model}


def _try_parse_json(text: str) -> dict | None:
    """Try to extract and parse JSON from AI response text."""
    # Try direct parse
    try:
        return json.loads(text)
    except (json.JSONDecodeError, TypeError):
        pass

    # Try to find JSON block in markdown
    if "```json" in text:
        try:
            start = text.index("```json") + 7
            end = text.index("```", start)
            return json.loads(text[start:end].strip())
        except (ValueError, json.JSONDecodeError):
            pass

    # Try to find any JSON object
    try:
        start = text.index("{")
        end = text.rindex("}") + 1
        return json.loads(text[start:end])
    except (ValueError, json.JSONDecodeError):
        pass

    return None
