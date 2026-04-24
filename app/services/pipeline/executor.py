"""Pipeline executor - runs DAGs with retry logic, error handling, and logging."""

from __future__ import annotations

import asyncio
import json
import traceback
from datetime import datetime, timezone
from typing import Any

from loguru import logger
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import async_session_factory
from app.models.pipeline import (
    Pipeline, PipelineRun, PipelineTask, TaskRun,
    RunStatus, TaskType, PipelineStatus,
)
from app.models.connection import Connection
from app.services.pipeline.dag import DAG, DAGNode
from app.services.ingestion.factory import create_ingestor
from app.services.transformation.engine import TransformationEngine
from app.services.quality.validator import DataQualityValidator
from app.services.monitoring.tracker import PipelineTracker
from app.core.encryption import decrypt_credentials


class PipelineExecutor:
    """Executes pipeline DAGs with full lifecycle management."""

    def __init__(self):
        self.tracker = PipelineTracker()
        self.transform_engine = TransformationEngine()
        self.quality_validator = DataQualityValidator()

    async def run_pipeline(self, pipeline_id: int, triggered_by: str = "manual") -> PipelineRun:
        """Execute a full pipeline."""
        async with async_session_factory() as session:
            # Load pipeline
            pipeline = await session.get(Pipeline, pipeline_id)
            if not pipeline:
                raise ValueError(f"Pipeline {pipeline_id} not found")
            if pipeline.status != PipelineStatus.ACTIVE:
                raise ValueError(f"Pipeline {pipeline.name} is not active (status: {pipeline.status})")

            # Create pipeline run record
            run = PipelineRun(
                pipeline_id=pipeline_id,
                status=RunStatus.RUNNING,
                triggered_by=triggered_by,
                started_at=datetime.now(timezone.utc),
            )
            session.add(run)
            await session.commit()
            await session.refresh(run)

            logger.info(f"Starting pipeline '{pipeline.name}' (run #{run.id})")

            try:
                # Build DAG
                dag = await self._build_dag(session, pipeline)
                errors = dag.validate()
                if errors:
                    raise ValueError(f"DAG validation errors: {errors}")

                # Execute layers
                execution_layers = dag.topological_sort()
                total_rows = 0
                context: dict[str, Any] = {}  # Shared context between tasks

                for layer_idx, layer in enumerate(execution_layers):
                    logger.info(f"  Layer {layer_idx + 1}: {layer}")

                    # Run tasks in the same layer concurrently
                    tasks = [
                        self._execute_task(session, run, dag.nodes[task_name], context, pipeline.max_retries)
                        for task_name in layer
                    ]
                    results = await asyncio.gather(*tasks, return_exceptions=True)

                    for task_name, result in zip(layer, results):
                        if isinstance(result, Exception):
                            raise result
                        total_rows += result.get("rows_processed", 0)

                # Mark success
                run.status = RunStatus.SUCCESS
                run.rows_processed = total_rows
                run.completed_at = datetime.now(timezone.utc)
                run.duration_seconds = (run.completed_at - run.started_at).total_seconds()

                logger.info(f"Pipeline '{pipeline.name}' completed successfully ({total_rows} rows)")
                await self.tracker.track_run_complete(run)

            except Exception as e:
                run.status = RunStatus.FAILED
                run.error_message = str(e)
                run.completed_at = datetime.now(timezone.utc)
                if run.started_at:
                    run.duration_seconds = (run.completed_at - run.started_at).total_seconds()

                logger.error(f"Pipeline '{pipeline.name}' failed: {e}")
                await self.tracker.track_run_failed(run, str(e))

            await session.commit()
            return run

    async def _build_dag(self, session: AsyncSession, pipeline: Pipeline) -> DAG:
        """Build a DAG from pipeline tasks."""
        dag = DAG()

        # Load tasks ordered by index
        result = await session.execute(
            select(PipelineTask)
            .where(PipelineTask.pipeline_id == pipeline.id)
            .order_by(PipelineTask.order_index)
        )
        tasks = result.scalars().all()

        for task in tasks:
            dependencies = json.loads(task.depends_on) if task.depends_on else []
            config = json.loads(task.task_config) if task.task_config else {}
            node = DAGNode(
                name=task.name,
                task_type=task.task_type.value,
                config=config,
                dependencies=dependencies,
                is_enabled=task.is_enabled,
                source_connection_id=task.source_connection_id,
                target_connection_id=task.target_connection_id,
            )
            dag.add_node(node)

        return dag

    async def _execute_task(
        self,
        session: AsyncSession,
        run: PipelineRun,
        node: DAGNode,
        context: dict[str, Any],
        max_retries: int,
    ) -> dict[str, Any]:
        """Execute a single task with retry logic."""
        task_run = TaskRun(
            pipeline_run_id=run.id,
            task_name=node.name,
            task_type=TaskType(node.task_type),
            status=RunStatus.RUNNING,
            started_at=datetime.now(timezone.utc),
        )
        session.add(task_run)
        await session.commit()

        last_error = None
        for attempt in range(max_retries + 1):
            try:
                if attempt > 0:
                    task_run.status = RunStatus.RETRYING
                    logger.info(f"    Retrying task '{node.name}' (attempt {attempt + 1})")
                    await asyncio.sleep(min(2 ** attempt, 30))  # Exponential backoff

                result = await self._run_task_logic(session, node, context)

                task_run.status = RunStatus.SUCCESS
                task_run.rows_in = result.get("rows_in", 0)
                task_run.rows_out = result.get("rows_out", 0)
                task_run.completed_at = datetime.now(timezone.utc)
                task_run.duration_seconds = (task_run.completed_at - task_run.started_at).total_seconds()
                task_run.log_output = json.dumps(result.get("log", {}))
                await session.commit()

                logger.info(f"    Task '{node.name}' completed ({task_run.rows_out} rows)")
                return result

            except Exception as e:
                last_error = e
                logger.warning(f"    Task '{node.name}' attempt {attempt + 1} failed: {e}")

        # All retries exhausted
        task_run.status = RunStatus.FAILED
        task_run.error_message = f"{last_error}\n{traceback.format_exc()}"
        task_run.completed_at = datetime.now(timezone.utc)
        task_run.duration_seconds = (task_run.completed_at - task_run.started_at).total_seconds()
        await session.commit()
        raise last_error

    async def _run_task_logic(
        self, session: AsyncSession, node: DAGNode, context: dict[str, Any]
    ) -> dict[str, Any]:
        """Core task execution logic based on task type."""
        config = node.config

        if node.task_type == "ingest":
            return await self._task_ingest(session, node, context)
        elif node.task_type == "transform":
            return await self._task_transform(node, context)
        elif node.task_type == "quality_check":
            return await self._task_quality_check(session, node, context)
        elif node.task_type == "export":
            return await self._task_export(session, node, context)
        elif node.task_type == "sql":
            return await self._task_sql(session, node, context)
        elif node.task_type == "custom_python":
            return await self._task_custom_python(node, context)
        elif node.task_type == "notification":
            return await self._task_notification(node, context)
        else:
            raise ValueError(f"Unknown task type: {node.task_type}")

    async def _task_ingest(self, session: AsyncSession, node: DAGNode, context: dict) -> dict:
        """Execute an ingestion task."""
        conn = await session.get(Connection, node.source_connection_id)
        if not conn:
            raise ValueError(f"Source connection {node.source_connection_id} not found")

        ingestor = create_ingestor(
            conn.connection_type,
            connection_string=conn.connection_string or self._build_conn_string(conn),
            config=json.loads(conn.extra_config) if conn.extra_config else {},
        )

        df = await ingestor.extract(**node.config.get("extract", {}))
        context[f"{node.name}_data"] = df

        result = {"rows_in": len(df), "rows_out": len(df), "rows_processed": len(df)}

        # If target connection specified, also load
        if node.target_connection_id:
            target_conn = await session.get(Connection, node.target_connection_id)
            if target_conn:
                target_ingestor = create_ingestor(
                    target_conn.connection_type,
                    connection_string=target_conn.connection_string or self._build_conn_string(target_conn),
                    config=json.loads(target_conn.extra_config) if target_conn.extra_config else {},
                )
                load_result = await target_ingestor.load(df, **node.config.get("load", {}))
                result["load_success"] = load_result.success

        return result

    async def _task_transform(self, node: DAGNode, context: dict) -> dict:
        """Execute a transformation task."""
        input_key = node.config.get("input_from")
        df = context.get(f"{input_key}_data") if input_key else None

        if df is None:
            raise ValueError(f"No input data found for transform task '{node.name}'")

        transformations = node.config.get("transformations", [])
        result_df = await self.transform_engine.apply_transformations(df, transformations)
        context[f"{node.name}_data"] = result_df

        return {"rows_in": len(df), "rows_out": len(result_df), "rows_processed": len(result_df)}

    async def _task_quality_check(self, session: AsyncSession, node: DAGNode, context: dict) -> dict:
        """Execute data quality checks."""
        input_key = node.config.get("input_from")
        df = context.get(f"{input_key}_data") if input_key else None

        rules = node.config.get("rules", [])
        results = await self.quality_validator.validate_dataframe(df, rules)

        failed = [r for r in results if not r["passed"]]
        if failed and node.config.get("fail_on_error", True):
            raise ValueError(f"Quality checks failed: {json.dumps(failed, default=str)}")

        return {"rows_in": len(df) if df is not None else 0, "rows_out": 0, "rows_processed": 0,
                "quality_results": results}

    async def _task_sql(self, session: AsyncSession, node: DAGNode, context: dict) -> dict:
        """Execute a SQL task."""
        from app.services.ingestion.database_ingestor import DatabaseIngestor

        conn = await session.get(Connection, node.source_connection_id)
        if not conn:
            raise ValueError(f"Connection {node.source_connection_id} not found")

        ingestor = DatabaseIngestor(conn.connection_string or self._build_conn_string(conn))
        sql = node.config.get("sql", "")
        if not sql:
            raise ValueError("SQL task requires 'sql' in config")

        df = await ingestor.execute_sql(sql)
        context[f"{node.name}_data"] = df

        return {"rows_in": 0, "rows_out": len(df), "rows_processed": len(df)}

    async def _task_export(self, session: AsyncSession, node: DAGNode, context: dict) -> dict:
        """Export data to a target."""
        input_key = node.config.get("input_from")
        df = context.get(f"{input_key}_data") if input_key else None
        if df is None:
            raise ValueError(f"No input data for export task '{node.name}'")

        conn = await session.get(Connection, node.target_connection_id)
        if not conn:
            raise ValueError(f"Target connection {node.target_connection_id} not found")

        ingestor = create_ingestor(
            conn.connection_type,
            connection_string=conn.connection_string or self._build_conn_string(conn),
            config=json.loads(conn.extra_config) if conn.extra_config else {},
        )
        result = await ingestor.load(df, **node.config.get("load", {}))

        return {"rows_in": len(df), "rows_out": result.rows_ingested, "rows_processed": result.rows_ingested}

    async def _task_custom_python(self, node: DAGNode, context: dict) -> dict:
        """Execute custom Python code in a sandboxed environment."""
        import subprocess
        import tempfile
        import os

        code = node.config.get("code", "")
        input_key = node.config.get("input_from")
        df = context.get(f"{input_key}_data") if input_key else None

        # Maximum code size (prevent abuse)
        if len(code) > 50_000:
            raise ValueError("Code exceeds maximum size (50KB)")

        # Run in subprocess for isolation
        with tempfile.TemporaryDirectory() as tmpdir:
            script_path = os.path.join(tmpdir, "task.py")
            input_path = os.path.join(tmpdir, "input.parquet")
            output_path = os.path.join(tmpdir, "output.parquet")

            # Write input data
            if df is not None:
                df.to_parquet(input_path, index=False)

            # Wrap user code with I/O handling
            wrapper = (
                "import pandas as pd\nimport json\nfrom datetime import datetime\n"
                f"df = pd.read_parquet('{input_path}') if __import__('os').path.exists('{input_path}') else pd.DataFrame()\n"
                f"{code}\n"
                f"if 'result_df' in dir() or 'result_df' in locals():\n"
                f"    result_df.to_parquet('{output_path}', index=False)\n"
                f"elif 'result' in dir() or 'result' in locals():\n"
                f"    result.to_parquet('{output_path}', index=False)\n"
                f"else:\n"
                f"    df.to_parquet('{output_path}', index=False)\n"
            )
            with open(script_path, "w") as f:
                f.write(wrapper)

            # Execute with timeout
            timeout = node.config.get("timeout", 300)
            proc = await asyncio.to_thread(
                lambda: subprocess.run(
                    ["python", script_path],
                    capture_output=True, text=True, timeout=timeout,
                    cwd=tmpdir,
                )
            )

            if proc.returncode != 0:
                raise RuntimeError(f"Custom Python failed:\n{proc.stderr[-2000:]}")

            # Read output
            import pandas as pd
            if os.path.exists(output_path):
                result_df = pd.read_parquet(output_path)
                context[f"{node.name}_data"] = result_df
                return {"rows_in": len(df) if df is not None else 0,
                        "rows_out": len(result_df), "rows_processed": len(result_df)}

        return {"rows_in": len(df) if df is not None else 0, "rows_out": 0, "rows_processed": 0}

    async def _task_notification(self, node: DAGNode, context: dict) -> dict:
        """Send a notification."""
        from app.services.monitoring.alerting import AlertService
        alerter = AlertService()
        await alerter.send_alert(
            title=node.config.get("title", "Pipeline Notification"),
            message=node.config.get("message", "Task completed"),
            channel=node.config.get("channel", "log"),
        )
        return {"rows_in": 0, "rows_out": 0, "rows_processed": 0}

    @staticmethod
    def _build_conn_string(conn: Connection) -> str:
        """Build a connection string from connection model fields."""
        from urllib.parse import quote_plus
        type_map = {
            "postgresql": "postgresql",
            "mysql": "mysql+pymysql",
            "sqlite": "sqlite",
            "mssql": "mssql+pyodbc",
        }
        driver = type_map.get(conn.connection_type.value, conn.connection_type.value)
        if conn.connection_type.value == "sqlite":
            return f"sqlite:///{conn.database or ':memory:'}"
        parts = f"{driver}://"
        if conn.username:
            parts += quote_plus(conn.username)
            if conn.password_encrypted:
                try:
                    pwd_data = decrypt_credentials(conn.password_encrypted)
                    password = pwd_data.get("password", "")
                except Exception:
                    password = ""
                if password:
                    parts += f":{quote_plus(password)}"
            parts += "@"
        if conn.host:
            parts += conn.host
        if conn.port:
            parts += f":{conn.port}"
        if conn.database:
            parts += f"/{conn.database}"
        return parts


def _can_import(name: str) -> bool:
    try:
        __import__(name)
        return True
    except ImportError:
        return False
