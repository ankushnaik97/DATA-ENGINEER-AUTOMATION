"""Pipeline execution tracker - metrics, logging, and status tracking."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from loguru import logger

from app.models.pipeline import PipelineRun, RunStatus


class PipelineTracker:
    """Track pipeline execution metrics and status."""

    def __init__(self):
        self._metrics: dict[str, Any] = {
            "total_runs": 0,
            "successful_runs": 0,
            "failed_runs": 0,
            "total_rows_processed": 0,
            "active_runs": {},
        }

    async def track_run_start(self, run: PipelineRun):
        """Track pipeline run start."""
        self._metrics["total_runs"] += 1
        self._metrics["active_runs"][run.id] = {
            "pipeline_id": run.pipeline_id,
            "started_at": str(run.started_at),
            "status": "running",
        }
        logger.info(f"[TRACKER] Pipeline run #{run.id} started")

    async def track_run_complete(self, run: PipelineRun):
        """Track pipeline run completion."""
        self._metrics["successful_runs"] += 1
        self._metrics["total_rows_processed"] += run.rows_processed or 0
        self._metrics["active_runs"].pop(run.id, None)

        logger.info(
            f"[TRACKER] Pipeline run #{run.id} completed - "
            f"{run.rows_processed} rows in {run.duration_seconds:.1f}s"
        )

    async def track_run_failed(self, run: PipelineRun, error: str):
        """Track pipeline run failure."""
        self._metrics["failed_runs"] += 1
        self._metrics["active_runs"].pop(run.id, None)

        logger.error(f"[TRACKER] Pipeline run #{run.id} failed: {error}")

        # Trigger alerting
        from app.services.monitoring.alerting import AlertService
        alerter = AlertService()
        await alerter.send_alert(
            title=f"Pipeline Run #{run.id} Failed",
            message=f"Error: {error}",
            severity="error",
            alert_type="pipeline_failure",
            source=f"pipeline_run_{run.id}",
        )

    def get_metrics(self) -> dict[str, Any]:
        """Get current metrics."""
        success_rate = 0
        if self._metrics["total_runs"] > 0:
            success_rate = round(
                self._metrics["successful_runs"] / self._metrics["total_runs"] * 100, 1
            )

        return {
            **self._metrics,
            "success_rate": success_rate,
            "current_active_count": len(self._metrics["active_runs"]),
        }
