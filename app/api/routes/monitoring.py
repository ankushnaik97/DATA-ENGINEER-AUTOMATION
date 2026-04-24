"""Monitoring and alerting API routes."""

from __future__ import annotations

import json
from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy import select, func
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import get_db
from app.core.auth import get_current_user
from app.models.pipeline import PipelineRun, Pipeline, RunStatus
from app.models.user import User
from app.models.catalog import AlertLog
from app.models.data_quality import QualityCheckResult
from app.services.monitoring.tracker import PipelineTracker

router = APIRouter(prefix="/monitoring", tags=["Monitoring"])

_tracker = PipelineTracker()


@router.get("/dashboard")
async def dashboard(user: User = Depends(get_current_user), db: AsyncSession = Depends(get_db)):
    """Get dashboard overview metrics."""
    # Pipeline counts
    pipeline_count = await db.scalar(select(func.count(Pipeline.id)))
    run_count = await db.scalar(select(func.count(PipelineRun.id)))
    success_count = await db.scalar(
        select(func.count(PipelineRun.id)).where(PipelineRun.status == RunStatus.SUCCESS)
    )
    failed_count = await db.scalar(
        select(func.count(PipelineRun.id)).where(PipelineRun.status == RunStatus.FAILED)
    )
    running_count = await db.scalar(
        select(func.count(PipelineRun.id)).where(PipelineRun.status == RunStatus.RUNNING)
    )

    # Total rows processed
    total_rows = await db.scalar(
        select(func.sum(PipelineRun.rows_processed)).where(PipelineRun.status == RunStatus.SUCCESS)
    ) or 0

    # Average duration
    avg_duration = await db.scalar(
        select(func.avg(PipelineRun.duration_seconds)).where(PipelineRun.status == RunStatus.SUCCESS)
    ) or 0

    # Recent failures
    recent_failures = await db.execute(
        select(PipelineRun)
        .where(PipelineRun.status == RunStatus.FAILED)
        .order_by(PipelineRun.created_at.desc())
        .limit(5)
    )
    failures = recent_failures.scalars().all()

    # Quality check stats
    quality_total = await db.scalar(select(func.count(QualityCheckResult.id))) or 0
    quality_passed = await db.scalar(
        select(func.count(QualityCheckResult.id)).where(QualityCheckResult.passed == True)
    ) or 0

    return {
        "pipelines": {
            "total": pipeline_count,
            "runs_total": run_count,
            "successful": success_count,
            "failed": failed_count,
            "running": running_count,
            "success_rate": round(success_count / run_count * 100, 1) if run_count > 0 else 0,
        },
        "performance": {
            "total_rows_processed": total_rows,
            "avg_duration_seconds": round(float(avg_duration), 1),
        },
        "quality": {
            "total_checks": quality_total,
            "passed": quality_passed,
            "failed": quality_total - quality_passed,
            "pass_rate": round(quality_passed / quality_total * 100, 1) if quality_total > 0 else 0,
        },
        "recent_failures": [
            {
                "id": f.id,
                "pipeline_id": f.pipeline_id,
                "error": f.error_message[:200] if f.error_message else None,
                "created_at": str(f.created_at),
            }
            for f in failures
        ],
    }


@router.get("/runs/recent")
async def recent_runs(limit: int = 20, user: User = Depends(get_current_user), db: AsyncSession = Depends(get_db)):
    """Get recent pipeline runs."""
    result = await db.execute(
        select(PipelineRun).order_by(PipelineRun.created_at.desc()).limit(limit)
    )
    runs = result.scalars().all()
    return [
        {
            "id": r.id,
            "pipeline_id": r.pipeline_id,
            "status": r.status.value,
            "triggered_by": r.triggered_by,
            "started_at": str(r.started_at) if r.started_at else None,
            "duration_seconds": r.duration_seconds,
            "rows_processed": r.rows_processed,
            "error_message": r.error_message[:100] if r.error_message else None,
        }
        for r in runs
    ]


@router.get("/alerts")
async def list_alerts(
    acknowledged: bool | None = None,
    limit: int = 50,
    user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    """List alert history."""
    query = select(AlertLog).order_by(AlertLog.created_at.desc()).limit(limit)
    if acknowledged is not None:
        query = query.where(AlertLog.acknowledged == acknowledged)
    result = await db.execute(query)
    alerts = result.scalars().all()
    return [
        {
            "id": a.id,
            "type": a.alert_type,
            "severity": a.severity,
            "title": a.title,
            "message": a.message,
            "source": a.source,
            "acknowledged": a.acknowledged,
            "created_at": str(a.created_at),
        }
        for a in alerts
    ]


@router.post("/alerts/{alert_id}/acknowledge")
async def acknowledge_alert(alert_id: int, user: User = Depends(get_current_user), db: AsyncSession = Depends(get_db)):
    """Acknowledge an alert."""
    alert = await db.get(AlertLog, alert_id)
    if not alert:
        raise HTTPException(404, "Alert not found")
    alert.acknowledged = True
    await db.commit()
    return {"status": "acknowledged", "id": alert_id}


@router.get("/health")
async def health_check(user: User = Depends(get_current_user)):
    """System health check."""
    from app.core.database import engine
    try:
        async with engine.connect() as conn:
            await conn.execute(select(1))
        db_status = "healthy"
    except Exception as e:
        db_status = f"unhealthy: {e}"

    return {
        "status": "healthy" if db_status == "healthy" else "degraded",
        "components": {
            "database": db_status,
            "api": "healthy",
        },
        "metrics": _tracker.get_metrics(),
    }


@router.get("/metrics")
async def get_metrics(user: User = Depends(get_current_user)):
    """Get Prometheus-compatible metrics."""
    metrics = _tracker.get_metrics()
    # Format as Prometheus text
    lines = [
        f"# HELP data_automation_total_runs Total pipeline runs",
        f"# TYPE data_automation_total_runs counter",
        f"data_automation_total_runs {metrics['total_runs']}",
        f"# HELP data_automation_successful_runs Successful pipeline runs",
        f"# TYPE data_automation_successful_runs counter",
        f"data_automation_successful_runs {metrics['successful_runs']}",
        f"# HELP data_automation_failed_runs Failed pipeline runs",
        f"# TYPE data_automation_failed_runs counter",
        f"data_automation_failed_runs {metrics['failed_runs']}",
        f"# HELP data_automation_rows_processed Total rows processed",
        f"# TYPE data_automation_rows_processed counter",
        f"data_automation_rows_processed {metrics['total_rows_processed']}",
        f"# HELP data_automation_active_runs Currently active runs",
        f"# TYPE data_automation_active_runs gauge",
        f"data_automation_active_runs {metrics['current_active_count']}",
    ]
    from fastapi.responses import PlainTextResponse
    return PlainTextResponse("\n".join(lines))
