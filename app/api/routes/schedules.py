"""Scheduling API routes."""

from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import get_db
from app.core.auth import get_current_user
from app.models.pipeline import Pipeline, PipelineStatus
from app.models.user import User

router = APIRouter(prefix="/schedules", tags=["Scheduling"])

# The scheduler is initialized on app startup (see main.py)
_scheduler = None


def get_scheduler():
    """Get the shared scheduler instance."""
    global _scheduler
    if _scheduler is None:
        from app.services.pipeline.scheduler import PipelineScheduler
        _scheduler = PipelineScheduler()
    return _scheduler


@router.get("/")
async def list_schedules(user: User = Depends(get_current_user)):
    """List all active scheduled jobs."""
    scheduler = get_scheduler()
    return {"jobs": scheduler.get_scheduled_jobs()}


@router.post("/{pipeline_id}")
async def schedule_pipeline(
    pipeline_id: int,
    cron: str,
    user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    """Schedule a pipeline with a cron expression."""
    pipeline = await db.get(Pipeline, pipeline_id)
    if not pipeline:
        raise HTTPException(404, "Pipeline not found")

    pipeline.schedule_cron = cron
    pipeline.status = PipelineStatus.ACTIVE
    await db.commit()

    scheduler = get_scheduler()
    await scheduler.schedule_pipeline(pipeline_id, cron, pipeline.name)

    return {
        "status": "scheduled",
        "pipeline": pipeline.name,
        "cron": cron,
    }


@router.delete("/{pipeline_id}")
async def unschedule_pipeline(pipeline_id: int, user: User = Depends(get_current_user), db: AsyncSession = Depends(get_db)):
    """Remove a pipeline from the schedule."""
    pipeline = await db.get(Pipeline, pipeline_id)
    if not pipeline:
        raise HTTPException(404, "Pipeline not found")

    pipeline.schedule_cron = None
    await db.commit()

    scheduler = get_scheduler()
    await scheduler.unschedule_pipeline(pipeline_id)

    return {"status": "unscheduled", "pipeline": pipeline.name}


@router.get("/cron-help")
async def cron_help(user: User = Depends(get_current_user)):
    """Show cron expression help."""
    return {
        "format": "minute hour day_of_month month day_of_week",
        "examples": {
            "every_minute": "* * * * *",
            "every_5_minutes": "*/5 * * * *",
            "every_hour": "0 * * * *",
            "every_day_midnight": "0 0 * * *",
            "every_day_6am": "0 6 * * *",
            "every_monday_9am": "0 9 * * 1",
            "every_month_first": "0 0 1 * *",
            "weekdays_8am": "0 8 * * 1-5",
        },
    }
