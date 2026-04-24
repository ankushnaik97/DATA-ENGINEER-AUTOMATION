"""Pipeline scheduler - cron-based scheduling with APScheduler."""

from __future__ import annotations

from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.cron import CronTrigger
from sqlalchemy import select
from loguru import logger

from app.core.database import async_session_factory
from app.models.pipeline import Pipeline, PipelineStatus
from app.services.pipeline.executor import PipelineExecutor


class PipelineScheduler:
    """Manages pipeline scheduling using APScheduler."""

    def __init__(self):
        self.scheduler = AsyncIOScheduler()
        self.executor = PipelineExecutor()
        self._jobs: dict[int, str] = {}  # pipeline_id -> job_id

    async def start(self):
        """Start the scheduler and load all active scheduled pipelines."""
        logger.info("Starting pipeline scheduler...")
        self.scheduler.start()
        await self.load_schedules()

    async def stop(self):
        """Stop the scheduler."""
        self.scheduler.shutdown(wait=False)
        logger.info("Pipeline scheduler stopped")

    async def load_schedules(self):
        """Load all active pipelines with cron schedules."""
        async with async_session_factory() as session:
            result = await session.execute(
                select(Pipeline).where(
                    Pipeline.status == PipelineStatus.ACTIVE,
                    Pipeline.schedule_cron.isnot(None),
                )
            )
            pipelines = result.scalars().all()

            for pipeline in pipelines:
                await self.schedule_pipeline(pipeline.id, pipeline.schedule_cron, pipeline.name)

        logger.info(f"Loaded {len(self._jobs)} scheduled pipelines")

    async def schedule_pipeline(self, pipeline_id: int, cron_expr: str, name: str = ""):
        """Schedule a pipeline with a cron expression."""
        # Remove existing schedule if any
        if pipeline_id in self._jobs:
            self.scheduler.remove_job(self._jobs[pipeline_id])

        job = self.scheduler.add_job(
            self._run_scheduled_pipeline,
            CronTrigger.from_crontab(cron_expr),
            args=[pipeline_id],
            id=f"pipeline_{pipeline_id}",
            name=f"Pipeline: {name or pipeline_id}",
            replace_existing=True,
        )
        self._jobs[pipeline_id] = job.id
        logger.info(f"Scheduled pipeline '{name}' (id={pipeline_id}) with cron: {cron_expr}")

    async def unschedule_pipeline(self, pipeline_id: int):
        """Remove a pipeline from the schedule."""
        if pipeline_id in self._jobs:
            self.scheduler.remove_job(self._jobs[pipeline_id])
            del self._jobs[pipeline_id]
            logger.info(f"Unscheduled pipeline {pipeline_id}")

    async def _run_scheduled_pipeline(self, pipeline_id: int):
        """Callback for scheduled pipeline execution."""
        try:
            logger.info(f"Scheduler triggering pipeline {pipeline_id}")
            await self.executor.run_pipeline(pipeline_id, triggered_by="schedule")
        except Exception as e:
            logger.error(f"Scheduled pipeline {pipeline_id} failed: {e}")

    def get_scheduled_jobs(self) -> list[dict]:
        """Get all scheduled jobs."""
        jobs = []
        for job in self.scheduler.get_jobs():
            jobs.append({
                "id": job.id,
                "name": job.name,
                "next_run": str(job.next_run_time),
                "trigger": str(job.trigger),
            })
        return jobs
