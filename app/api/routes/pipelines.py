"""Pipeline management and execution API routes."""

from __future__ import annotations

import json
from fastapi import APIRouter, Depends, HTTPException, BackgroundTasks
from sqlalchemy import select, func
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import get_db
from app.core.auth import get_current_user
from app.models.pipeline import (
    Pipeline, PipelineTask, PipelineRun, TaskRun,
    PipelineStatus, RunStatus, TaskType,
)
from app.models.user import User
from app.schemas.schemas import (
    PipelineCreate, PipelineUpdate, PipelineResponse, PipelineRunResponse,
)
from app.services.pipeline.executor import PipelineExecutor

router = APIRouter(prefix="/pipelines", tags=["Pipelines"])

# Shared executor instance
_executor = PipelineExecutor()


@router.get("/", response_model=list[PipelineResponse])
async def list_pipelines(
    status: str | None = None,
    user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    """List all pipelines with optional status filter."""
    query = select(Pipeline).order_by(Pipeline.created_at.desc())
    if status:
        query = query.where(Pipeline.status == PipelineStatus(status))
    result = await db.execute(query)
    pipelines = result.scalars().all()

    response = []
    for p in pipelines:
        data = PipelineResponse(
            id=p.id, name=p.name, description=p.description,
            status=p.status.value, schedule_cron=p.schedule_cron,
            max_retries=p.max_retries, timeout_seconds=p.timeout_seconds,
            tags=json.loads(p.tags) if p.tags else [],
            created_at=p.created_at, updated_at=p.updated_at,
        )
        response.append(data)
    return response


@router.post("/", response_model=PipelineResponse, status_code=201)
async def create_pipeline(data: PipelineCreate, user: User = Depends(get_current_user), db: AsyncSession = Depends(get_db)):
    """Create a new pipeline with tasks."""
    pipeline = Pipeline(
        name=data.name,
        description=data.description,
        schedule_cron=data.schedule_cron,
        max_retries=data.max_retries,
        retry_delay_seconds=data.retry_delay_seconds,
        timeout_seconds=data.timeout_seconds,
        tags=json.dumps(data.tags) if data.tags else None,
        status=PipelineStatus.DRAFT,
    )
    db.add(pipeline)
    await db.flush()  # Get the ID

    # Create tasks
    for i, task_config in enumerate(data.tasks):
        task = PipelineTask(
            pipeline_id=pipeline.id,
            name=task_config.name,
            task_type=TaskType(task_config.task_type),
            task_config=json.dumps(task_config.task_config) if task_config.task_config else None,
            depends_on=json.dumps(task_config.depends_on) if task_config.depends_on else None,
            order_index=i,
            is_enabled=task_config.is_enabled,
            source_connection_id=task_config.source_connection_id,
            target_connection_id=task_config.target_connection_id,
        )
        db.add(task)

    await db.commit()
    await db.refresh(pipeline)

    return PipelineResponse(
        id=pipeline.id, name=pipeline.name, description=pipeline.description,
        status=pipeline.status.value, schedule_cron=pipeline.schedule_cron,
        max_retries=pipeline.max_retries, timeout_seconds=pipeline.timeout_seconds,
        tags=json.loads(pipeline.tags) if pipeline.tags else [],
        created_at=pipeline.created_at, updated_at=pipeline.updated_at,
    )


@router.get("/{pipeline_id}", response_model=PipelineResponse)
async def get_pipeline(pipeline_id: int, user: User = Depends(get_current_user), db: AsyncSession = Depends(get_db)):
    """Get pipeline details."""
    pipeline = await db.get(Pipeline, pipeline_id)
    if not pipeline:
        raise HTTPException(404, "Pipeline not found")

    return PipelineResponse(
        id=pipeline.id, name=pipeline.name, description=pipeline.description,
        status=pipeline.status.value, schedule_cron=pipeline.schedule_cron,
        max_retries=pipeline.max_retries, timeout_seconds=pipeline.timeout_seconds,
        tags=json.loads(pipeline.tags) if pipeline.tags else [],
        created_at=pipeline.created_at, updated_at=pipeline.updated_at,
    )


@router.put("/{pipeline_id}", response_model=PipelineResponse)
async def update_pipeline(pipeline_id: int, data: PipelineUpdate, user: User = Depends(get_current_user), db: AsyncSession = Depends(get_db)):
    """Update a pipeline."""
    pipeline = await db.get(Pipeline, pipeline_id)
    if not pipeline:
        raise HTTPException(404, "Pipeline not found")

    update_data = data.model_dump(exclude_unset=True)

    if "status" in update_data:
        update_data["status"] = PipelineStatus(update_data["status"])
    if "tags" in update_data and update_data["tags"] is not None:
        update_data["tags"] = json.dumps(update_data["tags"])

    # Handle task updates
    if "tasks" in update_data:
        tasks_data = update_data.pop("tasks")
        # Delete existing tasks
        existing = await db.execute(
            select(PipelineTask).where(PipelineTask.pipeline_id == pipeline_id)
        )
        for task in existing.scalars().all():
            await db.delete(task)

        # Create new tasks
        for i, task_config in enumerate(tasks_data):
            task = PipelineTask(
                pipeline_id=pipeline_id,
                name=task_config.name,
                task_type=TaskType(task_config.task_type),
                task_config=json.dumps(task_config.task_config) if task_config.task_config else None,
                depends_on=json.dumps(task_config.depends_on) if task_config.depends_on else None,
                order_index=i,
                is_enabled=task_config.is_enabled,
                source_connection_id=task_config.source_connection_id,
                target_connection_id=task_config.target_connection_id,
            )
            db.add(task)

    for key, value in update_data.items():
        if hasattr(pipeline, key):
            setattr(pipeline, key, value)

    await db.commit()
    await db.refresh(pipeline)

    return PipelineResponse(
        id=pipeline.id, name=pipeline.name, description=pipeline.description,
        status=pipeline.status.value, schedule_cron=pipeline.schedule_cron,
        max_retries=pipeline.max_retries, timeout_seconds=pipeline.timeout_seconds,
        tags=json.loads(pipeline.tags) if pipeline.tags else [],
        created_at=pipeline.created_at, updated_at=pipeline.updated_at,
    )


@router.delete("/{pipeline_id}")
async def delete_pipeline(pipeline_id: int, user: User = Depends(get_current_user), db: AsyncSession = Depends(get_db)):
    """Delete a pipeline."""
    pipeline = await db.get(Pipeline, pipeline_id)
    if not pipeline:
        raise HTTPException(404, "Pipeline not found")
    await db.delete(pipeline)
    await db.commit()
    return {"status": "deleted", "id": pipeline_id}


@router.post("/{pipeline_id}/activate")
async def activate_pipeline(pipeline_id: int, user: User = Depends(get_current_user), db: AsyncSession = Depends(get_db)):
    """Activate a pipeline (enable scheduling)."""
    pipeline = await db.get(Pipeline, pipeline_id)
    if not pipeline:
        raise HTTPException(404, "Pipeline not found")
    pipeline.status = PipelineStatus.ACTIVE
    await db.commit()
    return {"status": "activated", "pipeline": pipeline.name}


@router.post("/{pipeline_id}/pause")
async def pause_pipeline(pipeline_id: int, user: User = Depends(get_current_user), db: AsyncSession = Depends(get_db)):
    """Pause a pipeline."""
    pipeline = await db.get(Pipeline, pipeline_id)
    if not pipeline:
        raise HTTPException(404, "Pipeline not found")
    pipeline.status = PipelineStatus.PAUSED
    await db.commit()
    return {"status": "paused", "pipeline": pipeline.name}


@router.post("/{pipeline_id}/run")
async def trigger_pipeline_run(
    pipeline_id: int,
    background_tasks: BackgroundTasks,
    user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    """Trigger a pipeline run."""
    pipeline = await db.get(Pipeline, pipeline_id)
    if not pipeline:
        raise HTTPException(404, "Pipeline not found")

    # Run in background
    background_tasks.add_task(_executor.run_pipeline, pipeline_id, "api")
    return {"status": "triggered", "pipeline": pipeline.name, "message": "Pipeline execution started"}


@router.get("/{pipeline_id}/runs", response_model=list[PipelineRunResponse])
async def list_pipeline_runs(
    pipeline_id: int,
    limit: int = 20,
    user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    """List recent runs for a pipeline."""
    result = await db.execute(
        select(PipelineRun)
        .where(PipelineRun.pipeline_id == pipeline_id)
        .order_by(PipelineRun.created_at.desc())
        .limit(limit)
    )
    return result.scalars().all()


@router.get("/{pipeline_id}/runs/{run_id}")
async def get_pipeline_run(pipeline_id: int, run_id: int, user: User = Depends(get_current_user), db: AsyncSession = Depends(get_db)):
    """Get details of a specific pipeline run including task runs."""
    run = await db.get(PipelineRun, run_id)
    if not run or run.pipeline_id != pipeline_id:
        raise HTTPException(404, "Run not found")

    # Get task runs
    result = await db.execute(
        select(TaskRun).where(TaskRun.pipeline_run_id == run_id).order_by(TaskRun.started_at)
    )
    task_runs = result.scalars().all()

    return {
        "id": run.id,
        "pipeline_id": run.pipeline_id,
        "status": run.status.value,
        "triggered_by": run.triggered_by,
        "started_at": str(run.started_at) if run.started_at else None,
        "completed_at": str(run.completed_at) if run.completed_at else None,
        "duration_seconds": run.duration_seconds,
        "rows_processed": run.rows_processed,
        "error_message": run.error_message,
        "tasks": [
            {
                "name": tr.task_name,
                "type": tr.task_type.value,
                "status": tr.status.value,
                "started_at": str(tr.started_at) if tr.started_at else None,
                "completed_at": str(tr.completed_at) if tr.completed_at else None,
                "duration_seconds": tr.duration_seconds,
                "rows_in": tr.rows_in,
                "rows_out": tr.rows_out,
                "error": tr.error_message,
            }
            for tr in task_runs
        ],
    }


@router.get("/{pipeline_id}/tasks")
async def get_pipeline_tasks(pipeline_id: int, user: User = Depends(get_current_user), db: AsyncSession = Depends(get_db)):
    """Get tasks for a pipeline."""
    result = await db.execute(
        select(PipelineTask)
        .where(PipelineTask.pipeline_id == pipeline_id)
        .order_by(PipelineTask.order_index)
    )
    tasks = result.scalars().all()
    return [
        {
            "id": t.id,
            "name": t.name,
            "task_type": t.task_type.value,
            "config": json.loads(t.task_config) if t.task_config else {},
            "depends_on": json.loads(t.depends_on) if t.depends_on else [],
            "order_index": t.order_index,
            "is_enabled": t.is_enabled,
            "source_connection_id": t.source_connection_id,
            "target_connection_id": t.target_connection_id,
        }
        for t in tasks
    ]


@router.get("/{pipeline_id}/execution-plan")
async def get_execution_plan(pipeline_id: int, user: User = Depends(get_current_user), db: AsyncSession = Depends(get_db)):
    """Get the execution plan (DAG) for a pipeline."""
    from app.services.pipeline.dag import DAG, DAGNode

    result = await db.execute(
        select(PipelineTask)
        .where(PipelineTask.pipeline_id == pipeline_id)
        .order_by(PipelineTask.order_index)
    )
    tasks = result.scalars().all()

    dag = DAG()
    for task in tasks:
        deps = json.loads(task.depends_on) if task.depends_on else []
        node = DAGNode(
            name=task.name,
            task_type=task.task_type.value,
            dependencies=deps,
            is_enabled=task.is_enabled,
        )
        dag.add_node(node)

    errors = dag.validate()
    if errors:
        return {"valid": False, "errors": errors}

    return {
        "valid": True,
        "execution_plan": dag.get_execution_plan(),
        "layers": dag.topological_sort(),
    }
