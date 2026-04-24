"""CLI entry point for the Data Automation Platform."""

import click
import uvicorn


@click.group()
def cli():
    """Data Engineering Automation Platform CLI."""
    pass


@cli.command()
@click.option("--host", default="0.0.0.0", help="Host to bind to")
@click.option("--port", default=8000, help="Port to listen on")
@click.option("--reload", is_flag=True, help="Enable auto-reload for development")
def serve(host: str, port: int, reload: bool):
    """Start the API server."""
    click.echo(f"Starting Data Automation Platform on {host}:{port}")
    uvicorn.run("app.main:app", host=host, port=port, reload=reload)


@cli.command()
def init_db():
    """Initialize the database."""
    import asyncio
    from app.core.database import init_db as _init_db
    asyncio.run(_init_db())
    click.echo("Database initialized successfully!")


@cli.command()
@click.argument("pipeline_id", type=int)
def run_pipeline(pipeline_id: int):
    """Run a pipeline by ID."""
    import asyncio
    from app.services.pipeline.executor import PipelineExecutor

    async def _run():
        executor = PipelineExecutor()
        run = await executor.run_pipeline(pipeline_id, triggered_by="cli")
        click.echo(f"Pipeline run #{run.id}: {run.status.value}")
        if run.error_message:
            click.echo(f"Error: {run.error_message}")

    asyncio.run(_run())


@cli.command()
def list_pipelines():
    """List all pipelines."""
    import asyncio
    from sqlalchemy import select
    from app.core.database import async_session_factory
    from app.models.pipeline import Pipeline

    async def _list():
        async with async_session_factory() as session:
            result = await session.execute(select(Pipeline))
            pipelines = result.scalars().all()
            if not pipelines:
                click.echo("No pipelines found.")
                return
            for p in pipelines:
                click.echo(f"  [{p.id}] {p.name} ({p.status.value})")

    asyncio.run(_list())


@cli.command()
def version():
    """Show version."""
    click.echo("Data Engineering Automation Platform v1.0.0")


if __name__ == "__main__":
    cli()
