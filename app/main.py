"""Data Engineering Automation Platform - Main Application Entry Point."""

from __future__ import annotations

import secrets
from collections import defaultdict
from contextlib import asynccontextmanager
from fastapi import FastAPI, Request, status
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles
from fastapi.responses import FileResponse, JSONResponse
from loguru import logger
import time

from config.settings import settings
from app.core.database import init_db, close_db


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Application lifecycle management."""
    # Startup
    logger.info(f"Starting {settings.app_name} ({settings.app_env})...")
    settings.validate_for_production()
    await init_db()
    logger.info("Database initialized")

    # Start scheduler
    try:
        from app.services.pipeline.scheduler import PipelineScheduler
        scheduler = PipelineScheduler()
        await scheduler.start()
        app.state.scheduler = scheduler
        logger.info("Scheduler started")
    except Exception as e:
        logger.warning(f"Scheduler start failed (non-critical): {e}")

    logger.info(f"{settings.app_name} is ready! API at http://{settings.api_host}:{settings.api_port}")

    yield

    # Shutdown
    logger.info("Shutting down...")
    if hasattr(app.state, "scheduler"):
        await app.state.scheduler.stop()
    await close_db()
    logger.info("Shutdown complete")


# Create app
app = FastAPI(
    title="Data Engineering Automation Platform",
    description="""
    A comprehensive platform that automates all data engineering tasks:
    
    - **Connections**: Manage data sources (databases, APIs, files, streams)
    - **Pipelines**: Build and run DAG-based data pipelines
    - **Transformations**: 20+ built-in transformations + SQL + custom Python
    - **Data Quality**: Automated validation, profiling, and rule generation
    - **Schema Management**: Auto-detect, track, and migrate schemas
    - **Scheduling**: Cron-based pipeline scheduling
    - **Monitoring**: Dashboard, alerts, metrics
    - **Code Generation**: Auto-generate pipeline code, ETL scripts, dbt models
    """,
    version="1.0.0",
    lifespan=lifespan,
)

# CORS - restricted in production
app.add_middleware(
    CORSMiddleware,
    allow_origins=settings.cors_origins,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


# Simple in-memory rate limiter
_rate_limit_store: dict[str, list[float]] = defaultdict(list)


@app.middleware("http")
async def rate_limit_middleware(request: Request, call_next):
    """Rate limit by client IP."""
    if request.url.path.startswith("/api/"):
        client_ip = request.client.host if request.client else "unknown"
        now = time.time()
        window = 60.0
        # Clean old entries
        _rate_limit_store[client_ip] = [
            t for t in _rate_limit_store[client_ip] if now - t < window
        ]
        if len(_rate_limit_store[client_ip]) >= settings.rate_limit_per_minute:
            return JSONResponse(
                status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                content={"detail": "Rate limit exceeded. Try again shortly."},
            )
        _rate_limit_store[client_ip].append(now)
    return await call_next(request)


# Request timing middleware
@app.middleware("http")
async def add_timing(request: Request, call_next):
    start = time.time()
    response = await call_next(request)
    duration = time.time() - start
    response.headers["X-Process-Time"] = f"{duration:.3f}"
    return response


# Global error handler
@app.exception_handler(Exception)
async def global_exception_handler(request: Request, exc: Exception):
    logger.error(f"Unhandled error on {request.method} {request.url.path}: {exc}", exc_info=True)
    return JSONResponse(
        status_code=500,
        content={"detail": "Internal server error", "message": str(exc) if settings.debug else "An unexpected error occurred."},
    )


# ── Register API Routes ─────────────────────────────────
from app.api.routes import auth, connections, pipelines, transformations, data_quality, schedules, monitoring, schema_catalog, codegen, tools, ai

# Ensure models are imported so tables are created
from app.models import tool_credential as _tc_model  # noqa: F401
from app.models import user as _user_model  # noqa: F401

app.include_router(auth.router, prefix="/api/v1")    # Auth - must be first (public)
app.include_router(tools.router, prefix="/api/v1")
app.include_router(ai.router, prefix="/api/v1")
app.include_router(connections.router, prefix="/api/v1")
app.include_router(pipelines.router, prefix="/api/v1")
app.include_router(transformations.router, prefix="/api/v1")
app.include_router(data_quality.router, prefix="/api/v1")
app.include_router(schedules.router, prefix="/api/v1")
app.include_router(monitoring.router, prefix="/api/v1")
app.include_router(schema_catalog.router, prefix="/api/v1")
app.include_router(codegen.router, prefix="/api/v1")


# ── Serve Frontend ───────────────────────────────────────
@app.get("/")
async def serve_frontend():
    """Serve the dashboard."""
    return FileResponse("frontend/index.html")


@app.get("/api")
async def api_root():
    """API information."""
    return {
        "name": settings.app_name,
        "version": "1.0.0",
        "docs": "/docs",
        "redoc": "/redoc",
        "endpoints": {
            "connections": "/api/v1/connections",
            "pipelines": "/api/v1/pipelines",
            "transformations": "/api/v1/transformations",
            "quality": "/api/v1/quality",
            "schedules": "/api/v1/schedules",
            "monitoring": "/api/v1/monitoring",
            "schema": "/api/v1/schema",
            "codegen": "/api/v1/codegen",
        },
    }
