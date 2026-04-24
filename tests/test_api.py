"""Tests for the API endpoints."""

import pytest
from httpx import AsyncClient, ASGITransport
from app.main import app
from app.core.database import init_db


@pytest.fixture(autouse=True)
async def setup_db():
    await init_db()


@pytest.mark.asyncio
async def test_api_root():
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        resp = await client.get("/api")
        assert resp.status_code == 200
        data = resp.json()
        assert data["name"] == "DataAutomation"


@pytest.mark.asyncio
async def test_health_check():
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        resp = await client.get("/api/v1/monitoring/health")
        assert resp.status_code == 200
        data = resp.json()
        assert data["status"] in ("healthy", "degraded")


@pytest.mark.asyncio
async def test_dashboard():
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        resp = await client.get("/api/v1/monitoring/dashboard")
        assert resp.status_code == 200
        data = resp.json()
        assert "pipelines" in data
        assert "quality" in data


@pytest.mark.asyncio
async def test_create_and_list_connections():
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        # Create
        resp = await client.post("/api/v1/connections/", json={
            "name": "test_sqlite",
            "connection_type": "sqlite",
            "connection_string": "sqlite:///test.db",
        })
        assert resp.status_code == 201
        conn = resp.json()
        assert conn["name"] == "test_sqlite"

        # List
        resp = await client.get("/api/v1/connections/")
        assert resp.status_code == 200
        conns = resp.json()
        assert len(conns) >= 1


@pytest.mark.asyncio
async def test_create_and_list_pipelines():
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        resp = await client.post("/api/v1/pipelines/", json={
            "name": "test_pipeline",
            "description": "A test pipeline",
            "max_retries": 2,
        })
        assert resp.status_code == 201
        pipe = resp.json()
        assert pipe["name"] == "test_pipeline"
        assert pipe["status"] == "draft"


@pytest.mark.asyncio
async def test_list_transformations():
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        resp = await client.get("/api/v1/transformations/available")
        assert resp.status_code == 200
        data = resp.json()
        assert len(data["transformations"]) > 10


@pytest.mark.asyncio
async def test_codegen_templates():
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        resp = await client.get("/api/v1/codegen/templates")
        assert resp.status_code == 200
        data = resp.json()
        assert len(data["templates"]) > 0


@pytest.mark.asyncio
async def test_codegen_generate():
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        resp = await client.post("/api/v1/codegen/generate", json={
            "template_type": "pipeline",
            "params": {"name": "test_gen", "tasks": [], "schedule": "0 * * * *"},
            "output_format": "python",
        })
        assert resp.status_code == 200
        data = resp.json()
        assert "test_gen" in data["code"]


@pytest.mark.asyncio
async def test_cron_help():
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        resp = await client.get("/api/v1/schedules/cron-help")
        assert resp.status_code == 200
        data = resp.json()
        assert "examples" in data
