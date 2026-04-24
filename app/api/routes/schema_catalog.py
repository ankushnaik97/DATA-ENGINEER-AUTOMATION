"""Schema management and data catalog API routes."""

from __future__ import annotations

import json
from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import get_db
from app.core.auth import get_current_user
from app.models.connection import Connection
from app.models.user import User
from app.models.catalog import SchemaSnapshot, SchemaMigration, CatalogEntry
from app.services.schema.detector import SchemaDetector
from app.services.ingestion.factory import create_ingestor

router = APIRouter(prefix="/schema", tags=["Schema & Catalog"])

_detector = SchemaDetector()


@router.post("/detect/{connection_id}/{table_name}")
async def detect_schema(connection_id: int, table_name: str, user: User = Depends(get_current_user), db: AsyncSession = Depends(get_db)):
    """Auto-detect and store schema for a table."""
    conn = await db.get(Connection, connection_id)
    if not conn:
        raise HTTPException(404, "Connection not found")

    config = json.loads(conn.extra_config) if conn.extra_config else {}
    ingestor = create_ingestor(conn.connection_type, connection_string=conn.connection_string, config=config)

    df = await ingestor.extract(table=table_name, limit=1000)
    schema = await _detector.detect_from_dataframe(df, table_name)

    # Get current version
    latest = await db.execute(
        select(SchemaSnapshot)
        .where(SchemaSnapshot.connection_id == connection_id, SchemaSnapshot.table_name == table_name)
        .order_by(SchemaSnapshot.version.desc())
        .limit(1)
    )
    current = latest.scalar_one_or_none()
    new_version = (current.version + 1) if current else 1

    # Check if schema changed
    if current and current.checksum == schema["checksum"]:
        return {"changed": False, "version": current.version, "schema": schema}

    # Store new snapshot
    snapshot = SchemaSnapshot(
        connection_id=connection_id,
        table_name=table_name,
        schema_json=json.dumps(schema),
        version=new_version,
        checksum=schema["checksum"],
    )
    db.add(snapshot)

    # Generate migration if schema changed
    migration_sql = None
    if current:
        old_schema = json.loads(current.schema_json)
        diff = await _detector.compare_schemas(old_schema, schema)
        if diff["has_changes"]:
            migration = await _detector.generate_migration_sql(diff, table_name)
            mig = SchemaMigration(
                connection_id=connection_id,
                table_name=table_name,
                migration_sql=migration["up"],
                rollback_sql=migration["down"],
                from_version=current.version,
                to_version=new_version,
            )
            db.add(mig)
            migration_sql = migration

    await db.commit()

    return {
        "changed": current is not None,
        "version": new_version,
        "schema": schema,
        "migration": migration_sql,
    }


@router.get("/snapshots/{connection_id}/{table_name}")
async def list_schema_snapshots(connection_id: int, table_name: str, user: User = Depends(get_current_user), db: AsyncSession = Depends(get_db)):
    """List schema version history for a table."""
    result = await db.execute(
        select(SchemaSnapshot)
        .where(SchemaSnapshot.connection_id == connection_id, SchemaSnapshot.table_name == table_name)
        .order_by(SchemaSnapshot.version.desc())
    )
    snapshots = result.scalars().all()
    return [
        {
            "id": s.id,
            "version": s.version,
            "checksum": s.checksum,
            "captured_at": str(s.captured_at),
            "schema": json.loads(s.schema_json),
        }
        for s in snapshots
    ]


@router.get("/diff/{connection_id}/{table_name}")
async def schema_diff(
    connection_id: int,
    table_name: str,
    version_a: int = 1,
    version_b: int | None = None,
    user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    """Compare two schema versions."""
    result_a = await db.execute(
        select(SchemaSnapshot).where(
            SchemaSnapshot.connection_id == connection_id,
            SchemaSnapshot.table_name == table_name,
            SchemaSnapshot.version == version_a,
        )
    )
    snapshot_a = result_a.scalar_one_or_none()
    if not snapshot_a:
        raise HTTPException(404, f"Schema version {version_a} not found")

    if version_b:
        result_b = await db.execute(
            select(SchemaSnapshot).where(
                SchemaSnapshot.connection_id == connection_id,
                SchemaSnapshot.table_name == table_name,
                SchemaSnapshot.version == version_b,
            )
        )
    else:
        result_b = await db.execute(
            select(SchemaSnapshot)
            .where(SchemaSnapshot.connection_id == connection_id, SchemaSnapshot.table_name == table_name)
            .order_by(SchemaSnapshot.version.desc())
            .limit(1)
        )
    snapshot_b = result_b.scalar_one_or_none()
    if not snapshot_b:
        raise HTTPException(404, "Target schema version not found")

    schema_a = json.loads(snapshot_a.schema_json)
    schema_b = json.loads(snapshot_b.schema_json)
    diff = await _detector.compare_schemas(schema_a, schema_b)

    return {
        "from_version": snapshot_a.version,
        "to_version": snapshot_b.version,
        "diff": diff,
    }


@router.post("/generate-sql/{connection_id}/{table_name}")
async def generate_create_sql(
    connection_id: int,
    table_name: str,
    dialect: str = "postgresql",
    user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    """Generate CREATE TABLE SQL from latest schema."""
    result = await db.execute(
        select(SchemaSnapshot)
        .where(SchemaSnapshot.connection_id == connection_id, SchemaSnapshot.table_name == table_name)
        .order_by(SchemaSnapshot.version.desc())
        .limit(1)
    )
    snapshot = result.scalar_one_or_none()
    if not snapshot:
        raise HTTPException(404, "No schema found. Run schema detection first.")

    schema = json.loads(snapshot.schema_json)
    sql = await _detector.generate_create_table_sql(schema, dialect)
    return {"sql": sql, "dialect": dialect, "version": snapshot.version}


@router.get("/migrations/{connection_id}/{table_name}")
async def list_migrations(connection_id: int, table_name: str, user: User = Depends(get_current_user), db: AsyncSession = Depends(get_db)):
    """List schema migrations for a table."""
    result = await db.execute(
        select(SchemaMigration)
        .where(SchemaMigration.connection_id == connection_id, SchemaMigration.table_name == table_name)
        .order_by(SchemaMigration.created_at.desc())
    )
    migrations = result.scalars().all()
    return [
        {
            "id": m.id,
            "from_version": m.from_version,
            "to_version": m.to_version,
            "migration_sql": m.migration_sql,
            "rollback_sql": m.rollback_sql,
            "applied": m.applied,
            "created_at": str(m.created_at),
        }
        for m in migrations
    ]


# ── Data Catalog ─────────────────────────────────────────

@router.get("/catalog")
async def list_catalog(
    connection_id: int | None = None,
    db: AsyncSession = Depends(get_db),
):
    """List data catalog entries."""
    query = select(CatalogEntry).order_by(CatalogEntry.table_name)
    if connection_id:
        query = query.where(CatalogEntry.connection_id == connection_id)
    result = await db.execute(query)
    entries = result.scalars().all()
    return [
        {
            "id": e.id,
            "connection_id": e.connection_id,
            "database": e.database_name,
            "schema": e.schema_name,
            "table": e.table_name,
            "type": e.table_type,
            "row_count": e.row_count,
            "description": e.description,
            "tags": json.loads(e.tags) if e.tags else [],
            "last_synced": str(e.last_synced_at) if e.last_synced_at else None,
        }
        for e in entries
    ]


@router.post("/catalog/sync/{connection_id}")
async def sync_catalog(connection_id: int, db: AsyncSession = Depends(get_db)):
    """Sync the data catalog for a connection (discover all tables and metadata)."""
    conn = await db.get(Connection, connection_id)
    if not conn:
        raise HTTPException(404, "Connection not found")

    config = json.loads(conn.extra_config) if conn.extra_config else {}
    ingestor = create_ingestor(conn.connection_type, connection_string=conn.connection_string, config=config)

    tables = await ingestor.list_tables()
    synced = 0

    for table_name in tables:
        # Check if entry exists
        existing = await db.execute(
            select(CatalogEntry).where(
                CatalogEntry.connection_id == connection_id,
                CatalogEntry.table_name == table_name,
            )
        )
        entry = existing.scalar_one_or_none()

        # Get schema info
        try:
            schema = await ingestor.get_schema(table_name)
        except Exception:
            schema = {}

        from datetime import datetime, timezone
        if entry:
            entry.column_metadata = json.dumps(schema.get("columns", []))
            entry.last_synced_at = datetime.now(timezone.utc)
        else:
            entry = CatalogEntry(
                connection_id=connection_id,
                table_name=table_name,
                table_type="table",
                column_metadata=json.dumps(schema.get("columns", [])),
                last_synced_at=datetime.now(timezone.utc),
            )
            db.add(entry)

        synced += 1

    await db.commit()
    return {"synced_tables": synced, "total_tables": len(tables)}
