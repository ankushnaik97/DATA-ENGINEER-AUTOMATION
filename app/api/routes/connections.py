"""Connection management API routes."""

from __future__ import annotations

import json
from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import get_db
from app.core.auth import get_current_user
from app.models.connection import Connection, ConnectionType
from app.models.user import User
from app.schemas.schemas import ConnectionCreate, ConnectionUpdate, ConnectionResponse
from app.services.ingestion.factory import create_ingestor
from app.core.encryption import encrypt_credentials, decrypt_credentials

router = APIRouter(prefix="/connections", tags=["Connections"])


@router.get("/", response_model=list[ConnectionResponse])
async def list_connections(user: User = Depends(get_current_user), db: AsyncSession = Depends(get_db)):
    """List all data source connections."""
    result = await db.execute(select(Connection).order_by(Connection.name))
    return result.scalars().all()


@router.post("/", response_model=ConnectionResponse, status_code=201)
async def create_connection(data: ConnectionCreate, user: User = Depends(get_current_user), db: AsyncSession = Depends(get_db)):
    """Create a new data source connection."""
    try:
        conn_type = ConnectionType(data.connection_type)
    except ValueError:
        raise HTTPException(400, f"Invalid connection type. Valid: {[t.value for t in ConnectionType]}")

    conn = Connection(
        name=data.name,
        connection_type=conn_type,
        host=data.host,
        port=data.port,
        database=data.database,
        username=data.username,
        password_encrypted=encrypt_credentials({"password": data.password}) if data.password else None,
        connection_string=data.connection_string,
        extra_config=json.dumps(data.extra_config) if data.extra_config else None,
    )
    db.add(conn)
    await db.commit()
    await db.refresh(conn)
    return conn


@router.get("/{connection_id}", response_model=ConnectionResponse)
async def get_connection(connection_id: int, user: User = Depends(get_current_user), db: AsyncSession = Depends(get_db)):
    """Get a specific connection."""
    conn = await db.get(Connection, connection_id)
    if not conn:
        raise HTTPException(404, "Connection not found")
    return conn


@router.put("/{connection_id}", response_model=ConnectionResponse)
async def update_connection(connection_id: int, data: ConnectionUpdate, user: User = Depends(get_current_user), db: AsyncSession = Depends(get_db)):
    """Update a connection."""
    conn = await db.get(Connection, connection_id)
    if not conn:
        raise HTTPException(404, "Connection not found")

    update_data = data.model_dump(exclude_unset=True)
    if "password" in update_data:
        pwd = update_data.pop("password")
        update_data["password_encrypted"] = encrypt_credentials({"password": pwd}) if pwd else None
    if "extra_config" in update_data and update_data["extra_config"]:
        update_data["extra_config"] = json.dumps(update_data["extra_config"])

    for key, value in update_data.items():
        if hasattr(conn, key):
            setattr(conn, key, value)

    await db.commit()
    await db.refresh(conn)
    return conn


@router.delete("/{connection_id}")
async def delete_connection(connection_id: int, user: User = Depends(get_current_user), db: AsyncSession = Depends(get_db)):
    """Delete a connection."""
    conn = await db.get(Connection, connection_id)
    if not conn:
        raise HTTPException(404, "Connection not found")
    await db.delete(conn)
    await db.commit()
    return {"status": "deleted", "id": connection_id}


@router.post("/{connection_id}/test")
async def test_connection(connection_id: int, user: User = Depends(get_current_user), db: AsyncSession = Depends(get_db)):
    """Test a data source connection."""
    conn = await db.get(Connection, connection_id)
    if not conn:
        raise HTTPException(404, "Connection not found")

    from datetime import datetime, timezone
    try:
        config = json.loads(conn.extra_config) if conn.extra_config else {}
        ingestor = create_ingestor(
            conn.connection_type,
            connection_string=conn.connection_string,
            config=config,
        )
        success = await ingestor.test_connection()
        conn.last_tested_at = datetime.now(timezone.utc)
        conn.last_test_success = success
        await db.commit()

        return {"success": success, "message": "Connection successful" if success else "Connection failed"}
    except Exception as e:
        conn.last_tested_at = datetime.now(timezone.utc)
        conn.last_test_success = False
        await db.commit()
        return {"success": False, "message": str(e)}


@router.get("/{connection_id}/tables")
async def list_tables(connection_id: int, user: User = Depends(get_current_user), db: AsyncSession = Depends(get_db)):
    """List tables/datasets in a connection."""
    conn = await db.get(Connection, connection_id)
    if not conn:
        raise HTTPException(404, "Connection not found")

    config = json.loads(conn.extra_config) if conn.extra_config else {}
    ingestor = create_ingestor(conn.connection_type, connection_string=conn.connection_string, config=config)
    tables = await ingestor.list_tables()
    return {"tables": tables}


@router.get("/{connection_id}/schema/{table_name}")
async def get_table_schema(connection_id: int, table_name: str, user: User = Depends(get_current_user), db: AsyncSession = Depends(get_db)):
    """Get schema of a specific table."""
    conn = await db.get(Connection, connection_id)
    if not conn:
        raise HTTPException(404, "Connection not found")

    config = json.loads(conn.extra_config) if conn.extra_config else {}
    ingestor = create_ingestor(conn.connection_type, connection_string=conn.connection_string, config=config)
    schema = await ingestor.get_schema(table_name)
    return schema
