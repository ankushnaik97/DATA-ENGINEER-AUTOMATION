"""Tools API routes - browse tools, connect credentials, execute actions."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from dataclasses import asdict
from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field
from typing import Any
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import get_db
from app.core.auth import get_current_user
from app.core.encryption import encrypt_credentials, decrypt_credentials
from app.models.user import User
from app.models.tool_credential import ToolCredential
from app.services.tools.registry import (
    TOOLS, CATEGORIES, get_tool, get_tools_by_category, search_tools, ToolDefinition,
)
from app.services.tools.connectors import create_connector

router = APIRouter(prefix="/tools", tags=["Tools"])


# ── Schemas ───────────────────────────────────────────────

class ConnectToolRequest(BaseModel):
    credentials: dict[str, Any] = Field(..., description="Credential key-value pairs matching the tool's required fields")


class ExecuteActionRequest(BaseModel):
    action: str = Field(..., description="Action to execute (from the tool's actions list)")
    params: dict[str, Any] = Field(default_factory=dict, description="Action parameters")


def _tool_to_dict(t: ToolDefinition) -> dict:
    """Convert a ToolDefinition to a JSON-serializable dict."""
    return {
        "id": t.id,
        "name": t.name,
        "category": t.category,
        "description": t.description,
        "icon": t.icon,
        "website": t.website,
        "credential_fields": [
            {"name": f.name, "label": f.label, "field_type": f.field_type,
             "required": f.required, "placeholder": f.placeholder,
             "help_text": f.help_text, "options": f.options}
            for f in t.credential_fields
        ],
        "actions": t.actions,
        "tags": t.tags,
    }


# ── Browse Tools ──────────────────────────────────────────

@router.get("/catalog")
async def get_tool_catalog(user: User = Depends(get_current_user), db: AsyncSession = Depends(get_db)):
    """Get all tools organized by category, with connection status."""
    # Get connected tools from DB
    result = await db.execute(select(ToolCredential))
    connected = {tc.tool_id: {"is_connected": tc.is_connected, "last_test_success": tc.last_test_success,
                               "connected_at": tc.connected_at.isoformat() if tc.connected_at else None}
                 for tc in result.scalars().all()}

    catalog = {}
    for cat_id, cat_info in CATEGORIES.items():
        tools_in_cat = get_tools_by_category(cat_id)
        if tools_in_cat:
            catalog[cat_id] = {
                **cat_info,
                "tools": [
                    {**_tool_to_dict(t), "status": connected.get(t.id, {"is_connected": False})}
                    for t in tools_in_cat
                ],
            }
    return catalog


@router.get("/list")
async def list_all_tools(user: User = Depends(get_current_user)):
    """Get a flat list of all available tools."""
    return [_tool_to_dict(t) for t in TOOLS]


@router.get("/categories")
async def list_categories(user: User = Depends(get_current_user)):
    """List all tool categories."""
    return CATEGORIES


@router.get("/search")
async def search_tools_endpoint(q: str, user: User = Depends(get_current_user)):
    """Search tools by name, description, or tag."""
    results = search_tools(q)
    return [_tool_to_dict(t) for t in results]


@router.get("/connected")
async def list_connected_tools(user: User = Depends(get_current_user), db: AsyncSession = Depends(get_db)):
    """List all tools that the user has connected."""
    result = await db.execute(select(ToolCredential).where(ToolCredential.is_connected == True))
    tools = []
    for tc in result.scalars().all():
        tool_def = get_tool(tc.tool_id)
        tools.append({
            "tool_id": tc.tool_id,
            "tool_name": tc.tool_name,
            "category": tc.category,
            "icon": tool_def.icon if tool_def else "",
            "is_connected": tc.is_connected,
            "last_test_success": tc.last_test_success,
            "last_tested_at": tc.last_tested_at.isoformat() if tc.last_tested_at else None,
            "connected_at": tc.connected_at.isoformat() if tc.connected_at else None,
            "actions": tool_def.actions if tool_def else [],
        })
    return tools


# ── Tool Details ──────────────────────────────────────────

@router.get("/{tool_id}")
async def get_tool_details(tool_id: str, user: User = Depends(get_current_user), db: AsyncSession = Depends(get_db)):
    """Get full details of a specific tool including connection status."""
    tool_def = get_tool(tool_id)
    if not tool_def:
        raise HTTPException(404, f"Tool '{tool_id}' not found")

    data = _tool_to_dict(tool_def)

    # Check if connected
    result = await db.execute(select(ToolCredential).where(ToolCredential.tool_id == tool_id))
    tc = result.scalar_one_or_none()
    data["status"] = {
        "is_connected": tc.is_connected if tc else False,
        "last_test_success": tc.last_test_success if tc else None,
        "last_tested_at": tc.last_tested_at.isoformat() if tc and tc.last_tested_at else None,
        "connected_at": tc.connected_at.isoformat() if tc and tc.connected_at else None,
    }
    return data


# ── Connect / Disconnect ────────────────────────────────

@router.post("/{tool_id}/connect")
async def connect_tool(tool_id: str, body: ConnectToolRequest, user: User = Depends(get_current_user), db: AsyncSession = Depends(get_db)):
    """Save credentials for a tool and test the connection."""
    tool_def = get_tool(tool_id)
    if not tool_def:
        raise HTTPException(404, f"Tool '{tool_id}' not found")

    # Validate required fields
    creds = body.credentials
    missing = []
    for f in tool_def.credential_fields:
        if f.required and (f.name not in creds or not creds[f.name]):
            missing.append(f.name)
    if missing:
        raise HTTPException(400, f"Missing required credential fields: {missing}")

    # Encrypt and store
    encrypted = encrypt_credentials(creds)

    result = await db.execute(select(ToolCredential).where(ToolCredential.tool_id == tool_id))
    tc = result.scalar_one_or_none()

    if tc:
        tc.credentials_encrypted = encrypted
        tc.updated_at = datetime.now(timezone.utc)
    else:
        tc = ToolCredential(
            tool_id=tool_id,
            tool_name=tool_def.name,
            category=tool_def.category,
            credentials_encrypted=encrypted,
            is_connected=False,
        )
        db.add(tc)

    await db.flush()

    # Test the connection
    connector = create_connector(tool_id, creds)
    test_result = await connector.test_connection()

    tc.is_connected = test_result["success"]
    tc.last_tested_at = datetime.now(timezone.utc)
    tc.last_test_success = test_result["success"]

    await db.commit()

    return {
        "tool_id": tool_id,
        "tool_name": tool_def.name,
        "connected": test_result["success"],
        "message": test_result["message"],
    }


@router.post("/{tool_id}/test")
async def test_tool_connection(tool_id: str, db: AsyncSession = Depends(get_db)):
    """Test an already-connected tool's credentials."""
    result = await db.execute(select(ToolCredential).where(ToolCredential.tool_id == tool_id))
    tc = result.scalar_one_or_none()
    if not tc:
        raise HTTPException(404, f"Tool '{tool_id}' is not connected. Connect it first.")

    creds = decrypt_credentials(tc.credentials_encrypted)
    connector = create_connector(tool_id, creds)
    test_result = await connector.test_connection()

    tc.last_tested_at = datetime.now(timezone.utc)
    tc.last_test_success = test_result["success"]
    tc.is_connected = test_result["success"]
    await db.commit()

    return {"tool_id": tool_id, "success": test_result["success"], "message": test_result["message"]}


@router.delete("/{tool_id}/disconnect")
async def disconnect_tool(tool_id: str, db: AsyncSession = Depends(get_db)):
    """Remove credentials and disconnect a tool."""
    result = await db.execute(select(ToolCredential).where(ToolCredential.tool_id == tool_id))
    tc = result.scalar_one_or_none()
    if not tc:
        raise HTTPException(404, f"Tool '{tool_id}' is not connected")

    await db.delete(tc)
    await db.commit()
    return {"tool_id": tool_id, "status": "disconnected"}


# ── Execute Actions ──────────────────────────────────────

@router.post("/{tool_id}/execute")
async def execute_tool_action(tool_id: str, body: ExecuteActionRequest, db: AsyncSession = Depends(get_db)):
    """Execute an action on a connected tool."""
    # Verify tool is connected
    result = await db.execute(select(ToolCredential).where(ToolCredential.tool_id == tool_id))
    tc = result.scalar_one_or_none()
    if not tc or not tc.is_connected:
        raise HTTPException(400, f"Tool '{tool_id}' is not connected. Connect it first at /tools/{tool_id}/connect")

    # Verify action is valid
    tool_def = get_tool(tool_id)
    if tool_def and body.action not in tool_def.actions:
        raise HTTPException(400, f"Invalid action '{body.action}'. Available: {tool_def.actions}")

    # Decrypt credentials and execute
    creds = decrypt_credentials(tc.credentials_encrypted)
    connector = create_connector(tool_id, creds)
    result = await connector.execute_action(body.action, body.params)
    return result
