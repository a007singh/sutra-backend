"""
brain_connectors_router.py — Connector management API
=====================================================
FastAPI endpoints to add/list/delete connectors, validate credentials, and trigger
"Sync now". Mount this alongside the existing second_brain router.

Endpoints (all under /api/brain/connectors):
  GET    /api/brain/connectors                 — list connectors (redacted)
  POST   /api/brain/connectors                 — add a connector (validates first)
  GET    /api/brain/connectors/types           — available connector types + config fields
  DELETE /api/brain/connectors/{id}            — remove a connector (+ its synced docs' state)
  PATCH  /api/brain/connectors/{id}            — enable/disable
  POST   /api/brain/connectors/{id}/validate   — re-check credentials
  POST   /api/brain/connectors/{id}/sync       — run a sync now

Connector management is admin/leadership-gated (same MANAGE_ROLES as Settings) —
connecting a data source is a privileged action.

IMPORTANT — integration notes (see brain_sync.py for the pipeline contract):
This router imports brain_connectors_db and brain_sync, which import the connector
implementations. Ensure all connector modules are importable on the backend path:
  brain_connectors_base, brain_connector_confluence, brain_connector_gdrive,
  brain_connectors_db, brain_sync
"""

import os
import logging
from typing import Optional

from fastapi import APIRouter, Depends, HTTPException, Header
from pydantic import BaseModel

# These imports mirror how second_brain.py imports its deps (auth context + roles).
# Adjust the import path to match your project's auth module if different.
from app.routers.second_brain import (
    require_user, require_role, AuthContext, MANAGE_ROLES, _workspace_for
)

import brain_connectors_db as cdb
import brain_sync
from brain_connectors_base import available_connector_types

# ensure connector implementations are registered (import side effects)
import brain_connector_confluence  # noqa: F401
import brain_connector_gdrive      # noqa: F401
import brain_connector_box         # noqa: F401

logger = logging.getLogger("brain_connectors_router")

router = APIRouter()


# describes each connector's config fields for the UI form (no secrets shown back)
CONNECTOR_SCHEMAS = {
    "confluence": {
        "label": "Confluence",
        "fields": [
            {"key": "base_url",  "label": "Base URL", "placeholder": "https://your-domain.atlassian.net/wiki", "secret": False},
            {"key": "email",     "label": "Account email", "placeholder": "you@company.com", "secret": False},
            {"key": "api_token", "label": "API token", "placeholder": "Atlassian API token", "secret": True},
            {"key": "space_key", "label": "Space key", "placeholder": "ENG", "secret": False},
            {"key": "folder",    "label": "Force folder (optional)", "placeholder": "Product", "secret": False},
        ],
    },
    "gdrive": {
        "label": "Google Drive",
        "fields": [
            {"key": "access_token", "label": "OAuth access token", "placeholder": "ya29....", "secret": True},
            {"key": "folder_id",    "label": "Folder ID", "placeholder": "1AbC...", "secret": False},
            {"key": "folder",       "label": "Force folder (optional)", "placeholder": "Product", "secret": False},
            {"key": "recursive",    "label": "Include subfolders (true/false)", "placeholder": "false", "secret": False},
        ],
    },
    "box": {
        "label": "Box",
        "fields": [
            {"key": "access_token", "label": "Box access token", "placeholder": "developer or OAuth token", "secret": True},
            {"key": "folder_id",    "label": "Folder ID", "placeholder": "0 (root) or e.g. 123456", "secret": False},
            {"key": "folder",       "label": "Force folder (optional)", "placeholder": "Product", "secret": False},
            {"key": "recursive",    "label": "Include subfolders (true/false)", "placeholder": "false", "secret": False},
        ],
    },
}


@router.get("/api/brain/connectors/types")
def connector_types(ctx: AuthContext = Depends(require_role(*MANAGE_ROLES))):
    types = []
    for t in available_connector_types():
        schema = CONNECTOR_SCHEMAS.get(t, {"label": t, "fields": []})
        types.append({"type": t, **schema})
    return {"types": types}


@router.get("/api/brain/connectors")
def list_conns(workspace: Optional[str] = None, ctx: AuthContext = Depends(require_role(*MANAGE_ROLES))):
    ws = _workspace_for(ctx, workspace)
    return {"connectors": cdb.list_connectors(ws)}


class AddConnectorBody(BaseModel):
    connector_type: str
    name: Optional[str] = None
    config: dict
    workspace: Optional[str] = None


@router.post("/api/brain/connectors")
def add_conn(body: AddConnectorBody, ctx: AuthContext = Depends(require_role(*MANAGE_ROLES))):
    ws = _workspace_for(ctx, body.workspace)
    if body.connector_type not in available_connector_types():
        raise HTTPException(status_code=400, detail=f"Unknown connector type: {body.connector_type}")

    # coerce a couple of typed fields
    cfg = dict(body.config or {})
    if "recursive" in cfg and isinstance(cfg["recursive"], str):
        cfg["recursive"] = cfg["recursive"].strip().lower() in ("true", "1", "yes")

    # validate credentials BEFORE saving
    from brain_connectors_base import get_connector_class
    cls = get_connector_class(body.connector_type)
    ok, msg = cls(cfg).validate()
    if not ok:
        raise HTTPException(status_code=400, detail=f"Validation failed: {msg}")

    conn = cdb.create_connector(ws, body.connector_type, body.name or CONNECTOR_SCHEMAS.get(body.connector_type, {}).get("label", body.connector_type), cfg)
    return {"connector": conn, "validation": msg}


@router.post("/api/brain/connectors/{connector_id}/validate")
def validate_conn(connector_id: str, ctx: AuthContext = Depends(require_role(*MANAGE_ROLES))):
    conn = cdb.get_connector(connector_id, with_secrets=True)
    if not conn:
        raise HTTPException(status_code=404, detail="Connector not found")
    from brain_connectors_base import get_connector_class
    cls = get_connector_class(conn["connector_type"])
    ok, msg = cls(conn.get("config", {})).validate()
    return {"ok": ok, "message": msg}


class PatchConnectorBody(BaseModel):
    enabled: bool


@router.patch("/api/brain/connectors/{connector_id}")
def patch_conn(connector_id: str, body: PatchConnectorBody, ctx: AuthContext = Depends(require_role(*MANAGE_ROLES))):
    conn = cdb.get_connector(connector_id)
    if not conn:
        raise HTTPException(status_code=404, detail="Connector not found")
    return {"connector": cdb.set_connector_enabled(connector_id, body.enabled)}


@router.delete("/api/brain/connectors/{connector_id}")
def delete_conn(connector_id: str, ctx: AuthContext = Depends(require_role(*MANAGE_ROLES))):
    conn = cdb.get_connector(connector_id)
    if not conn:
        raise HTTPException(status_code=404, detail="Connector not found")
    cdb.delete_connector(connector_id)
    return {"deleted": True, "connector_id": connector_id}


@router.post("/api/brain/connectors/{connector_id}/sync")
def sync_conn(connector_id: str, ctx: AuthContext = Depends(require_role(*MANAGE_ROLES))):
    conn = cdb.get_connector(connector_id)
    if not conn:
        raise HTTPException(status_code=404, detail="Connector not found")
    # NOTE: for large sources this can take time; Phase 1 runs it inline.
    # Phase 2 would offload to a background task / queue and poll status.
    result = brain_sync.sync_connector(connector_id)
    return result


# ── Scheduled sync (called by EventBridge → Lambda, not by users) ─────────────
@router.post("/api/brain/connectors/sync-all")
def sync_all(x_sync_secret: Optional[str] = Header(default=None)):
    """Sync every enabled connector. Protected by a shared secret (BRAIN_SYNC_SECRET)
    rather than user auth, because it's invoked by the scheduled Lambda. Returns a
    per-connector summary.

    Security: if BRAIN_SYNC_SECRET is unset, this endpoint refuses (fails closed) so
    it can never be called anonymously by accident.
    """
    expected = os.environ.get("BRAIN_SYNC_SECRET", "")
    if not expected:
        raise HTTPException(status_code=503, detail="Scheduled sync not configured (BRAIN_SYNC_SECRET unset)")
    if not x_sync_secret or x_sync_secret != expected:
        raise HTTPException(status_code=401, detail="Invalid sync secret")
    return brain_sync.sync_all_enabled()
