"""
org_units_admin.py — Org-units UI backend
==========================================
Tenant-scoped CRUD for org units (approver groups like Finance / HR / Purchase).
Org structure is a client-domain concern, so CLIENT_ADMIN manages it (alongside
OPERATOR/ADMIN). Everything is scoped to the caller's own tenant (from the token,
never the body).

Enables the group-based approver routing built in 2.5a: create units here, assign
approvers to them (via user management), then tag a unit to an orchestrator.

Mounted in main.py:
    from app.routers.org_units_admin import router as org_units_admin_router
    app.include_router(org_units_admin_router)

Endpoints:
    GET    /api/org-units             -> list units in my tenant
    POST   /api/org-units             -> create a unit
    PATCH  /api/org-units/{unit_id}   -> rename / relabel / re-parent
    DELETE /api/org-units/{unit_id}   -> delete (blocked if referenced)
"""

import sys
import os

from fastapi import APIRouter, HTTPException, Depends
from pydantic import BaseModel
from typing import Optional

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../.."))
from auth import require_role, AuthContext
import db_utils_tenancy as tenancy

router = APIRouter()


def _guard_same_tenant(ctx: AuthContext, unit_id: str) -> dict:
    """Fetch a unit and assert it's in the caller's tenant (else 404)."""
    unit = tenancy.get_org_unit(unit_id)
    if not unit or unit.get("tenant_id") != ctx.tenant_id:
        raise HTTPException(status_code=404, detail="Org unit not found")
    return unit


class OrgUnitCreate(BaseModel):
    name: str
    unit_type: Optional[str] = ""
    parent_unit_id: Optional[str] = None


class OrgUnitUpdate(BaseModel):
    name: Optional[str] = None
    unit_type: Optional[str] = None
    parent_unit_id: Optional[str] = None
    clear_parent: Optional[bool] = False


@router.get("/api/org-units")
def list_org_units(
    ctx: AuthContext = Depends(require_role("OPERATOR", "ADMIN", "CLIENT_ADMIN")),
):
    """List all org units in the caller's tenant."""
    units = tenancy.get_org_units_for_tenant(ctx.tenant_id)
    # count members per unit for display
    users = tenancy.get_users_for_tenant(ctx.tenant_id)
    member_counts = {}
    for u in users:
        for ouid in (u.get("org_unit_ids") or []):
            member_counts[ouid] = member_counts.get(ouid, 0) + 1
    return [
        {
            "org_unit_id":    ou.get("org_unit_id"),
            "name":           ou.get("name"),
            "unit_type":      ou.get("unit_type", ""),
            "parent_unit_id": ou.get("parent_unit_id"),
            "member_count":   member_counts.get(ou.get("org_unit_id"), 0),
            "created_at":     ou.get("created_at"),
        }
        for ou in units
    ]


@router.post("/api/org-units", status_code=201)
def create_org_unit(
    body: OrgUnitCreate,
    ctx: AuthContext = Depends(require_role("OPERATOR", "ADMIN", "CLIENT_ADMIN")),
):
    """Create an org unit in the caller's OWN tenant (tenant from token)."""
    if not (body.name or "").strip():
        raise HTTPException(status_code=400, detail="Name is required")
    # If a parent is given, it must be in the same tenant
    if body.parent_unit_id:
        _guard_same_tenant(ctx, body.parent_unit_id)
    unit = tenancy.create_org_unit(
        tenant_id=ctx.tenant_id,
        name=body.name.strip(),
        parent_unit_id=body.parent_unit_id,
        unit_type=(body.unit_type or "").strip(),
    )
    try:
        tenancy.log_operator_action(ctx.user_id, ctx.tenant_id, "CREATE_ORG_UNIT",
                                    {"org_unit_id": unit.get("org_unit_id"), "name": body.name})
    except Exception:
        pass
    return unit


@router.patch("/api/org-units/{unit_id}")
def update_org_unit(
    unit_id: str,
    body: OrgUnitUpdate,
    ctx: AuthContext = Depends(require_role("OPERATOR", "ADMIN", "CLIENT_ADMIN")),
):
    """Rename / relabel / re-parent an org unit (own tenant only)."""
    _guard_same_tenant(ctx, unit_id)
    # a new parent (if provided) must also be in the tenant, and not itself
    if body.parent_unit_id:
        if body.parent_unit_id == unit_id:
            raise HTTPException(status_code=400, detail="A unit cannot be its own parent.")
        _guard_same_tenant(ctx, body.parent_unit_id)
    updated = tenancy.update_org_unit(
        unit_id,
        name=body.name,
        unit_type=body.unit_type,
        parent_unit_id=body.parent_unit_id,
        _clear_parent=bool(body.clear_parent),
    )
    return updated


@router.delete("/api/org-units/{unit_id}")
def delete_org_unit(
    unit_id: str,
    ctx: AuthContext = Depends(require_role("OPERATOR", "ADMIN", "CLIENT_ADMIN")),
):
    """Delete an org unit (own tenant only). Blocked if it has sub-groups or
    assigned users."""
    _guard_same_tenant(ctx, unit_id)
    ok, reason = tenancy.delete_org_unit(unit_id, ctx.tenant_id)
    if not ok:
        raise HTTPException(status_code=400, detail=reason)
    try:
        tenancy.log_operator_action(ctx.user_id, ctx.tenant_id, "DELETE_ORG_UNIT",
                                    {"org_unit_id": unit_id})
    except Exception:
        pass
    return {"deleted": True, "org_unit_id": unit_id}
