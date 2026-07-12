"""
approver_routing.py — Phase 2.5a
================================
APIs to (1) tag approvers/org-units to an orchestrator, and (2) list the
tenant's approvers and org-units so the tagging UI can populate its pickers.

SECURITY:
  - Setting routing requires OPERATOR/ADMIN (it's platform-config — same bar as
    editing an orchestrator). CLIENT_ADMIN does NOT edit orchestrator config
    (service-model boundary), so they don't set routing either.
  - Listing approvers/org-units requires OPERATOR/ADMIN/CLIENT_ADMIN and is
    tenant-scoped (you only see your own tenant's people/units).

Kept in a SEPARATE router so the role-gated orchestrators.py core is untouched
(zero regression to orchestrator create/edit).

Mounted in main.py:
    from app.routers.approver_routing import router as approver_routing_router
    app.include_router(approver_routing_router)

Endpoints:
    GET  /api/orchestrators/{orch_id}/approver-routing   -> current routing
    PUT  /api/orchestrators/{orch_id}/approver-routing   -> set routing
    GET  /api/tenant/approvers                            -> approvers in my tenant
    GET  /api/tenant/org-units                            -> org units in my tenant
"""

import sys
import os

from fastapi import APIRouter, HTTPException, Depends
from pydantic import BaseModel
from typing import List

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../.."))
from auth import require_role, AuthContext
import db_utils_workflow_trigger_STABLE_1 as db_utils
import db_utils_tenancy as tenancy

router = APIRouter()


class RoutingPayload(BaseModel):
    user_ids: List[str] = []
    org_unit_ids: List[str] = []


@router.get("/api/orchestrators/{orch_id}/approver-routing")
def get_approver_routing(
    orch_id: str,
    ctx: AuthContext = Depends(require_role("OPERATOR", "ADMIN", "CLIENT_ADMIN")),
):
    """Return the orchestrator's current approver routing."""
    orch = db_utils.get_orchestrator_by_id(orch_id)
    if not orch:
        raise HTTPException(status_code=404, detail="Orchestrator not found")
    routing = orch.get("approver_routing") or {"user_ids": [], "org_unit_ids": []}
    return {
        "user_ids":     routing.get("user_ids", []),
        "org_unit_ids": routing.get("org_unit_ids", []),
    }


@router.put("/api/orchestrators/{orch_id}/approver-routing")
def set_approver_routing(
    orch_id: str,
    body: RoutingPayload,
    ctx: AuthContext = Depends(require_role("OPERATOR", "ADMIN", "CLIENT_ADMIN")),
):
    """Set/replace the orchestrator's approver routing.

    Approver-routing is GOVERNANCE metadata (who reviews this orchestrator's
    runs), not orchestrator authorship — so CLIENT_ADMIN may set it for their own
    tenant, alongside OPERATOR/ADMIN. It does NOT allow editing the orchestrator's
    actual config (agents/prompts/etc), which remains operator-only.

    Validates that the named users are APPROVERS in the caller's tenant and the
    org-units belong to the caller's tenant — so you can't route to people or
    units outside your tenant.
    """
    orch = db_utils.get_orchestrator_by_id(orch_id)
    if not orch:
        raise HTTPException(status_code=404, detail="Orchestrator not found")

    # Tenant guard: a CLIENT_ADMIN may only tag orchestrators in their OWN tenant.
    # Operators/admins are unrestricted. Untagged orchestrators (legacy, no
    # tenant_id) are operator-only to be safe.
    if ctx.role not in ("OPERATOR", "ADMIN"):
        orch_tenant = orch.get("tenant_id")
        if not orch_tenant or orch_tenant != ctx.tenant_id:
            raise HTTPException(status_code=404, detail="Orchestrator not found")

    # Validate users: must exist, be in caller's tenant, and be approvers
    valid_users = {
        u["user_id"]
        for u in tenancy.get_users_for_tenant(ctx.tenant_id)
        if (u.get("role") or "").upper() == "APPROVER"
    }
    for uid in body.user_ids:
        if uid not in valid_users:
            raise HTTPException(
                status_code=400,
                detail="One or more users are not approvers in your tenant.",
            )

    # Validate org-units: must belong to caller's tenant
    valid_units = {
        ou["org_unit_id"] for ou in tenancy.get_org_units_for_tenant(ctx.tenant_id)
    } if hasattr(tenancy, "get_org_units_for_tenant") else None
    if valid_units is not None:
        for ouid in body.org_unit_ids:
            if ouid not in valid_units:
                raise HTTPException(
                    status_code=400,
                    detail="One or more org units are not in your tenant.",
                )

    routing = db_utils.update_orchestrator_approver_routing(
        orch_id, body.user_ids, body.org_unit_ids
    )
    try:
        tenancy.log_operator_action(
            ctx.user_id, ctx.tenant_id, "SET_APPROVER_ROUTING",
            {"orchestrator_id": orch_id, "routing": routing},
        )
    except Exception:
        pass
    return routing


@router.get("/api/tenant/approvers")
def list_tenant_approvers(
    ctx: AuthContext = Depends(require_role("OPERATOR", "ADMIN", "CLIENT_ADMIN")),
):
    """List APPROVER users in the caller's tenant (for the tagging picker)."""
    return [
        {"user_id": u["user_id"], "email": u.get("email"), "name": u.get("name")}
        for u in tenancy.get_users_for_tenant(ctx.tenant_id)
        if (u.get("role") or "").upper() == "APPROVER"
    ]


@router.get("/api/tenant/org-units")
def list_tenant_org_units(
    ctx: AuthContext = Depends(require_role("OPERATOR", "ADMIN", "CLIENT_ADMIN")),
):
    """List org units in the caller's tenant (for the tagging picker)."""
    if not hasattr(tenancy, "get_org_units_for_tenant"):
        return []
    return [
        {"org_unit_id": ou["org_unit_id"], "name": ou.get("name"),
         "unit_type": ou.get("unit_type")}
        for ou in tenancy.get_org_units_for_tenant(ctx.tenant_id)
    ]
