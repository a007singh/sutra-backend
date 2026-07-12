"""
users_admin.py — Phase 2.4
==========================
Tenant-scoped user management API. The empowerment surface for CLIENT_ADMIN
(invite users to their own tenant, assign client roles, enable/disable), and for
OPERATOR/ADMIN (the Sutra team) to manage users in the tenant they operate.

SECURITY MODEL (enforced server-side, not just UI):
  - Requires CLIENT_ADMIN, OPERATOR, or ADMIN (require_role).
  - A caller can ONLY manage users in their OWN tenant (ctx.tenant_id). The
    tenant is taken from the caller's token, NEVER from the request body — so a
    client_admin cannot touch another tenant's users.
  - CLIENT_ADMIN may assign only CLIENT-side roles (CLIENT_ADMIN, APPROVER,
    VIEWER, AUDITOR). They may NOT mint OPERATOR/ADMIN (platform) roles — that
    would be a privilege-escalation path. OPERATOR/ADMIN may assign any role.

Mounted in main.py:
    from app.routers.users_admin import router as users_admin_router
    app.include_router(users_admin_router)

Endpoints (all scoped to the caller's tenant):
    GET    /api/users                 -> list users in my tenant
    POST   /api/users/invite          -> invite a user to my tenant
    PATCH  /api/users/{user_id}/role  -> change a user's role
    PATCH  /api/users/{user_id}/status-> enable/disable a user
"""

import sys
import os

from fastapi import APIRouter, HTTPException, Depends
from pydantic import BaseModel
from typing import Optional, List

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../.."))
from auth import require_role, AuthContext
import db_utils_tenancy as tenancy
import onboarding as ob

router = APIRouter()

# Roles a CLIENT_ADMIN is allowed to assign (no platform roles).
CLIENT_ASSIGNABLE_ROLES = {"CLIENT_ADMIN", "APPROVER", "VIEWER", "AUDITOR"}
# Roles the Sutra team can assign (everything).
ALL_ASSIGNABLE_ROLES = CLIENT_ASSIGNABLE_ROLES | {"OPERATOR", "ADMIN"}


def _assignable_roles(ctx: AuthContext) -> set:
    """Which roles THIS caller may assign, based on their own role."""
    if ctx.role in ("OPERATOR", "ADMIN"):
        return ALL_ASSIGNABLE_ROLES
    return CLIENT_ASSIGNABLE_ROLES  # CLIENT_ADMIN


def _guard_same_tenant(ctx: AuthContext, user_id: str) -> dict:
    """Fetch a user and assert they're in the caller's tenant (else 404)."""
    user = tenancy.get_user(user_id)
    if not user or tenancy.record_tenant(user) != ctx.tenant_id:
        # 404 (not 403) to avoid leaking existence of other tenants' users
        raise HTTPException(status_code=404, detail="User not found")
    return user


PLATFORM_ROLE_SET = {"OPERATOR", "ADMIN"}


def _guard_not_platform_target(ctx: AuthContext, target_user: dict) -> None:
    """A CLIENT_ADMIN may VIEW platform-role users (Sutra operators) for
    transparency, but may NOT modify them. Only OPERATOR/ADMIN can act on
    platform-role users. Raises 403 if a client_admin targets an operator/admin."""
    if ctx.role not in ("OPERATOR", "ADMIN"):
        if (target_user.get("role") or "").upper() in PLATFORM_ROLE_SET:
            raise HTTPException(
                status_code=403,
                detail="You can't modify a Sutra platform user.",
            )


class InviteRequest(BaseModel):
    email: str
    name: str
    role: str
    org_unit_ids: Optional[List[str]] = None


class RoleChangeRequest(BaseModel):
    role: str
    org_unit_ids: Optional[List[str]] = None


class StatusChangeRequest(BaseModel):
    status: str  # "ACTIVE" or "DISABLED"


class OrgUnitsChangeRequest(BaseModel):
    org_unit_ids: list = []


@router.get("/api/users")
def list_my_tenant_users(
    ctx: AuthContext = Depends(require_role("CLIENT_ADMIN", "OPERATOR", "ADMIN")),
):
    """List all users in the caller's tenant."""
    users = tenancy.get_users_for_tenant(ctx.tenant_id)
    # Return a lean, safe projection (no internal fields)
    return [
        {
            "user_id":      u.get("user_id"),
            "email":        u.get("email"),
            "name":         u.get("name"),
            "role":         u.get("role"),
            "status":       u.get("status", "ACTIVE"),
            "org_unit_ids": u.get("org_unit_ids", []),
            "created_at":   u.get("created_at"),
        }
        for u in users
    ]


@router.post("/api/users/invite", status_code=201)
def invite_user_to_my_tenant(
    body: InviteRequest,
    ctx: AuthContext = Depends(require_role("CLIENT_ADMIN", "OPERATOR", "ADMIN")),
):
    """Invite a user to the caller's OWN tenant (tenant from token, not body)."""
    role = (body.role or "").upper()
    if role not in _assignable_roles(ctx):
        raise HTTPException(
            status_code=403,
            detail=f"You may not assign the role '{role}'.",
        )
    try:
        # tenant_id is ALWAYS the caller's own tenant — never from the body.
        result = ob.invite_user(
            tenant_id=ctx.tenant_id,
            email=body.email,
            name=body.name,
            role=role,
            org_unit_ids=body.org_unit_ids,
        )
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    # Audit the action (operator/admin acting in a tenant, or client_admin)
    try:
        tenancy.log_operator_action(
            ctx.user_id, ctx.tenant_id, "INVITE_USER",
            {"email": body.email, "role": role},
        )
    except Exception:
        pass  # auditing must never block the action
    return {
        "user_id": result.get("user_id"),
        "email":   result.get("email"),
        "role":    result.get("role"),
        "status":  result.get("status", "INVITED"),
    }


@router.patch("/api/users/{user_id}/role")
def change_user_role(
    user_id: str,
    body: RoleChangeRequest,
    ctx: AuthContext = Depends(require_role("CLIENT_ADMIN", "OPERATOR", "ADMIN")),
):
    """Change a user's role — only within the caller's tenant, only to a role
    the caller is allowed to assign."""
    _target = _guard_same_tenant(ctx, user_id)  # 404 if not in my tenant
    _guard_not_platform_target(ctx, _target)    # client_admin can't touch operators
    role = (body.role or "").upper()
    if role not in _assignable_roles(ctx):
        raise HTTPException(status_code=403, detail=f"You may not assign the role '{role}'.")
    try:
        tenancy.update_user_role(user_id, role, body.org_unit_ids)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    try:
        tenancy.log_operator_action(ctx.user_id, ctx.tenant_id, "CHANGE_ROLE",
                                    {"user_id": user_id, "role": role})
    except Exception:
        pass
    return {"user_id": user_id, "role": role}


@router.patch("/api/users/{user_id}/status")
def change_user_status(
    user_id: str,
    body: StatusChangeRequest,
    ctx: AuthContext = Depends(require_role("CLIENT_ADMIN", "OPERATOR", "ADMIN")),
):
    """Enable/disable a user — only within the caller's tenant. A caller cannot
    disable themselves (avoid locking yourself out)."""
    _target = _guard_same_tenant(ctx, user_id)
    _guard_not_platform_target(ctx, _target)   # client_admin can't disable operators
    status = (body.status or "").upper()
    if status not in ("ACTIVE", "DISABLED"):
        raise HTTPException(status_code=400, detail="status must be ACTIVE or DISABLED")
    if user_id == ctx.user_id and status == "DISABLED":
        raise HTTPException(status_code=400, detail="You cannot disable your own account.")
    try:
        tenancy.update_user_status(user_id, status)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    try:
        tenancy.log_operator_action(ctx.user_id, ctx.tenant_id, "CHANGE_STATUS",
                                    {"user_id": user_id, "status": status})
    except Exception:
        pass
    return {"user_id": user_id, "status": status}


@router.patch("/api/users/{user_id}/org-units")
def change_user_org_units(
    user_id: str,
    body: OrgUnitsChangeRequest,
    ctx: AuthContext = Depends(require_role("CLIENT_ADMIN", "OPERATOR", "ADMIN")),
):
    """Assign a user to org units (e.g. put an approver in Finance/HR groups).
    Own-tenant only; can't modify platform-role users (client_admin)."""
    target = _guard_same_tenant(ctx, user_id)
    _guard_not_platform_target(ctx, target)
    # validate all unit ids belong to the caller's tenant
    valid_units = {ou["org_unit_id"] for ou in tenancy.get_org_units_for_tenant(ctx.tenant_id)}
    for ouid in (body.org_unit_ids or []):
        if ouid not in valid_units:
            raise HTTPException(status_code=400, detail="One or more units are not in your tenant.")
    # keep role unchanged, update only org_unit_ids
    tenancy.update_user_role(user_id, target.get("role"), body.org_unit_ids or [])
    try:
        tenancy.log_operator_action(ctx.user_id, ctx.tenant_id, "SET_USER_ORG_UNITS",
                                    {"user_id": user_id, "org_unit_ids": body.org_unit_ids})
    except Exception:
        pass
    return {"user_id": user_id, "org_unit_ids": body.org_unit_ids or []}
