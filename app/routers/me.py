"""
me.py
=====
Phase 2.3 Step D1 companion — a lightweight "who am I" endpoint.

Returns the authenticated user's identity, tenant, role, and the tenant's
display name — so the frontend can show a tenant indicator in the header and
gate UI by role (Step E).

PURELY ADDITIVE: new router, read-only, requires a valid user.

Mounted in main.py:
    from app.routers.me import router as me_router
    app.include_router(me_router)

Endpoint:
    GET /api/me  ->  { user_id, email, tenant_id, tenant_name, role,
                       is_operator, org_unit_ids }
"""

import sys
import os

from fastapi import APIRouter, Depends

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../.."))
from auth import require_user, AuthContext
import db_utils_tenancy as tenancy

router = APIRouter()


@router.get("/api/me")
def get_me(ctx: AuthContext = Depends(require_user)):
    """Identity + tenant context for the logged-in user (drives the header)."""
    tenant = tenancy.get_tenant(ctx.tenant_id)
    tenant_name = (tenant or {}).get("name") if tenant else None
    # Friendly fallback for the reserved default tenant
    if not tenant_name:
        tenant_name = "Default" if ctx.tenant_id == tenancy.DEFAULT_TENANT else ctx.tenant_id

    return {
        "user_id":      ctx.user_id,
        "email":        ctx.email,
        "tenant_id":    ctx.tenant_id,
        "tenant_name":  tenant_name,
        "role":         ctx.role,
        "is_operator":  ctx.is_operator,
        "org_unit_ids": ctx.org_unit_ids,
    }
