"""
onboarding.py
=============
Phase 2.1 — Client onboarding API (domain-generic, service-model).

The SINGLE backend entry point for onboarding. Both the future operator-
console UI and the CLI script below call these same functions — never write
to tables directly.

Each function coordinates the multi-step work (tenant + org units + users +,
later, Cognito identity) with validation in ONE place.

NOTE on Cognito: user creation here writes the AUTHORIZATION record (the
`users` table). The Cognito identity (AUTHENTICATION) is created via
`create_cognito_user()` — stubbed with a clear integration point so Phase 2.2
wires the real Cognito user-pool calls without changing this file's shape.
"""

import db_utils_tenancy as t


# ── Cognito integration (Phase 2.2b) ──────────────────────────────────────────
# Uses real Cognito if cognito_users.py + config are present; otherwise falls
# back to a stub so onboarding still works before Cognito is provisioned.
# This makes the file zero-regression across the 2.1 -> 2.2 transition.

try:
    from cognito_users import create_cognito_user as _real_create_cognito_user
    import os as _os
    _COGNITO_READY = (
        _os.path.exists(_os.environ.get("COGNITO_USERS_CONFIG", "cognito_users_config.json"))
        or (_os.environ.get("SUTRA_USER_POOL_ID") and _os.environ.get("SUTRA_USER_POOL_REGION"))
    )
except Exception:
    _real_create_cognito_user = None
    _COGNITO_READY = False


def create_cognito_user(email: str, tenant_id: str, role: str) -> str:
    """
    Create the Cognito identity and return its `sub` (used as user_id).

    If the human Cognito pool is provisioned (Phase 2.2a run + config present),
    this calls the real cognito-idp admin_create_user. Otherwise it returns a
    stub sub so onboarding still works end-to-end during early setup.
    """
    if _COGNITO_READY and _real_create_cognito_user is not None:
        return _real_create_cognito_user(email, tenant_id, role)
    import uuid
    return f"cognito-stub-{uuid.uuid4()}"


# ── Onboarding operations ─────────────────────────────────────────────────────

def onboard_tenant(name: str, settings: dict = None) -> dict:
    """Step 1: create the client organization."""
    if not name or not name.strip():
        raise ValueError("Tenant name is required")
    existing = [x for x in t.get_all_tenants() if x.get("name") == name]
    if existing:
        raise ValueError(f"A tenant named '{name}' already exists")
    return t.create_tenant(name.strip(), settings=settings)


def add_org_unit(tenant_id: str, name: str,
                parent_unit_id: str = None, unit_type: str = None) -> dict:
    """Step 2 (optional): add a (possibly nested) org unit to a tenant."""
    if not t.get_tenant(tenant_id):
        raise ValueError(f"Tenant '{tenant_id}' not found")
    if parent_unit_id:
        parent = t.get_org_unit(parent_unit_id)
        if not parent:
            raise ValueError(f"Parent unit '{parent_unit_id}' not found")
        if t.record_tenant(parent) != tenant_id:
            raise ValueError("Parent unit belongs to a different tenant")
    return t.create_org_unit(tenant_id, name, parent_unit_id, unit_type)


def invite_user(tenant_id: str, email: str, name: str, role: str,
               org_unit_ids: list = None) -> dict:
    """
    Step 3: invite a user. Creates the Cognito identity (authentication)
    AND the users authorization record, atomically from the caller's view.
    """
    if not t.get_tenant(tenant_id):
        raise ValueError(f"Tenant '{tenant_id}' not found")
    if not email or "@" not in email:
        raise ValueError("A valid email is required")
    if t.get_user_by_email(email):
        raise ValueError(f"A user with email '{email}' already exists")
    # Validate org units belong to this tenant
    for uid in (org_unit_ids or []):
        unit = t.get_org_unit(uid)
        if not unit or t.record_tenant(unit) != tenant_id:
            raise ValueError(f"Org unit '{uid}' not found in tenant '{tenant_id}'")

    # 1. Create authentication identity (Cognito) -> sub becomes user_id
    sub = create_cognito_user(email, tenant_id, role)
    # 2. Create authorization record
    return t.create_user(
        user_id=sub, tenant_id=tenant_id, email=email, name=name,
        role=role, org_unit_ids=org_unit_ids, status="INVITED",
    )


def onboard_platform_team_member(email: str, name: str, role: str = "OPERATOR") -> dict:
    """Onboard one of YOUR team into the platform tenant (operator/admin)."""
    if role not in t.PLATFORM_ROLES:
        raise ValueError(f"Platform role must be one of {sorted(t.PLATFORM_ROLES)}")
    # ensure platform tenant exists
    if not t.get_tenant(t.PLATFORM_TENANT):
        t.create_tenant("Sutra Platform Team", tenant_id=t.PLATFORM_TENANT)
    if t.get_user_by_email(email):
        raise ValueError(f"A user with email '{email}' already exists")
    sub = create_cognito_user(email, t.PLATFORM_TENANT, role)
    return t.create_user(
        user_id=sub, tenant_id=t.PLATFORM_TENANT, email=email, name=name,
        role=role, status="INVITED",
    )


# ── CLI for immediate use (no UI needed for first clients) ────────────────────

def _cli():
    import argparse, json
    ap = argparse.ArgumentParser(description="Sutra client onboarding (Phase 2.1)")
    sub = ap.add_subparsers(dest="cmd", required=True)

    p = sub.add_parser("tenant", help="create a client organization")
    p.add_argument("name")

    p = sub.add_parser("unit", help="add an org unit")
    p.add_argument("tenant_id")
    p.add_argument("name")
    p.add_argument("--parent", default=None)
    p.add_argument("--type", default=None, dest="unit_type")

    p = sub.add_parser("user", help="invite a client user")
    p.add_argument("tenant_id")
    p.add_argument("email")
    p.add_argument("name")
    p.add_argument("role", choices=sorted(t.VALID_ROLES - t.PLATFORM_ROLES))
    p.add_argument("--units", nargs="*", default=None)

    p = sub.add_parser("team", help="onboard a Sutra platform team member")
    p.add_argument("email")
    p.add_argument("name")
    p.add_argument("--role", default="OPERATOR", choices=sorted(t.PLATFORM_ROLES))

    p = sub.add_parser("list-tenants", help="list all tenants")

    args = ap.parse_args()

    if args.cmd == "tenant":
        print(json.dumps(onboard_tenant(args.name), indent=2, default=str))
    elif args.cmd == "unit":
        print(json.dumps(add_org_unit(args.tenant_id, args.name, args.parent, args.unit_type), indent=2, default=str))
    elif args.cmd == "user":
        print(json.dumps(invite_user(args.tenant_id, args.email, args.name, args.role, args.units), indent=2, default=str))
    elif args.cmd == "team":
        print(json.dumps(onboard_platform_team_member(args.email, args.name, args.role), indent=2, default=str))
    elif args.cmd == "list-tenants":
        print(json.dumps(t.get_all_tenants(), indent=2, default=str))


if __name__ == "__main__":
    _cli()
