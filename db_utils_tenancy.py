"""
db_utils_tenancy.py
====================
Phase 2.1 — Tenancy data-access layer (domain-generic).

A SEPARATE module that ADDS tenancy operations without modifying the
existing db_utils_workflow_trigger_STABLE_1.py. Existing functions are
imported and reused; nothing in the original file changes.

Provides:
  - CRUD for tenants, org_units, users
  - operator_audit append (immutable)
  - tenant-aware read helpers that wrap existing reads with a tenant filter
  - the read-time fallback: any record without tenant_id reads as "default"

Design principles:
  - Domain-generic: no vertical assumptions. unit_type is free-form;
    tenant capabilities are flags in settings, not domain "tiers".
  - Cognito owns AUTHENTICATION. This layer owns AUTHORIZATION
    (tenant, role, org-unit scope).
  - Additive + zero-regression: existing single-tenant data, lacking a
    tenant_id, is transparently treated as the "default" tenant.
"""

import uuid
import boto3
import decimal
from datetime import datetime
from botocore.exceptions import ClientError

# Reuse the existing data layer untouched
import db_utils_workflow_trigger_STABLE_1 as base

dynamodb = boto3.resource("dynamodb")

TABLE_TENANTS        = dynamodb.Table("tenants")
TABLE_ORG_UNITS      = dynamodb.Table("org_units")
TABLE_USERS          = dynamodb.Table("users")
TABLE_OPERATOR_AUDIT = dynamodb.Table("operator_audit")

DEFAULT_TENANT = "default"
PLATFORM_TENANT = "platform"   # YOUR team (operators/admins) live here

VALID_ROLES = {
    "OPERATOR",      # your team — cross-tenant reach, audited
    "ADMIN",         # your team — platform-wide
    "CLIENT_ADMIN",  # client — manages their own tenant's users/units
    "APPROVER",      # client — approves cases within org-unit scope
    "VIEWER",        # client — read dashboards within scope
    "AUDITOR",       # client — read-only across their whole tenant
}
PLATFORM_ROLES = {"OPERATOR", "ADMIN"}


def _id() -> str:
    return str(uuid.uuid4())


def _ts() -> str:
    return datetime.utcnow().isoformat()


# ══════════════════════════════════════════════════════════════════════════════
# TENANT OPS
# ══════════════════════════════════════════════════════════════════════════════

def create_tenant(name: str, settings: dict = None, tenant_id: str = None) -> dict:
    """Create a client organization (the hard isolation boundary)."""
    item = {
        "tenant_id":  tenant_id or _id(),
        "name":       name,
        "status":     "ACTIVE",
        "created_at": _ts(),
        "settings":   settings or {
            "mfa_required":         False,
            "mfa_methods_allowed":  ["TOTP", "EMAIL_OTP"],
            "sso_enabled":          False,
            "data_masking_enabled": False,
            "dedicated_infra":      False,
            "audit_operators":      False,
        },
    }
    TABLE_TENANTS.put_item(Item=item)
    return item


def get_tenant(tenant_id: str):
    try:
        return TABLE_TENANTS.get_item(Key={"tenant_id": tenant_id}).get("Item")
    except Exception:
        return None


def get_all_tenants() -> list:
    try:
        items = TABLE_TENANTS.scan().get("Items", [])
        items.sort(key=lambda x: x.get("created_at", ""), reverse=True)
        return items
    except Exception:
        return []


def update_tenant_status(tenant_id: str, status: str):
    TABLE_TENANTS.update_item(
        Key={"tenant_id": tenant_id},
        UpdateExpression="set #s=:s",
        ExpressionAttributeNames={"#s": "status"},
        ExpressionAttributeValues={":s": status},
    )


def update_tenant_settings(tenant_id: str, settings: dict):
    TABLE_TENANTS.update_item(
        Key={"tenant_id": tenant_id},
        UpdateExpression="set settings=:s",
        ExpressionAttributeValues={":s": settings},
    )


# ── Billing config (Phase 1B) ────────────────────────────────────────────────
# Per-tenant billing model. Defaults to per-execution pricing so a margin view
# works out-of-the-box even before any explicit config is set.
def _floats_to_decimal(obj):
    """Recursively convert floats -> Decimal for DynamoDB writes."""
    if isinstance(obj, float):
        return decimal.Decimal(str(obj))
    if isinstance(obj, dict):
        return {k: _floats_to_decimal(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_floats_to_decimal(i) for i in obj]
    return obj


def _decimals_to_float(obj):
    """Recursively convert Decimal -> float for API/JSON reads."""
    if isinstance(obj, decimal.Decimal):
        return float(obj)
    if isinstance(obj, dict):
        return {k: _decimals_to_float(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_decimals_to_float(i) for i in obj]
    return obj


DEFAULT_BILLING = {
    "model":            "per_execution",  # per_execution | markup | flat | flat_plus_usage | plan
    "rate":             2.50,             # $/execution (per_execution) OR multiplier (markup)
    "monthly_fee":      0.0,              # base fee (flat / flat_plus_usage)
    "currency":         "USD",
    # ── "plan" model fields (a client's simple contract) ──
    "setup_fee":        0.0,              # one-time onboarding / build fee
    "monthly_retainer": 0.0,             # recurring base fee (includes included_runs)
    "included_runs":    0,               # runs bundled into the retainer
    "overage_rate":     0.0,             # $/run beyond included_runs
    "value_per_run":    0.0,             # OPTIONAL value anchor ($ saved per run, e.g. reviewer time)
}


def get_tenant_billing(tenant_id: str) -> dict:
    """Return a tenant's billing config, merged over defaults (never missing keys).
    Decimals from DynamoDB are converted back to float for the API layer."""
    cfg = dict(DEFAULT_BILLING)
    try:
        t = get_tenant(tenant_id)
        if t and isinstance(t.get("billing"), dict):
            stored = _decimals_to_float(t["billing"])
            cfg.update({k: v for k, v in stored.items() if v is not None})
    except Exception:
        pass
    return cfg


def update_tenant_billing(tenant_id: str, billing: dict) -> dict:
    """Persist a tenant's billing config (merged over current).
    Floats are converted to Decimal for DynamoDB; the returned dict stays float
    for the API layer."""
    cfg = get_tenant_billing(tenant_id)
    cfg.update({k: v for k, v in (billing or {}).items() if v is not None})
    TABLE_TENANTS.update_item(
        Key={"tenant_id": tenant_id},
        UpdateExpression="set billing=:b",
        ExpressionAttributeValues={":b": _floats_to_decimal(cfg)},
    )
    return cfg  # float form for the caller/API


def compute_billable(billing: dict, aws_cost: float, executions: int) -> dict:
    """Given a billing config + actual usage, compute the billable amount and
    margin. Returns real cost, billable, margin $, margin %."""
    model = (billing or {}).get("model", "per_execution")
    rate  = float((billing or {}).get("rate", 0) or 0)
    fee   = float((billing or {}).get("monthly_fee", 0) or 0)
    aws_cost = float(aws_cost or 0)
    executions = int(executions or 0)

    # plan fields
    setup_fee    = float((billing or {}).get("setup_fee", 0) or 0)
    retainer     = float((billing or {}).get("monthly_retainer", 0) or 0)
    included_runs = int((billing or {}).get("included_runs", 0) or 0)
    overage_rate = float((billing or {}).get("overage_rate", 0) or 0)
    value_per_run = float((billing or {}).get("value_per_run", 0) or 0)

    overage_runs = 0
    if model == "per_execution":
        billable = executions * rate
    elif model == "markup":
        billable = aws_cost * (rate or 1.0)
    elif model == "flat":
        billable = fee
    elif model == "flat_plus_usage":
        billable = fee + executions * rate
    elif model == "plan":
        # Monthly bill = retainer + overage. Setup fee is one-time, reported
        # separately (not folded into the monthly billable).
        overage_runs = max(0, executions - included_runs)
        billable = retainer + overage_runs * overage_rate
    else:
        billable = aws_cost

    margin = billable - aws_cost
    margin_pct = (margin / billable * 100.0) if billable > 0 else 0.0
    # Optional value-delivered anchor (for the payer pitch): value per run × runs
    value_delivered = value_per_run * executions if value_per_run > 0 else 0.0
    return {
        "model":            model,
        "rate":             rate,
        "monthly_fee":      fee,
        "aws_cost":         round(aws_cost, 4),
        "billable":         round(billable, 2),
        "margin":           round(margin, 2),
        "margin_pct":       round(margin_pct, 1),
        # plan detail (0/empty unless model == "plan")
        "setup_fee":        round(setup_fee, 2),
        "monthly_retainer": round(retainer, 2),
        "included_runs":    included_runs,
        "overage_rate":     round(overage_rate, 2),
        "overage_runs":     overage_runs,
        "runs_used":        executions,
        "value_per_run":    round(value_per_run, 2),
        "value_delivered":  round(value_delivered, 2),
    }


# ══════════════════════════════════════════════════════════════════════════════
# ORG UNIT OPS  (optional, nestable, domain-generic)
# ══════════════════════════════════════════════════════════════════════════════

def create_org_unit(tenant_id: str, name: str,
                    parent_unit_id: str = None, unit_type: str = None) -> dict:
    """
    Create an org unit within a tenant.
    parent_unit_id=None -> top-level unit; else nests under another unit.
    unit_type is a FREE-FORM label the client defines (Region/Branch/Team/...).
    """
    item = {
        "org_unit_id":    _id(),
        "tenant_id":      tenant_id,
        "parent_unit_id": parent_unit_id,   # nullable
        "name":           name,
        "unit_type":      unit_type or "",  # free-form, no enum
        "created_at":     _ts(),
    }
    TABLE_ORG_UNITS.put_item(Item=item)
    return item


def update_org_unit(org_unit_id: str, name: str = None, unit_type: str = None, parent_unit_id=None, _clear_parent=False):
    """Rename / relabel / re-parent an org unit. Only provided fields change.
    Pass _clear_parent=True to explicitly make it a top-level unit."""
    expr_parts = []
    names = {}
    vals = {}
    if name is not None:
        expr_parts.append("#n = :n"); names["#n"] = "name"; vals[":n"] = name
    if unit_type is not None:
        expr_parts.append("unit_type = :ut"); vals[":ut"] = unit_type
    if _clear_parent:
        expr_parts.append("parent_unit_id = :p"); vals[":p"] = None
    elif parent_unit_id is not None:
        expr_parts.append("parent_unit_id = :p"); vals[":p"] = parent_unit_id
    if not expr_parts:
        return get_org_unit(org_unit_id)
    kwargs = {
        "Key": {"org_unit_id": org_unit_id},
        "UpdateExpression": "SET " + ", ".join(expr_parts),
        "ExpressionAttributeValues": vals,
    }
    if names:
        kwargs["ExpressionAttributeNames"] = names
    TABLE_ORG_UNITS.update_item(**kwargs)
    return get_org_unit(org_unit_id)


def delete_org_unit(org_unit_id: str, tenant_id: str):
    """Delete an org unit. BLOCKS if it has child units or assigned users, to
    avoid orphaning references. Returns (ok: bool, reason: str)."""
    units = get_org_units_for_tenant(tenant_id)
    # child units?
    children = [u for u in units if u.get("parent_unit_id") == org_unit_id]
    if children:
        return False, "This group has sub-groups. Remove or re-parent them first."
    # assigned users?
    assigned = [u for u in get_users_for_tenant(tenant_id)
                if org_unit_id in (u.get("org_unit_ids") or [])]
    if assigned:
        return False, f"{len(assigned)} user(s) are assigned to this group. Reassign them first."
    TABLE_ORG_UNITS.delete_item(Key={"org_unit_id": org_unit_id})
    return True, "deleted"


def get_org_unit(org_unit_id: str):
    try:
        return TABLE_ORG_UNITS.get_item(Key={"org_unit_id": org_unit_id}).get("Item")
    except Exception:
        return None


def get_org_units_for_tenant(tenant_id: str) -> list:
    try:
        resp = TABLE_ORG_UNITS.query(
            IndexName="tenant_id-index",
            KeyConditionExpression=boto3.dynamodb.conditions.Key("tenant_id").eq(tenant_id),
        )
        return resp.get("Items", [])
    except Exception:
        return []


def get_descendant_unit_ids(org_unit_id: str, tenant_id: str) -> list:
    """
    Return org_unit_id plus all nested descendant unit ids (for visibility
    scoping — a user on a parent unit sees its children).
    """
    units = get_org_units_for_tenant(tenant_id)
    by_parent = {}
    for u in units:
        by_parent.setdefault(u.get("parent_unit_id"), []).append(u["org_unit_id"])

    result = [org_unit_id]
    stack = [org_unit_id]
    while stack:
        cur = stack.pop()
        for child in by_parent.get(cur, []):
            result.append(child)
            stack.append(child)
    return result


# ══════════════════════════════════════════════════════════════════════════════
# USER OPS  (authorization only — Cognito owns authentication)
# ══════════════════════════════════════════════════════════════════════════════

def create_user(user_id: str, tenant_id: str, email: str, name: str,
               role: str, org_unit_ids: list = None,
               mfa_enabled: bool = False, status: str = "INVITED") -> dict:
    """
    Create a user authorization record.
    user_id should be the Cognito `sub`. role must be in VALID_ROLES.
    org_unit_ids empty -> tenant-wide scope (for CLIENT_ADMIN/AUDITOR).
    """
    if role not in VALID_ROLES:
        raise ValueError(f"Invalid role '{role}'. Must be one of {sorted(VALID_ROLES)}")
    # NOTE (model change): operators now live IN the client tenant they operate,
    # NOT in a separate "platform" tenant. So OPERATOR/ADMIN may belong to any
    # tenant. The platform-tenant binding has been intentionally removed.
    # Each client tenant has its own operator login (isolation by default);
    # one person operating multiple clients uses one login per tenant.

    item = {
        "user_id":      user_id,
        "tenant_id":    tenant_id,
        "email":        email,
        "name":         name,
        "role":         role,
        "org_unit_ids": org_unit_ids or [],
        "status":       status,
        "mfa_enabled":  mfa_enabled,
        "created_at":   _ts(),
    }
    TABLE_USERS.put_item(Item=item)
    return item


def get_user(user_id: str):
    try:
        return TABLE_USERS.get_item(Key={"user_id": user_id}).get("Item")
    except Exception:
        return None


def get_user_by_email(email: str):
    try:
        resp = TABLE_USERS.query(
            IndexName="email-index",
            KeyConditionExpression=boto3.dynamodb.conditions.Key("email").eq(email),
        )
        items = resp.get("Items", [])
        return items[0] if items else None
    except Exception:
        return None


def get_users_for_tenant(tenant_id: str) -> list:
    try:
        resp = TABLE_USERS.query(
            IndexName="tenant_id-index",
            KeyConditionExpression=boto3.dynamodb.conditions.Key("tenant_id").eq(tenant_id),
        )
        return resp.get("Items", [])
    except Exception:
        return []


def update_user_role(user_id: str, role: str, org_unit_ids: list = None):
    if role not in VALID_ROLES:
        raise ValueError(f"Invalid role '{role}'")
    expr = "set #r=:r"
    names = {"#r": "role"}
    vals = {":r": role}
    if org_unit_ids is not None:
        expr += ", org_unit_ids=:o"
        vals[":o"] = org_unit_ids
    TABLE_USERS.update_item(
        Key={"user_id": user_id},
        UpdateExpression=expr,
        ExpressionAttributeNames=names,
        ExpressionAttributeValues=vals,
    )


def update_user_status(user_id: str, status: str):
    TABLE_USERS.update_item(
        Key={"user_id": user_id},
        UpdateExpression="set #s=:s",
        ExpressionAttributeNames={"#s": "status"},
        ExpressionAttributeValues={":s": status},
    )


# ══════════════════════════════════════════════════════════════════════════════
# OPERATOR AUDIT  (immutable — write only)
# ══════════════════════════════════════════════════════════════════════════════

def log_operator_action(operator_user_id: str, tenant_id: str, action: str,
                       resource_type: str, resource_id: str,
                       detail: dict = None) -> dict:
    """
    Append an immutable operator-audit record. Never updated or deleted.
    action: VIEWED / APPROVED / UNMASKED / EDITED / EXPORTED / ...
    """
    item = {
        "audit_id":         _id(),
        "operator_user_id": operator_user_id,
        "tenant_id":        tenant_id,
        "action":           action,
        "resource_type":    resource_type,
        "resource_id":      resource_id,
        "timestamp":        _ts(),
        "detail":           detail or {},
    }
    TABLE_OPERATOR_AUDIT.put_item(Item=item)
    return item


def get_operator_audit_for_tenant(tenant_id: str) -> list:
    try:
        resp = TABLE_OPERATOR_AUDIT.query(
            IndexName="tenant_id-index",
            KeyConditionExpression=boto3.dynamodb.conditions.Key("tenant_id").eq(tenant_id),
        )
        items = resp.get("Items", [])
        items.sort(key=lambda x: x.get("timestamp", ""), reverse=True)
        return items
    except Exception:
        return []


# ══════════════════════════════════════════════════════════════════════════════
# TENANT-AWARE READ HELPERS  (wrap existing reads; read-time fallback)
# ══════════════════════════════════════════════════════════════════════════════

def record_tenant(record: dict) -> str:
    """The zero-regression fallback: a record without tenant_id is 'default'."""
    return record.get("tenant_id", DEFAULT_TENANT) if record else DEFAULT_TENANT


def filter_by_tenant(records: list, tenant_id: str) -> list:
    """
    Filter a list of records to a single tenant, honoring the default fallback.
    Operators/admins bypass this (handled in the permission layer, not here).
    """
    return [r for r in records if record_tenant(r) == tenant_id]


def filter_by_scope(records: list, tenant_id: str, visible_unit_ids: list = None) -> list:
    """
    Tenant filter + optional org-unit visibility scoping.
    visible_unit_ids=None -> tenant-wide (no unit restriction).
    A record with no org_unit_id is visible to any user in the tenant.
    """
    scoped = filter_by_tenant(records, tenant_id)
    if visible_unit_ids is None:
        return scoped
    allowed = set(visible_unit_ids)
    return [r for r in scoped
            if r.get("org_unit_id") in allowed or r.get("org_unit_id") in (None, "")]
