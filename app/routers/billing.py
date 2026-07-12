"""
billing.py — Phase 1B: per-tenant billing & usage
==================================================
Aggregates execution logs (which now carry tenant_id + cost_usd + tokens +
timestamps) into an impactful usage/billing picture.

ROLE-ADAPTIVE (one endpoint, role-scoped):
  - OPERATOR/ADMIN  -> cross-tenant view: every client broken out, plus platform
                       totals. The commercial "what does each client cost" view.
  - CLIENT_ADMIN    -> their OWN tenant only (transparency into their consumption).
  - Other roles     -> 403 (usage/billing is admin-only).

Cost basis: raw AWS cost_usd captured per execution (transparent, no markup).
cost_usd is stored as a STRING in the execution record, so we parse defensively.

ZERO REGRESSION: read-only aggregation over get_recent_executions(). Adds a new
router; touches no existing endpoint or write path.

Mounted in main.py:
    from app.routers.billing import router as billing_router
    app.include_router(billing_router)

Endpoint:
    GET /api/billing/usage?range=30d   -> full aggregated usage/billing payload
       range in {7d, 30d, 90d, all} (default 30d)
"""

import sys
import os
from datetime import datetime, timedelta
from collections import defaultdict

from fastapi import APIRouter, HTTPException, Depends, Query
from pydantic import BaseModel
from typing import Optional

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../.."))
from auth import require_role, AuthContext
import db_utils_workflow_trigger_STABLE_1 as db_utils
import db_utils_tenancy as tenancy

router = APIRouter()


def _f(v) -> float:
    """Parse a possibly-string, possibly-None numeric into a float safely."""
    if v is None:
        return 0.0
    try:
        return float(v)
    except (ValueError, TypeError):
        return 0.0


def _i(v) -> int:
    try:
        return int(float(v)) if v is not None else 0
    except (ValueError, TypeError):
        return 0


def _range_start(range_key: str):
    """Return an ISO cutoff for the requested range, or None for 'all'."""
    now = datetime.utcnow()
    if range_key == "7d":
        return (now - timedelta(days=7)).isoformat()
    if range_key == "30d":
        return (now - timedelta(days=30)).isoformat()
    if range_key == "90d":
        return (now - timedelta(days=90)).isoformat()
    return None  # all


def _day(iso: str) -> str:
    """Bucket an ISO timestamp to YYYY-MM-DD (for the trend series)."""
    if not iso:
        return ""
    return iso[:10]


def _blank_bucket():
    return {
        "executions":   0,
        "cost_usd":     0.0,
        "input_tokens": 0,
        "output_tokens": 0,
        "total_tokens": 0,
        "completed":    0,
        "failed":       0,
        "running":      0,
        "waiting":      0,
    }


def _accumulate(bucket, e):
    """Fold one execution into an aggregate bucket."""
    bucket["executions"]   += 1
    bucket["cost_usd"]     += _f(e.get("cost_usd"))
    bucket["input_tokens"] += _i(e.get("input_tokens"))
    bucket["output_tokens"] += _i(e.get("output_tokens"))
    bucket["total_tokens"] += _i(e.get("total_tokens"))
    st = (e.get("status") or "").upper()
    if st == "COMPLETED":
        bucket["completed"] += 1
    elif st == "FAILED":
        bucket["failed"] += 1
    elif st == "RUNNING":
        bucket["running"] += 1
    elif st == "WAITING_FOR_HUMAN":
        bucket["waiting"] += 1


def _all_tenants_summary(all_execs, cutoff, tenant_names):
    """Per-tenant totals across ALL tenants (ignores drill-down) so operators
    always get the full client list for the selector and all-accounts table."""
    from collections import defaultdict as _dd
    buckets = _dd(_blank_bucket)
    for e in all_execs:
        if cutoff and (e.get("start_time") or "") < cutoff:
            continue
        tid = e.get("tenant_id") or "__untagged__"
        _accumulate(buckets[tid], e)
    out = []
    for tid, b in buckets.items():
        n = b["executions"] or 1
        # Per-tenant billing (skip billing math for the untagged bucket)
        bill = None
        if tid != "__untagged__":
            try:
                cfg = tenancy.get_tenant_billing(tid)
                bill = tenancy.compute_billable(cfg, b["cost_usd"], b["executions"])
            except Exception:
                bill = None
        out.append({
            "tenant_id":    tid,
            "tenant_name":  tenant_names.get(tid, "Untagged" if tid == "__untagged__" else tid[:8]),
            "executions":   b["executions"],
            "cost_usd":     round(b["cost_usd"], 4),
            "total_tokens": b["total_tokens"],
            "input_tokens": b["input_tokens"],
            "output_tokens": b["output_tokens"],
            "completed":    b["completed"],
            "failed":       b["failed"],
            "running":      b["running"],
            "waiting":      b["waiting"],
            "avg_cost_usd": round(b["cost_usd"] / n, 4),
            "success_rate": round(100.0 * b["completed"] / n, 1),
            "billable":     bill["billable"] if bill else None,
            "margin":       bill["margin"] if bill else None,
            "margin_pct":   bill["margin_pct"] if bill else None,
            "billing_model": bill["model"] if bill else None,
            "billing_rate": bill["rate"] if bill else None,
            "setup_fee":       bill["setup_fee"] if bill else None,
            "monthly_retainer": bill["monthly_retainer"] if bill else None,
            "included_runs":   bill["included_runs"] if bill else None,
            "overage_runs":    bill["overage_runs"] if bill else None,
            "value_delivered": bill["value_delivered"] if bill else None,
        })
    out.sort(key=lambda x: x["cost_usd"], reverse=True)
    return out


@router.get("/api/billing/usage")
def get_usage(
    range: str = Query("30d", pattern="^(7d|30d|90d|all)$"),
    tenant: str = Query(None, description="Operator-only: drill into a single client (tenant_id or '__untagged__'). Omit for all accounts."),
    ctx: AuthContext = Depends(require_role("OPERATOR", "ADMIN", "CLIENT_ADMIN")),
):
    """Aggregated usage/billing, role-scoped.

    Operators may pass ?tenant=<id> to drill into one client (trend and
    orchestrator breakdowns then reflect only that client). Omitting it = all
    accounts. Client_admins are always scoped to their own tenant (the param is
    ignored for them — they can never see another tenant).
    """
    is_platform = ctx.role in ("OPERATOR", "ADMIN")
    cutoff = _range_start(range)

    all_execs = db_utils.get_recent_executions()

    # ── Scope by role ────────────────────────────────────────────────────
    # Operators: all tenants (or one, if drilled in). Client_admin: own tenant.
    if is_platform:
        execs = all_execs
        # Optional operator drill-down into a single client
        if tenant:
            if tenant == "__untagged__":
                execs = [e for e in execs if not e.get("tenant_id")]
            else:
                execs = [e for e in execs if e.get("tenant_id") == tenant]
    else:
        execs = [e for e in all_execs if e.get("tenant_id") == ctx.tenant_id]

    # ── Filter by time range ─────────────────────────────────────────────
    if cutoff:
        execs = [e for e in execs if (e.get("start_time") or "") >= cutoff]

    # ── Tenant name lookup ───────────────────────────────────────────────
    tenant_names = {}
    try:
        for t in tenancy.get_all_tenants():
            tenant_names[t.get("tenant_id")] = t.get("name", "Unknown")
    except Exception:
        pass

    # ── Orchestrator name lookup (cache) ─────────────────────────────────
    orch_names = {}
    def orch_name(oid):
        if not oid:
            return "—"
        if oid in orch_names:
            return orch_names[oid]
        try:
            o = db_utils.get_orchestrator_by_id(oid)
            orch_names[oid] = (o or {}).get("name", oid[:8]) if o else oid[:8]
        except Exception:
            orch_names[oid] = oid[:8]
        return orch_names[oid]

    # ── Aggregate ────────────────────────────────────────────────────────
    totals      = _blank_bucket()
    per_tenant  = defaultdict(_blank_bucket)
    per_orch    = defaultdict(_blank_bucket)
    per_day     = defaultdict(_blank_bucket)

    for e in execs:
        _accumulate(totals, e)
        tid = e.get("tenant_id") or "__untagged__"
        _accumulate(per_tenant[tid], e)
        _accumulate(per_orch[e.get("orchestrator_id") or "__none__"], e)
        d = _day(e.get("start_time"))
        if d:
            _accumulate(per_day[d], e)

    # ── Shape per-tenant breakdown (operators) ───────────────────────────
    tenants_out = []
    for tid, b in per_tenant.items():
        execs_n = b["executions"] or 1
        tenants_out.append({
            "tenant_id":     tid,
            "tenant_name":   tenant_names.get(tid, "Untagged" if tid == "__untagged__" else tid[:8]),
            "executions":    b["executions"],
            "cost_usd":      round(b["cost_usd"], 4),
            "total_tokens":  b["total_tokens"],
            "input_tokens":  b["input_tokens"],
            "output_tokens": b["output_tokens"],
            "completed":     b["completed"],
            "failed":        b["failed"],
            "running":       b["running"],
            "waiting":       b["waiting"],
            "avg_cost_usd":  round(b["cost_usd"] / execs_n, 4),
            "success_rate":  round(100.0 * b["completed"] / execs_n, 1),
        })
    tenants_out.sort(key=lambda x: x["cost_usd"], reverse=True)

    # ── Shape per-orchestrator breakdown ─────────────────────────────────
    orch_out = []
    for oid, b in per_orch.items():
        execs_n = b["executions"] or 1
        orch_out.append({
            "orchestrator_id":   oid,
            "orchestrator_name": orch_name(oid) if oid != "__none__" else "—",
            "executions":        b["executions"],
            "cost_usd":          round(b["cost_usd"], 4),
            "total_tokens":      b["total_tokens"],
            "avg_cost_usd":      round(b["cost_usd"] / execs_n, 4),
            "success_rate":      round(100.0 * b["completed"] / execs_n, 1),
        })
    orch_out.sort(key=lambda x: x["cost_usd"], reverse=True)

    # ── Shape daily trend (chronological) ────────────────────────────────
    trend = []
    for d in sorted(per_day.keys()):
        b = per_day[d]
        trend.append({
            "date":        d,
            "executions":  b["executions"],
            "cost_usd":    round(b["cost_usd"], 4),
            "total_tokens": b["total_tokens"],
        })

    execs_total = totals["executions"] or 1
    return {
        "scope":       "platform" if is_platform else "tenant",
        "range":       range,
        "tenant_id":   None if is_platform else ctx.tenant_id,
        "tenant_name": None if is_platform else tenant_names.get(ctx.tenant_id, ""),
        "generated_at": datetime.utcnow().isoformat(),
        "totals": {
            "executions":    totals["executions"],
            "cost_usd":      round(totals["cost_usd"], 4),
            "input_tokens":  totals["input_tokens"],
            "output_tokens": totals["output_tokens"],
            "total_tokens":  totals["total_tokens"],
            "completed":     totals["completed"],
            "failed":        totals["failed"],
            "running":       totals["running"],
            "waiting":       totals["waiting"],
            "avg_cost_usd":  round(totals["cost_usd"] / execs_total, 4),
            "success_rate":  round(100.0 * totals["completed"] / execs_total, 1),
            "active_tenants": len([t for t in per_tenant.keys() if t != "__untagged__"]),
        },
        "tenants":       _all_tenants_summary(all_execs, cutoff, tenant_names) if is_platform else [],  # always ALL clients (for the dropdown + all-accounts table)
        "selected_tenant": tenant if is_platform else ctx.tenant_id,
        "orchestrators": orch_out,
        "trend":         trend,
    }


class BillingConfigPayload(BaseModel):
    model: Optional[str] = None          # per_execution | markup | flat | flat_plus_usage | plan
    rate: Optional[float] = None         # $/execution OR multiplier
    monthly_fee: Optional[float] = None  # base fee (flat / flat_plus_usage)
    currency: Optional[str] = None
    # plan model fields
    setup_fee: Optional[float] = None
    monthly_retainer: Optional[float] = None
    included_runs: Optional[int] = None
    overage_rate: Optional[float] = None
    value_per_run: Optional[float] = None


@router.get("/api/billing/config/{tenant_id}")
def get_billing_config(
    tenant_id: str,
    ctx: AuthContext = Depends(require_role("OPERATOR", "ADMIN")),
):
    """Operator-only: read a tenant's billing config (merged over defaults)."""
    return tenancy.get_tenant_billing(tenant_id)


@router.put("/api/billing/config/{tenant_id}")
def set_billing_config(
    tenant_id: str,
    body: BillingConfigPayload,
    ctx: AuthContext = Depends(require_role("OPERATOR", "ADMIN")),
):
    """Operator-only: set a tenant's billing model/rate. Client billing is a
    commercial/operator concern — client_admins do NOT configure their own price."""
    t = tenancy.get_tenant(tenant_id)
    if not t:
        raise HTTPException(status_code=404, detail="Tenant not found")
    valid_models = {"per_execution", "markup", "flat", "flat_plus_usage", "plan"}
    if body.model and body.model not in valid_models:
        raise HTTPException(status_code=400, detail=f"model must be one of {sorted(valid_models)}")
    if body.rate is not None and body.rate < 0:
        raise HTTPException(status_code=400, detail="rate must be >= 0")
    cfg = tenancy.update_tenant_billing(tenant_id, {
        "model":            body.model,
        "rate":             body.rate,
        "monthly_fee":      body.monthly_fee,
        "currency":         body.currency,
        "setup_fee":        body.setup_fee,
        "monthly_retainer": body.monthly_retainer,
        "included_runs":    body.included_runs,
        "overage_rate":     body.overage_rate,
        "value_per_run":    body.value_per_run,
    })
    try:
        tenancy.log_operator_action(ctx.user_id, ctx.tenant_id, "SET_BILLING_CONFIG",
                                    {"tenant_id": tenant_id, "billing": cfg})
    except Exception:
        pass
    return cfg
