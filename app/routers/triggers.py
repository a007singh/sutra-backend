import sys, os, json
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../.."))

from fastapi import APIRouter, HTTPException, Depends
from pydantic import BaseModel
from typing import Optional

import db_utils_workflow_trigger_STABLE_1 as db_utils
from auth import require_user, require_role, AuthContext
try:
    import db_utils_tenancy as tenancy
except Exception:
    tenancy = None

router = APIRouter()


# ── Pydantic models ───────────────────────────────────────────────────────────

class TriggerCreate(BaseModel):
    name:                   str
    type:                   str                    # "manual" | "gmail" | "schedule" | "webhook"
    config:                 dict = {}
    target_orchestrator_id: str
    router_agent_id:        Optional[str] = None   # sub_agent_id of the Router Agent
    prompt_template:        Optional[str] = None   # {{sender}} {{subject}} {{body}} placeholders


class TriggerUpdate(BaseModel):
    name:                   str
    type:                   str
    config:                 dict = {}
    target_orchestrator_id: str
    router_agent_id:        Optional[str] = None
    prompt_template:        Optional[str] = None
    status:                 Optional[str] = None   # "ACTIVE" | "PAUSED"


class TestFireRequest(BaseModel):
    override_prompt: Optional[str] = None   # optional custom prompt for this test run


# ── Routes — static paths BEFORE wildcard /{trigger_id} ──────────────────────

@router.get("/")
def list_triggers(ctx: AuthContext = Depends(require_user)):
    """Return all triggers. Backward compatible with existing TriggerManager."""
    return db_utils.get_all_triggers()


@router.post("/", status_code=201)
def create_trigger(body: TriggerCreate, ctx: AuthContext = Depends(require_role("OPERATOR", "ADMIN"))):
    return db_utils.create_trigger(
        body.name,
        body.type,
        body.config,
        body.target_orchestrator_id,
        router_agent_id  = body.router_agent_id,
        prompt_template  = body.prompt_template,
    )


@router.put("/{trigger_id}")
def update_trigger(trigger_id: str, body: TriggerUpdate, ctx: AuthContext = Depends(require_role("OPERATOR", "ADMIN"))):
    existing = db_utils.get_trigger_by_id(trigger_id)
    if not existing:
        raise HTTPException(status_code=404, detail="Trigger not found")
    db_utils.update_trigger(
        trigger_id,
        body.name,
        body.type,
        body.config,
        body.target_orchestrator_id,
        router_agent_id  = body.router_agent_id,
        prompt_template  = body.prompt_template,
        status           = body.status,
    )
    return {"updated": True}


@router.delete("/{trigger_id}")
def delete_trigger(trigger_id: str, ctx: AuthContext = Depends(require_role("OPERATOR", "ADMIN"))):
    db_utils.delete_trigger(trigger_id)
    return {"deleted": True}



def _guard_trigger_tenant(ctx: AuthContext, trigger: dict):
    """Operators/admins may toggle any trigger. A CLIENT_ADMIN may only toggle
    triggers in their OWN tenant. Trigger tenant is read from the record; if a
    trigger is untagged (legacy), only operators/admins may touch it."""
    if ctx.role in ("OPERATOR", "ADMIN"):
        return
    # client_admin path
    trig_tenant = trigger.get("tenant_id") if trigger else None
    if not trig_tenant or trig_tenant != ctx.tenant_id:
        raise HTTPException(status_code=404, detail="Trigger not found")


@router.post("/{trigger_id}/pause")
def pause_trigger(trigger_id: str, ctx: AuthContext = Depends(require_role("OPERATOR", "ADMIN", "CLIENT_ADMIN"))):
    existing = db_utils.get_trigger_by_id(trigger_id)
    if not existing:
        raise HTTPException(status_code=404, detail="Trigger not found")
    _guard_trigger_tenant(ctx, existing)   # client_admin: own tenant only
    db_utils.update_trigger_status(trigger_id, "PAUSED")
    return {"status": "PAUSED"}


@router.post("/{trigger_id}/resume")
def resume_trigger(trigger_id: str, ctx: AuthContext = Depends(require_role("OPERATOR", "ADMIN", "CLIENT_ADMIN"))):
    existing = db_utils.get_trigger_by_id(trigger_id)
    if not existing:
        raise HTTPException(status_code=404, detail="Trigger not found")
    _guard_trigger_tenant(ctx, existing)   # client_admin: own tenant only
    db_utils.update_trigger_status(trigger_id, "ACTIVE")
    return {"status": "ACTIVE"}


@router.post("/{trigger_id}/test-fire")
def test_fire_trigger(trigger_id: str, body: TestFireRequest = None, ctx: AuthContext = Depends(require_role("OPERATOR", "ADMIN"))):
    """
    Manually fires the trigger immediately — identical to a real event firing.
    Starts the Router Agent (or target orchestrator directly) and returns
    the session_id so the frontend can navigate to the conversation.
    """
    from app.trigger_poller import fire_trigger_manually
    override = (body.override_prompt if body else None)
    result   = fire_trigger_manually(trigger_id, override_prompt=override)
    if "error" in result:
        raise HTTPException(status_code=400, detail=result["error"])
    return result
