from fastapi import APIRouter, HTTPException, Depends
from pydantic import BaseModel
import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../.."))
import db_utils_workflow_trigger_STABLE_1 as db_utils
from auth import require_user, require_role, AuthContext
import github_versioning
from datetime import datetime

router = APIRouter()

class OrchestratorCreate(BaseModel):
    name: str
    workflow_id: str
    model_id: str
    system_prompt: str
    sub_agent_ids: list[str] = []

class OrchestratorUpdate(BaseModel):
    name: str
    workflow_id: str
    model_id: str
    system_prompt: str
    sub_agent_ids: list[str] = []

@router.get("/")
def list_orchestrators(ctx: AuthContext = Depends(require_user)):
    return db_utils.get_all_orchestrators()

@router.get("/{orch_id}/stats")
def get_orchestrator_stats(orch_id: str, ctx: AuthContext = Depends(require_user)):
    try:
        executions = db_utils.get_recent_executions()
        orch_execs = [
            e for e in executions
            if e.get("orchestrator_id") == orch_id
        ]

        if not orch_execs:
            return {
                "total_runs": 0,
                "completed": 0,
                "failed": 0,
                "cancelled": 0,
                "success_rate": 0,
                "avg_tokens": 0,
                "avg_cost_usd": 0,
                "avg_duration_s": 0,
                "total_cost_usd": 0,
                "total_tokens": 0,
                "last_run": None,
            }

        completed  = [e for e in orch_execs if e.get("status") == "COMPLETED"]
        failed     = [e for e in orch_execs if e.get("status") == "FAILED"]
        cancelled  = [e for e in orch_execs if e.get("status") == "CANCELLED"]

        # Token and cost aggregates (only from completed runs)
        token_vals = [
            int(e.get("total_tokens", 0) or 0)
            for e in completed if e.get("total_tokens")
        ]
        cost_vals = [
            float(e.get("cost_usd", 0) or 0)
            for e in completed if e.get("cost_usd")
        ]

        # Duration aggregates
        duration_vals = []
        for e in completed:
            try:
                if e.get("start_time") and e.get("end_time"):
                    s = datetime.fromisoformat(e["start_time"])
                    en = datetime.fromisoformat(e["end_time"])
                    duration_vals.append((en - s).total_seconds())
            except:
                pass

        total_runs   = len(orch_execs)
        success_rate = round((len(completed) / total_runs) * 100) if total_runs else 0

        # Last run time
        sorted_execs = sorted(
            orch_execs,
            key=lambda x: x.get("start_time", ""),
            reverse=True
        )
        last_run = sorted_execs[0].get("start_time") if sorted_execs else None

        return {
            "total_runs":     total_runs,
            "completed":      len(completed),
            "failed":         len(failed),
            "cancelled":      len(cancelled),
            "success_rate":   success_rate,
            "avg_tokens":     round(sum(token_vals) / len(token_vals)) if token_vals else 0,
            "avg_cost_usd":   round(sum(cost_vals) / len(cost_vals), 5) if cost_vals else 0,
            "avg_duration_s": round(sum(duration_vals) / len(duration_vals), 1) if duration_vals else 0,
            "total_cost_usd": round(sum(cost_vals), 4),
            "total_tokens":   sum(token_vals),
            "last_run":       last_run,
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@router.get("/{orch_id}")
def get_orchestrator(orch_id: str, ctx: AuthContext = Depends(require_user)):
    item = db_utils.get_orchestrator_by_id(orch_id)
    if not item:
        raise HTTPException(status_code=404, detail="Not found")
    return item

@router.post("/", status_code=201)
def create_orchestrator(body: OrchestratorCreate, ctx: AuthContext = Depends(require_role("OPERATOR", "ADMIN"))):
    item = db_utils.create_orchestrator(
        body.name, body.workflow_id, body.model_id,
        body.system_prompt, body.sub_agent_ids
    )
    # Auto-commit full DynamoDB record to GitHub (background thread — non-blocking)
    github_versioning.commit_config(
        "orchestrator", item["orchestrator_agent_id"], body.name,
        item,           # full DynamoDB record — all fields including created_at
        body.system_prompt, old_config=None,
    )
    return item

@router.put("/{orch_id}")
def update_orchestrator(orch_id: str, body: OrchestratorUpdate, ctx: AuthContext = Depends(require_role("OPERATOR", "ADMIN"))):
    # Capture old config BEFORE updating (for diff commit message)
    old = db_utils.get_orchestrator_by_id(orch_id) or {}
    db_utils.update_orchestrator(
        orch_id, body.name, body.workflow_id, body.model_id,
        body.system_prompt, body.sub_agent_ids
    )
    # Fetch the updated record and commit full snapshot to GitHub
    updated = db_utils.get_orchestrator_by_id(orch_id) or {}
    github_versioning.commit_config(
        "orchestrator", orch_id, body.name,
        updated,        # full DynamoDB record — all fields including created_at, governance
        body.system_prompt, old_config=old,
    )
    return {"updated": True}

@router.delete("/{orch_id}")
def delete_orchestrator_endpoint(orch_id: str, ctx: AuthContext = Depends(require_role("OPERATOR", "ADMIN"))):
    db_utils.delete_orchestrator(orch_id)
    return {"deleted": True}


# ── AgentCore Memory — per-orchestrator config ────────────────────────────────
# Separate PATCH endpoint so existing PUT /update path is never affected.

from typing import Optional as _Opt
from pydantic import BaseModel as _BM

class MemoryConfig(_BM):
    agentcore_memory_id: _Opt[str] = ""   # empty string = clear/disable

@router.patch("/{orch_id}/memory")
def set_orchestrator_memory(orch_id: str, body: MemoryConfig, ctx: AuthContext = Depends(require_role("OPERATOR", "ADMIN"))):
    """
    Sets or clears the AgentCore Memory ID for an orchestrator.
    Completely isolated from the main PUT update route.
    """
    existing = db_utils.get_orchestrator_by_id(orch_id)
    if not existing:
        raise HTTPException(status_code=404, detail="Orchestrator not found")
    db_utils.update_orchestrator_memory_id(orch_id, body.agentcore_memory_id or "")
    return {"updated": True, "agentcore_memory_id": body.agentcore_memory_id or ""}
# ─────────────────────────────────────────────────────────────────────────────

@router.get("/{orch_id}/export")
def export_workflow(orch_id: str, ctx: AuthContext = Depends(require_user)):
    try:
        orch = db_utils.get_orchestrator_by_id(orch_id)
        if not orch:
            raise HTTPException(status_code=404, detail="Orchestrator not found")

        # Fetch attached sub-agents
        sub_agents = []
        for sa_id in (orch.get("sub_agents") or []):
            sa = db_utils.get_sub_agent_by_id(sa_id)
            if sa:
                sub_agents.append({
                    "sub_agent_name": sa.get("sub_agent_name"),
                    "model_name":     sa.get("model_name"),
                    "system_prompt":  sa.get("system_prompt"),
                    "mcp_servers":    sa.get("mcp_servers", "[]"),
                })

        # Fetch workflow
        workflow = None
        wf = db_utils.get_workflow_by_id(orch.get("workflow_id", ""))
        if wf:
            workflow = {
                "name":        wf.get("name"),
                "description": wf.get("description", ""),
            }

        # Fetch triggers pointing to this orchestrator
        all_triggers = db_utils.get_all_triggers()
        triggers = [
            {
                "name":   t.get("name"),
                "type":   t.get("type"),
                "config": t.get("config", {}),
            }
            for t in all_triggers
            if t.get("target_orchestrator_id") == orch_id
        ]

        return {
            "export_version": "1.0",
            "exported_at":    db_utils.get_timestamp(),
            "workflow":       workflow,
            "orchestrator": {
                "name":          orch.get("name"),
                "model_id":      orch.get("model_id"),
                "system_prompt": orch.get("system_prompt"),
            },
            "sub_agents": sub_agents,
            "triggers":   triggers,
        }
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


class ImportPayload(BaseModel):
    config:         dict
    mode:           str   # "create" or "update"
    orchestrator_id: str | None = None  # required for update mode

@router.post("/import")
def import_workflow(body: ImportPayload, ctx: AuthContext = Depends(require_role("OPERATOR", "ADMIN"))):
    try:
        cfg  = body.config
        mode = body.mode

        orch_cfg   = cfg.get("orchestrator", {})
        wf_cfg     = cfg.get("workflow", {})
        agents_cfg = cfg.get("sub_agents", [])
        triggers_cfg = cfg.get("triggers", [])

        if mode == "update" and body.orchestrator_id:
            # ── UPDATE MODE ──────────────────────────────────────────────
            existing_orch = db_utils.get_orchestrator_by_id(body.orchestrator_id)
            if not existing_orch:
                raise HTTPException(status_code=404, detail="Orchestrator not found")

            # Update sub-agents in place (match by name)
            existing_agents = [
                db_utils.get_sub_agent_by_id(sa_id)
                for sa_id in (existing_orch.get("sub_agents") or [])
            ]
            updated_ids = []
            for new_sa in agents_cfg:
                match = next(
                    (e for e in existing_agents if e and e.get("sub_agent_name") == new_sa["sub_agent_name"]),
                    None
                )
                if match:
                    db_utils.update_sub_agent(
                        match["sub_agent_id"],
                        new_sa["sub_agent_name"],
                        new_sa["model_name"],
                        new_sa["system_prompt"],
                        new_sa.get("mcp_servers", "[]"),
                    )
                    updated_ids.append(match["sub_agent_id"])
                else:
                    # New sub-agent not in existing — create it
                    new_id = db_utils.create_sub_agent(
                        new_sa["sub_agent_name"],
                        new_sa["model_name"],
                        new_sa["system_prompt"],
                        new_sa.get("mcp_servers", "[]"),
                    )
                    updated_ids.append(new_id)

            # Update orchestrator
            db_utils.update_orchestrator(
                body.orchestrator_id,
                orch_cfg.get("name", existing_orch["name"]),
                existing_orch.get("workflow_id", ""),
                orch_cfg.get("model_id", existing_orch["model_id"]),
                orch_cfg.get("system_prompt", existing_orch["system_prompt"]),
                updated_ids,
            )

            return {
                "mode": "update",
                "orchestrator_id": body.orchestrator_id,
                "sub_agents_updated": len(updated_ids),
            }

        else:
            # ── CREATE MODE ──────────────────────────────────────────────
            # 1. Create workflow
            wf_item = db_utils.create_workflow(
                wf_cfg.get("name", orch_cfg.get("name", "Imported Workflow")),
                wf_cfg.get("description", "Imported via workflow config"),
            )
            wf_id = wf_item["workflow_id"]

            # 2. Create sub-agents
            sa_ids = []
            for sa in agents_cfg:
                sa_item = db_utils.create_sub_agent(
                    sa["sub_agent_name"], sa["model_name"],
                    sa["system_prompt"], sa.get("mcp_servers", "[]"),
                )
                sa_ids.append(sa_item["sub_agent_id"])

            # 3. Create orchestrator
            orch_item = db_utils.create_orchestrator(
                orch_cfg.get("name", "Imported Orchestrator"),
                wf_id,
                orch_cfg.get("model_id", "anthropic.claude-3-5-sonnet-20241022-v2:0"),
                orch_cfg.get("system_prompt", ""),
                sa_ids,
            )
            orch_id = orch_item["orchestrator_agent_id"]

            # 4. Create triggers
            trigger_ids = []
            for t in triggers_cfg:
                t_item = db_utils.create_trigger(
                    t.get("name", "Imported Trigger"),
                    t.get("type", "manual"),
                    t.get("config", {}),
                    orch_id,
                )
                trigger_ids.append(t_item["trigger_id"])

            return {
                "mode":            "create",
                "workflow_id":     wf_id,
                "orchestrator_id": orch_id,
                "sub_agent_ids":   sa_ids,
                "trigger_ids":     trigger_ids,
            }

    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

# ── GitHub versioning routes ───────────────────────────────────────────────────

@router.get("/{orch_id}/versions")
def list_versions(orch_id: str, ctx: AuthContext = Depends(require_user)):
    """Returns commit history for this orchestrator from GitHub."""
    orch = db_utils.get_orchestrator_by_id(orch_id)
    if not orch:
        raise HTTPException(status_code=404, detail="Orchestrator not found")
    history = github_versioning.get_history("orchestrator", orch_id)
    return {"history": history, "github_configured": len(history) > 0 or True}


@router.get("/{orch_id}/versions/{sha}")
def get_version(orch_id: str, sha: str, ctx: AuthContext = Depends(require_user)):
    """Returns the orchestrator config + system_prompt at a specific commit SHA."""
    version = github_versioning.get_version("orchestrator", orch_id, sha)
    if version is None:
        raise HTTPException(status_code=404, detail="Version not found or GitHub not configured")
    return version


@router.post("/{orch_id}/rollback/{sha}")
def rollback_to_version(orch_id: str, sha: str, ctx: AuthContext = Depends(require_role("OPERATOR", "ADMIN"))):
    """
    Rolls back an orchestrator to a previous version:
    1. Fetches old config from GitHub
    2. Writes it back to DynamoDB
    3. Commits the rollback as a new GitHub commit
    """
    orch = db_utils.get_orchestrator_by_id(orch_id)
    if not orch:
        raise HTTPException(status_code=404, detail="Orchestrator not found")
    version = github_versioning.rollback("orchestrator", orch_id, sha, orch.get("name", ""))
    if version is None:
        raise HTTPException(status_code=502, detail="Rollback failed — GitHub may not be configured")
    config = version["config"]
    prompt = version["system_prompt"]
    # Apply to DynamoDB
    db_utils.update_orchestrator(
        orch_id,
        config.get("name",        orch.get("name", "")),
        config.get("workflow_id", orch.get("workflow_id", "")),
        config.get("model_id",    orch.get("model_id", "")),
        prompt,
        config.get("sub_agents",  orch.get("sub_agents", [])),
    )
    return {"rolled_back": True, "sha": sha, "config": config, "system_prompt": prompt}


@router.get("/{orch_id}/github-sync")
def get_github_diff(orch_id: str, ctx: AuthContext = Depends(require_user)):
    """
    Fetches the latest version from GitHub and compares it with DynamoDB.
    Returns {has_diff, github, current} so the UI can show a diff popup.
    """
    orch = db_utils.get_orchestrator_by_id(orch_id)
    if not orch:
        raise HTTPException(status_code=404, detail="Orchestrator not found")
    gh = github_versioning.get_latest_github("orchestrator", orch_id)
    if gh is None:
        return {"has_diff": False, "github_configured": False, "message": "GitHub not configured or file not found"}
    current = {
        "name":        orch.get("name", ""),
        "model_id":    orch.get("model_id", ""),
        "sub_agents":  orch.get("sub_agents", []),
        "system_prompt": orch.get("system_prompt", ""),
    }
    gh_config = gh["config"]
    gh_full   = {**gh_config, "system_prompt": gh["system_prompt"]}
    has_diff = (
        gh_config.get("model_id") != current["model_id"] or
        gh["system_prompt"]       != current["system_prompt"] or
        sorted(gh_config.get("sub_agents", [])) != sorted(current["sub_agents"])
    )
    return {"has_diff": has_diff, "github_configured": True, "github": gh_full, "current": current}


@router.post("/{orch_id}/github-sync")
def apply_github_sync(orch_id: str, ctx: AuthContext = Depends(require_role("OPERATOR", "ADMIN"))):
    """
    Applies the latest GitHub version to DynamoDB (user confirmed the diff).
    """
    orch = db_utils.get_orchestrator_by_id(orch_id)
    if not orch:
        raise HTTPException(status_code=404, detail="Orchestrator not found")
    gh = github_versioning.get_latest_github("orchestrator", orch_id)
    if gh is None:
        raise HTTPException(status_code=502, detail="GitHub not configured or file not found")
    config = gh["config"]
    prompt = gh["system_prompt"]
    db_utils.update_orchestrator(
        orch_id,
        config.get("name",        orch.get("name", "")),
        config.get("workflow_id", orch.get("workflow_id", "")),
        config.get("model_id",    orch.get("model_id", "")),
        prompt,
        config.get("sub_agents",  orch.get("sub_agents", [])),
    )
    return {"synced": True}