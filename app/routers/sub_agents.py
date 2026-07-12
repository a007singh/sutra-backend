from fastapi import APIRouter, HTTPException, Depends
from pydantic import BaseModel
import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../.."))
import db_utils_workflow_trigger_STABLE_1 as db_utils
from auth import require_user, require_role, AuthContext
import agent_backend_workflow_trigger_STABLE_1 as agent_backend
import github_versioning
from typing import List, Any

router = APIRouter()

class MCPTestRequest(BaseModel):
    mcp_servers: List[Any]  # already parsed — no json.loads needed

class SubAgentCreate(BaseModel):
    name: str
    model_name: str
    system_prompt: str
    mcp_servers: str = "[]"

class SubAgentUpdate(BaseModel):
    name: str
    model_name: str
    system_prompt: str
    mcp_servers: str = "[]"

@router.get("/")
def list_sub_agents(ctx: AuthContext = Depends(require_user)):
    return db_utils.get_all_sub_agents()

@router.get("/{sub_agent_id}")
def get_sub_agent(sub_agent_id: str, ctx: AuthContext = Depends(require_user)):
    item = db_utils.get_sub_agent_by_id(sub_agent_id)
    if not item:
        raise HTTPException(status_code=404, detail="Not found")
    return item

@router.post("/", status_code=201)
def create_sub_agent(body: SubAgentCreate, ctx: AuthContext = Depends(require_role("OPERATOR", "ADMIN"))):
    item = db_utils.create_sub_agent(
        body.name, body.model_name, body.system_prompt, body.mcp_servers
    )
    github_versioning.commit_config(
        "sub-agent", item["sub_agent_id"], body.name,
        item,           # full DynamoDB record — all fields including created_at
        body.system_prompt, old_config=None,
    )
    return item

@router.put("/{sub_agent_id}")
def update_sub_agent(sub_agent_id: str, body: SubAgentUpdate, ctx: AuthContext = Depends(require_role("OPERATOR", "ADMIN"))):
    old = db_utils.get_sub_agent_by_id(sub_agent_id) or {}
    db_utils.update_sub_agent(
        sub_agent_id, body.name, body.model_name,
        body.system_prompt, body.mcp_servers
    )
    updated = db_utils.get_sub_agent_by_id(sub_agent_id) or {}
    github_versioning.commit_config(
        "sub-agent", sub_agent_id, body.name,
        updated,        # full DynamoDB record — all fields
        body.system_prompt, old_config=old,
    )
    return {"updated": True}

@router.delete("/{sub_agent_id}")
def delete_sub_agent(sub_agent_id: str, ctx: AuthContext = Depends(require_role("OPERATOR", "ADMIN"))):
    db_utils.delete_sub_agent(sub_agent_id)
    return {"deleted": True}

@router.post("/test-mcp")
def test_mcp_connection(body: MCPTestRequest, ctx: AuthContext = Depends(require_role("OPERATOR", "ADMIN"))):
    servers = body.mcp_servers  # already a list

    if not servers:
        raise HTTPException(status_code=400, detail="No MCP servers configured")

    results = []
    for server in servers:
        server_label = server.get("url") or " ".join(
            [server.get("command", "uvx")] + (server.get("args") or [])
        )
        try:
            client = agent_backend.build_mcp_client(server)
            if not client:
                results.append({
                    "server": server_label,
                    "status": "error",
                    "error": "Could not build MCP client",
                    "tools": [],
                })
                continue

            with client:
                found = client.list_tools_sync()
                tools = []
                for t in found:
                    t_name = getattr(t, "name", None) or getattr(t, "tool_name", "Unknown")
                    t_desc = getattr(t, "description", None) or getattr(t, "docstring", "")
                    t_schema = getattr(t, "inputSchema", None) or getattr(t, "input_schema", {})
                    required = []
                    if isinstance(t_schema, dict):
                        required = t_schema.get("required", [])
                    tools.append({
                        "name": t_name,
                        "description": t_desc[:120] if t_desc else "",
                        "required_args": required,
                    })
                results.append({
                    "server": server_label,
                    "status": "ok",
                    "tool_count": len(tools),
                    "tools": tools,
                })
        except Exception as ex:
            results.append({
                "server": server_label,
                "status": "error",
                "error": str(ex)[:300],
                "tools": [],
            })

    return {"results": results}

# ── GitHub versioning routes ───────────────────────────────────────────────────

@router.get("/{sub_agent_id}/versions")
def list_sa_versions(sub_agent_id: str, ctx: AuthContext = Depends(require_user)):
    sa = db_utils.get_sub_agent_by_id(sub_agent_id)
    if not sa:
        raise HTTPException(status_code=404, detail="Sub-agent not found")
    history = github_versioning.get_history("sub-agent", sub_agent_id)
    return {"history": history, "github_configured": True}


@router.get("/{sub_agent_id}/versions/{sha}")
def get_sa_version(sub_agent_id: str, sha: str, ctx: AuthContext = Depends(require_user)):
    version = github_versioning.get_version("sub-agent", sub_agent_id, sha)
    if version is None:
        raise HTTPException(status_code=404, detail="Version not found or GitHub not configured")
    return version


@router.post("/{sub_agent_id}/rollback/{sha}")
def rollback_sa_to_version(sub_agent_id: str, sha: str, ctx: AuthContext = Depends(require_role("OPERATOR", "ADMIN"))):
    sa = db_utils.get_sub_agent_by_id(sub_agent_id)
    if not sa:
        raise HTTPException(status_code=404, detail="Sub-agent not found")
    version = github_versioning.rollback("sub-agent", sub_agent_id, sha, sa.get("sub_agent_name", ""))
    if version is None:
        raise HTTPException(status_code=502, detail="Rollback failed — GitHub may not be configured")
    config = version["config"]
    prompt = version["system_prompt"]
    db_utils.update_sub_agent(
        sub_agent_id,
        config.get("name", sa.get("sub_agent_name", "")),
        config.get("model_name", sa.get("model_name", "")),
        prompt,
        config.get("mcp_servers", sa.get("mcp_servers", "[]")),
    )
    return {"rolled_back": True, "sha": sha, "config": config, "system_prompt": prompt}


@router.get("/{sub_agent_id}/github-sync")
def get_sa_github_diff(sub_agent_id: str, ctx: AuthContext = Depends(require_user)):
    sa = db_utils.get_sub_agent_by_id(sub_agent_id)
    if not sa:
        raise HTTPException(status_code=404, detail="Sub-agent not found")
    gh = github_versioning.get_latest_github("sub-agent", sub_agent_id)
    if gh is None:
        return {"has_diff": False, "github_configured": False, "message": "GitHub not configured or file not found"}
    current = {
        "name":          sa.get("sub_agent_name", ""),
        "model_name":    sa.get("model_name", ""),
        "system_prompt": sa.get("system_prompt", ""),
    }
    gh_config = gh["config"]
    gh_full   = {**gh_config, "system_prompt": gh["system_prompt"]}
    has_diff = (
        gh_config.get("model_name") != current["model_name"] or
        gh["system_prompt"]         != current["system_prompt"]
    )
    return {"has_diff": has_diff, "github_configured": True, "github": gh_full, "current": current}


@router.post("/{sub_agent_id}/github-sync")
def apply_sa_github_sync(sub_agent_id: str, ctx: AuthContext = Depends(require_role("OPERATOR", "ADMIN"))):
    sa = db_utils.get_sub_agent_by_id(sub_agent_id)
    if not sa:
        raise HTTPException(status_code=404, detail="Sub-agent not found")
    gh = github_versioning.get_latest_github("sub-agent", sub_agent_id)
    if gh is None:
        raise HTTPException(status_code=502, detail="GitHub not configured or file not found")
    config = gh["config"]
    prompt = gh["system_prompt"]
    db_utils.update_sub_agent(
        sub_agent_id,
        config.get("name", sa.get("sub_agent_name", "")),
        config.get("model_name", sa.get("model_name", "")),
        prompt,
        config.get("mcp_servers", sa.get("mcp_servers", "[]")),
    )
    return {"synced": True}