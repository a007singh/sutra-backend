from fastapi import APIRouter, HTTPException, Depends
from pydantic import BaseModel
from typing import Optional
import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../.."))
import db_utils_workflow_trigger_STABLE_1 as db_utils
from auth import require_user, require_role, AuthContext

router = APIRouter()

DEFAULT_SETTINGS = {
    "default_model":      "us.amazon.nova-pro-v1:0",
    "aws_region":         "us-east-1",
    "bedrock_endpoint":   "",
    "agentcore_runtime_arn": "",
    "pricing": {
        "anthropic.claude-3-5-sonnet-20241022-v2:0": {"input": 3.0,  "output": 15.0},
        "anthropic.claude-3-5-haiku-20241022-v1:0":  {"input": 0.8,  "output": 4.0},
        "anthropic.claude-3-opus-20240229-v1:0":     {"input": 15.0, "output": 75.0},
        "us.amazon.nova-pro-v1:0":                       {"input": 0.8,  "output": 3.2},
        "us.amazon.nova-lite-v1:0":                      {"input": 0.06, "output": 0.24},
        "us.amazon.nova-micro-v1:0":                     {"input": 0.035,"output": 0.14},
        "meta.llama3-70b-instruct-v1:0":              {"input": 0.99, "output": 0.99},
        "mistral.mistral-large-2402-v1:0":            {"input": 4.0,  "output": 12.0},
    }
}

class PricingEntry(BaseModel):
    input: float
    output: float

class SettingsPayload(BaseModel):
    default_model:    str
    aws_region:       str
    bedrock_endpoint: Optional[str] = ""
    agentcore_runtime_arn:  Optional[str] = ""
    rec_fast_model:   Optional[str] = ""
    rec_deep_model:   Optional[str] = ""
    github_token:     Optional[str] = ""
    github_repo:      Optional[str] = ""   # "owner/repo-name"
    github_branch:    Optional[str] = "main"
    pricing:          dict[str, PricingEntry]

@router.get("/")
def get_settings(ctx: AuthContext = Depends(require_user)):
    saved = db_utils.get_settings()
    if not saved:
        return DEFAULT_SETTINGS
    # Merge saved over defaults so new models always appear
    merged = dict(DEFAULT_SETTINGS)
    merged.update({k: v for k, v in saved.items() if k != "settings_id"})
    if "pricing" not in merged:
        merged["pricing"] = DEFAULT_SETTINGS["pricing"]
    return merged

@router.put("/")
def save_settings(body: SettingsPayload, ctx: AuthContext = Depends(require_role("OPERATOR", "ADMIN"))):
    data = body.model_dump()
    ok = db_utils.save_settings(data)
    if not ok:
        raise HTTPException(status_code=500, detail="Failed to save settings")
    return {"saved": True}

@router.get("/defaults")
def get_defaults(ctx: AuthContext = Depends(require_user)):
    return DEFAULT_SETTINGS

@router.get("/github-version-history")
def get_version_history(entity_type: str, entity_id: str, ctx: AuthContext = Depends(require_user)):
    """Returns GitHub commit history for an orchestrator or sub-agent."""
    try:
        import sys, os
        sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../.."))
        import github_versioning as gv
        return {"history": gv.get_history(entity_type, entity_id)}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/github-version")
def get_version(entity_type: str, entity_id: str, sha: str, ctx: AuthContext = Depends(require_user)):
    """Returns config content at a specific commit SHA."""
    try:
        import sys, os
        sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../.."))
        import github_versioning as gv
        return gv.get_version_content(entity_type, entity_id, sha)
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@router.post("/github-rollback")
def github_rollback(entity_type: str, entity_id: str, sha: str, name: str, ctx: AuthContext = Depends(require_role("OPERATOR", "ADMIN"))):
    """Rolls back an entity to a past GitHub commit. Returns content for DynamoDB update."""
    try:
        import sys, os
        sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../.."))
        import github_versioning as gv
        return gv.rollback_to_version(entity_type, entity_id, sha, name)
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/github-sync-diff")
def github_sync_diff(entity_type: str, entity_id: str,
                     current_prompt: str = "", current_model: str = "", ctx: AuthContext = Depends(require_user)):
    """Compare GitHub latest vs current DynamoDB config. Used by Sync button."""
    try:
        import sys, os
        sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../.."))
        import github_versioning as gv
        current = {"system_prompt": current_prompt,
                   "model_id": current_model, "model_name": current_model}
        return gv.get_diff_with_current(entity_type, entity_id, current)
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))