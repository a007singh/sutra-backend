"""
github_versioning.py — GitHub version archive for Sutra configs.

DynamoDB is always the live source of truth.
GitHub is the version archive — auto-committed on every save,
in a background thread so it never blocks the API response.

Repo folder layout:
    orchestrators/{entity_id}/config.json        <- full DynamoDB record
    orchestrators/{entity_id}/system_prompt.md   <- clean markdown
    sub-agents/{entity_id}/config.json
    sub-agents/{entity_id}/system_prompt.md

config.json stores ALL fields from DynamoDB (name, model, mcp_servers,
sub_agents list, created_at, governance fields, etc.) minus system_prompt
which lives separately in system_prompt.md for clean diffs.

Setup:
  1. Create a GitHub repo (e.g. "your-org/sutra-configs") with a README.
  2. Add a classic PAT with "repo" scope to Settings → GitHub versioning.
  3. Save any orchestrator or sub-agent — the first commit creates the folders.
"""

import json
import base64
import threading
from datetime import datetime, timezone
from typing import Optional

import db_utils_workflow_trigger_STABLE_1 as db_utils

try:
    import requests as _req
    _USE_REQUESTS = True
except ImportError:
    import urllib.request, urllib.error
    _USE_REQUESTS = False

GITHUB_API = "https://api.github.com"


# ─────────────────────────── private helpers ──────────────────────────────────

def _settings():
    """Returns (token, repo, branch) or None if GitHub is not configured."""
    s      = db_utils.get_settings()
    token  = (s.get("github_token",  "") or "").strip()
    repo   = (s.get("github_repo",   "") or "").strip()   # "owner/repo"
    branch = (s.get("github_branch", "") or "").strip() or "main"
    if not token or not repo or "/" not in repo:
        return None
    return token, repo, branch


def _hdrs(token: str) -> dict:
    return {
        "Authorization":        f"token {token}",
        "Accept":               "application/vnd.github.v3+json",
        "X-GitHub-Api-Version": "2022-11-28",
    }


def _http_get(token, repo, path, ref=None) -> tuple:
    """Returns (status, json_or_none)."""
    url    = f"{GITHUB_API}/repos/{repo}/contents/{path}"
    params = {"ref": ref} if ref else {}
    if _USE_REQUESTS:
        r = _req.get(url, headers=_hdrs(token), params=params, timeout=12)
        try: return r.status_code, r.json()
        except: return r.status_code, None
    else:
        from urllib.parse import urlencode
        full = url + ("?" + urlencode(params) if params else "")
        req  = urllib.request.Request(full, headers=_hdrs(token))
        try:
            with urllib.request.urlopen(req, timeout=12) as resp:
                return resp.status, json.loads(resp.read())
        except urllib.error.HTTPError as e:
            return e.code, None


def _http_commits(token, repo, path, branch, per_page=30) -> list:
    """Returns commit list for a file path."""
    url    = f"{GITHUB_API}/repos/{repo}/commits"
    params = {"path": path, "sha": branch, "per_page": per_page}
    if _USE_REQUESTS:
        r = _req.get(url, headers=_hdrs(token), params=params, timeout=12)
        return r.json() if r.status_code == 200 else []
    else:
        from urllib.parse import urlencode
        full = url + "?" + urlencode(params)
        req  = urllib.request.Request(full, headers=_hdrs(token))
        try:
            with urllib.request.urlopen(req, timeout=12) as resp:
                return json.loads(resp.read())
        except: return []


def _http_put(token, repo, path, branch, content_str, message, sha=None) -> tuple:
    """Create or update a file. Returns (status, json_or_none)."""
    url  = f"{GITHUB_API}/repos/{repo}/contents/{path}"
    body = {
        "message": message,
        "content": base64.b64encode(content_str.encode()).decode(),
        "branch":  branch,
    }
    if sha:
        body["sha"] = sha
    data = json.dumps(body).encode()
    if _USE_REQUESTS:
        r = _req.put(url, headers={**_hdrs(token), "Content-Type": "application/json"},
                     data=data, timeout=15)
        try: return r.status_code, r.json()
        except: return r.status_code, None
    else:
        req = urllib.request.Request(
            url, data=data,
            headers={**_hdrs(token), "Content-Type": "application/json"},
            method="PUT",
        )
        try:
            with urllib.request.urlopen(req, timeout=15) as resp:
                return resp.status, json.loads(resp.read())
        except urllib.error.HTTPError as e:
            return e.code, None


def _get_file_sha(token, repo, path, branch) -> Optional[str]:
    """Returns current file SHA for update, or None if file doesn't exist yet."""
    status, data = _http_get(token, repo, path, ref=branch)
    if status == 200 and data:
        return data.get("sha")
    return None


def _decode_file(token, repo, path, ref) -> Optional[str]:
    """Returns decoded file content at a given ref, or None."""
    status, data = _http_get(token, repo, path, ref=ref)
    if status != 200 or not data:
        return None
    b64 = (data.get("content") or "").replace("\n", "")
    try:
        return base64.b64decode(b64).decode("utf-8")
    except Exception:
        return None


def _build_config_json(entity_type: str, entity_id: str, record: dict) -> str:
    """
    Serialise the FULL DynamoDB record for config.json.
    Stores everything — name, model, mcp_servers, sub_agents, created_at,
    governance fields (budget_daily_usd, roi_target, etc.) — everything
    EXCEPT system_prompt (stored separately in system_prompt.md).
    Adds _meta block for traceability.
    """
    safe = {k: v for k, v in record.items() if k != "system_prompt"}
    safe["_meta"] = {
        "entity_type":  entity_type,
        "entity_id":    entity_id,
        "versioned_at": datetime.now(timezone.utc).isoformat(),
        "source":       "sutra-platform",
    }
    return json.dumps(safe, indent=2, default=str)


def _commit_message(name: str, old: Optional[dict], new: dict) -> str:
    """Auto-generate a descriptive commit message by detecting what changed."""
    if old is None:
        return f"[{name}] initial snapshot"
    changes = []
    # Model
    for mk in ("model_id", "model_name"):
        if old.get(mk) != new.get(mk) and (old.get(mk) or new.get(mk)):
            old_m = (old.get(mk) or "").split(".")[-1].split(":")[0]
            new_m = (new.get(mk) or "").split(".")[-1].split(":")[0]
            if old_m != new_m:
                changes.append(f"model: {old_m} → {new_m}")
            break
    # Name
    old_name = old.get("name") or old.get("sub_agent_name") or ""
    new_name = new.get("name") or new.get("sub_agent_name") or ""
    if old_name and new_name and old_name != new_name:
        changes.append(f"renamed → {new_name}")
    # System prompt
    if old.get("system_prompt", "") != new.get("system_prompt", ""):
        old_w = len((old.get("system_prompt") or "").split())
        new_w = len((new.get("system_prompt") or "").split())
        diff  = new_w - old_w
        changes.append(f"system_prompt ({'+' if diff >= 0 else ''}{diff} words)")
    # Sub-agents
    if sorted(old.get("sub_agents", [])) != sorted(new.get("sub_agents", [])):
        changes.append("sub_agents updated")
    # MCP servers
    if old.get("mcp_servers", "[]") != new.get("mcp_servers", "[]"):
        changes.append("mcp_servers updated")
    if not changes:
        changes.append("updated")
    return f"[{name}] " + "; ".join(changes)


def _strip_prompt_header(content: str) -> str:
    """Strip the '# Name\n\n' header from a system_prompt.md file."""
    lines = content.split("\n")
    start = 0
    if lines and lines[0].startswith("# "):
        start = 1
        if len(lines) > 1 and not lines[1].strip():
            start = 2
    return "\n".join(lines[start:])


# ─────────────────────────── public API ───────────────────────────────────────

def commit_config(entity_type: str, entity_id: str, name: str,
                  full_record: dict, system_prompt: str,
                  old_config: Optional[dict] = None) -> bool:
    """
    Commit a full orchestrator or sub-agent record to GitHub.
    Runs in a background daemon thread — never blocks the API response.

    entity_type : "orchestrator" or "sub-agent"
    entity_id   : DynamoDB primary key value
    name        : human-readable name (for commit message + prompt header)
    full_record : complete DynamoDB item (all fields, including system_prompt)
    system_prompt: extracted separately so it goes into system_prompt.md
    old_config  : previous DynamoDB item for diff message generation (None on create)

    Returns True if commit was queued, False if GitHub not configured.
    """
    cfg = _settings()
    if not cfg:
        return False
    token, repo, branch = cfg

    folder   = f"{entity_type}s/{entity_id}" if not entity_type.endswith("s") else f"{entity_type}/{entity_id}"
    # Normalise: "orchestrator" → "orchestrators", "sub-agent" → "sub-agents"
    prefix   = "orchestrators" if entity_type in ("orchestrator", "orchestrators") else "sub-agents"
    folder   = f"{prefix}/{entity_id}"
    cfg_path = f"{folder}/config.json"
    sp_path  = f"{folder}/system_prompt.md"

    msg = _commit_message(name, old_config, full_record)

    def _do():
        try:
            # config.json — full DynamoDB record minus system_prompt
            cfg_sha  = _get_file_sha(token, repo, cfg_path, branch)
            cfg_json = _build_config_json(entity_type, entity_id, full_record)
            status, _ = _http_put(token, repo, cfg_path, branch, cfg_json, msg, cfg_sha)
            if status not in (200, 201):
                print(f"[github_versioning] config.json PUT returned {status}")

            # system_prompt.md — clean markdown with name as heading
            sp_sha    = _get_file_sha(token, repo, sp_path, branch)
            sp_content = f"# {name}\n\n{system_prompt}"
            status2, _ = _http_put(token, repo, sp_path, branch, sp_content, msg, sp_sha)
            if status2 not in (200, 201):
                print(f"[github_versioning] system_prompt.md PUT returned {status2}")
        except Exception as e:
            print(f"[github_versioning] commit_config failed (non-fatal): {e}")

    threading.Thread(target=_do, daemon=True).start()
    return True


def get_history(entity_type: str, entity_id: str, per_page: int = 25) -> list:
    """
    Returns commit history for this entity.
    Each entry: {sha, short_sha, message, date, author}
    """
    cfg = _settings()
    if not cfg:
        return []
    token, repo, branch = cfg
    prefix  = "orchestrators" if entity_type in ("orchestrator", "orchestrators") else "sub-agents"
    path    = f"{prefix}/{entity_id}/config.json"
    commits = _http_commits(token, repo, path, branch, per_page)
    out     = []
    for c in commits:
        try:
            out.append({
                "sha":       c["sha"],
                "short_sha": c["sha"][:7],
                "message":   c["commit"]["message"],
                "date":      c["commit"]["committer"]["date"],
                "author":    c["commit"]["author"]["name"],
            })
        except Exception:
            pass
    return out


def get_version(entity_type: str, entity_id: str, sha: str) -> Optional[dict]:
    """
    Returns {config, system_prompt} at a specific commit SHA, or None.
    config contains the full snapshot including model, mcp_servers, etc.
    """
    cfg = _settings()
    if not cfg:
        return None
    token, repo, branch = cfg
    prefix  = "orchestrators" if entity_type in ("orchestrator", "orchestrators") else "sub-agents"
    folder  = f"{prefix}/{entity_id}"
    try:
        cfg_str = _decode_file(token, repo, f"{folder}/config.json", sha)
        sp_str  = _decode_file(token, repo, f"{folder}/system_prompt.md", sha)
        if cfg_str is None:
            return None
        config = json.loads(cfg_str)
        # Strip internal meta added by versioning
        config.pop("_meta", None)
        prompt = _strip_prompt_header(sp_str) if sp_str else ""
        return {"config": config, "system_prompt": prompt}
    except Exception as e:
        print(f"[github_versioning] get_version error: {e}")
        return None


def get_latest_github(entity_type: str, entity_id: str) -> Optional[dict]:
    """
    Fetches the latest version from GitHub HEAD (for sync comparison).
    Returns {config, system_prompt} or None if not found or not configured.
    """
    cfg = _settings()
    if not cfg:
        return None
    token, repo, branch = cfg
    prefix = "orchestrators" if entity_type in ("orchestrator", "orchestrators") else "sub-agents"
    folder = f"{prefix}/{entity_id}"
    try:
        cfg_str = _decode_file(token, repo, f"{folder}/config.json", branch)
        sp_str  = _decode_file(token, repo, f"{folder}/system_prompt.md", branch)
        if cfg_str is None:
            return None
        config = json.loads(cfg_str)
        config.pop("_meta", None)
        prompt = _strip_prompt_header(sp_str) if sp_str else ""
        return {"config": config, "system_prompt": prompt}
    except Exception as e:
        print(f"[github_versioning] get_latest_github error: {e}")
        return None


def rollback(entity_type: str, entity_id: str, sha: str,
             entity_name: str) -> Optional[dict]:
    """
    Fetches config at sha, recommits it as a new HEAD commit,
    returns {config, system_prompt} for the caller to write back to DynamoDB.
    Returns None on failure.
    """
    version = get_version(entity_type, entity_id, sha)
    if not version:
        return None
    cfg = _settings()
    if not cfg:
        return None
    token, repo, branch = cfg
    prefix  = "orchestrators" if entity_type in ("orchestrator", "orchestrators") else "sub-agents"
    folder  = f"{prefix}/{entity_id}"
    cfg_path = f"{folder}/config.json"
    sp_path  = f"{folder}/system_prompt.md"
    config   = version["config"]
    prompt   = version["system_prompt"]
    msg      = f"[{entity_name}] rolled back to {sha[:7]}"
    try:
        # Rebuild config.json from the restored record
        restore = dict(config)
        restore["system_prompt"] = prompt
        cfg_sha = _get_file_sha(token, repo, cfg_path, branch)
        _http_put(token, repo, cfg_path, branch,
                  _build_config_json(entity_type, entity_id, restore), msg, cfg_sha)
        sp_sha = _get_file_sha(token, repo, sp_path, branch)
        _http_put(token, repo, sp_path, branch,
                  f"# {entity_name}\n\n{prompt}", msg, sp_sha)
        return version
    except Exception as e:
        print(f"[github_versioning] rollback error: {e}")
        return None