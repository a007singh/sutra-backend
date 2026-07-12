"""
MCP Servers router — /api/mcp-servers/
Manages the global registry of MCP servers available to sub-agents.
"""
import sys, os, json
from fastapi import APIRouter, HTTPException, Depends
from pydantic import BaseModel
from typing import Optional, List

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../.."))
import db_utils_workflow_trigger_STABLE_1 as db_utils
from auth import require_user, require_role, AuthContext
import agent_backend_workflow_trigger_STABLE_1 as agent_backend

router = APIRouter()


# ── Pydantic models ────────────────────────────────────────────────────────

class McpServerCreate(BaseModel):
    name:           str
    description:    str = ""
    url:            str
    transport_type: str = "streamable_http"   # streamable_http | sse
    target_prefix:  str = ""
    auth_type:      str = "cognito_m2m"       # cognito_m2m | bearer | api_key | none
    auth_token:     str = ""                  # stored in auth_config, never in sub-agent config
    tools_discovered: Optional[List[str]] = None

class McpServerUpdate(BaseModel):
    name:           str
    description:    str = ""
    url:            str
    transport_type: str = "streamable_http"
    target_prefix:  str = ""


# ── Helpers ────────────────────────────────────────────────────────────────

def _enrich(server: dict) -> dict:
    """Parse tools_discovered JSON string to list for API responses."""
    s = dict(server)
    raw = s.get('tools_discovered', '[]')
    if isinstance(raw, str):
        try:
            s['tools_discovered'] = json.loads(raw)
        except Exception:
            s['tools_discovered'] = []
    return s


def _discover_tools(server: dict) -> list[str]:
    """
    Connect to the MCP server and return list of discovered tool names.
    Strips the target_prefix (e.g. 'math-tools___') from names.
    """
    mcp_config = {
        "url":            server["url"],
        "transport_type": server.get("transport_type", "streamable_http"),
        "auth_type":      server.get("auth_type", "cognito_m2m"),
        "mcp_server_id":  server.get("mcp_server_id", ""),
    }
    client = agent_backend.build_mcp_client(mcp_config)
    if not client:
        raise RuntimeError("Could not build MCP client — check server URL and credentials")

    tool_names = []
    target_prefix = server.get("target_prefix", "")
    try:
        with client:
            # raw   = client.list_tools_sync()
            # tools = list(raw)
            # ── Paginated tool discovery ───────────────────
            found = []
            _pagination_token = None
            while True:
                _batch = client.list_tools_sync(
                    pagination_token=_pagination_token
                ) if _pagination_token else client.list_tools_sync()
                found.extend(list(_batch))
                _pagination_token = getattr(_batch, "pagination_token", None)
                if not _pagination_token:
                    break
            # ─────────────────────────────────────────────────────
            import re
            for t in found:
                raw_name = getattr(t, "tool_name", getattr(t, "name", ""))

                # Apply target_prefix filter — same logic as agent_backend
                # Only include tools whose raw name starts with "prefix___"
                if target_prefix:
                    if not raw_name.startswith(target_prefix + "___"):
                        continue   # skip — belongs to a different server

                # Strip the prefix to get the clean tool name
                if "___" in raw_name:
                    clean = raw_name.split("___")[-1]
                else:
                    clean = raw_name
                clean = re.sub(r"[^a-zA-Z0-9_]", "_", clean)
                if clean:
                    tool_names.append(clean)
    except Exception as e:
        raise RuntimeError(f"Tool discovery failed: {e}")

    return tool_names


# ── Routes ─────────────────────────────────────────────────────────────────

@router.get("/")
def list_mcp_servers(ctx: AuthContext = Depends(require_user)):
    """List all registered MCP servers."""
    servers = db_utils.get_all_mcp_servers()
    return [_enrich(s) for s in servers]


@router.post("/", status_code=201)
def register_mcp_server(body: McpServerCreate, ctx: AuthContext = Depends(require_role("OPERATOR", "ADMIN"))):
    """Register a new MCP server in the catalog."""
    # If tools not provided, default to empty — user can test/refresh later
    tools = body.tools_discovered or []
    auth_cfg = {"token": body.auth_token} if getattr(body, "auth_token", "") else {}
    server = db_utils.create_mcp_server(
        name=body.name,
        description=body.description,
        url=body.url,
        transport_type=body.transport_type,
        target_prefix=body.target_prefix,
        auth_type=body.auth_type,
        auth_config=auth_cfg,
        tools_discovered=tools,
    )
    return _enrich(server)


# ── Integration Catalog ───────────────────────────────────────────────────

class InstallIntegrationRequest(BaseModel):
    integration_id: str           # from catalog
    tenant_id:      str = "default"
    auth_fields:    dict          # {key: value} matching the catalog's auth_schema
    custom_mcp_url: str = ""      # tenant-supplied MCP server URL (overrides catalog)


@router.get("/catalog")
def list_catalog(ctx: AuthContext = Depends(require_user)):
    """List all platform-level integration templates."""
    return db_utils.get_all_catalog_integrations()


@router.get("/catalog/{integration_id}")
def get_catalog_entry(integration_id: str, ctx: AuthContext = Depends(require_user)):
    entry = db_utils.get_catalog_integration(integration_id)
    if not entry:
        raise HTTPException(status_code=404, detail="Integration not found in catalog")
    return entry


@router.post("/install", status_code=201)
def install_integration(body: InstallIntegrationRequest, ctx: AuthContext = Depends(require_role("OPERATOR", "ADMIN"))):
    """
    Install a catalog integration for a tenant.

    Flow (route_type = gateway_external):
      1. Load catalog entry to get defaults (prefix, known_tools, auth_schema)
      2. Extract the MCP server URL from tenant-supplied auth_fields
      3. Register as mcpServer target on AgentCore Gateway
      4. Write to mcp-servers table (agents connect via Gateway URL)

    The tenant's auth token is passed to the Gateway — agents never touch it.
    The mcp-servers entry uses cognito_m2m (same as Lambda targets).
    """
    import boto3, time as _time, json as _json
    from pathlib import Path

    # ── 1. Fetch catalog entry ──────────────────────────────────────────
    catalog = db_utils.get_catalog_integration(body.integration_id)
    if not catalog:
        raise HTTPException(status_code=404, detail=f"Integration '{body.integration_id}' not in catalog")

    target_prefix = catalog["target_prefix"]
    known_tools   = catalog.get("known_tools", [])
    route_type    = catalog.get("route_type", "gateway_external")

    # ── 2. Resolve MCP URL ──────────────────────────────────────────────
    # Tenant supplies the URL in auth_fields (key = "mcp_url")
    mcp_url = (
        body.custom_mcp_url
        or body.auth_fields.get("mcp_url", "")
        or catalog.get("mcp_url", "")
    )
    if not mcp_url:
        raise HTTPException(
            status_code=422,
            detail="mcp_url is required. Supply it in auth_fields or as custom_mcp_url."
        )

    # Build the display name: "Tenant Default — Slack"
    display_name = catalog["name"]

    # ── 3. Load gateway config ──────────────────────────────────────────
    config_paths = [
        Path(".gateway_config.json"),
        Path("../.gateway_config.json"),
        Path("../../.gateway_config.json"),
    ]
    gateway_cfg = None
    for p in config_paths:
        if p.exists():
            with open(p) as f:
                gateway_cfg = _json.load(f)
            break

    if not gateway_cfg:
        raise HTTPException(
            status_code=500,
            detail="Gateway config not found. Run setup_agentcore_gateway.py first."
        )

    gateway_id  = gateway_cfg["gateway_id"]
    gateway_url = gateway_cfg["gateway_url"]

    # ── 4. Build auth token string for Gateway ──────────────────────────
    # Combine relevant credential fields into a bearer token or API key
    # The Gateway will store this and forward it to the external MCP server.
    auth_token = (
        body.auth_fields.get("bot_token")
        or body.auth_fields.get("api_token")
        or body.auth_fields.get("api_key")
        or body.auth_fields.get("pat_token")
        or body.auth_fields.get("access_token")
        or body.auth_fields.get("integration_token")
        or ""
    )

    # For OAuth flows (client_id + client_secret), combine as "id:secret"
    if not auth_token and body.auth_fields.get("client_id") and body.auth_fields.get("client_secret"):
        auth_token = f"{body.auth_fields['client_id']}:{body.auth_fields['client_secret']}"

    # ── 5. Register on Gateway (mcpServer target) ───────────────────────
    # Target name includes tenant prefix to ensure isolation
    gw_target_name = f"{body.tenant_id}-{target_prefix}" if body.tenant_id != "default" else target_prefix

    if auth_token:
        target_config = {
            "mcpServer": {
                "url": mcp_url,
                "authConfig": {
                    "authType": "API_KEY",
                    "apiKeyConfig": {"apiKey": auth_token},
                }
            }
        }
    else:
        target_config = {"mcpServer": {"url": mcp_url}}

    try:
        client    = boto3.client("bedrock-agentcore-control", region_name="us-east-1")
        resp      = client.create_gateway_target(
            gatewayIdentifier=gateway_id,
            name=gw_target_name,
            targetConfiguration=target_config,
        )
        target_id = resp["targetId"]
        status    = resp.get("status", "CREATING")

        # Poll until ACTIVE (max 60s)
        for _ in range(15):
            if status == "ACTIVE":
                break
            _time.sleep(4)
            t      = client.get_gateway_target(gatewayIdentifier=gateway_id, targetId=target_id)
            status = t.get("status", "")
            if status in ("FAILED", "ERROR"):
                raise HTTPException(
                    status_code=502,
                    detail=f"Gateway target registration failed: {t.get('statusReasons', status)}"
                )

    except HTTPException:
        raise
    except Exception as e:
        if "ConflictException" in type(e).__name__ or "already exists" in str(e).lower():
            print(f"   ⚠️  Gateway target '{gw_target_name}' already exists — continuing")
        else:
            raise HTTPException(status_code=500, detail=f"Gateway error: {str(e)}")

    # ── 6. Write to mcp-servers table ───────────────────────────────────
    # Agents connect via Gateway URL (cognito_m2m auth, same as Lambda targets)
    # Tenant credentials never leave the Gateway.
    server = db_utils.create_mcp_server(
        name=display_name,
        description=catalog.get("description", ""),
        url=gateway_url,           # agents connect via Gateway, not directly
        transport_type="streamable_http",
        target_prefix=gw_target_name,
        auth_type="cognito_m2m",   # same as Lambda targets — Gateway handles external auth
        auth_config={
            "integration_id": body.integration_id,
            "tenant_id":      body.tenant_id,
            "gateway_target": gw_target_name,
            "source":         "catalog",
        },
        tools_discovered=known_tools,   # pre-populated from catalog; refreshed on Test
    )

    return {
        "mcp_server_id":  server["mcp_server_id"],
        "integration_id": body.integration_id,
        "name":           display_name,
        "target_prefix":  gw_target_name,
        "gateway_url":    gateway_url,
        "status":         "installed",
        "message": (
            f"'{display_name}' installed via Gateway. "
            "Click 'Test connection' to verify and refresh tool list."
        ),
    }

@router.get("/{mcp_server_id}")
def get_mcp_server(mcp_server_id: str, ctx: AuthContext = Depends(require_user)):
    server = db_utils.get_mcp_server_by_id(mcp_server_id)
    if not server:
        raise HTTPException(status_code=404, detail="MCP server not found")
    return _enrich(server)


@router.put("/{mcp_server_id}")
def update_mcp_server(mcp_server_id: str, body: McpServerUpdate, ctx: AuthContext = Depends(require_role("OPERATOR", "ADMIN"))):
    server = db_utils.get_mcp_server_by_id(mcp_server_id)
    if not server:
        raise HTTPException(status_code=404, detail="MCP server not found")
    db_utils.update_mcp_server(
        mcp_server_id,
        name=body.name,
        description=body.description,
        url=body.url,
        transport_type=body.transport_type,
        target_prefix=body.target_prefix,
    )
    updated = db_utils.get_mcp_server_by_id(mcp_server_id)
    return _enrich(updated)


@router.delete("/{mcp_server_id}", status_code=204)
def delete_mcp_server(mcp_server_id: str, ctx: AuthContext = Depends(require_role("OPERATOR", "ADMIN"))):
    server = db_utils.get_mcp_server_by_id(mcp_server_id)
    if not server:
        raise HTTPException(status_code=404, detail="MCP server not found")
    db_utils.delete_mcp_server(mcp_server_id)


@router.post("/{mcp_server_id}/test")
def test_mcp_server(mcp_server_id: str, ctx: AuthContext = Depends(require_role("OPERATOR", "ADMIN"))):
    """
    Live connection test — connects to the MCP server, discovers tools,
    updates the catalog, and returns the result.
    """
    server = db_utils.get_mcp_server_by_id(mcp_server_id)
    if not server:
        raise HTTPException(status_code=404, detail="MCP server not found")

    try:
        tools = _discover_tools(server)
        db_utils.update_mcp_server_tools(mcp_server_id, tools, status="ACTIVE")
        return {
            "success":          True,
            "tools_discovered": tools,
            "tool_count":       len(tools),
            "message":          f"Connected successfully. Discovered {len(tools)} tool(s).",
        }
    except Exception as e:
        db_utils.update_mcp_server_tools(mcp_server_id, [], status="ERROR")
        return {
            "success": False,
            "tools_discovered": [],
            "tool_count":  0,
            "message":     str(e),
        }

class TestRawRequest(BaseModel):
    servers: list  # raw mcp_servers JSON array from sub-agent config

@router.post("/test-raw")
def test_raw_mcp_servers(body: TestRawRequest, ctx: AuthContext = Depends(require_role("OPERATOR", "ADMIN"))):
    """
    Test a raw list of MCP server configs (as stored in sub-agent mcp_servers JSON).
    Applies target_prefix filtering — same logic as agent_backend.
    Used by the sub-agent and orchestrator Test Connection button.
    """
    import re as _re
    results = []
    for s in body.servers:
        url           = s.get("url", "")
        target_prefix = s.get("target_prefix", "")
        server_label  = s.get("mcp_server_id", url)
        mcp_config    = {
            "url":            url,
            "transport_type": s.get("transport_type", "streamable_http"),
            "auth_type":      s.get("auth_type", "cognito_m2m"),
            "mcp_server_id":  s.get("mcp_server_id", ""),
        }
        client = agent_backend.build_mcp_client(mcp_config)
        if not client:
            results.append({"server": server_label, "status": "error",
                            "error": "Could not build MCP client", "tools": []})
            continue
        try:
            with client:
                raw   = client.list_tools_sync()
                found = list(raw)
                # ── Paginated tool discovery ───────────────────
                _pagination_token = None
                while True:
                    _batch = client.list_tools_sync(
                        pagination_token=_pagination_token
                    ) if _pagination_token else client.list_tools_sync()
                    found.extend(list(_batch))
                    _pagination_token = getattr(_batch, "pagination_token", None)
                    if not _pagination_token:
                        break
                # ─────────────────────────────────────────────────────
                tools_out = []
                for t in found:
                    raw_name = getattr(t, "tool_name", getattr(t, "name", ""))
                    # Apply target_prefix filter
                    if target_prefix:
                        if not raw_name.startswith(target_prefix + "___"):
                            continue
                    # Strip prefix for display
                    clean = raw_name.split("___")[-1] if "___" in raw_name else raw_name
                    clean = _re.sub(r"[^a-zA-Z0-9_]", "_", clean)
                    desc  = getattr(t, "description", getattr(t, "tool_description", ""))
                    schema = getattr(t, "input_schema", getattr(t, "inputSchema", {})) or {}
                    required_args = schema.get("required", list(schema.get("properties", {}).keys()))
                    tools_out.append({
                        "name":          clean,
                        "description":   desc,
                        "required_args": required_args,
                    })
                results.append({
                    "server":     server_label,
                    "status":     "ok",
                    "tool_count": len(tools_out),
                    "tools":      tools_out,
                })
        except Exception as e:
            results.append({"server": server_label, "status": "error",
                            "error": str(e), "tools": []})
    return {"results": results}

# ── External MCP server registration ─────────────────────────────────────

class RegisterExternalRequest(BaseModel):
    name:         str
    description:  str = ""
    url:          str              # URL of the external MCP server (NOT the gateway URL)
    target_prefix: str             # e.g. "slack-tools"
    auth_type:    str = "API_KEY"  # API_KEY | OAUTH2_CLIENT_CREDENTIALS | NONE
    auth_token:   str = ""         # bot token / api key / client_id:secret
    region:       str = "us-east-1"


@router.post("/register-external", status_code=201)
def register_external_mcp_server(body: RegisterExternalRequest, ctx: AuthContext = Depends(require_role("OPERATOR", "ADMIN"))):
    """
    Way 2 — Register a direct-connect external MCP server.
    Slack, Jira, GitHub, any self/vendor-hosted MCP endpoint.
    Agents connect directly via build_mcp_client (no Gateway hop).
    Auth token stored in auth_config in mcp-servers table.
    """
    auth_type_map = {
        "API_KEY":                   "bearer",
        "OAUTH2_CLIENT_CREDENTIALS": "bearer",
        "NONE":                      "none",
    }
    internal_auth_type = auth_type_map.get(body.auth_type, "bearer")
    auth_cfg = {"token": body.auth_token} if body.auth_token else {}

    server = db_utils.create_mcp_server(
        name=body.name,
        description=body.description,
        url=body.url,
        transport_type="streamable_http",
        target_prefix=body.target_prefix,
        auth_type=internal_auth_type,
        auth_config=auth_cfg,
        tools_discovered=[],
    )
    return {
        "mcp_server_id": server["mcp_server_id"],
        "target_prefix": body.target_prefix,
        "url":           body.url,
        "status":        "registered",
        "message":       (
            f"'{body.name}' registered (direct connect). "
            "Click 'Test connection' to verify and discover tools."
        ),
    }