import json
import time
import threading
import os
import ast
import re
import sys
import inspect
import db_utils_workflow_trigger_STABLE_1 as db_utils
from strands import Agent, tool
from mcp import StdioServerParameters, stdio_client
from strands.tools.mcp import MCPClient
import base64
import urllib.request
import urllib.parse

# AgentCore Memory — imported at module level so failures are visible at startup
try:
    import agentcore_memory as _agentcore_mem
    print(f"   AGENTCORE_MEMORY_ENABLED : {'✅ SET' if _agentcore_mem.is_enabled() else '❌ NOT SET (set AGENTCORE_MEMORY_ENABLED=true in .env)'}")
except Exception as _mem_import_err:
    _agentcore_mem = None
    print(f"   AGENTCORE_MEMORY         : ❌ Import failed — {_mem_import_err}")

# Module-level session registries — used by AgentCore entrypoint
_active_channels = {}   # session_id -> HumanChannel
_cancel_events   = {}   # session_id -> threading.Event

from dotenv import load_dotenv
load_dotenv()  # loads .env from current directory

# ── Load .env and verify Gateway credentials ──────────────────────────────────
import os
from pathlib import Path

def _load_env():
    # Try multiple locations
    for candidate in [
        Path(__file__).parent / ".env",           # same dir as agent_backend
        Path(__file__).parent.parent / ".env",    # parent dir
        Path.cwd() / ".env",                      # current working directory
    ]:
        if candidate.exists():
            print(f"✅ Loading .env from: {candidate}")
            with open(candidate) as f:
                for line in f:
                    line = line.strip()
                    if line and not line.startswith("#") and "=" in line:
                        k, _, v = line.partition("=")
                        os.environ.setdefault(k.strip(), v.strip())
            break
    else:
        print("⚠️  No .env file found")

_load_env()

# Verify Gateway vars are present
print(f"   AGENTFLOW_MCP_CLIENT_ID  : {'✅ SET' if os.environ.get('AGENTFLOW_MCP_CLIENT_ID') else '❌ NOT SET'}")
print(f"   AGENTFLOW_MCP_TOKEN_URL  : {'✅ SET' if os.environ.get('AGENTFLOW_MCP_TOKEN_URL') else '❌ NOT SET'}")
print(f"   AGENTFLOW_MCP_SCOPE      : {'✅ SET' if os.environ.get('AGENTFLOW_MCP_SCOPE') else '❌ NOT SET'}")
# ─────────────────────────────────────────────────────────────────────────────


# Commented out to prevent log pollution
# print("\n✅ LOADED agent_backend.py [VERSION: BACKGROUND-AWARE] \n")

# -------------------------------------------------------------
# 1. COMMUNICATION CHANNEL
# -------------------------------------------------------------
class HumanChannel:
    def __init__(self, session_id=None, db_logging=False):
        self.question = None
        self.answer = None
        self.is_waiting = False
        self.event = threading.Event()
        self.session_id = session_id
        self.db_logging = db_logging

    def ask(self, question):
        print(f"   ✋ PAUSINGGG for Humannn Input: {question}")
        self.question = question
        self.is_waiting = True

        if self.db_logging and self.session_id:
            try:
                db_utils.update_execution_status(self.session_id, "WAITING_FOR_HUMAN", question)
            except:
                pass

        self.event.clear()

        # Multi-channel dispatch — non-blocking, non-critical
        try:
            _dispatch_approval_async(self.session_id, question)
        except Exception as _dispatch_err:
            print(f"⚠️  Approval dispatch error (non-critical): {_dispatch_err}")

        self.event.wait()

        self.is_waiting = False
        self.question = None

        if self.db_logging and self.session_id:
            try:
                db_utils.update_execution_status(self.session_id, "RUNNING")
            except:
                pass

        return self.answer

    def submit_answer(self, answer):
        self.answer = answer
        self.event.set()

def _dispatch_approval_async(session_id: str, question: str) -> None:
    """
    Starts a daemon thread to look up approval_config and send external
    notifications (email now, WhatsApp later).

    Execution order:
      1. Fetch execution record → get orchestrator_id
      2. Fetch orchestrator record → get approval_config
      3. For each approver with email in config:
           a. Create UUID-v4 token in DynamoDB
           b. Send approval email with confirmation-page link
    Fails silently — any exception is logged but never propagates.
    """
    print(f" Inside _dispatch_approval_async ")
    def _run():
        try:
            # ── 1. Get orchestrator_id from execution record ───────────────
            exec_rec = db_utils.get_execution_by_id(session_id)
            if not exec_rec:
                print(f"   ℹ️  Approval dispatch: execution record not found for {session_id[:8]}...")
                return
            orchestrator_id = exec_rec.get('orchestrator_id')
            if not orchestrator_id:
                return

            # ── 2. Get approval_config from orchestrator record ───────────
            orch = db_utils.get_orchestrator_by_id(orchestrator_id)
            if not orch:
                return
            approval_config_raw = orch.get('approval_config')
            if not approval_config_raw:
                # No approval config set — email dispatch disabled for this orchestrator
                return

            if isinstance(approval_config_raw, str):
                approval_config = json.loads(approval_config_raw)
            else:
                approval_config = dict(approval_config_raw)

            channels      = approval_config.get('channels', ['chat'])
            approvers     = approval_config.get('approvers', [])
            timeout_hours = int(approval_config.get('timeout_hours', 24))

            if 'email' not in channels:
                return  # Email channel not enabled for this orchestrator

            if not approvers:
                print(f"   ⚠️  approval_config.channels includes 'email' but approvers list is empty")
                return

            # ── 3. Create token + send email for each approver ────────────
            for approver in approvers:
                email = approver.get('email', '')
                if not email:
                    continue

                token_record = db_utils.create_approval_token(
                    session_id    = session_id,
                    approver_email = email,
                    approver_phone = approver.get('whatsapp', ''),
                    question      = question,
                    context       = json.dumps({
                        'approver_name': approver.get('name', ''),
                        'role':          approver.get('role', ''),
                    }),
                    expires_hours = timeout_hours,
                )

                _send_approval_email(
                    to_email    = email,
                    to_name     = approver.get('name', email),
                    token_value = token_record['token'],
                    question    = question,
                    expires_at  = token_record['expires_at'],
                )
                print(f"   📧 Approval email dispatched → {email}")

        except Exception as e:
            import traceback
            print(f"   ⚠️  _dispatch_approval_async failed (non-critical): {e}")
            traceback.print_exc()

    t = threading.Thread(target=_run, daemon=True)
    t.start()


def _send_approval_email(to_email: str,
                          to_name: str,
                          token_value: str,
                          question: str,
                          expires_at: str) -> None:
    """
    Sends a styled approval email with a link to the confirmation page.

    Required .env vars for live sending:
        SMTP_HOST        e.g. smtp.gmail.com
        SMTP_PORT        e.g. 587  (TLS)
        SMTP_USER        sender Gmail / SMTP login
        SMTP_PASSWORD    app password (not account password for Gmail)
        SMTP_FROM        e.g. "Sutra Platform <noreply@yourcompany.com>"
        SUTRA_BASE_URL   e.g. https://sutra.yourcompany.com  (no trailing slash)

    If SMTP_HOST is not set → DEV MODE: prints URL to console instead of sending.
    Called from HumanChannel via _dispatch_approval_async, and from
    POST /api/approvals/remind/{token}.
    """
    import smtplib
    from email.mime.multipart import MIMEMultipart
    from email.mime.text import MIMEText

    base_url     = os.environ.get('SUTRA_BASE_URL', 'http://localhost:8009')
    smtp_host    = os.environ.get('SMTP_HOST', '')
    smtp_port    = int(os.environ.get('SMTP_PORT', '587'))
    smtp_user    = os.environ.get('SMTP_USER', '')
    smtp_pass    = os.environ.get('SMTP_PASSWORD', '')
    smtp_from    = os.environ.get('SMTP_FROM', smtp_user)

    approval_url = f"{base_url}/api/approvals/respond/{token_value}"
    expires_str  = (expires_at[:16].replace('T', ' ') + ' UTC') if expires_at else '24 hours'

    # ── DEV MODE — no SMTP configured ────────────────────────────────────────
    if not smtp_host:
        print(f"   📧 [EMAIL DEV MODE — SMTP_HOST not set]")
        print(f"      To:          {to_email}")
        print(f"      Subject:     Action Required: Approval Needed — Sutra")
        print(f"      Approval URL: {approval_url}")
        print(f"      Expires:     {expires_str}")
        print(f"   ℹ️  Set SMTP_HOST in .env to send real emails")
        return

    subject = "Action Required: Approval Needed — Sutra"

    # ── Plain-text fallback ───────────────────────────────────────────────────
    text_body = (
        f"Hi {to_name},\n\n"
        f"An approval is required from you:\n\n"
        f"{question}\n\n"
        f"Review and respond here:\n{approval_url}\n\n"
        f"This link expires: {expires_str}\n\n"
        f"— Sutra Platform"
    )

    # ── HTML body ─────────────────────────────────────────────────────────────
    safe_q = (question
              .replace('&', '&amp;')
              .replace('<', '&lt;')
              .replace('>', '&gt;'))

    html_body = f"""<!DOCTYPE html>
<html lang="en">
<head><meta charset="UTF-8"></head>
<body style="margin:0;padding:0;background:#0f1117;font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,sans-serif;">
  <table width="100%" cellpadding="0" cellspacing="0" style="background:#0f1117;padding:40px 20px;">
    <tr><td align="center">
      <table width="520" cellpadding="0" cellspacing="0"
             style="background:#1e2130;border:1px solid #2d3250;border-radius:16px;padding:40px;max-width:520px;">
        <tr><td>
          <!-- Logo -->
          <p style="font-size:22px;font-weight:700;color:#6366f1;margin:0 0 28px;">⚡ Sutra</p>

          <!-- Heading -->
          <h2 style="font-size:18px;font-weight:600;color:#f8fafc;margin:0 0 16px;">
            Approval Required
          </h2>

          <!-- Question box -->
          <div style="background:#12141f;border-left:4px solid #6366f1;
                      border-radius:8px;padding:16px 18px;margin-bottom:24px;
                      font-size:14px;line-height:1.7;color:#cbd5e1;white-space:pre-wrap;">
            {safe_q}
          </div>

          <!-- Meta -->
          <p style="font-size:13px;color:#64748b;margin:0 0 28px;line-height:1.6;">
            Requested for: {to_email}<br>
            Expires: {expires_str}
          </p>

          <!-- CTA button -->
          <a href="{approval_url}"
             style="display:inline-block;background:#6366f1;color:#ffffff;
                    text-decoration:none;padding:14px 32px;border-radius:10px;
                    font-weight:600;font-size:15px;">
            Review &amp; Respond →
          </a>

          <!-- Footer note -->
          <p style="font-size:12px;color:#475569;margin:24px 0 0;line-height:1.6;">
            This link can only be used once and expires in 24 hours.<br>
            If you did not expect this, please ignore it.
          </p>
        </td></tr>
      </table>
    </td></tr>
  </table>
</body>
</html>"""

    # ── Send via SMTP ─────────────────────────────────────────────────────────
    msg            = MIMEMultipart('alternative')
    msg['Subject'] = subject
    msg['From']    = smtp_from
    msg['To']      = to_email
    msg.attach(MIMEText(text_body, 'plain'))
    msg.attach(MIMEText(html_body, 'html'))

    with smtplib.SMTP(smtp_host, smtp_port) as server:
        server.ehlo()
        server.starttls()
        server.login(smtp_user, smtp_pass)
        server.sendmail(smtp_from, to_email, msg.as_string())

    print(f"   📧 Approval email sent → {to_email}")

def build_ask_human_tool(channel):
    @tool(name="ask_human", description="Ask the human user a question or request approval. Use this when you need confirmation, clarification, or extra information. Input: {'question': '...'}")
    def ask_human(question: str):
        return channel.ask(question)
    return ask_human

# Simple token cache — avoids fetching a new token on every MCP call
_token_cache = {"token": None, "expires_at": 0}


def _get_gateway_bearer_token() -> str:
    """
    Fetches an M2M bearer token from Cognito for AgentCore Gateway.
    Caches the token until 60 seconds before expiry.
    Returns empty string if env vars not configured (local mode fallback).
    """
    client_id     = os.environ.get("AGENTFLOW_MCP_CLIENT_ID", "")
    client_secret = os.environ.get("AGENTFLOW_MCP_CLIENT_SECRET", "")
    token_url     = os.environ.get("AGENTFLOW_MCP_TOKEN_URL", "")
    scope         = os.environ.get("AGENTFLOW_MCP_SCOPE", "")

    if not all([client_id, client_secret, token_url]):
        return ""  # Local mode — no auth needed

    # Return cached token if still valid
    now = time.time()
    if _token_cache["token"] and now < _token_cache["expires_at"]:
        return _token_cache["token"]

    # Fetch new token
    creds = base64.b64encode(f"{client_id}:{client_secret}".encode()).decode()
    data  = urllib.parse.urlencode({
        "grant_type": "client_credentials",
        "scope":      scope,
    }).encode()

    req = urllib.request.Request(
        token_url,
        data=data,
        headers={
            "Authorization": f"Basic {creds}",
            "Content-Type":  "application/x-www-form-urlencoded",
        },
    )
    try:
        resp       = urllib.request.urlopen(req, timeout=15)
        payload    = json.loads(resp.read())
        token      = payload["access_token"]
        expires_in = int(payload.get("expires_in", 3600))

        _token_cache["token"]      = token
        _token_cache["expires_at"] = now + expires_in - 60  # refresh 60s early
        return token
    except Exception as e:
        print(f"⚠️  Could not fetch gateway token: {e}")
        return ""


def build_mcp_client(server_config):
    """
    Builds an MCP client for the given server config.

    Supports:
      - AgentCore Gateway URL  (contains 'bedrock-agentcore') → streamable HTTP + bearer token
      - Local SSE URL          (http://localhost:...) → sse_client, no auth
      - stdio config dict      → StdioServerParameters
    """
    if isinstance(server_config, dict) and "url" in server_config:
        url = server_config["url"]
        print(f"   ✅ url — {url}")

        # ── AgentCore Gateway ────────────────────────────────────────────────
        if "bedrock-agentcore" in url or "gateway" in url.lower():
            try:
                from mcp.client.streamable_http import streamablehttp_client

                token   = _get_gateway_bearer_token()
                print(f"   🔑 Gateway token fetched: {'YES' if token else 'NO - CHECK ENV VARS'}")
                headers = {"Authorization": f"Bearer {token}"} if token else {}
                print(f"   🌐 Connecting with headers: {list(headers.keys())}")
                print(f"   🔗 Connecting to AgentCore Gateway: {url[:60]}...")

                _url     = url
                _headers = dict(headers)  # freeze a copy right now
                def _make_transport(u=_url, h=_headers):
                    return streamablehttp_client(
                        url=u,
                        headers=h,
                        timeout=120,
                        terminate_on_close=False,
                    )
                client = MCPClient(_make_transport)
                client._startup_timeout = 60
                return client
            except ImportError:
                print("⚠️  streamablehttp_client not available, falling back to SSE")
                import traceback
                traceback.print_exc()
                return None
                # Fall through to SSE

        # ── Local / remote SSE ───────────────────────────────────────────────
        try:
            from mcp.client.sse import sse_client
            client = MCPClient(lambda: sse_client(url=url))
            client._startup_timeout = 60
            return client
        except ImportError as e:
            print(f"❌ Could not import sse_client: {e}")
            return None

    # ── stdio (command-based) ────────────────────────────────────────────────
    if isinstance(server_config, dict):
        command  = server_config.get("command", "uvx")
        raw_args = server_config.get("args", [])
    else:
        command  = "uvx"
        raw_args = ["awslabs.aws-documentation-mcp-server@latest"]

    args = [raw_args] if isinstance(raw_args, str) else raw_args
    if "--quiet" not in args:
        args.insert(0, "--quiet")

    env = os.environ.copy()
    env["UV_QUIET"]      = "1"
    env["UV_NO_PROGRESS"] = "1"

    from mcp import StdioServerParameters, stdio_client

    client = MCPClient(
        lambda: stdio_client(
            StdioServerParameters(command=command, args=args, env=env)
        )
    )
    client._startup_timeout = 60
    return client

# -------------------------------------------------------------
# 3. TOOL FACTORY
# -------------------------------------------------------------
def create_strands_tool_from_mcp(server_config, tool_name, tool_schema_desc, tool_schema_args=None, original_name=None):
    required_keys = []
    all_props     = []
    mcp_call_name = original_name or tool_name

    if tool_schema_args:
        required_keys = tool_schema_args.get("required", [])
        all_props     = list(tool_schema_args.get("properties", {}).keys())
        if not required_keys:
            required_keys = all_props

    arg_hint    = f" REQUIRED JSON ARGUMENTS: {all_props}. " if all_props else ""
    description = (
        f"{tool_schema_desc}{arg_hint}"
        f"-- IMPORTANT: You MUST provide a JSON object with these keys: {required_keys}."
        f" Do NOT use 'kwargs'."
    )

    @tool(name=tool_name, description=description)
    def mcp_wrapper(**kwargs):
        print(f"\n   🔨 Invoking MCP Tool: {tool_name}")
        final_args = kwargs.copy()

        if "kwargs" in final_args:
            raw = final_args["kwargs"]
            extracted = {}
            parsed = False
            if isinstance(raw, dict): extracted = raw; parsed = True
            elif isinstance(raw, str):
                clean = raw.replace("```json", "").replace("```", "").strip()
                try: extracted = json.loads(clean); parsed = True
                except: pass
                if not parsed and clean.startswith("{"):
                    try: extracted = ast.literal_eval(clean); parsed = True
                    except: pass
                if not parsed and "=" in clean:
                    pattern = r"([a-zA-Z0-9_]+)\s*=\s*(?:['\"](.*?)['\"]|([a-zA-Z0-9_.-]+))"
                    matches = re.findall(pattern, clean)
                    for k, vq, vr in matches: extracted[k] = vq if vq else vr
                    if extracted: parsed = True
            if not parsed and isinstance(raw, str) and "," in raw and not raw.startswith("{"):
                parts = [p.strip().strip("'\"") for p in raw.split(",")]
                if len(parts) == len(required_keys):
                    for i, key in enumerate(required_keys):
                        val = parts[i]
                        try: extracted[key] = int(val) if "." not in val else float(val)
                        except ValueError: extracted[key] = val
                    parsed = True
            if not parsed and isinstance(raw, str) and not raw.startswith("{"):
                target_key = None
                for key in required_keys:
                    if any(x in key.lower() for x in ["id", "query", "phrase", "search", "sku", "message", "subject"]):
                        target_key = key; break
                if target_key: extracted = {target_key: raw}
            if extracted:
                final_args.update(extracted)
                del final_args["kwargs"]

        # Coerce numeric strings
        NUMERIC_FIELDS = {
            "taxable_amount", "cgst", "sgst", "igst",
            "amount", "invoice_amount", "credit_terms_days",
            "qty", "unit_price", "x", "y",
        }
        for field in NUMERIC_FIELDS:
            if field in final_args and isinstance(final_args[field], str):
                try:
                    val = final_args[field].replace(",", "").replace("₹", "").strip()
                    final_args[field] = int(val) if "." not in val else float(val)
                except ValueError:
                    pass

        if "pull_number" in final_args:
            try: final_args["pull_number"] = int(final_args["pull_number"])
            except: pass

        if "search_documentation" in tool_name:
            if "service" not in final_args: final_args["service"] = "aws"
            if "search_phrase" not in final_args:
                for v in final_args.values():
                    if isinstance(v, str): final_args["search_phrase"] = v; break

        print(f"      🚀 Final Payload: {final_args}")

        if required_keys:
            missing = [k for k in required_keys if k not in final_args]
            if missing:
                present = list(set(final_args.keys()) & set(required_keys))
                if present: error_msg = f"SYSTEM ERROR: Partial Arguments. You sent {present}, but missed {missing}."
                else: error_msg = f"SYSTEM ERROR: Missing Arguments {missing}. Required: {required_keys}."
                print(f"      ⚠️ Validation Error: {error_msg}")
                return error_msg

        fresh_client = build_mcp_client(server_config)
        if not fresh_client: return "Error: Could not connect to MCP server."
        with fresh_client:
            try:
                import uuid
                dummy_id = f"call-{uuid.uuid4()}"
                result   = fresh_client.call_tool_sync(
                    tool_use_id=dummy_id, name=mcp_call_name, arguments=final_args
                )
                flat_json = json.dumps(result)
                print(f"      📦 Tool Output: {flat_json}")
                return json.dumps(result, indent=2)
            except Exception as e:
                return f"Error executing tool: {str(e)}"

    # ── KEY FIX: manually inject correct input schema into TOOL_SPEC ──────────
    # Strands reads **kwargs as "no parameters" — override with real schema
    # so Bedrock/Nova Pro sees the correct tool signature
    if tool_schema_args:
        correct_spec = {
            "name":        tool_name,
            "description": description,
            "inputSchema": {
                "json": tool_schema_args   # ← real schema from MCP server
            }
        }
        # Strands stores TOOL_SPEC as {"toolSpec": {...}} or {"tools": [{"toolSpec": {...}}]}
        # Try both formats
        mcp_wrapper.TOOL_SPEC = {"toolSpec": correct_spec}
    # ─────────────────────────────────────────────────────────────────────────

    return mcp_wrapper

def get_safe_tool_name(t):
    try:
        # 1. Strands @tool decorator stores spec in TOOL_SPEC dict
        if hasattr(t, "TOOL_SPEC") and isinstance(t.TOOL_SPEC, dict):
            spec = t.TOOL_SPEC
            name = (spec.get("name") or
                    spec.get("toolSpec", {}).get("name") or
                    spec.get("tools", [{}])[0].get("toolSpec", {}).get("name", ""))
            if name:
                return name.split("___")[-1] if "___" in name else name
        # 2. MCPAgentTool uses tool_name / name
        for attr in ["tool_name", "name"]:
            val = getattr(t, attr, None)
            if val and isinstance(val, str):
                return val.split("___")[-1] if "___" in val else val
        # 3. Decorated function __name__
        if hasattr(t, "__name__") and t.__name__ not in ("<lambda>", "mcp_wrapper"):
            return t.__name__
        if hasattr(t, "func") and hasattr(t.func, "__name__"):
            return t.func.__name__
        return "Unknown_Tool"
    except:
        return "Unknown_Tool"

def augment_prompt_with_schema(base_prompt, tools_list):
    if not tools_list:
        return base_prompt

    augmented = base_prompt + "\n\n# --- AVAILABLE TOOLS ---\n"

    for t in tools_list:
        t_name = get_safe_tool_name(t)
        if t_name == "Unknown_Tool":
            t_name = getattr(t, "__name__", None) or "tool"
            if t_name in ("<lambda>", "mcp_wrapper", "Unknown_Tool"):
                t_name = "tool"

        # Get description
        t_desc = ""
        for attr in ["description", "tool_description", "__doc__"]:
            val = getattr(t, attr, None)
            if val and isinstance(val, str):
                t_desc = val.split(".")[0].strip()  # first sentence only
                break

        # Get schema to build example
        t_schema = None
        for attr in ["input_schema", "inputSchema", "parameters"]:
            val = getattr(t, attr, None)
            if val and isinstance(val, dict):
                t_schema = val
                break

        # Build generic example from schema properties
        example = ""
        if t_schema:
            props    = t_schema.get("properties", {})
            required = t_schema.get("required", list(props.keys()))
            if props:
                # Generate example values based on type
                example_args = {}
                for k, v in props.items():
                    if k not in required:
                        continue
                    ptype = v.get("type", "string")
                    if ptype in ("number", "integer"):
                        example_args[k] = 10
                    elif ptype == "boolean":
                        example_args[k] = True
                    elif ptype == "array":
                        example_args[k] = []
                    elif ptype == "object":
                        example_args[k] = {}
                    else:
                        example_args[k] = f"<{k}>"
                if example_args:
                    example = f" Example: `{json.dumps(example_args)}`"

        line = f"- `{t_name}`"
        if t_desc:
            line += f": {t_desc}"
        if example:
            line += f".{example}"
        augmented += line + "\n"

    return augmented

# -------------------------------------------------------------
# DYNAMIC BUILDERS (FIXED TOOL NAME DISCOVERY)
# -------------------------------------------------------------
def build_sub_agent_tool(sub_agent_id):
    config = db_utils.get_sub_agent_by_id(sub_agent_id)
    if not config: return None
    print(f"   ⚙️ Building Sub-Agent: {config.get('sub_agent_name')}")

    sub_tools = []
    if config.get('mcp_servers'):
        try:
            mcp_str = config['mcp_servers']
            if not mcp_str or mcp_str == "[]": servers = []
            elif isinstance(mcp_str, str): servers = json.loads(mcp_str)
            else: servers = mcp_str

            for s in servers:
                discovery_client = build_mcp_client(s)
                if discovery_client:
                    try:
                        with discovery_client:
                            # ── Paginated tool discovery ───────────────────
                            found = []
                            _pagination_token = None
                            while True:
                                _batch = discovery_client.list_tools_sync(
                                    pagination_token=_pagination_token
                                ) if _pagination_token else discovery_client.list_tools_sync()
                                found.extend(list(_batch))
                                _pagination_token = getattr(_batch, "pagination_token", None)
                                if not _pagination_token:
                                    break
                            # ─────────────────────────────────────────────────────
                            print(f"      ✅ Discovered {len(found)} tools")
                            
                            for mcp_tool in found:
                                
                                # t_name_raw = getattr(mcp_tool, "name", None) or getattr(mcp_tool, "tool_name", "Unknown_Tool")
                                # t_desc     = getattr(mcp_tool, "description", None) or getattr(mcp_tool, "docstring", f"MCP Tool {t_name_raw}")
                                # t_schema   = getattr(mcp_tool, "inputSchema", None) or getattr(mcp_tool, "input_schema", {})

                                
                                # if "___" in t_name_raw:
                                #     t_name = t_name_raw.split("___")[-1]
                                # else:
                                #     t_name = t_name_raw
                                
                                t_name_raw = getattr(mcp_tool, "tool_name",
                                               getattr(mcp_tool, "name", "Unknown_Tool"))

                                # ── target_prefix filter ──────────────────────────────
                                # If the server config specifies a target_prefix
                                # (e.g. "math-tools"), only include tools whose raw name
                                # starts with that prefix followed by "___".
                                # This isolates Math tools from Invoice tools even though
                                # both are exposed on the same Gateway URL.
                                target_prefix = s.get("target_prefix", "")
                                if target_prefix:
                                    expected = target_prefix + "___"
                                    if not t_name_raw.startswith(expected):
                                        continue   # skip — belongs to a different server
                                # ─────────────────────────────────────────────────────

                                # Clean name: strip Gateway prefix + sanitize for Nova Pro
                                t_name  = t_name_raw.split("___")[-1] if "___" in t_name_raw else t_name_raw
                                t_name  = re.sub(r"[^a-zA-Z0-9_]", "_", t_name)
                                t_desc  = getattr(mcp_tool, "description",
                                            getattr(mcp_tool, "tool_description", f"Tool {t_name}"))
                                t_schema = getattr(mcp_tool, "input_schema",
                                             getattr(mcp_tool, "inputSchema", {})) or {}

                                print(f"         Toolsss: {t_name_raw} → {t_name}")

                                wrapper = create_strands_tool_from_mcp(
                                    s, t_name, t_desc, t_schema,
                                    original_name=t_name_raw,
                                )
                                sub_tools.append(wrapper)
                    except Exception as e: 
                        print(f"      ❌ Failed to discover tools: {e}")
                        import traceback
                        traceback.print_exc()
        except Exception as e: print(f"      ⚠️ Error parsing MCP config: {e}")

    raw_prompt = config['system_prompt']
    final_prompt = augment_prompt_with_schema(raw_prompt, sub_tools)

    server_configs = list(servers)
    print(f"   Calling run_sub_agentsss")
    def run_sub_agent(query: str):
        print(f"   Inside run_sub_agent")
        print(f"   🤖 Delegating to {config['sub_agent_name']}...")

        live_tools = []
        for s in server_configs:
            discovery_client = build_mcp_client(s)
            if not discovery_client:
                continue
            try:
                with discovery_client:
                    # ── Paginated tool discovery ───────────────────────────
                    raw_tools = []
                    _pg_token = None
                    while True:
                        _pg_batch = discovery_client.list_tools_sync(
                            pagination_token=_pg_token
                        ) if _pg_token else discovery_client.list_tools_sync()
                        raw_tools.extend(list(_pg_batch))
                        _pg_token = getattr(_pg_batch, "pagination_token", None)
                        if not _pg_token:
                            break
                    # ──────────────────────────────────────────────────────
                    print(f"      🔧 {len(raw_tools)} tools for execution")

                    for mcp_tool in raw_tools:
                        t_name_raw = getattr(mcp_tool, "tool_name",
                                       getattr(mcp_tool, "name", "unknown"))

                        # ── target_prefix filter ──────────────────────────────
                        target_prefix = s.get("target_prefix", "")
                        if target_prefix:
                            expected = target_prefix + "___"
                            if not t_name_raw.startswith(expected):
                                continue   # skip — belongs to a different server
                        # ─────────────────────────────────────────────────────

                        # Clean name: strip Gateway prefix + sanitize for Nova Pro
                        t_name  = t_name_raw.split("___")[-1] if "___" in t_name_raw else t_name_raw
                        t_name  = re.sub(r"[^a-zA-Z0-9_]", "_", t_name)
                        t_desc  = getattr(mcp_tool, "description",
                                    getattr(mcp_tool, "tool_description", f"Tool {t_name}"))
                        t_schema = getattr(mcp_tool, "input_schema",
                                     getattr(mcp_tool, "inputSchema", {})) or {}

                        # create_strands_tool_from_mcp opens its own fresh connection
                        # per call — same as local SSE pattern, known to work
                        wrapper = create_strands_tool_from_mcp(
                            s, t_name, t_desc, t_schema,
                            original_name=t_name_raw,
                        )
                        live_tools.append(wrapper)
                        print(f"         ✅ {t_name_raw} → {t_name}")

            except Exception as e:
                print(f"      ❌ Tool discovery failed: {e}")
                import traceback
                traceback.print_exc()

        if not live_tools:
            return "Error: Could not connect to MCP server"

        # Build prompt fresh from live_tools (accurate schema examples)
        execution_prompt = augment_prompt_with_schema(config['system_prompt'], live_tools)

        agent = Agent(
            model=config["model_name"],
            system_prompt=execution_prompt,
            tools=live_tools,
        )
        return str(agent(query))
        
    # Wrap run_sub_agent as a Strands @tool so the orchestrator can call it
    safe_name = re.sub(r"[^a-zA-Z0-9_]", "_",
                       config['sub_agent_name'].replace(" ", "_").lower())
    return tool(
        name=safe_name,
        description=f"Delegate tasks to {config['sub_agent_name']}. {config['system_prompt'][:150]}..."
    )(run_sub_agent)



def get_orchestrator(orchestrator_config, human_channel=None, session_id=None):
    print(f"\n🏗️ Anupam Building Orchestrator: {orchestrator_config['name']}")
    
    tools = []
    if human_channel:
        t = build_ask_human_tool(human_channel)
        tools.append(t)
        print("   ✅ Attached Anupam Tool: ask_human (HITL)")

    # ── AgentCore Memory — save_memory tool (no-op if disabled) ──────────────
    try:
        _mem_id  = orchestrator_config.get("agentcore_memory_id", "")
        print(f"   ✅ _mem_id: {_mem_id}")
        _orch_id = orchestrator_config.get("orchestrator_agent_id", "unknown")
        print(f"   ✅ _orch_id: {_orch_id}")
        _sess_id = session_id or "default-session"
        print(f"   ✅ _sess_id: {_sess_id}")
        print(f"   ✅ _agentcore_mem: {_agentcore_mem}")
        if _agentcore_mem and _agentcore_mem.is_enabled() and _mem_id:
            print(f"   ✅ before calling build_save_memory_tool")
            _save_tool = _agentcore_mem.build_save_memory_tool(_mem_id, _orch_id, _sess_id)
            print(f"   ✅ _save_tool: {_save_tool}")
            if _save_tool:
                tools.append(_save_tool)
                print("   ✅ Attached Tool: save_memory (AgentCore Memory)")
        elif _agentcore_mem and _agentcore_mem.is_enabled() and not _mem_id:
            print("   ⚠️ Memory enabled but no agentcore_memory_id on this orchestrator")
        elif not _agentcore_mem:
            print("   ℹ️ agentcore_memory module not loaded — memory disabled")
    except Exception as _me:
        print(f"   ❌ Memory tool injection failed: {_me}")
    # ─────────────────────────────────────────────────────────────────────────

    sub_agent_ids = orchestrator_config.get('sub_agents', [])
    if not isinstance(sub_agent_ids, list): sub_agent_ids = []

    for sa_id in sub_agent_ids:
        t = build_sub_agent_tool(sa_id)
        if t:
            tools.append(t)
            print(f"   ✅ Attached Sub-Agent Tool: {get_safe_tool_name(t)}")
    
    final_prompt = augment_prompt_with_schema(orchestrator_config['system_prompt'], tools)

    return Agent(
        model=orchestrator_config['model_id'],
        system_prompt=final_prompt,
        tools=tools
    )

# -------------------------------------------------------------
# HEADLESS RUNNER
# -------------------------------------------------------------
def _raise_in_thread(tid):
    """
    Inject SystemExit into a running thread using CPython's internal API.
    This is the only reliable way to interrupt a blocking call in a thread.
    Safe on CPython (CPython 3.7+). On other runtimes it is a no-op.
    """
    import ctypes
    try:
        res = ctypes.pythonapi.PyThreadState_SetAsyncExc(
            ctypes.c_ulong(tid),
            ctypes.py_object(SystemExit),
        )
        if res == 0:
            pass  # thread already finished — harmless
    except Exception:
        pass  # non-CPython runtime — cancel still works via status-check fallback


def run_headless_orchestrator(session_id, orchestrator_config, prompt, human_channel):
    """
    Runs an agent workflow in a background thread, writing logs to DynamoDB.

    Cancel behaviour:
    - The cancel route sets cancel_event and writes CANCELLED to DynamoDB.
    - This function polls cancel_event every second while agent(prompt) runs.
    - When cancel is detected it injects SystemExit into the agent thread via
      PyThreadState_SetAsyncExc, which unwinds the blocking call immediately.
    - Status is always written by THIS function — never overwritten by the
      agent thread — so CANCELLED is guaranteed even if the agent finishes
      before the kill signal lands.
    """
    # Register channel and cancel event
    if session_id not in _active_channels:
        _active_channels[session_id] = human_channel
    cancel_event = _cancel_events.get(session_id)
    if not cancel_event:
        cancel_event = threading.Event()
        _cancel_events[session_id] = cancel_event

    # ── AgentCore Memory — retrieve context and prepend to prompt ────────────
    try:
        _mem_id  = orchestrator_config.get("agentcore_memory_id", "")
        _orch_id = orchestrator_config.get("orchestrator_agent_id", "")
        if _agentcore_mem and _agentcore_mem.is_enabled() and _mem_id:
            _mem_block = _agentcore_mem.retrieve_memories(_orch_id, _mem_id)
            if _mem_block:
                prompt = _mem_block + prompt
                print("   ✅ Memory context injected into prompt")
            else:
                print("   ℹ️ No previous memories found for this orchestrator")
    except Exception as _me:
        print(f"   ❌ Memory retrieval failed: {_me}")
    # ─────────────────────────────────────────────────────────────────────────

    class DBLogger:
        def __init__(self):
            self.buffer = ""

        def write(self, msg):
            if not msg: return
            self.buffer += msg
            while "\n" in self.buffer:
                line, self.buffer = self.buffer.split("\n", 1)
                clean_line = line.strip()
                if clean_line:
                    try:
                        db_utils.append_execution_log(session_id, clean_line)
                    except: pass

        def flush(self):
            if self.buffer and self.buffer.strip():
                try:
                    db_utils.append_execution_log(session_id, self.buffer)
                except: pass
            self.buffer = ""

    original_stdout = sys.stdout
    sys.stdout = DBLogger()

    # Holds the result/exception from the agent sub-thread
    agent_result    = [None]   # [result_value]
    agent_exception = [None]   # [exception]

    def _run_agent():
        try:
            agent = get_orchestrator(orchestrator_config, human_channel, session_id)
            agent_result[0] = agent(prompt)
        except (SystemExit, KeyboardInterrupt):
            # Injected by _raise_in_thread — means cancel was requested
            agent_exception[0] = SystemExit("cancelled")
        except Exception as e:
            agent_exception[0] = e

    agent_thread = threading.Thread(target=_run_agent, daemon=True)
    agent_thread.start()

    # ── Poll for cancellation while the agent runs ────────────────────────
    while agent_thread.is_alive():
        agent_thread.join(timeout=1.0)           # re-check every second
        if cancel_event.is_set() and agent_thread.is_alive():
            _raise_in_thread(agent_thread.ident) # interrupt the blocking call
            agent_thread.join(timeout=5.0)       # give it 5s to unwind
            break                                # don't loop further

    sys.stdout.flush()

    try:
        # ── Cancelled path ────────────────────────────────────────────────
        if cancel_event.is_set():
            db_utils.update_execution_status(session_id, "CANCELLED")
            db_utils.append_execution_log(session_id, "\n🛑 Execution cancelled by user.")
            return

        # ── Failed path ───────────────────────────────────────────────────
        if agent_exception[0] is not None:
            err = agent_exception[0]
            db_utils.update_execution_status(session_id, "FAILED")
            db_utils.append_execution_log(session_id, f"\n❌ **ERROR:** {str(err)}")
            return

        # ── Completed path ────────────────────────────────────────────────
        result = agent_result[0]
        try:
            usage       = result.metrics.accumulated_usage
            inp         = int(usage.get("inputTokens",  0))
            out         = int(usage.get("outputTokens", 0))
            total       = int(usage.get("totalTokens",  0))
            settings    = db_utils.get_settings()
            pricing     = settings.get("pricing", {})
            model_id    = orchestrator_config.get("model_id", "")
            model_price = pricing.get(model_id, {"input": 3.0, "output": 15.0})
            cost = (inp / 1_000_000) * float(model_price.get("input",  3.0)) + \
                   (out / 1_000_000) * float(model_price.get("output", 15.0))
            db_utils.update_execution_completion(session_id, inp, out, total, round(cost, 6))
        except Exception as ex:
            print(f"⚠️ Could not extract usage metrics: {ex}")

        db_utils.update_execution_status(session_id, "COMPLETED")
        db_utils.append_execution_log(session_id, f"\n✅ **FINAL OUTPUT:**\n{result}")

    finally:
        sys.stdout = original_stdout
        _active_channels.pop(session_id, None)
        _cancel_events.pop(session_id, None)

# ─────────────────────────────────────────────────────────────────────────────
# DIRECT SUB-AGENT RUNNER — no orchestrator layer
# Called when user selects "Agent" mode in RunWorkflow and sends a message
# directly to a single sub-agent.
# Mirrors run_headless_orchestrator: same DBLogger, same cancel pattern,
# same metrics/status writes. Only difference: builds the sub-agent directly
# from its config instead of via get_orchestrator().
# ─────────────────────────────────────────────────────────────────────────────
def run_headless_sub_agent(session_id, sub_agent_config, prompt, human_channel):
    """
    Runs a single sub-agent directly, writing logs to DynamoDB.
    Supports cancellation via _cancel_events (same as orchestrator path).
    sub_agent_config: full DynamoDB sub-agent record.
    """
    if session_id not in _active_channels:
        _active_channels[session_id] = human_channel
    cancel_event = _cancel_events.get(session_id)
    if not cancel_event:
        cancel_event = threading.Event()
        _cancel_events[session_id] = cancel_event

    class DBLogger:
        def __init__(self):
            self.buffer = ""
        def write(self, msg):
            if not msg: return
            self.buffer += msg
            while "\n" in self.buffer:
                line, self.buffer = self.buffer.split("\n", 1)
                clean = line.strip()
                if clean:
                    try: db_utils.append_execution_log(session_id, clean)
                    except: pass
        def flush(self):
            if self.buffer and self.buffer.strip():
                try: db_utils.append_execution_log(session_id, self.buffer)
                except: pass
            self.buffer = ""

    original_stdout = sys.stdout
    sys.stdout = DBLogger()

    agent_result    = [None]
    agent_exception = [None]

    def _run_agent():
        try:
            agent_name = sub_agent_config.get("sub_agent_name", "Agent")
            model_id   = sub_agent_config.get("model_name", "us.amazon.nova-pro-v1:0")
            print(f"\n🤖 Running Sub-Agent directly: {agent_name}")

            # ── Build MCP tools ──────────────────────────────────────────
            live_tools = []
            mcp_raw    = sub_agent_config.get("mcp_servers", "[]") or "[]"
            servers    = json.loads(mcp_raw) if isinstance(mcp_raw, str) else mcp_raw

            for s in servers:
                client = build_mcp_client(s)
                if not client:
                    continue
                try:
                    with client:
                        raw_tools = []
                        pg_token  = None
                        while True:
                            batch = (client.list_tools_sync(pagination_token=pg_token)
                                     if pg_token else client.list_tools_sync())
                            raw_tools.extend(list(batch))
                            pg_token = getattr(batch, "pagination_token", None)
                            if not pg_token:
                                break
                        print(f"   ✅ Discovered {len(raw_tools)} tools")
                        for mcp_tool in raw_tools:
                            t_name_raw = getattr(mcp_tool, "tool_name",
                                           getattr(mcp_tool, "name", "Unknown_Tool"))
                            target_prefix = s.get("target_prefix", "")
                            if target_prefix and not t_name_raw.startswith(target_prefix + "___"):
                                continue
                            t_name   = t_name_raw.split("___")[-1] if "___" in t_name_raw else t_name_raw
                            t_name   = re.sub(r"[^a-zA-Z0-9_]", "_", t_name)
                            t_desc   = getattr(mcp_tool, "description",
                                         getattr(mcp_tool, "tool_description", f"Tool {t_name}"))
                            t_schema = getattr(mcp_tool, "input_schema",
                                         getattr(mcp_tool, "inputSchema", {})) or {}
                            wrapper  = create_strands_tool_from_mcp(
                                s, t_name, t_desc, t_schema, original_name=t_name_raw)
                            live_tools.append(wrapper)
                            print(f"      ✅ {t_name_raw} → {t_name}")
                except Exception as e:
                    print(f"   ❌ Tool discovery failed: {e}")

            # ── Add HITL tool ────────────────────────────────────────────
            if human_channel:
                live_tools.append(build_ask_human_tool(human_channel))

            # ── Build and run agent ──────────────────────────────────────
            system_prompt = augment_prompt_with_schema(
                sub_agent_config.get("system_prompt", ""), live_tools
            )
            agent = Agent(model=model_id, system_prompt=system_prompt, tools=live_tools)
            agent_result[0] = agent(prompt)

        except (SystemExit, KeyboardInterrupt):
            agent_exception[0] = SystemExit("cancelled")
        except Exception as e:
            agent_exception[0] = e

    agent_thread = threading.Thread(target=_run_agent, daemon=True)
    agent_thread.start()

    # ── Poll for cancellation ────────────────────────────────────────────
    while agent_thread.is_alive():
        agent_thread.join(timeout=1.0)
        if cancel_event.is_set() and agent_thread.is_alive():
            _raise_in_thread(agent_thread.ident)
            agent_thread.join(timeout=5.0)
            break

    sys.stdout.flush()

    try:
        if cancel_event.is_set():
            db_utils.update_execution_status(session_id, "CANCELLED")
            db_utils.append_execution_log(session_id, "\n🛑 Execution cancelled by user.")
            return

        if agent_exception[0] is not None:
            db_utils.update_execution_status(session_id, "FAILED")
            db_utils.append_execution_log(session_id, f"\n❌ **ERROR:** {str(agent_exception[0])}")
            return

        result = agent_result[0]
        try:
            usage    = result.metrics.accumulated_usage
            inp      = int(usage.get("inputTokens",  0))
            out      = int(usage.get("outputTokens", 0))
            total    = int(usage.get("totalTokens",  0))
            settings = db_utils.get_settings()
            pricing  = settings.get("pricing", {})
            model_id = sub_agent_config.get("model_name", "")
            price    = pricing.get(model_id, {"input": 0.8, "output": 3.2})
            cost     = (inp / 1_000_000) * float(price.get("input",  0.8)) + \
                       (out / 1_000_000) * float(price.get("output", 3.2))
            db_utils.update_execution_completion(session_id, inp, out, total, round(cost, 6))
        except Exception as ex:
            print(f"⚠️ Could not extract usage metrics: {ex}")

        db_utils.update_execution_status(session_id, "COMPLETED")
        db_utils.append_execution_log(session_id, f"\n✅ **FINAL OUTPUT:**\n{result}")

    finally:
        sys.stdout = original_stdout
        _active_channels.pop(session_id, None)
        _cancel_events.pop(session_id, None)

# ─────────────────────────────────────────────────────────────────────────────
# ROUTER AGENT SUPPORT
# build_fire_orchestrator_tool  — returns the fire_orchestrator @tool.
#   Injected ONLY into Router Agents. Never passed to any existing agent.
# run_headless_router_agent     — mirrors run_headless_sub_agent exactly,
#   with one addition: fire_orchestrator is appended to the tool list.
# Zero changes to any existing function.
# ─────────────────────────────────────────────────────────────────────────────

def build_fire_orchestrator_tool(router_session_id: str):
    """
    Returns a Strands @tool that fires an orchestrator or sub-agent as a
    brand-new execution (POST /api/executions/).
    Only injected into the Router Agent — no other agent ever gets this tool.
    """
    @tool(
        name="fire_orchestrator",
        description=(
            "Fire an orchestrator or sub-agent with a given prompt. "
            "Use when an email or event requires action from a specific workflow. "
            "REQUIRED JSON ARGUMENTS: ['orchestrator_id', 'prompt', 'reason']. "
            "Do NOT call this tool until you have identified the correct orchestrator_id."
        )
    )
    def fire_orchestrator(orchestrator_id: str, prompt: str, reason: str) -> str:
        """
        Fire an orchestrator with the given prompt.
        orchestrator_id: the DynamoDB orchestrator_agent_id to run
        prompt: full context to pass to the orchestrator (include email sender/subject/body)
        reason: why this orchestrator was chosen (for audit trail)
        """
        try:
            payload = json.dumps({
                "orchestrator_id": orchestrator_id,
                "trigger_id":      "auto",
                "prompt":          prompt,
                "triggered_by":    router_session_id,
            }).encode("utf-8")

            req = urllib.request.Request(
                "http://localhost:8009/api/executions/",
                data=payload,
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urllib.request.urlopen(req, timeout=15) as resp:
                result = json.loads(resp.read())
                sid = result.get("session_id", "unknown")
                print(f"✅ fire_orchestrator: {orchestrator_id} → session {sid}")
                print(f"   Reason: {reason}")
                return f"Orchestrator fired successfully. Session: {sid}. Reason: {reason}"
        except Exception as e:
            print(f"❌ fire_orchestrator failed: {e}")
            return f"Failed to fire orchestrator: {str(e)}"

    return fire_orchestrator


def run_headless_router_agent(session_id, router_config, prompt, human_channel):
    """
    Runs a Router Agent — identical to run_headless_sub_agent but with
    fire_orchestrator tool injected so the LLM can dispatch to orchestrators.
    Called by trigger_poller when a trigger fires.
    """
    if session_id not in _active_channels:
        _active_channels[session_id] = human_channel
    cancel_event = _cancel_events.get(session_id)
    if not cancel_event:
        cancel_event = threading.Event()
        _cancel_events[session_id] = cancel_event

    class DBLogger:
        def __init__(self): self.buffer = ""
        def write(self, msg):
            if not msg: return
            self.buffer += msg
            while "\n" in self.buffer:
                line, self.buffer = self.buffer.split("\n", 1)
                clean = line.strip()
                if clean:
                    try: db_utils.append_execution_log(session_id, clean)
                    except: pass
        def flush(self):
            if self.buffer and self.buffer.strip():
                try: db_utils.append_execution_log(session_id, self.buffer)
                except: pass
            self.buffer = ""

    original_stdout = sys.stdout
    sys.stdout = DBLogger()

    agent_result    = [None]
    agent_exception = [None]

    def _run_agent():
        try:
            agent_name = router_config.get("sub_agent_name", "Router Agent")
            model_id   = router_config.get("model_name", "us.amazon.nova-pro-v1:0")
            print(f"\n🔀 Running Router Agent: {agent_name}")

            # ── Build MCP tools (identical to run_headless_sub_agent) ─────
            live_tools = []
            mcp_raw    = router_config.get("mcp_servers", "[]") or "[]"
            servers    = json.loads(mcp_raw) if isinstance(mcp_raw, str) else mcp_raw

            for s in servers:
                client = build_mcp_client(s)
                if not client: continue
                try:
                    with client:
                        raw_tools = []
                        pg_token  = None
                        while True:
                            batch = (client.list_tools_sync(pagination_token=pg_token)
                                     if pg_token else client.list_tools_sync())
                            raw_tools.extend(list(batch))
                            pg_token = getattr(batch, "pagination_token", None)
                            if not pg_token: break
                        for mcp_tool in raw_tools:
                            t_name_raw    = getattr(mcp_tool, "tool_name",
                                              getattr(mcp_tool, "name", "Unknown_Tool"))
                            target_prefix = s.get("target_prefix", "")
                            if target_prefix and not t_name_raw.startswith(target_prefix + "___"):
                                continue
                            t_name   = t_name_raw.split("___")[-1] if "___" in t_name_raw else t_name_raw
                            t_name   = re.sub(r"[^a-zA-Z0-9_]", "_", t_name)
                            t_desc   = getattr(mcp_tool, "description",
                                         getattr(mcp_tool, "tool_description", f"Tool {t_name}"))
                            t_schema = getattr(mcp_tool, "input_schema",
                                         getattr(mcp_tool, "inputSchema", {})) or {}
                            wrapper  = create_strands_tool_from_mcp(
                                s, t_name, t_desc, t_schema, original_name=t_name_raw)
                            live_tools.append(wrapper)
                except Exception as e:
                    print(f"   ❌ Tool discovery failed: {e}")

            # ── Inject fire_orchestrator (router-only) ────────────────────
            fire_tool = build_fire_orchestrator_tool(session_id)
            live_tools.append(fire_tool)
            print(f"   ✅ Injected fire_orchestrator tool")

            # ── HITL tool ─────────────────────────────────────────────────
            if human_channel:
                live_tools.append(build_ask_human_tool(human_channel))

            # ── Run ───────────────────────────────────────────────────────
            system_prompt = augment_prompt_with_schema(
                router_config.get("system_prompt", ""), live_tools
            )
            agent = Agent(model=model_id, system_prompt=system_prompt, tools=live_tools)
            agent_result[0] = agent(prompt)

        except (SystemExit, KeyboardInterrupt):
            agent_exception[0] = SystemExit("cancelled")
        except Exception as e:
            agent_exception[0] = e

    agent_thread = threading.Thread(target=_run_agent, daemon=True)
    agent_thread.start()

    while agent_thread.is_alive():
        agent_thread.join(timeout=1.0)
        if cancel_event.is_set() and agent_thread.is_alive():
            _raise_in_thread(agent_thread.ident)
            agent_thread.join(timeout=5.0)
            break

    sys.stdout.flush()

    try:
        if cancel_event.is_set():
            db_utils.update_execution_status(session_id, "CANCELLED")
            db_utils.append_execution_log(session_id, "\n🛑 Router agent cancelled.")
            return

        if agent_exception[0] is not None:
            db_utils.update_execution_status(session_id, "FAILED")
            db_utils.append_execution_log(session_id, f"\n❌ **ERROR:** {str(agent_exception[0])}")
            return

        result = agent_result[0]
        try:
            usage    = result.metrics.accumulated_usage
            inp      = int(usage.get("inputTokens",  0))
            out      = int(usage.get("outputTokens", 0))
            total    = int(usage.get("totalTokens",  0))
            settings = db_utils.get_settings()
            pricing  = settings.get("pricing", {})
            model_id = router_config.get("model_name", "")
            price    = pricing.get(model_id, {"input": 0.8, "output": 3.2})
            cost     = (inp / 1_000_000) * float(price.get("input",  0.8)) + \
                       (out / 1_000_000) * float(price.get("output", 3.2))
            db_utils.update_execution_completion(session_id, inp, out, total, round(cost, 6))
        except Exception as ex:
            print(f"⚠️ Could not extract usage metrics: {ex}")

        db_utils.update_execution_status(session_id, "COMPLETED")
        db_utils.append_execution_log(session_id, f"\n✅ **ROUTER OUTPUT:**\n{result}")

    finally:
        sys.stdout = original_stdout
        _active_channels.pop(session_id, None)
        _cancel_events.pop(session_id, None)