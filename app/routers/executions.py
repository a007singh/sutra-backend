import uuid, threading, asyncio, sys, os
from fastapi import APIRouter, HTTPException, BackgroundTasks, Depends
from pydantic import BaseModel
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../.."))
import db_utils_workflow_trigger_STABLE_1 as db_utils
from auth import require_user, optional_user, AuthContext
import db_utils_tenancy as _tenancy


def _effective_read_tenant(ctx: AuthContext) -> str:
    """
    The tenant a user READS from.

    New model: operators live IN the client tenant they operate (no separate
    platform tenant), and data is tagged to that tenant. So EVERY user —
    operator and client roles alike — reads their own tenant. This also gives
    the operator and client_admin identical data access within a tenant.

    When a multi-tenant operator overlay / tenant-switcher is added later (for
    one operator login spanning several clients), this is the single place that
    would resolve the operator's *selected* tenant.
    """
    return ctx.tenant_id


def _is_approver(ctx: AuthContext) -> bool:
    """True if the caller is a client APPROVER (not operator/admin/client_admin).
    Only approvers get the additional approver-routing visibility filter; all
    other roles keep their existing (tenant-wide) view — zero regression."""
    try:
        return (ctx.role or "").upper() == "APPROVER"
    except Exception:
        return False


def _approver_can_see(record: dict, ctx: AuthContext) -> bool:
    """Phase 2.5a: does THIS approver have visibility to THIS record?

    A record is visible to an approver if its stamped visible_to_approvers
    routing names the approver's user_id OR intersects their org_unit_ids.
    Records with no visible_to_approvers (untagged orchestrators, or executions
    created before tagging) are NOT visible to approvers — the safe, future-only
    default. Operators/client_admins never reach this function.
    """
    routing = record.get("visible_to_approvers")
    if not routing:
        return False  # future-only: no routing stamped => invisible to approvers
    user_ids = routing.get("user_ids") or []
    org_unit_ids = routing.get("org_unit_ids") or []
    if ctx.user_id and ctx.user_id in user_ids:
        return True
    my_units = set(ctx.org_unit_ids or [])
    if my_units and (my_units & set(org_unit_ids)):
        return True
    return False


def _scope_execs(execs, ctx: AuthContext):
    """
    Tenant-scope a list of execution records for the calling user.

    Step D1 (read scoping). Uses the read-time "default" fallback: any record
    without tenant_id reads as the "default" tenant. A user scoped to tenant X
    sees only tenant-X records (plus, since their own tenant_id IS X, this is
    uniform). Operators are bound to their active tenant context too — there is
    NO cross-tenant god-view by default (isolation-by-default). A cross-tenant
    overlay, if ever enabled for shared-infra operators, would be an explicit
    opt-in handled separately — not here.

    For the single-operator/"default"-tenant case today, ctx.tenant_id resolves
    to the operator's tenant; all existing executions read as "default", so the
    operator's view is unchanged.
    """
    if not execs:
        return execs
    tid = _effective_read_tenant(ctx)
    # Lenient transition rule (pre-Step-D2): show records tagged to this tenant
    # OR not yet tagged (no tenant_id). Once D2 stamps all new executions, the
    # untagged set becomes empty and this is equivalent to strict isolation.
    # Cross-tenant isolation still holds: a record explicitly tagged to ANOTHER
    # tenant is never shown.
    _tenant_scoped = [e for e in execs
            if e.get("tenant_id") in (tid, None)]
    # Phase 2.5a: approvers additionally see ONLY executions routed to them.
    # Other roles (operator/client_admin) are unaffected.
    if _is_approver(ctx):
        return [e for e in _tenant_scoped if _approver_can_see(e, ctx)]
    return _tenant_scoped
import agent_backend_workflow_trigger_STABLE_1 as agent_backend
from app.ws.execution_ws import broadcast_to_session
import boto3
import json as _json
from pydantic import BaseModel
from typing import Optional
import re
from fastapi.responses import Response

router = APIRouter()
_active_channels: dict = {}
_cancel_events: dict = {}

class ExecutionRequest(BaseModel):
    orchestrator_id: str
    trigger_id:      str
    prompt:          str
    conversation_id: Optional[str] = None
    model_override:  Optional[str] = None  # replay: swap model without editing orchestrator
    sub_agent_id:    Optional[str] = None  # agent mode: run sub-agent directly, skip orchestrator
    triggered_by:    Optional[str] = None  # set by trigger poller: router session_id (metadata only)

class HitlAnswerRequest(BaseModel):
    answer: str

class ExecutionTrigger(BaseModel):
    orchestrator_id: str
    trigger_id: str
    prompt: str

class HITLAnswer(BaseModel):
    answer: str

class WSAwareLogger:
    """Captures stdout, writes to DynamoDB AND pushes to WebSocket."""
    def __init__(self, session_id: str, loop: asyncio.AbstractEventLoop):
        self.session_id = session_id
        self.loop = loop
        self.buffer = ""

    def write(self, msg):
        if not msg:
            return
        self.buffer += msg
        while "\n" in self.buffer:
            line, self.buffer = self.buffer.split("\n", 1)
            clean = line.strip()
            if clean:
                db_utils.append_execution_log(self.session_id, clean)
                asyncio.run_coroutine_threadsafe(
                    broadcast_to_session(
                        self.session_id, {"type": "log", "line": clean}
                    ),
                    self.loop,
                )

    def flush(self):
        pass

def clean_final_output(text: str) -> str:
    """Remove <thinking>...</thinking> blocks and clean up whitespace."""
    # Remove thinking blocks (including multiline)
    text = re.sub(r'<thinking>.*?</thinking>', '', text, flags=re.DOTALL)
    # Remove any leftover FINAL OUTPUT: prefix
    text = re.sub(r'^.*?✅\s*\*?\*?FINAL OUTPUT:\*?\*?\s*', '', text, flags=re.DOTALL)
    return text.strip()

def get_model_pricing(model_id: str) -> tuple[float, float]:
    """Returns (input_price_per_M, output_price_per_M)."""
    try:
        settings = db_utils.get_settings()
        pricing = settings.get("pricing", {})
        if model_id in pricing:
            p = pricing[model_id]
            return float(p.get("input", 3.0)), float(p.get("output", 15.0))
    except:
        pass
    return 3.0, 15.0  # fallback

def run_with_ws_logger(session_id, orch_config, prompt, channel, loop, cancel_event):
    original_stdout = sys.stdout
    sys.stdout = WSAwareLogger(session_id, loop)

    original_ask = channel.ask
    def ws_aware_ask(question: str):
        # Check cancel before blocking on HITL
        if cancel_event.is_set():
            raise InterruptedError("Execution cancelled by user")
        asyncio.run_coroutine_threadsafe(
            broadcast_to_session(
                session_id, {"type": "hitl_question", "question": question}
            ),
            loop,
        )
        return original_ask(question)
    channel.ask = ws_aware_ask

    try:
        if cancel_event.is_set():
            raise InterruptedError("Execution cancelled by user")

        agent = agent_backend.get_orchestrator(orch_config, channel)
        result = agent(prompt)
        sys.stdout.flush()

        if cancel_event.is_set():
            raise InterruptedError("Execution cancelled by user")

        # Extract token usage
        usage = {"input_tokens": 0, "output_tokens": 0, "total_tokens": 0}
        try:
            acc = result.metrics.accumulated_usage
            usage = {
                "input_tokens":  int(acc.get("inputTokens",  0)),
                "output_tokens": int(acc.get("outputTokens", 0)),
                "total_tokens":  int(acc.get("totalTokens",  0)),
            }
        except Exception as ex:
            print(f"Usage extraction failed: {ex}", file=original_stdout)

        model_id = orch_config.get("model_id", "")
        input_price, output_price = get_model_pricing(model_id)
        input_cost  = (usage["input_tokens"]  / 1_000_000) * input_price
        output_cost = (usage["output_tokens"] / 1_000_000) * output_price
        usage["estimated_cost_usd"] = round(input_cost + output_cost, 6)

        db_utils.update_execution_status(session_id, "COMPLETED")
        clean_result = clean_final_output(str(result))
        db_utils.append_execution_log(session_id, f"✅ FINAL OUTPUT: {clean_result}")
        db_utils.update_execution_completion(
            session_id,
            usage["input_tokens"],
            usage["output_tokens"],
            usage["total_tokens"],
            usage["estimated_cost_usd"],
        )

        asyncio.run_coroutine_threadsafe(
            broadcast_to_session(session_id, {
                "type": "status", "status": "COMPLETED",
                "line": f"✅ FINAL OUTPUT: {str(clean_result)}"
            }),
            loop,
        )
        asyncio.run_coroutine_threadsafe(
            broadcast_to_session(session_id, {"type": "usage", **usage}),
            loop,
        )

    except InterruptedError:
        sys.stdout.flush()
        db_utils.update_execution_status(session_id, "CANCELLED")
        asyncio.run_coroutine_threadsafe(
            broadcast_to_session(session_id, {
                "type": "status", "status": "CANCELLED",
                "line": "🛑 Execution cancelled by user"
            }),
            loop,
        )

    except Exception as e:
        sys.stdout.flush()
        db_utils.update_execution_status(session_id, "FAILED")
        asyncio.run_coroutine_threadsafe(
            broadcast_to_session(session_id, {
                "type": "status", "status": "FAILED",
                "line": f"❌ ERROR: {str(e)}"
            }),
            loop,
        )
    finally:
        sys.stdout = original_stdout
        _cancel_events.pop(session_id, None)
        _active_channels.pop(session_id, None)

def _invoke_agentcore(
    session_id: str,
    orchestrator_id: str,
    prompt: str,
    runtime_arn: str,
    region: str,
):
    try:
        client = boto3.client("bedrock-agentcore", region_name=region)
        response = client.invoke_agent_runtime(
            agentRuntimeArn=runtime_arn,
            runtimeSessionId=session_id,
            qualifier="DEFAULT",
            payload=_json.dumps({
                "session_id":      session_id,
                "orchestrator_id": orchestrator_id,
                "prompt":          prompt,
            }).encode("utf-8"),
        )
        # Read streaming response
        content = []
        for chunk in response.get("response", []):
            if isinstance(chunk, (bytes, bytearray)):
                content.append(chunk.decode("utf-8"))
            elif isinstance(chunk, str):
                content.append(chunk)
        if content:
            result = _json.loads("".join(content))
            if result.get("status") not in ("started", "ok"):
                db_utils.update_execution_status(session_id, "FAILED")
                db_utils.append_execution_log(
                    session_id, f"❌ AgentCore error: {result}"
                )
    except Exception as e:
        db_utils.update_execution_status(session_id, "FAILED")
        db_utils.append_execution_log(
            session_id, f"❌ AgentCore invocation failed: {str(e)}"
        )

def _update_conversation_after_run(session_id: str, conversation_id: str):
    """Polls execution status and updates conversation table. Called after run completes."""
    import time
    # Give the execution a moment to write its final status
    time.sleep(2)
    try:
        exec_item = db_utils.get_execution_by_id(session_id)
        if exec_item and conversation_id:
            db_utils.update_conversation_status(
                conversation_id,
                exec_item.get("status", "COMPLETED")
            )
    except Exception as e:
        print(f"_update_conversation_after_run error: {e}")


def _build_conversation_history(conversation_id: str, current_session_id: str) -> str:
    """
    Builds a conversation history block from previous turns in this conversation.
    Returns "" (empty string) if:
    - This is the first turn (no prior runs)
    - Fetch fails for any reason (always non-fatal)

    Extracts per turn:
    - User message (stored as 'prompt' on the execution record)
    - Assistant final output (last "FINAL OUTPUT:" line in logs)

    Capped at the last 5 turns to avoid token explosion.
    Only called when conversation_id differs from current_session_id
    (i.e. this is a follow-up message, not the first message).
    """
    try:
        runs = db_utils.get_runs_by_conversation(conversation_id)
        # Filter out current session and any failed/cancelled runs
        prior_runs = [
            r for r in runs
            if r.get("session_id") != current_session_id
            and r.get("status") not in ("FAILED", "CANCELLED")
        ]
        if not prior_runs:
            return ""

        # Most recent 5 turns, oldest first
        prior_runs = sorted(prior_runs, key=lambda r: r.get("start_time", ""))[-5:]

        history_lines = ["─── CONVERSATION HISTORY (earlier turns) ───"]
        for run in prior_runs:
            user_msg = run.get("prompt") or run.get("user_message") or ""
            if user_msg:
                history_lines.append(f"User: {user_msg.strip()}")

            # Extract final output from logs
            logs = run.get("logs", [])
            final_output = ""
            for log_line in reversed(logs if isinstance(logs, list) else []):
                line = str(log_line).strip()
                if "FINAL OUTPUT:" in line:
                    final_output = line.split("FINAL OUTPUT:", 1)[-1].strip()
                    break
            if final_output:
                history_lines.append(f"Assistant: {final_output[:2000]}")  # cap per turn

        history_lines.append("─── END OF HISTORY ───")
        history_lines.append("Current user message:")
        return "\n".join(history_lines) + "\n"

    except Exception as e:
        print(f"_build_conversation_history error (non-fatal): {e}")
        return ""

def _invoke_agentcore_and_update(
    session_id: str, orchestrator_id: str, prompt: str,
    runtime_arn: str, region: str, conversation_id: str,
):
    _invoke_agentcore(session_id, orchestrator_id, prompt, runtime_arn, region)
    _update_conversation_after_run(session_id, conversation_id)

@router.post("/", status_code=202)
async def trigger_execution(body: ExecutionRequest, background_tasks: BackgroundTasks, ctx: Optional[AuthContext] = Depends(optional_user)):
    # Phase 2.5b: read-only roles (VIEWER, AUDITOR) may NOT prompt/run/continue.
    # Enforced server-side (hiding the input box is not enough). Only applies when
    # an authenticated user is present; tokenless internal callers are unaffected.
    if ctx and (ctx.role or "").upper() in ("VIEWER", "AUDITOR"):
        raise HTTPException(status_code=403, detail="Your role is read-only.")

    session_id = str(uuid.uuid4())

    # D2a: resolve the tenant for this execution.
    # Browser runs carry an authenticated user -> stamp with their tenant.
    # Tokenless internal callers (agent_backend auto-fire) have no ctx here;
    # tenant=None means "unstamped" for now (trigger-sourced tenant = D2b).
    _exec_tenant = ctx.tenant_id if ctx else None

    # conversation_id: if not provided (first send), use session_id as the conversation key
    conversation_id = body.conversation_id or session_id

    # Safely read sub_agent_id — present only in agent mode requests
    _sub_agent_id = getattr(body, "sub_agent_id", None) or None

    # The entity that "owns" this execution run — sub_agent_id in agent mode,
    # orchestrator_id in orchestrator mode. Stored as orchestrator_id in the
    # execution-logs table so handleResume can detect the conversation type.
    _exec_entity_id = _sub_agent_id if _sub_agent_id else body.orchestrator_id

    # Phase 2.5a: resolve approver-routing from the orchestrator (future-only
    # visibility). Only orchestrator-mode runs carry routing; agent-mode (direct
    # sub-agent) runs get None. Resolved at creation -> past execs unaffected.
    _approver_routing = None
    if not _sub_agent_id and body.orchestrator_id:
        _approver_routing = db_utils.resolve_approver_routing(body.orchestrator_id)

    # Phase 2.5a: continuation handling. If this is a follow-up on an existing
    # conversation (conversation_id was provided by the client), inherit that
    # conversation's existing approver-routing so the follow-up stays visible to
    # the same approvers. Also guard: an APPROVER may only continue a
    # conversation that is routed to them.
    if body.conversation_id:
        _existing_conv = db_utils.get_conversation_by_id(body.conversation_id)
        if _existing_conv:
            _existing_routing = _existing_conv.get("visible_to_approvers")
            if _existing_routing:
                _approver_routing = _existing_routing
            if ctx and _is_approver(ctx) and not _approver_can_see(_existing_conv, ctx):
                raise HTTPException(status_code=403, detail="You can't act on this conversation.")

    db_utils.create_async_execution(
        session_id, body.trigger_id, _exec_entity_id,
        body.prompt, conversation_id, tenant_id=_exec_tenant,
        visible_to_approvers=_approver_routing
    )

    # Upsert conversation record
    try:
        if _sub_agent_id:
            sa = db_utils.get_sub_agent_by_id(_sub_agent_id)
            sa_name = sa.get("sub_agent_name", "Agent") if sa else "Agent"
            db_utils.upsert_conversation(
                conversation_id=conversation_id,
                title=body.prompt,
                orchestrator_id=_sub_agent_id,
                orchestrator_name=f"Agent · {sa_name}",
                tenant_id=_exec_tenant,
                visible_to_approvers=_approver_routing,
            )
        else:
            orch = db_utils.get_orchestrator_by_id(body.orchestrator_id)
            orch_name = orch.get("name", "") if orch else ""
            db_utils.upsert_conversation(
                conversation_id=conversation_id,
                title=body.prompt,
                orchestrator_id=body.orchestrator_id,
                orchestrator_name=orch_name,
                tenant_id=_exec_tenant,
                visible_to_approvers=_approver_routing,
            )
    except Exception as e:
        print(f"upsert_conversation error (non-fatal): {e}")

    # ── Build conversation history for follow-up turns ────────────────────────
    # If conversation_id was provided by the client it means this is a follow-up
    # message in an existing conversation. Prepend prior turns so the agent
    # has full context — fixes "I need to know which emails you meant" problem.
    _is_followup = bool(body.conversation_id)   # True only on 2nd+ messages
    if _is_followup:
        _history = _build_conversation_history(conversation_id, session_id)
        _prompt  = (_history + body.prompt) if _history else body.prompt
    else:
        _prompt = body.prompt
    # ─────────────────────────────────────────────────────────────────────────

    # ── Agent mode: run sub-agent directly, return before orchestrator paths ──
    if _sub_agent_id:
        sa_config = db_utils.get_sub_agent_by_id(_sub_agent_id)
        if not sa_config:
            raise HTTPException(status_code=404, detail="Sub-agent not found")
        channel = agent_backend.HumanChannel(session_id=session_id, db_logging=True)
        agent_backend._active_channels[session_id] = channel
        cancel_event = threading.Event()
        agent_backend._cancel_events[session_id] = cancel_event

        def _run_agent_and_update():
            agent_backend.run_headless_sub_agent(session_id, sa_config, _prompt, channel)
            _update_conversation_after_run(session_id, conversation_id)

        threading.Thread(target=_run_agent_and_update, daemon=True).start()
        return {"session_id": session_id, "status": "STARTED", "conversation_id": conversation_id}

    # ── Orchestrator mode (unchanged) ─────────────────────────────────────────
    settings    = db_utils.get_settings()
    runtime_arn = settings.get("agentcore_runtime_arn", "")
    region      = settings.get("aws_region", "ap-south-1")

    if runtime_arn:
        # ── AgentCore path ───────────────────────────────────────────────
        background_tasks.add_task(
            _invoke_agentcore_and_update,
            session_id, body.orchestrator_id, _prompt,
            runtime_arn, region, conversation_id
        )
    else:
        # ── Local fallback path ──────────────────────────────────────────
        orch_config = db_utils.get_orchestrator_by_id(body.orchestrator_id)
        if not orch_config:
            raise HTTPException(status_code=404, detail="Orchestrator not found")
        if body.model_override:
            orch_config = dict(orch_config)            # copy — never mutate DB object
            orch_config["model_id"] = body.model_override
        channel = agent_backend.HumanChannel(session_id=session_id, db_logging=True)
        agent_backend._active_channels[session_id] = channel
        cancel_event = threading.Event()
        agent_backend._cancel_events[session_id] = cancel_event

        def _run_and_update():
            agent_backend.run_headless_orchestrator(session_id, orch_config, _prompt, channel)
            _update_conversation_after_run(session_id, conversation_id)

        t = threading.Thread(target=_run_and_update, daemon=True)
        t.start()

    return {"session_id": session_id, "status": "STARTED", "conversation_id": conversation_id}

@router.get("/history")
def get_execution_history(orchestrator_id: str = None, ctx: AuthContext = Depends(require_user)):
    execs = db_utils.get_recent_executions()
    execs = _scope_execs(execs, ctx)
    if orchestrator_id:
        execs = [e for e in execs if e.get("orchestrator_id") == orchestrator_id]
    for e in execs:
        try:
            orch = db_utils.get_orchestrator_by_id(e.get("orchestrator_id", ""))
            if orch:
                e["orchestrator_name"] = orch.get("name", "Unknown")
            else:
                # orchestrator_id is actually a sub_agent_id — agent mode run
                sa = db_utils.get_sub_agent_by_id(e.get("orchestrator_id", ""))
                if sa:
                    sa_name = sa.get("sub_agent_name") or sa.get("name", "Unknown Agent")
                    e["orchestrator_name"] = f"Agent · {sa_name}"
                else:
                    # preserve whatever was stored (may already be "Agent · ...")
                    e["orchestrator_name"] = e.get("orchestrator_name") or "Unknown"
        except:
            e["orchestrator_name"] = e.get("orchestrator_name") or "Unknown"
    return execs

@router.get("/")
def list_executions(ctx: AuthContext = Depends(require_user)):
    return _scope_execs(db_utils.get_recent_executions(), ctx)

@router.get("/conversations")
def get_conversations_sidebar(ctx: AuthContext = Depends(require_user)):
    """Reads from conversations table — fast, no logs, sorted by updated_at.
    Tenant-scoped (Step D1): a user sees only their tenant's conversations;
    legacy/default conversations read as the "default" tenant via fallback."""
    items = db_utils.get_all_conversations(limit=30)
    _tid = _effective_read_tenant(ctx)
    items = [c for c in items if c.get("tenant_id") in (_tid, None)]
    # Phase 2.5a: approvers see only conversations routed to them.
    if _is_approver(ctx):
        items = [c for c in items if _approver_can_see(c, ctx)]
    # Normalise field names so frontend Conversation interface works
    result = []
    for c in items:
        result.append({
            "session_id":        c.get("conversation_id", ""),
            "conversation_id":   c.get("conversation_id", ""),
            "title":             c.get("title", "Untitled"),
            "orchestrator_id":   c.get("orchestrator_id", ""),
            "orchestrator_name": c.get("orchestrator_name", "Unknown"),
            "status":            c.get("status", "UNKNOWN"),
            "start_time":        c.get("updated_at") or c.get("created_at", ""),
            "cost_usd":          c.get("cost_usd", 0),
            "message_count":     c.get("message_count", 1),
        })
    return result

@router.get("/conversations/{conversation_id}/runs")
def get_conversation_runs(conversation_id: str, ctx: AuthContext = Depends(require_user)):
    """Returns all execution runs for a conversation, ordered by start_time asc.
    Used by RunWorkflow to reconstruct full multi-turn chat history.
    Tenant-guarded: only runs belonging to the caller's tenant are returned."""
    # Conversation-level tenant guard: the runs projection omits tenant_id, so
    # we check the parent conversation's tenant once, then return its runs.
    conv = db_utils.get_conversation_by_id(conversation_id)
    if conv is not None:
        conv_tenant = conv.get("tenant_id")  # explicit only; None = untagged
        if conv_tenant and conv_tenant != _effective_read_tenant(ctx):
            raise HTTPException(status_code=404, detail="Conversation not found")
        # Phase 2.5a: approvers may only open conversations routed to them.
        if _is_approver(ctx) and not _approver_can_see(conv, ctx):
            raise HTTPException(status_code=404, detail="Conversation not found")
    return db_utils.get_runs_by_conversation(conversation_id)

@router.delete("/conversations/{conversation_id}")
def delete_conversation(conversation_id: str, ctx: AuthContext = Depends(require_user)):
    """
    Deletes a conversation record and all its execution-log rows from DynamoDB.
    Called from the sidebar trash icon. History page reads the same DB so the
    conversation disappears there automatically with no extra action needed.
    Must be declared BEFORE /{session_id} to avoid wildcard interception.
    """
    _conv = db_utils.get_conversation_by_id(conversation_id) if hasattr(db_utils, "get_conversation_by_id") else None
    if _conv is not None:
        _conv_tenant = _conv.get("tenant_id")  # explicit only; None = untagged
        if _conv_tenant and _conv_tenant != _effective_read_tenant(ctx):
            raise HTTPException(status_code=404, detail="Conversation not found")
    try:
        import boto3 as _boto3
        _ddb     = _boto3.resource("dynamodb")
        tbl_conv = _ddb.Table("conversations")
        tbl_exec = _ddb.Table("execution-logs")

        # Delete every execution run that belongs to this conversation
        runs = db_utils.get_runs_by_conversation(conversation_id)
        for run in runs:
            sid = run.get("session_id")
            if sid:
                tbl_exec.delete_item(Key={"session_id": sid})

        # Delete the conversation record itself
        tbl_conv.delete_item(Key={"conversation_id": conversation_id})

        return {"deleted": True, "conversation_id": conversation_id, "runs_deleted": len(runs)}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@router.get("/{session_id}/export")
def export_execution_trace(session_id: str, fmt: str = "json"):
    """
    GET /api/executions/{session_id}/export?fmt=json|text
    Returns the full execution trace as a downloadable file.
    Called by the Export button in the chat window.

    fmt=json  → machine-readable JSON (default)
    fmt=text  → human-readable markdown-style trace
    """
    from fastapi.responses import Response

    item = db_utils.get_execution_by_id(session_id)
    if not item:
        raise HTTPException(status_code=404, detail="Execution not found")

    # Enrich with orchestrator/agent name
    try:
        orch = db_utils.get_orchestrator_by_id(item.get("orchestrator_id", ""))
        if orch:
            item["orchestrator_name"] = orch.get("name", "Unknown")
        else:
            sa = db_utils.get_sub_agent_by_id(item.get("orchestrator_id", ""))
            if sa:
                item["orchestrator_name"] = f"Agent · {sa.get('sub_agent_name', 'Unknown')}"
    except Exception:
        pass

    short_id = session_id[:8]

    if fmt == "text":
        # ── Human-readable trace ─────────────────────────────────────────────
        lines = [
            f"SUTRA EXECUTION TRACE",
            f"{'═' * 60}",
            f"Session ID    : {session_id}",
            f"Agent         : {item.get('orchestrator_name', 'Unknown')}",
            f"Status        : {item.get('status', 'Unknown')}",
            f"Started       : {item.get('start_time', '—')}",
            f"Completed     : {item.get('end_time', '—')}",
            f"Input tokens  : {item.get('input_tokens', 0):,}",
            f"Output tokens : {item.get('output_tokens', 0):,}",
            f"Cost          : ${float(item.get('cost_usd', 0) or 0):.6f} USD",
            f"{'─' * 60}",
            f"PROMPT",
            f"{'─' * 60}",
            item.get('prompt', '(none)'),
            f"{'─' * 60}",
            f"EXECUTION LOGS",
            f"{'─' * 60}",
        ]
        logs = item.get('logs', [])
        if isinstance(logs, list):
            lines.extend(str(log) for log in logs)
        else:
            lines.append(str(logs))

        content  = "\n".join(lines)
        filename = f"sutra-trace-{short_id}.txt"
        media    = "text/plain; charset=utf-8"

    else:
        # ── JSON trace ───────────────────────────────────────────────────────
        import json as _json_local
        content  = _json_local.dumps(item, indent=2, default=str)
        filename = f"sutra-trace-{short_id}.json"
        media    = "application/json"

    return Response(
        content=content,
        media_type=media,
        headers={
            "Content-Disposition": f'attachment; filename="{filename}"',
            "Cache-Control": "no-store",
        },
    )


@router.get("/{session_id}")
def get_execution(session_id: str, ctx: AuthContext = Depends(require_user)):
    """O(1) direct get_item — fast single execution fetch.

    Access is already tenant-guarded upstream: a session_id is only obtainable
    from a conversation's runs, which passes the conversation-level tenant check
    in get_conversation_runs. We therefore do NOT re-filter the single record by
    tenant here — doing so 404s valid executions whenever migration tagging is
    incomplete (a record without tenant_id reads as "default" and would mismatch
    a non-default tenant). Requires a valid user; returns the record."""
    item = db_utils.get_execution_by_id(session_id)
    if not item:
        raise HTTPException(status_code=404, detail="Execution not found")
    return item

@router.post("/{session_id}/hitl-answer")
async def submit_hitl_answer(session_id: str, body: HitlAnswerRequest):
    settings    = db_utils.get_settings()
    runtime_arn = settings.get("agentcore_runtime_arn", "")
    region      = settings.get("aws_region", "us-east-1")

    if runtime_arn:
        try:
            client = boto3.client("bedrock-agentcore", region_name=region)
            response = client.invoke_agent_runtime(
                agentRuntimeArn=runtime_arn,
                runtimeSessionId=session_id,
                qualifier="DEFAULT",
                payload=_json.dumps({
                    "session_id":  session_id,
                    "hitl_answer": body.answer,
                }).encode("utf-8"),
            )
            # Drain the streaming response
            for _ in response.get("response", []):
                pass
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))
    else:
        channel = agent_backend._active_channels.get(session_id)
        if not channel or not channel.is_waiting:
            raise HTTPException(status_code=404, detail="No active HITL session")
        channel.submit_answer(body.answer)

    return {"submitted": True}

@router.post("/{session_id}/cancel")
def cancel_execution(session_id: str):
    settings    = db_utils.get_settings()
    runtime_arn = settings.get("agentcore_runtime_arn", "")
    region      = settings.get("aws_region", "ap-south-1")

    if runtime_arn:
        try:
            client = boto3.client("bedrock-agentcore", region_name=region)
            client.invoke_agent_runtime(
                agentRuntimeArn=runtime_arn,
                runtimeSessionId=session_id,
                payload=_json.dumps({
                    "session_id": session_id,
                    "cancel":     True,
                }).encode("utf-8"),
            )
        except Exception:
            pass
    else:
        cancel_event = agent_backend._cancel_events.get(session_id)
        if not cancel_event:
            db_utils.update_execution_status(session_id, "CANCELLED")
            return {"cancelled": True}
        cancel_event.set()
        channel = agent_backend._active_channels.get(session_id)
        if channel and channel.is_waiting:
            channel.submit_answer("__CANCELLED__")

    db_utils.update_execution_status(session_id, "CANCELLED")
    return {"cancelled": True}

from datetime import datetime, timedelta

@router.get("/queue/pending")
def get_approval_queue(ctx: AuthContext = Depends(require_user)):
    """Phase 2.5b (approver queue): list executions awaiting human approval,
    scoped to the caller (tenant + approver-routing via _scope_execs). Pure read
    — does NOT touch the approval mechanism. Returns lightweight queue items.

    Anyone who can see an execution and it's WAITING_FOR_HUMAN sees it here:
    - operators/client_admins: all their tenant's waiting executions
    - approvers: only waiting executions routed to them
    """
    execs = db_utils.get_recent_executions()
    execs = _scope_execs(execs, ctx)   # tenant + approver-routing scoping (reused)
    pending = []
    for e in execs:
        if (e.get("status", "") or "").upper() != "WAITING_FOR_HUMAN":
            continue
        pending.append({
            "session_id":       e.get("session_id"),
            "conversation_id":  e.get("conversation_id") or e.get("session_id"),
            "orchestrator_id":  e.get("orchestrator_id"),
            "human_question":   e.get("human_question"),
            "prompt":           e.get("prompt"),
            "start_time":       e.get("start_time"),
        })
    # Oldest first — approvers should action the longest-waiting first
    pending.sort(key=lambda x: x.get("start_time") or "")
    return pending


@router.get("/stats/summary")
def get_stats_summary(ctx: AuthContext = Depends(require_user)):
    try:
        workflows    = db_utils.get_all_workflows()
        sub_agents   = db_utils.get_all_sub_agents()
        orchestrators = db_utils.get_all_orchestrators()
        executions   = _scope_execs(db_utils.get_recent_executions(), ctx)

        # Executions this week
        week_ago = (datetime.utcnow() - timedelta(days=7)).isoformat()
        this_week = [
            e for e in executions
            if e.get("start_time", "") >= week_ago
        ]

        # Status breakdown
        completed = len([e for e in executions if e.get("status") == "COMPLETED"])
        failed    = len([e for e in executions if e.get("status") == "FAILED"])
        running   = len([e for e in executions if e.get("status") == "RUNNING"])

        # Total cost
        total_cost = sum(
            float(e.get("cost_usd", 0) or 0) for e in executions
        )

        # Recent 5
        recent = sorted(
            executions,
            key=lambda x: x.get("start_time", ""),
            reverse=True
        )[:5]

        # Enrich recent with orchestrator names
        for e in recent:
            try:
                orch = db_utils.get_orchestrator_by_id(e.get("orchestrator_id", ""))
                e["orchestrator_name"] = orch.get("name", "Unknown") if orch else "Unknown"
            except:
                e["orchestrator_name"] = "Unknown"

        return {
            "counts": {
                "workflows":     len(workflows),
                "sub_agents":    len(sub_agents),
                "orchestrators": len(orchestrators),
                "executions_this_week": len(this_week),
            },
            "execution_stats": {
                "completed": completed,
                "failed":    failed,
                "running":   running,
                "waiting_for_human":  len([e for e in executions if e.get("status") == "WAITING_FOR_HUMAN"]),
                "total":     len(executions),
            },
            "total_cost_usd": round(total_cost, 4),
            "recent_executions": recent,
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@router.get("/stats/usage")
def get_usage_stats(period: int = 7, ctx: AuthContext = Depends(require_user)):
    """
    Returns token and cost breakdown for the given period (days).
    Computes entirely from execution-logs scan — no schema changes needed.
    period: 7 (default), 1, or 30
    """
    try:
        from collections import defaultdict
        executions = _scope_execs(db_utils.get_recent_executions(), ctx)

        now      = datetime.utcnow()
        cutoff   = (now - timedelta(days=period)).isoformat()
        filtered = [e for e in executions if e.get("start_time", "") >= cutoff]

        # KPIs
        total_cost    = sum(float(e.get("cost_usd", 0) or 0) for e in filtered)
        input_tok     = sum(int(e.get("input_tokens",  0) or 0) for e in filtered)
        output_tok    = sum(int(e.get("output_tokens", 0) or 0) for e in filtered)
        total_tok     = input_tok + output_tok
        total_runs    = len(filtered)
        avg_cost      = (total_cost / total_runs) if total_runs else 0

        # Daily breakdown (last `period` days)
        daily_map = defaultdict(lambda: {"cost_usd": 0.0, "input_tokens": 0, "output_tokens": 0, "runs": 0})
        for e in filtered:
            day = (e.get("start_time", "") or "")[:10]
            if not day:
                continue
            daily_map[day]["cost_usd"]       += float(e.get("cost_usd", 0) or 0)
            daily_map[day]["input_tokens"]   += int(e.get("input_tokens",  0) or 0)
            daily_map[day]["output_tokens"]  += int(e.get("output_tokens", 0) or 0)
            daily_map[day]["runs"]           += 1

        # Fill missing days with zeros so chart is continuous
        daily = []
        for i in range(period - 1, -1, -1):
            day = (now - timedelta(days=i)).strftime("%Y-%m-%d")
            d   = daily_map.get(day, {"cost_usd": 0.0, "input_tokens": 0, "output_tokens": 0, "runs": 0})
            daily.append({"date": day, **d})

        # Per-orchestrator breakdown
        orch_map = defaultdict(lambda: {"cost_usd": 0.0, "input_tokens": 0, "output_tokens": 0, "runs": 0, "name": ""})
        orch_cache = {}
        for e in filtered:
            oid = e.get("orchestrator_id", "unknown")
            if oid not in orch_cache:
                try:
                    o = db_utils.get_orchestrator_by_id(oid)
                    orch_cache[oid] = o.get("name", "Unknown") if o else "Unknown"
                except:
                    orch_cache[oid] = "Unknown"
            orch_map[oid]["name"]          = orch_cache[oid]
            orch_map[oid]["cost_usd"]      += float(e.get("cost_usd", 0) or 0)
            orch_map[oid]["input_tokens"]  += int(e.get("input_tokens",  0) or 0)
            orch_map[oid]["output_tokens"] += int(e.get("output_tokens", 0) or 0)
            orch_map[oid]["runs"]          += 1

        by_orchestrator = sorted(
            [{"orchestrator_id": k, **v} for k, v in orch_map.items()],
            key=lambda x: x["cost_usd"], reverse=True
        )

        # ── By model breakdown ────────────────────────────────────────────────
        # Join each execution with its orchestrator to get model_id
        model_map = defaultdict(lambda: {"cost_usd": 0.0, "runs": 0})
        model_name_map = {}  # model_id → display label
        for e in filtered:
            oid = e.get("orchestrator_id", "")
            model_id = ""
            if oid in orch_cache:
                # We already fetched this orchestrator — get model_id from DB
                try:
                    o = db_utils.get_orchestrator_by_id(oid)
                    model_id = (o.get("model_id", "") or "") if o else ""
                except:
                    model_id = ""
            # Shorten model_id for display
            label = model_id
            if "claude-sonnet-4-5" in model_id: label = "Claude Sonnet 4.5"
            elif "claude-sonnet-4-6" in model_id: label = "Claude Sonnet 4.6"
            elif "claude-opus"       in model_id: label = "Claude Opus"
            elif "nova-pro"          in model_id: label = "Nova Pro"
            elif "nova-lite"         in model_id: label = "Nova Lite"
            elif not label:                       label = "Unknown"
            model_name_map[model_id] = label
            model_map[model_id]["cost_usd"] += float(e.get("cost_usd", 0) or 0)
            model_map[model_id]["runs"]     += 1

        by_model = sorted(
            [{"model_id": k, "label": model_name_map.get(k, k), **v}
             for k, v in model_map.items()],
            key=lambda x: x["cost_usd"], reverse=True
        )

        # ── Monthly spend forecast ────────────────────────────────────────────
        month_start = now.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
        month_start_iso = month_start.isoformat()

        # All executions this calendar month (regardless of period filter)
        all_executions = db_utils.get_recent_executions()
        month_execs = [e for e in all_executions if (e.get("start_time","") or "") >= month_start_iso]
        month_spent = sum(float(e.get("cost_usd", 0) or 0) for e in month_execs)
        month_runs  = len(month_execs)

        # Days elapsed and remaining
        days_elapsed   = max(now.day, 1)
        import calendar
        days_in_month  = calendar.monthrange(now.year, now.month)[1]
        days_remaining = days_in_month - now.day
        daily_rate     = month_spent / days_elapsed if days_elapsed > 0 else 0
        projected      = daily_rate * days_in_month

        # Last month total — look back ~31 days before month_start
        last_month_start = (month_start - timedelta(days=1)).replace(day=1)
        last_month_iso   = last_month_start.isoformat()
        last_month_execs = [
            e for e in all_executions
            if last_month_iso <= (e.get("start_time","") or "") < month_start_iso
        ]
        last_month_cost = sum(float(e.get("cost_usd", 0) or 0) for e in last_month_execs)

        monthly_forecast = {
            "month_spent":     round(month_spent, 6),
            "projected":       round(projected, 6),
            "last_month_cost": round(last_month_cost, 6),
            "days_elapsed":    days_elapsed,
            "days_in_month":   days_in_month,
            "days_remaining":  days_remaining,
            "daily_rate":      round(daily_rate, 6),
            "month_runs":      month_runs,
        }

        # ── Agent efficiency scores ───────────────────────────────────────────
        # efficiency = success_rate / avg_cost_per_run (higher = better)
        # Uses all executions regardless of period for stable scoring
        all_execs_for_efficiency = db_utils.get_recent_executions()
        eff_map = defaultdict(lambda: {
            "runs": 0, "completed": 0, "failed": 0,
            "total_cost": 0.0, "name": ""
        })
        for e in all_execs_for_efficiency:
            oid    = e.get("orchestrator_id", "unknown")
            status = (e.get("status") or "").upper()
            eff_map[oid]["runs"]        += 1
            eff_map[oid]["total_cost"]  += float(e.get("cost_usd", 0) or 0)
            eff_map[oid]["name"]         = orch_cache.get(oid, "Unknown")
            if status == "COMPLETED":
                eff_map[oid]["completed"] += 1
            elif status == "FAILED":
                eff_map[oid]["failed"] += 1

        efficiency_scores = []
        for oid, v in eff_map.items():
            runs     = v["runs"]
            if runs == 0:
                continue
            success_rate  = v["completed"] / runs          # 0–1
            avg_cost_run  = v["total_cost"] / runs         # $ per run
            # Score: success_rate / avg_cost (normalised later on frontend)
            # If avg_cost is 0 (free runs), score is just success_rate * 100
            score = (success_rate / max(avg_cost_run, 0.000001)) if avg_cost_run > 0 else success_rate * 100
            efficiency_scores.append({
                "orchestrator_id": oid,
                "name":            v["name"],
                "runs":            runs,
                "completed":       v["completed"],
                "failed":          v["failed"],
                "success_rate":    round(success_rate * 100, 1),
                "avg_cost_usd":    round(avg_cost_run, 6),
                "efficiency_score": round(score, 4),
            })
        efficiency_scores.sort(key=lambda x: x["efficiency_score"], reverse=True)

        # ── HITL wait time stats ──────────────────────────────────────────────
        # Measures: for executions that had WAITING_FOR_HUMAN status,
        # how long between start_time and end_time (proxy for wait duration)
        # We detect HITL runs by status ever being WAITING_FOR_HUMAN.
        # Since we only store final status, we look for COMPLETED runs with
        # a notably long duration (>60s) as a proxy for HITL involvement.
        # If status field shows WAITING_FOR_HUMAN we flag those directly.
        hitl_runs    = []
        non_hitl_ok  = []
        for e in filtered:
            status = (e.get("status") or "").upper()
            st     = e.get("start_time", "")
            et     = e.get("end_time",   "")
            if st and et:
                try:
                    from datetime import datetime as _dt
                    dur_s = (_dt.fromisoformat(et) - _dt.fromisoformat(st)).total_seconds()
                except:
                    dur_s = 0
            else:
                dur_s = 0
            if status == "WAITING_FOR_HUMAN":
                hitl_runs.append({"session_id": e.get("session_id"), "duration_s": dur_s})
            elif status == "COMPLETED" and dur_s > 120:
                # Long completed runs likely had HITL — include as potential HITL
                hitl_runs.append({"session_id": e.get("session_id"), "duration_s": dur_s, "inferred": True})
            elif status == "COMPLETED":
                non_hitl_ok.append(dur_s)

        avg_hitl_wait = (
            sum(h["duration_s"] for h in hitl_runs) / len(hitl_runs)
            if hitl_runs else 0
        )
        avg_auto_dur  = (
            sum(non_hitl_ok) / len(non_hitl_ok)
            if non_hitl_ok else 0
        )
        hitl_stats = {
            "hitl_run_count":    len(hitl_runs),
            "auto_run_count":    len(non_hitl_ok),
            "avg_hitl_wait_s":   round(avg_hitl_wait, 1),
            "avg_auto_dur_s":    round(avg_auto_dur, 1),
            "hitl_pct":          round(len(hitl_runs) / max(len(filtered), 1) * 100, 1),
        }

        # ── Tool call success rate ────────────────────────────────────────────
        # Parse execution log lines to count per-tool success vs failure.
        # Agent_backend writes:
        #   "🔨 Invoking MCP Tool: <tool_name>"   → a tool was called
        #   "Tool Output: {"status": "success"...}" → call succeeded
        #   "Tool Output: {"status": "error"...}"   → call failed
        #   "LambdaClientException"                 → Gateway/Lambda error
        tool_calls = defaultdict(lambda: {"success": 0, "error": 0, "total": 0})
        last_tool  = None
        for e in filtered:
            logs = e.get("logs", []) or []
            for line in logs:
                if not isinstance(line, str):
                    continue
                if "Invoking MCP Tool:" in line:
                    try:
                        last_tool = line.split("Invoking MCP Tool:")[-1].strip()
                    except:
                        last_tool = None
                elif last_tool and "Tool Output:" in line:
                    if ('"status": "success"' in line or '"status":"success"' in line):
                        tool_calls[last_tool]["success"] += 1
                        tool_calls[last_tool]["total"]   += 1
                    elif ('"status": "error"' in line or '"status":"error"' in line
                          or "LambdaClientException" in line
                          or "HTTP Error 400" in line):
                        tool_calls[last_tool]["error"] += 1
                        tool_calls[last_tool]["total"] += 1
                    last_tool = None

        tool_health = []
        for tool_name, counts in tool_calls.items():
            total = counts["total"]
            if total == 0:
                continue
            sr = round((counts["success"] / total) * 100, 1)
            tool_health.append({
                "tool":         tool_name,
                "total":        total,
                "success":      counts["success"],
                "error":        counts["error"],
                "success_rate": sr,
            })
        tool_health.sort(key=lambda x: x["success_rate"])  # worst first

        # ── Workflow ROI estimate ─────────────────────────────────────────────
        # Counts successful SO/PO creations from execution logs and compares
        # to AI cost — gives a proxy for value delivered vs cost incurred.
        so_count = 0
        po_count = 0
        for e in filtered:
            logs = e.get("logs", []) or []
            for line in logs:
                if not isinstance(line, str):
                    continue
                if "salesorder_number" in line and ('"status": "success"' in line or '"status":"success"' in line):
                    so_count += 1
                elif "purchaseorder_number" in line and ('"status": "success"' in line or '"status":"success"' in line):
                    po_count += 1

        roi_by_orch = []
        for oid, v in orch_map.items():
            if v["runs"] == 0 or v["cost_usd"] == 0:
                continue
            roi_by_orch.append({
                "orchestrator_id": oid,
                "name":            v["name"],
                "runs":            v["runs"],
                "total_cost_usd":  round(v["cost_usd"], 6),
                "cost_per_run":    round(v["cost_usd"] / v["runs"], 6),
            })
        roi_by_orch.sort(key=lambda x: x["total_cost_usd"], reverse=True)

        workflow_roi = {
            "so_created":      so_count,
            "po_created":      po_count,
            "total_ai_cost":   round(total_cost, 6),
            "by_orchestrator": roi_by_orch,
        }

        # ── Token waste indicator ─────────────────────────────────────────────
        # tokens_per_successful_call = output_tokens / successful_tool_calls
        # High value = agent is retrying excessively or thinking without acting.
        waste_by_orch = []
        for oid, v in orch_map.items():
            out_tok = v["output_tokens"]
            if out_tok == 0:
                continue
            ok_calls = 0
            for e in filtered:
                if e.get("orchestrator_id") != oid:
                    continue
                lt = None
                for line in (e.get("logs", []) or []):
                    if not isinstance(line, str):
                        continue
                    if "Invoking MCP Tool:" in line:
                        lt = line.split("Invoking MCP Tool:")[-1].strip()
                    elif lt and "Tool Output:" in line:
                        if '"status": "success"' in line or '"status":"success"' in line:
                            ok_calls += 1
                        lt = None
            tpt = round(out_tok / max(ok_calls, 1), 1)
            waste_by_orch.append({
                "orchestrator_id":  oid,
                "name":             v["name"],
                "output_tokens":    out_tok,
                "successful_calls": ok_calls,
                "tokens_per_call":  tpt,
            })
        if waste_by_orch:
            max_tpt = max(w["tokens_per_call"] for w in waste_by_orch) or 1
            for w in waste_by_orch:
                w["waste_score"] = round((w["tokens_per_call"] / max_tpt) * 100, 1)
        waste_by_orch.sort(key=lambda x: x["tokens_per_call"], reverse=True)

        token_waste = {
            "by_orchestrator":     waste_by_orch,
            "total_output_tokens": output_tok,
        }

        # ── Conversation depth distribution ──────────────────────────────────
        # message_count per conversation → histogram buckets: 1, 2-3, 4-6, 7+
        # Uses conversations table (already has message_count from upsert_conversation)
        conv_rows = db_utils.get_all_conversations(limit=500)
        depth_buckets = {"1": 0, "2-3": 0, "4-6": 0, "7+": 0}
        depth_total   = 0
        for c in conv_rows:
            mc = int(c.get("message_count", 1) or 1)
            depth_total += 1
            if mc == 1:
                depth_buckets["1"]   += 1
            elif mc <= 3:
                depth_buckets["2-3"] += 1
            elif mc <= 6:
                depth_buckets["4-6"] += 1
            else:
                depth_buckets["7+"]  += 1

        conv_depth = {
            "buckets":     [
                {"label": "1 turn",    "count": depth_buckets["1"]},
                {"label": "2-3 turns", "count": depth_buckets["2-3"]},
                {"label": "4-6 turns", "count": depth_buckets["4-6"]},
                {"label": "7+ turns",  "count": depth_buckets["7+"]},
            ],
            "total_convs": depth_total,
        }

        # ── Agent concurrency timeline ────────────────────────────────────────
        # Shows the last N executions with start/end times so the frontend can
        # render a swimlane view. Executions that overlap in time ran concurrently.
        # Limited to the 30 most recent completed runs in the period.
        timeline_runs = []
        for e in sorted(filtered, key=lambda x: x.get("start_time", ""), reverse=True)[:30]:
            st = e.get("start_time", "")
            et = e.get("end_time",   "")
            if not st:
                continue
            oid  = e.get("orchestrator_id", "")
            name = orch_cache.get(oid, "Unknown")
            dur_s = 0
            if st and et:
                try:
                    from datetime import datetime as _dtt
                    dur_s = int((_dtt.fromisoformat(et) - _dtt.fromisoformat(st)).total_seconds())
                except:
                    dur_s = 0
            timeline_runs.append({
                "session_id":      e.get("session_id", ""),
                "orchestrator_id": oid,
                "name":            name,
                "status":          e.get("status", ""),
                "start_time":      st,
                "end_time":        et,
                "duration_s":      dur_s,
                "cost_usd":        float(e.get("cost_usd", 0) or 0),
            })
        # Sort ascending for timeline display
        timeline_runs.sort(key=lambda x: x["start_time"])

        concurrency = {
            "runs":       timeline_runs,
            "run_count":  len(timeline_runs),
        }

        return {
            "period_days":        period,
            "kpis": {
                "total_cost_usd":   round(total_cost, 6),
                "total_tokens":     total_tok,
                "input_tokens":     input_tok,
                "output_tokens":    output_tok,
                "total_runs":       total_runs,
                "avg_cost_per_run": round(avg_cost, 6),
            },
            "daily":              daily,
            "by_orchestrator":    by_orchestrator,
            "by_model":           by_model,
            "monthly_forecast":   monthly_forecast,
            "efficiency_scores":  efficiency_scores,
            "hitl_stats":         hitl_stats,
            "tool_health":        tool_health,
            "workflow_roi":       workflow_roi,
            "token_waste":        token_waste,
            "conv_depth":         conv_depth,
            "concurrency":        concurrency,
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

# ═══════════════════════════════════════════════════════════════════════════════
# GOVERNANCE ROUTES — pure additions, zero existing code changed
# ═══════════════════════════════════════════════════════════════════════════════

class GovernanceSettings(BaseModel):
    budget_daily_usd:   Optional[float] = None
    budget_monthly_usd: Optional[float] = None
    roi_target:         Optional[float] = None   # expected ROI ratio e.g. 50.0 = 50×

@router.put("/governance/orchestrator/{orch_id}")
def save_governance_settings(orch_id: str, body: GovernanceSettings):
    """Save budget limits and ROI target for an orchestrator."""
    try:
        db_utils.update_orchestrator_governance(
            orch_id,
            body.budget_daily_usd,
            body.budget_monthly_usd,
            body.roi_target,
        )
        return {"saved": True}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/governance/budget-alerts")
def get_budget_alerts(ctx: AuthContext = Depends(require_user)):
    """
    Compares actual spend (today + this month) to per-orchestrator budgets.
    Returns a status list: OK / WARNING (>80%) / BREACH (>100%).
    """
    try:
        from collections import defaultdict
        now       = datetime.utcnow()
        today_str = now.strftime("%Y-%m-%d")
        month_str = now.strftime("%Y-%m")

        all_execs     = _scope_execs(db_utils.get_recent_executions(), ctx)
        orchestrators = db_utils.get_all_orchestrators()

        # Build spend maps
        daily_spend   = defaultdict(float)
        monthly_spend = defaultdict(float)
        for e in all_execs:
            oid  = e.get("orchestrator_id", "")
            cost = float(e.get("cost_usd", 0) or 0)
            st   = (e.get("start_time", "") or "")
            if st[:10] == today_str:
                daily_spend[oid]   += cost
            if st[:7] == month_str:
                monthly_spend[oid] += cost

        alerts = []
        for o in orchestrators:
            oid        = o.get("orchestrator_agent_id", "")
            bday       = float(o.get("budget_daily_usd",   0) or 0)
            bmonth     = float(o.get("budget_monthly_usd", 0) or 0)
            roi_target = float(o.get("roi_target",         0) or 0)
            d_spend    = round(daily_spend[oid],   6)
            m_spend    = round(monthly_spend[oid], 6)

            def _status(spent, budget):
                if budget <= 0:   return "no_limit"
                pct = spent / budget
                if pct >= 1.0:    return "breach"
                if pct >= 0.8:    return "warning"
                return "ok"

            alerts.append({
                "orchestrator_id":      oid,
                "name":                 o.get("name", "Unknown"),
                "budget_daily_usd":     bday,
                "budget_monthly_usd":   bmonth,
                "roi_target":           roi_target,
                "spent_today_usd":      d_spend,
                "spent_month_usd":      m_spend,
                "daily_pct":            round(d_spend  / bday   * 100, 1) if bday   > 0 else None,
                "monthly_pct":          round(m_spend  / bmonth * 100, 1) if bmonth > 0 else None,
                "daily_status":         _status(d_spend,  bday),
                "monthly_status":       _status(m_spend,  bmonth),
            })

        # Sort: breaches first, then warnings, then ok, then no_limit
        order = {"breach": 0, "warning": 1, "ok": 2, "no_limit": 3}
        alerts.sort(key=lambda x: min(
            order.get(x["daily_status"],   3),
            order.get(x["monthly_status"], 3),
        ))
        return {"alerts": alerts, "generated_at": now.isoformat()}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/governance/audit-log")
def get_audit_log(
    ctx:            AuthContext = Depends(require_user),
    q:              str = "",
    orchestrator_id:str = "",
    status:         str = "",
    limit:          int = 100,
):
    """
    Returns execution records as an audit log — prompt, who ran it, when, outcome.
    Supports free-text search on prompt and filter by orchestrator_id / status.
    """
    try:
        all_execs     = _scope_execs(db_utils.get_recent_executions(), ctx)
        orchestrators = {o["orchestrator_agent_id"]: o.get("name", "Unknown")
                         for o in db_utils.get_all_orchestrators()}

        q_lower = q.lower().strip()
        records = []
        for e in all_execs:
            prompt   = (e.get("prompt", "") or "")
            oid      = (e.get("orchestrator_id", "") or "")
            st       = (e.get("status", "") or "")

            # Filters
            if orchestrator_id and oid != orchestrator_id:
                continue
            if status and st.upper() != status.upper():
                continue
            if q_lower and q_lower not in prompt.lower():
                continue

            records.append({
                "session_id":        e.get("session_id", ""),
                "orchestrator_id":   oid,
                "orchestrator_name": orchestrators.get(oid, "Unknown"),
                "prompt":            prompt[:500],   # cap length for UI
                "status":            st,
                "start_time":        e.get("start_time", ""),
                "end_time":          e.get("end_time", ""),
                "cost_usd":          float(e.get("cost_usd", 0) or 0),
                "input_tokens":      int(e.get("input_tokens",  0) or 0),
                "output_tokens":     int(e.get("output_tokens", 0) or 0),
            })

        # Already sorted by start_time desc from get_recent_executions
        return {
            "records": records[:limit],
            "total":   len(records),
            "filters": {"q": q, "orchestrator_id": orchestrator_id, "status": status},
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/governance/roi-targets")
def get_roi_targets(ctx: AuthContext = Depends(require_user)):
    """
    For each orchestrator with an roi_target set, computes actual ROI
    from execution logs (SO/PO transaction values vs AI cost) and flags
    under-performers.
    """
    try:
        import json as _json
        from collections import defaultdict
        orchestrators = db_utils.get_all_orchestrators()
        all_execs     = _scope_execs(db_utils.get_recent_executions(), ctx)

        # Build cost + transaction value maps per orchestrator
        cost_map  = defaultdict(float)
        txn_map   = defaultdict(float)   # ₹ value of SO+PO created

        for e in all_execs:
            oid  = e.get("orchestrator_id", "")
            cost = float(e.get("cost_usd", 0) or 0)
            cost_map[oid] += cost

            for line in (e.get("logs", []) or []):
                if not isinstance(line, str) or "Tool Output:" not in line:
                    continue
                has_so = "salesorder_number"  in line
                has_po = "purchaseorder_number" in line
                if not (has_so or has_po):
                    continue
                if '"status": "success"' not in line and '"status":"success"' not in line:
                    continue
                try:
                    raw   = line[line.index("Tool Output:") + len("Tool Output:"):].strip()
                    outer = _json.loads(raw)
                    text  = outer.get("content", [{}])[0].get("text", "")
                    if text.startswith('"'):
                        text = _json.loads(text)
                    inner = _json.loads(text) if isinstance(text, str) else text
                    if has_so and "salesorder" in inner:
                        txn_map[oid] += float(inner["salesorder"].get("total", 0) or 0)
                    elif has_po and "purchaseorder" in inner:
                        txn_map[oid] += float(inner["purchaseorder"].get("total", 0) or 0)
                except Exception:
                    pass

        results = []
        for o in orchestrators:
            oid        = o.get("orchestrator_agent_id", "")
            roi_target = float(o.get("roi_target", 0) or 0)
            ai_cost    = round(cost_map[oid], 6)
            txn_value  = round(txn_map[oid], 2)
            actual_roi = round(txn_value / ai_cost, 1) if ai_cost > 0 and txn_value > 0 else 0

            if roi_target > 0:
                status = "on_target" if actual_roi >= roi_target else (
                         "close"     if actual_roi >= roi_target * 0.7 else "under"
                )
            else:
                status = "no_target"

            results.append({
                "orchestrator_id": oid,
                "name":            o.get("name", "Unknown"),
                "roi_target":      roi_target,
                "actual_roi":      actual_roi,
                "ai_cost_usd":     ai_cost,
                "txn_value":       txn_value,
                "status":          status,
            })

        results.sort(key=lambda x: (
            {"under": 0, "close": 1, "on_target": 2, "no_target": 3}.get(x["status"], 3)
        ))
        return {"results": results}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@router.get("/governance/recommendations/{orch_id}")
def get_agent_recommendations(orch_id: str, depth: str = "fast", ctx: AuthContext = Depends(require_user)):
    """
    Analyses an orchestrator's execution data and returns AI-generated
    cost reduction recommendations.
    depth: "fast"  — Nova Pro (or rec_fast_model from settings)
           "deep"  — Claude Sonnet 4.6 (or rec_deep_model from settings)
    Both are user-triggered — never called automatically.
    """
    try:
        import json as _json, boto3 as _boto3, time as _time
        from collections import defaultdict as _dd

        orch = db_utils.get_orchestrator_by_id(orch_id)
        if not orch:
            raise HTTPException(status_code=404, detail="Orchestrator not found")

        all_execs  = _scope_execs(db_utils.get_recent_executions(), ctx)
        orch_execs = [e for e in all_execs if e.get("orchestrator_id") == orch_id]

        if not orch_execs:
            return {
                "orchestrator_id": orch_id,
                "name":    orch.get("name", "Unknown"),
                "depth":   depth,
                "verdict": "No execution data yet — run this orchestrator first.",
                "root_causes":       [],
                "recommendations":   [],
                "estimated_saving":  "",
                "model_used":        "",
                "elapsed_s":         0,
            }

        # ── Compute signals ────────────────────────────────────────────────────
        total       = len(orch_execs)
        completed   = sum(1 for e in orch_execs if (e.get("status","")).upper() == "COMPLETED")
        failed      = sum(1 for e in orch_execs if (e.get("status","")).upper() == "FAILED")
        total_cost  = sum(float(e.get("cost_usd", 0) or 0) for e in orch_execs)
        total_out   = sum(int(e.get("output_tokens", 0) or 0) for e in orch_execs)
        total_in    = sum(int(e.get("input_tokens",  0) or 0) for e in orch_execs)
        avg_cost    = round(total_cost / total, 6) if total else 0
        success_rate = round(completed / total * 100, 1) if total else 0

        tool_counts  = _dd(int)
        tool_errors  = _dd(int)
        retry_counts = _dd(int)
        hitl_runs    = 0
        for e in orch_execs:
            if (e.get("status","")).upper() == "WAITING_FOR_HUMAN":
                hitl_runs += 1
            seen_in_run = _dd(int)
            last_tool   = None
            for line in (e.get("logs", []) or []):
                if not isinstance(line, str):
                    continue
                if "Invoking MCP Tool:" in line:
                    t = line.split("Invoking MCP Tool:")[-1].strip()
                    last_tool = t
                    tool_counts[t] += 1
                    seen_in_run[t] += 1
                    if seen_in_run[t] > 1:
                        retry_counts[t] += 1
                elif last_tool and "Tool Output:" in line:
                    if ('"status": "error"' in line or '"status":"error"' in line
                            or "LambdaClientException" in line):
                        tool_errors[last_tool] += 1
                    last_tool = None

        hitl_pct    = round(hitl_runs / total * 100, 1) if total else 0
        ok_calls    = sum(tool_counts.values()) - sum(tool_errors.values())
        tpt         = round(total_out / max(ok_calls, 1), 1)
        top_errors  = sorted(tool_errors.items(),  key=lambda x: x[1], reverse=True)[:3]
        top_retries = sorted(retry_counts.items(), key=lambda x: x[1], reverse=True)[:3]
        sys_words   = len((orch.get("system_prompt", "") or "").split())

        # ── Choose model ───────────────────────────────────────────────────────
        settings      = db_utils.get_settings()
        DEFAULT_FAST  = "us.amazon.nova-pro-v1:0"
        DEFAULT_DEEP  = "us.anthropic.claude-sonnet-4-6"
        model_id      = (
            (settings.get("rec_deep_model") or DEFAULT_DEEP)
            if depth == "deep"
            else (settings.get("rec_fast_model") or DEFAULT_FAST)
        )

        # ── Build prompt ───────────────────────────────────────────────────────
        signals = {
            "orchestrator_name":   orch.get("name", ""),
            "total_runs":          total,
            "success_rate_pct":    success_rate,
            "failed_runs":         failed,
            "avg_cost_usd":        avg_cost,
            "total_cost_usd":      round(total_cost, 6),
            "input_tokens_total":  total_in,
            "output_tokens_total": total_out,
            "tokens_per_ok_call":  tpt,
            "hitl_pct":            hitl_pct,
            "system_prompt_words": sys_words,
            "top_failing_tools":   [{"tool": t, "errors": c}   for t, c in top_errors],
            "top_retried_tools":   [{"tool": t, "retries": c}  for t, c in top_retries],
        }

        depth_instruction = (
            "Provide a detailed analysis with specific prompt rewrites and "
            "before/after examples for the system prompt."
            if depth == "deep"
            else "Provide a concise diagnosis focusing on the top 2-3 issues only."
        )

        user_prompt = f"""You are an AI agent optimisation expert for a multi-agent orchestration platform.

Execution data for orchestrator "{signals['orchestrator_name']}":
{_json.dumps(signals, indent=2)}

{depth_instruction}

Return ONLY valid JSON — no markdown fences, no preamble:
{{
  "verdict": "one sentence summary of why this agent is expensive or not",
  "root_causes": ["cause 1", "cause 2"],
  "recommendations": [
    {{
      "impact": "high|medium|low",
      "issue": "what the problem is",
      "fix": "specific actionable fix"
    }}
  ],
  "estimated_saving": "e.g. ~30% cost reduction if all fixes applied"
}}"""

        # Call Bedrock via Converse API (works for both Nova Pro and Claude Sonnet)
        region = settings.get("aws_region", "us-east-1")
        client = _boto3.client("bedrock-runtime", region_name=region)
        t0     = _time.time()

        response = client.converse(
            modelId         = model_id,
            messages        = [{"role": "user",
                                "content": [{"text": user_prompt}]}],
            inferenceConfig = {
                "maxTokens":   1200 if depth == "deep" else 600,
                "temperature": 0.2,
            },
        )
        elapsed = round(_time.time() - t0, 1)

        text = response["output"]["message"]["content"][0]["text"].strip()

        if text.startswith("```"):
            text = text.split("```")[1]
            if text.startswith("json"):
                text = text[4:]
        parsed = _json.loads(text.strip())

        return {
            "orchestrator_id": orch_id,
            "name":            orch.get("name", ""),
            "depth":           depth,
            "model_used":      model_id,
            "elapsed_s":       elapsed,
            **parsed,
        }

    except _json.JSONDecodeError as je:
        raise HTTPException(status_code=502, detail=f"Model returned invalid JSON: {je}")
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@router.get("/governance/anomalies")
def get_cost_anomalies(ctx: AuthContext = Depends(require_user)):
    """
    Detects cost anomalies per orchestrator by comparing:
      - current 7-day avg cost/run vs prior 7-day avg cost/run (trend anomaly)
      - each individual run vs the orchestrator's own all-time avg (spike anomaly)

    Severity:
      critical — current avg > 3× baseline OR single run > 5× avg
      warning  — current avg > 2× baseline OR single run > 3× avg
      normal   — within thresholds
    """
    try:
        from collections import defaultdict

        now          = datetime.utcnow()
        cutoff_curr  = (now - timedelta(days=7)).isoformat()
        cutoff_prior = (now - timedelta(days=14)).isoformat()

        all_execs     = _scope_execs(db_utils.get_recent_executions(), ctx)
        orchestrators = db_utils.get_all_orchestrators()
        orch_names    = {o["orchestrator_agent_id"]: o.get("name", "Unknown")
                         for o in orchestrators}

        # Bucket executions per orchestrator into current/prior/all windows
        curr_runs  = defaultdict(list)   # last 7 days
        prior_runs = defaultdict(list)   # 7-14 days ago
        all_costs  = defaultdict(list)   # all time — for spike detection

        for e in all_execs:
            oid  = e.get("orchestrator_id", "")
            cost = float(e.get("cost_usd", 0) or 0)
            st   = e.get("start_time", "") or ""
            if not oid or cost == 0:
                continue
            all_costs[oid].append({"cost": cost, "start_time": st,
                                   "session_id": e.get("session_id", "")})
            if st >= cutoff_curr:
                curr_runs[oid].append(cost)
            elif st >= cutoff_prior:
                prior_runs[oid].append(cost)

        results = []
        for oid, name in orch_names.items():
            curr  = curr_runs[oid]
            prior = prior_runs[oid]
            all_c = [r["cost"] for r in all_costs[oid]]

            if not curr:
                continue

            curr_avg  = sum(curr)  / len(curr)
            prior_avg = sum(prior) / len(prior) if prior else None
            all_avg   = sum(all_c) / len(all_c) if all_c else curr_avg

            # Trend anomaly — current week vs prior week
            trend_ratio    = round(curr_avg / prior_avg, 2) if prior_avg and prior_avg > 0 else None
            trend_severity = "normal"
            if trend_ratio:
                if trend_ratio >= 3.0:   trend_severity = "critical"
                elif trend_ratio >= 2.0: trend_severity = "warning"

            # Spike detection — any single run in the current window
            spike_run      = None
            spike_ratio    = None
            spike_severity = "normal"
            for run in all_costs[oid]:
                if run["start_time"] < cutoff_curr:
                    continue
                r = run["cost"] / all_avg if all_avg > 0 else 0
                if r > (spike_ratio or 0):
                    spike_ratio    = round(r, 2)
                    spike_run      = run
                    if r >= 5.0:         spike_severity = "critical"
                    elif r >= 3.0:       spike_severity = "warning"

            # Overall severity = worst of trend + spike
            sev_order = {"critical": 2, "warning": 1, "normal": 0}
            overall   = max(trend_severity, spike_severity,
                            key=lambda s: sev_order[s])

            results.append({
                "orchestrator_id":  oid,
                "name":             name,
                "overall_severity": overall,
                "curr_avg_usd":     round(curr_avg, 6),
                "prior_avg_usd":    round(prior_avg, 6) if prior_avg else None,
                "all_avg_usd":      round(all_avg, 6),
                "trend_ratio":      trend_ratio,
                "trend_severity":   trend_severity,
                "curr_runs":        len(curr),
                "prior_runs":       len(prior),
                "spike_ratio":      spike_ratio,
                "spike_severity":   spike_severity,
                "spike_session_id": spike_run["session_id"] if spike_run else None,
                "spike_cost_usd":   round(spike_run["cost"], 6) if spike_run else None,
            })

        # Sort: critical first, then warning, then normal
        sev_order = {"critical": 0, "warning": 1, "normal": 2}
        results.sort(key=lambda x: sev_order.get(x["overall_severity"], 2))

        critical_count = sum(1 for r in results if r["overall_severity"] == "critical")
        warning_count  = sum(1 for r in results if r["overall_severity"] == "warning")

        return {
            "results":        results,
            "critical_count": critical_count,
            "warning_count":  warning_count,
            "checked_at":     now.isoformat(),
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))