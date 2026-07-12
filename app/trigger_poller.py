"""
trigger_poller.py — Background trigger polling engine.

Started as a daemon thread on FastAPI startup (main.py).
Polls active triggers every 60 seconds and fires the Router Agent
(or target orchestrator directly) when an event matches.

Phase 1:  Gmail polling (historyId-based), Schedule, Manual test-fire.
Phase 2:  Swap Gmail polling → Pub/Sub webhooks (only this file changes).

fire_trigger_manually() is also called by the triggers router for test-fire.
"""

import threading
import time
import uuid
import json
import os
from datetime import datetime

import db_utils_workflow_trigger_STABLE_1 as db_utils
import agent_backend_workflow_trigger_STABLE_1 as agent_backend

# ── Module-level state ────────────────────────────────────────────────────────
_poller_thread: threading.Thread = None
_stop_event = threading.Event()

POLL_CYCLE_SECS = 60   # how often the main loop checks all triggers


# ── Public API ────────────────────────────────────────────────────────────────

def start_poller():
    """Called from main.py @startup. Starts the background polling thread."""
    global _poller_thread
    _stop_event.clear()
    _poller_thread = threading.Thread(
        target=_poll_loop, daemon=True, name="TriggerPoller"
    )
    _poller_thread.start()
    print("✅ TriggerPoller started")


def stop_poller():
    """Called from main.py @shutdown."""
    _stop_event.set()
    if _poller_thread:
        _poller_thread.join(timeout=5)
    print("TriggerPoller stopped")


def fire_trigger_manually(trigger_id: str, override_prompt: str = None) -> dict:
    """
    Manually fires a trigger — used by the test-fire endpoint in triggers.py.
    Returns {"session_id": ..., "conversation_id": ..., "status": "STARTED"}
    or {"error": "..."} on failure.
    """
    trigger = db_utils.get_trigger_by_id(trigger_id)
    if not trigger:
        return {"error": "Trigger not found"}

    event_data = {
        "source":  "manual_test",
        "sender":  "test@sutra.local",
        "subject": "Manual test fire",
        "body":    override_prompt or "This is a manual test of the trigger. Run the configured workflow.",
        "date":    datetime.utcnow().isoformat(),
    }

    return _fire_trigger(trigger, event_data)


# ── Internal polling loop ─────────────────────────────────────────────────────

def _poll_loop():
    """Runs forever in daemon thread. Checks all active triggers every cycle."""
    while not _stop_event.is_set():
        try:
            triggers = db_utils.get_active_triggers()
            for trigger in triggers:
                if _stop_event.is_set():
                    break
                try:
                    _check_trigger(trigger)
                except Exception as e:
                    tid = trigger.get("trigger_id", "?")
                    print(f"TriggerPoller: error checking trigger {tid}: {e}")
        except Exception as e:
            print(f"TriggerPoller: poll loop error: {e}")

        _stop_event.wait(timeout=POLL_CYCLE_SECS)


def _check_trigger(trigger):
    """Dispatch to the correct checker based on trigger type."""
    print("✅ Check Trigger")
    trigger_type = trigger.get("type", "manual")
    if trigger_type == "gmail":
        _check_gmail_trigger(trigger)
    elif trigger_type == "schedule":
        _check_schedule_trigger(trigger)
    # "manual" triggers are only fired via test-fire endpoint — never polled


# ── Gmail trigger ─────────────────────────────────────────────────────────────

def _check_gmail_trigger(trigger):
    """
    Polls Gmail for new unread messages via the Gmail Lambda MCP.
    Discovers tool names dynamically — never hardcodes them.
    """
    print("✅ Check GMAIL Trigger")

    trigger_id = trigger["trigger_id"]
    config     = _parse_config(trigger.get("config", {}))
    gmail_cfg  = config.get("gmail", {})

    print(f"✅ trigger: {trigger}")
    print(f"✅ config: {config}")

    # poll_interval_mins: check top-level config first, then gmail sub-config, default 5
    poll_mins  = int(
        config.get("poll_interval_mins")
        or gmail_cfg.get("poll_interval_mins")
        or 5
    )

    print(f"✅ poll_mins: {poll_mins}")

    # Respect per-trigger poll interval — compare UTC to UTC always
    state       = db_utils.get_trigger_state(trigger_id)
    print("✅ trigger state: ", state)
    last_polled = state.get("last_polled_at", "")
    print("✅ trigger last_polled: ", last_polled)
    if last_polled:
        try:
            last_dt  = datetime.fromisoformat(last_polled.replace("Z", ""))
            now_utc  = datetime.utcnow()
            elapsed  = (now_utc - last_dt).total_seconds() / 60
            print(f"✅ elapsed since last poll: {elapsed:.1f} min (interval: {poll_mins} min)")
            if elapsed < poll_mins:
                print(f"✅ skipping poll — {elapsed:.1f}m < {poll_mins}m interval")
                return
        except Exception as e:
            print(f"TriggerPoller: elapsed calc error: {e} — proceeding with poll")

    try:
        # ── Build MCP client for gmail-tools Gateway target ───────────────
        mcp_servers  = db_utils.get_all_mcp_servers()
        gmail_server = next(
            (s for s in mcp_servers if s.get("target_prefix") == "gmail-tools"),
            None
        )
        if not gmail_server:
            print("TriggerPoller: gmail-tools MCP server not found in registry — skipping")
            return

        client = agent_backend.build_mcp_client(gmail_server)
        if not client:
            print("TriggerPoller: failed to build MCP client for gmail-tools — skipping")
            return

        query        = gmail_cfg.get("filter", "is:unread label:inbox")
        new_messages = []

        with client:
            # ── Step 1: discover actual tool names dynamically ────────────
            raw_tools   = list(client.list_tools_sync())
            tool_names  = [
                getattr(t, "tool_name", getattr(t, "name", ""))
                for t in raw_tools
            ]
            print(f"✅ Gmail tools available: {tool_names}")

            # Find search tool and get/read tool by keyword matching
            search_tool = next(
                (n for n in tool_names if "search" in n.lower()),
                None
            )
            get_tool = next(
                (n for n in tool_names
                 if any(k in n.lower() for k in ["get_email", "read_email", "get_message"])),
                None
            )
            mark_tool = next(
                (n for n in tool_names
                 if any(k in n.lower() for k in ["mark_as_read", "mark_read"])),
                None
            )
            print(f"✅ Using mark tool: {mark_tool}")

            if not search_tool:
                print(f"TriggerPoller: no search tool found in gmail-tools. Available: {tool_names}")
                return

            print(f"✅ Using search tool: {search_tool}")
            print(f"✅ Using get tool: {get_tool}")

            # ── Step 2: search for new emails ─────────────────────────────
            search_result = client.call_tool_sync(
                tool_use_id=f"call-{uuid.uuid4()}",
                name=search_tool,
                arguments={"query": query, "max_results": "5"}
            )
            print(f"✅ search_result raw type: {type(search_result)}")
            raw = ""
            if hasattr(search_result, "content"):
                for block in search_result.content:
                    if hasattr(block, "text"):
                        raw += block.text
            elif isinstance(search_result, dict):
                # Tool returned error dict or result dict directly
                content = search_result.get("content", [])
                for block in content:
                    if isinstance(block, dict):
                        raw += block.get("text", "")
                if search_result.get("status") == "error":
                    print(f"❌ search_emails tool error: {raw}")
                    return
            elif isinstance(search_result, str):
                raw = search_result

            print(f"\u2705 Gmail search result: {raw[:500]}")

            # ── Parse email list directly from JSON ───────────────────────
            # search_emails returns JSON array: [{id, subject, from, date, snippet}, ...]
            email_list = _parse_search_result_json(raw)
            print(f"\u2705 Found {len(email_list)} emails from search")

            # ── Fetch full body for each email ────────────────────────────
            for email_meta in email_list[:5]:
                msg_id = email_meta.get("id", "")
                if not msg_id:
                    continue
                body = email_meta.get("snippet", "")
                if get_tool:
                    try:
                        detail_result = client.call_tool_sync(
                            tool_use_id=f"call-{uuid.uuid4()}",
                            name=get_tool,
                            arguments={"message_id": msg_id}
                        )
                        detail_raw = ""
                        if hasattr(detail_result, "content"):
                            for block in detail_result.content:
                                if hasattr(block, "text"):
                                    detail_raw += block.text
                        elif isinstance(detail_result, dict):
                            for block in detail_result.get("content", []):
                                if isinstance(block, dict):
                                    detail_raw += block.get("text", "")
                        elif isinstance(detail_result, str):
                            detail_raw = detail_result
                        full_body = _extract_body_from_email_detail(detail_raw)
                        if full_body:
                            body = full_body
                    except Exception as e:
                        print(f"TriggerPoller: failed to fetch body for {msg_id}: {e}")
                new_messages.append({
                    "id":         msg_id,
                    "from":       email_meta.get("from", ""),
                    "subject":    email_meta.get("subject", ""),
                    "date":       email_meta.get("date", ""),
                    "body":       body,
                    "message_id": msg_id,   # passed to orchestrator for attachment intake
                })

                # Mark email as read immediately after processing
                # Must happen inside `with client:` block before connection closes
                if mark_tool and msg_id:
                    try:
                        client.call_tool_sync(
                            tool_use_id=f"call-{uuid.uuid4()}",
                            name=mark_tool,
                            arguments={"message_id": msg_id}
                        )
                        print(f"✅ Marked email {msg_id} as read")
                    except Exception as e:
                        print(f"TriggerPoller: failed to mark {msg_id} as read: {e}")

        # ── Save polling state ────────────────────────────────────────────
        db_utils.set_trigger_state(trigger_id, {
            "last_polled_at": datetime.utcnow().isoformat(),
        })

        print(f"✅ new messages found: {len(new_messages)}")

        for msg in new_messages:
            _fire_trigger(trigger, {
                "source":     "gmail",
                "sender":     msg.get("from", ""),
                "subject":    msg.get("subject", ""),
                "body":       msg.get("body", ""),
                "date":       msg.get("date", ""),
                "message_id": msg.get("message_id", msg.get("id", "")),
            })

    except Exception as e:
        print(f"TriggerPoller: Gmail check error for {trigger_id}: {e}")
        db_utils.update_trigger_last_fired(trigger_id, last_status="ERROR")


# ── Schedule trigger ──────────────────────────────────────────────────────────

def _check_schedule_trigger(trigger):
    """
    Simple daily/hourly schedule check.
    config.schedule.cron: "daily" or "0 9 * * *" style.
    Phase 1: only daily granularity — fires if >23h since last fire.
    """
    trigger_id      = trigger["trigger_id"]
    config          = _parse_config(trigger.get("config", {}))
    schedule_cfg    = config.get("schedule", {})
    cron_expr       = schedule_cfg.get("cron", "daily")

    state      = db_utils.get_trigger_state(trigger_id)
    last_fired = state.get("last_fired_at", "")

    if last_fired:
        try:
            hours_since = (datetime.utcnow() - datetime.fromisoformat(last_fired)).total_seconds() / 3600
            if hours_since < 23:
                return
        except Exception:
            pass

    prompt_template = trigger.get("prompt_template", "")
    _fire_trigger(trigger, {
        "source":    "schedule",
        "timestamp": datetime.utcnow().isoformat(),
        "subject":   f"Scheduled run: {trigger.get('name', 'trigger')}",
        "body":      "Scheduled trigger fired. Run the configured workflow.",
        "sender":    "scheduler@sutra.local",
    })

    db_utils.set_trigger_state(trigger_id, {
        "last_fired_at": datetime.utcnow().isoformat()
    })


# ── Core fire function ────────────────────────────────────────────────────────

def _fire_trigger(trigger, event_data: dict) -> dict:
    """
    Core function: fires the router agent (or orchestrator directly) for a trigger.
    Same code path regardless of trigger source (Gmail / schedule / manual test).

    Returns {"session_id": ..., "conversation_id": ..., "status": "STARTED"}
    or {"error": "..."} on failure.
    """
    trigger_id      = trigger["trigger_id"]
    trigger_name    = trigger.get("name", "Auto Trigger")
    router_agent_id = trigger.get("router_agent_id", "")
    target_orch_id  = trigger.get("target_orchestrator_id", "")
    prompt_template = trigger.get("prompt_template", "")
    # D2b: executions fired by a trigger inherit the trigger's tenant. The
    # trigger record was tenant-tagged during migration. None = untagged (safe).
    _trig_tenant    = trigger.get("tenant_id")
    # Phase 2.5a: resolve approver-routing from the orchestrator this trigger
    # runs (router agent or target orchestrator). Future executions of a tagged
    # orchestrator become visible to its approvers. None = no approver visibility.
    _route_orch     = target_orch_id or router_agent_id
    _approver_routing = db_utils.resolve_approver_routing(_route_orch) if _route_orch else None

    # ── Build prompt based on routing mode ───────────────────────────────────
    if router_agent_id:
        # Router Agent mode — pass raw event as JSON
        # Router Agent's system prompt handles all source-specific intelligence
        prompt = json.dumps(event_data, indent=2)
    else:
        # Direct orchestrator mode — template substitution required
        if not prompt_template:
            msg = (f"Trigger '{trigger_name}' has no prompt_template configured. "
                   f"A prompt template is required when no Router Agent is set.")
            print(f"TriggerPoller: {msg}")
            db_utils.update_trigger_last_fired(trigger_id, last_status="ERROR")
            return {"error": msg}
        prompt = _build_prompt(prompt_template, event_data)
    session_id      = str(uuid.uuid4())
    conversation_id = session_id
    title           = (event_data.get("subject") or f"[Auto] {trigger_name}")[:60]

    try:
        if router_agent_id:
            # ── Router Agent path ─────────────────────────────────────────
            router_config = db_utils.get_sub_agent_by_id(router_agent_id)
            if not router_config:
                msg = f"Router agent {router_agent_id} not found"
                print(f"TriggerPoller: {msg}")
                return {"error": msg}

            db_utils.create_async_execution(
                session_id, trigger_id, router_agent_id, prompt, conversation_id,
                tenant_id=_trig_tenant, visible_to_approvers=_approver_routing
            )
            db_utils.upsert_conversation(
                conversation_id=conversation_id,
                title=title,
                orchestrator_id=router_agent_id,
                orchestrator_name=f"Trigger · {trigger_name}",
                tenant_id=_trig_tenant,
                visible_to_approvers=_approver_routing,
            )

            channel = agent_backend.HumanChannel(session_id=session_id, db_logging=True)
            agent_backend._active_channels[session_id] = channel

            def _run_router():
                agent_backend.run_headless_router_agent(
                    session_id, router_config, prompt, channel
                )
                _update_conv(session_id, conversation_id)

            threading.Thread(target=_run_router, daemon=True).start()

        elif target_orch_id:
            # ── Direct orchestrator path (no router) ──────────────────────
            orch_config = db_utils.get_orchestrator_by_id(target_orch_id)
            if not orch_config:
                msg = f"Orchestrator {target_orch_id} not found"
                print(f"TriggerPoller: {msg}")
                return {"error": msg}

            db_utils.create_async_execution(
                session_id, trigger_id, target_orch_id, prompt, conversation_id,
                tenant_id=_trig_tenant, visible_to_approvers=_approver_routing
            )
            db_utils.upsert_conversation(
                conversation_id=conversation_id,
                title=title,
                orchestrator_id=target_orch_id,
                orchestrator_name=f"Trigger · {trigger_name}",
                tenant_id=_trig_tenant,
                visible_to_approvers=_approver_routing,
            )

            channel = agent_backend.HumanChannel(session_id=session_id, db_logging=True)
            agent_backend._active_channels[session_id] = channel

            def _run_orch():
                agent_backend.run_headless_orchestrator(
                    session_id, orch_config, prompt, channel
                )
                _update_conv(session_id, conversation_id)

            threading.Thread(target=_run_orch, daemon=True).start()

        else:
            msg = f"Trigger {trigger_id} has no router_agent_id or target_orchestrator_id"
            print(f"TriggerPoller: {msg}")
            return {"error": msg}

        db_utils.update_trigger_last_fired(trigger_id, last_status="OK")
        print(f"✅ TriggerPoller: fired '{trigger_name}' → session {session_id}")
        return {"session_id": session_id, "conversation_id": conversation_id, "status": "STARTED"}

    except Exception as e:
        err = str(e)
        print(f"❌ TriggerPoller: failed to fire trigger {trigger_id}: {err}")
        db_utils.update_trigger_last_fired(trigger_id, last_status="ERROR")
        return {"error": err}


# ── Helpers ───────────────────────────────────────────────────────────────────

def _build_prompt(template: str, event_data: dict) -> str:
    """
    Pure {{variable}} substitution — zero hardcoding, works for any event source
    (Gmail, GitHub, Slack, WhatsApp, schedule, webhook).

    Only called in direct-orchestrator mode (no Router Agent).
    Router Agent mode passes raw event_data JSON directly — no template needed.

    If template is empty this should never be called (caller validates first).
    Falls back to raw JSON so nothing is silently lost.
    """
    if not template:
        # Fallback — should not reach here in normal flow (caller checks first)
        return json.dumps(event_data, indent=2)

    result = template
    for key, value in event_data.items():
        result = result.replace(f"{{{{{key}}}}}", str(value))
    return result


def _parse_config(config) -> dict:
    """Safely parse trigger config — may be dict or JSON string."""
    if isinstance(config, dict):
        return config
    if isinstance(config, str):
        try:
            return json.loads(config)
        except Exception:
            pass
    return {}


def _update_conv(session_id: str, conversation_id: str):
    """Poll final status and update conversations table."""
    time.sleep(2)
    try:
        item = db_utils.get_execution_by_id(session_id)
        if item and conversation_id:
            db_utils.update_conversation_status(
                conversation_id, item.get("status", "COMPLETED")
            )
    except Exception as e:
        print(f"TriggerPoller: _update_conv error: {e}")


# ── Gmail MCP result parsers ──────────────────────────────────────────────────

def _parse_search_result_json(raw: str) -> list:
    """
    Parse gmail search_emails tool result.
    Handles single-encoded JSON array, double-encoded JSON string,
    and wrapped objects like {"emails": [...]}.
    """
    if not raw or not raw.strip():
        return []

    def _extract_list(data) -> list:
        """Recursively unwrap until we get a list of email dicts."""
        if isinstance(data, list):
            return data
        if isinstance(data, str):
            # Double-encoded — parse again
            try:
                return _extract_list(json.loads(data))
            except Exception:
                return []
        if isinstance(data, dict):
            for key in ("emails", "messages", "results", "items"):
                if key in data and isinstance(data[key], list):
                    return data[key]
        return []

    try:
        return _extract_list(json.loads(raw))
    except Exception as e:
        print(f"TriggerPoller: failed to parse search result as JSON: {e}")
        print(f"TriggerPoller: raw was: {raw[:300]}")
        return []


def _extract_body_from_email_detail(detail_text: str) -> str:
    """
    Extract body from read_email / get_email tool result.
    Tool returns either JSON or plain text with Body: field.
    """
    if not detail_text:
        return ""
    # Try JSON first
    try:
        data = json.loads(detail_text)
        if isinstance(data, dict):
            for key in ("body", "text", "content", "plain_text", "snippet"):
                if data.get(key):
                    val = data[key]
                    if len(val) > 2000:
                        val = val[:2000] + "\n... [truncated]"
                    return val
        if isinstance(data, list) and data:
            first = data[0]
            if isinstance(first, dict):
                for key in ("body", "text", "content", "snippet"):
                    if first.get(key):
                        return first[key][:2000]
    except Exception:
        pass
    # Plain text fallback — look for Body: label
    import re
    m = re.search(r'[Bb]ody[\s:]+(.+)', detail_text, re.DOTALL)
    if m:
        body = m.group(1).strip()
        return body[:2000] if len(body) > 2000 else body
    # Return as-is if short enough
    return detail_text[:2000] if detail_text else ""