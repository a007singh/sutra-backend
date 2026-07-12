"""
agent_performance.py
=====================
Operator-facing agent-performance aggregation (Dashboard Phase 1A).

Parses the per-execution `logs` array (already captured by agent_backend)
into per-agent and per-tool reliability metrics. PURELY ADDITIVE and
READ-ONLY: no schema changes, no writes, no modification of any existing
function. Reads the same execution records the existing stats endpoints use.

Mounted by main.py:
    from app.routers.agent_performance import router as agent_performance_router
    app.include_router(agent_performance_router)

Endpoint:
    GET /api/executions/stats/agent-performance?period=7

Log line markers parsed (written by agent_backend_workflow_trigger_STABLE_1):
    "🤖 Delegating to {agent}..."        -> agent invocation
    "🔨 Invoking MCP Tool: {tool}"        -> tool call start
    "🚀 Final Payload: {args}"            -> tool input (kwargs presence = fallback)
    "📦 Tool Output: {result}"            -> tool result (Error prefix = failure)
    "⚠️ Validation Error:"                -> tool validation failure
    "❌ **ERROR:**"                       -> run-level error
    "✅ **FINAL OUTPUT:**"                -> successful completion
"""

import sys
import os
import re
from collections import defaultdict
from datetime import datetime, timedelta

from fastapi import APIRouter, HTTPException, Depends

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../.."))
import db_utils_workflow_trigger_STABLE_1 as db_utils
from auth import require_user, AuthContext

router = APIRouter()


# ── Log-line markers ──────────────────────────────────────────────────────────

_RE_DELEGATE   = re.compile(r"Delegating to\s+(.+?)\.\.\.")
_RE_TOOL_CALL  = re.compile(r"Invoking MCP Tool:\s*([A-Za-z0-9_]+)")
_RE_PAYLOAD    = re.compile(r"Final Payload:\s*(.+)", re.DOTALL)
_RE_TOOL_OUT   = re.compile(r"Tool Output:\s*(.+)", re.DOTALL)

# Signals
_VALIDATION_ERROR  = "Validation Error"
_RUN_ERROR         = "**ERROR:**"
_FINAL_OUTPUT      = "**FINAL OUTPUT:**"
_ROUTER_OUTPUT     = "**ROUTER OUTPUT:**"


def _tool_output_failed(body: str) -> bool:
    """
    Decide if a 📦 Tool Output body represents a FAILURE.

    The gateway wraps every tool result as:
      {"status": "success"/"error", ..., "isError": false/true}

    IMPORTANT: do NOT substring-match the bare word "error" — the field
    name "isError" contains it, so naive matching flags every success.

    Failure is determined by, in priority order:
      1. "isError": true                       -> gateway/tool hard failure
      2. ValidationException / "status":"error" -> gateway rejected the call
      3. output begins with "Error executing tool:" or "Error:"  (mcp_wrapper)
      4. inner content carries a real error payload: {"error": "<non-empty>"}
         (e.g. Zoho HTTP 400 returned inside a status:success envelope)
    Otherwise the tool succeeded.
    """
    b = body.strip()
    low = b.lower()

    # 1. explicit gateway error flag
    if '"iserror": true' in low or '"iserror":true' in low:
        return True

    # 2. gateway-level validation / error status
    if "validationexception" in low:
        return True
    if '"status": "error"' in low or '"status":"error"' in low:
        return True

    # 3. mcp_wrapper explicit error strings (tool never returned structured data)
    if b.startswith("Error executing tool:") or b.startswith("Error:"):
        return True

    # 4. business error embedded in content text: {"error": "<something non-empty>"}
    #    Matches both {"error": "..."} and escaped \"error\": \"...\"
    #    but NOT "error": null / "error": "" / "error_count": 0
    if re.search(r'\\*"error\\*"\s*:\s*\\*"[^"\\]', b):
        return True

    return False


def _as_lines(logs) -> list[str]:
    """Normalise the logs field into a flat list of string lines."""
    if not logs:
        return []
    out = []
    seq = logs if isinstance(logs, list) else [logs]
    for entry in seq:
        s = str(entry)
        # A single log entry may contain embedded newlines (multi-line buffer)
        out.extend(s.split("\n"))
    return out


def _parse_execution_logs(lines: list[str]):
    """
    Walk a single execution's log lines and emit per-agent + per-tool events.

    Returns a dict:
      {
        "agents":  { agent_name: {"invocations": n} },
        "tools":   [ {agent, tool, success(bool), kwargs_fallback(bool)} ... ],
        "run_error": bool,
        "completed": bool,
      }
    """
    current_agent = "orchestrator"
    pending_tool  = None          # tool name awaiting its output
    pending_kwargs = False
    agents = defaultdict(lambda: {"invocations": 0})
    tools  = []
    run_error = False
    completed = False

    def _close_pending(success: bool):
        nonlocal pending_tool, pending_kwargs
        if pending_tool is not None:
            tools.append({
                "agent":           current_agent,
                "tool":            pending_tool,
                "success":         success,
                "kwargs_fallback": pending_kwargs,
            })
            pending_tool = None
            pending_kwargs = False

    for raw in lines:
        line = raw.strip()
        if not line:
            continue

        # Agent delegation
        m = _RE_DELEGATE.search(line)
        if m:
            # a new delegation closes any tool that never reported output
            _close_pending(success=False)
            current_agent = m.group(1).strip()
            agents[current_agent]["invocations"] += 1
            continue

        # Tool call start
        m = _RE_TOOL_CALL.search(line)
        if m:
            # starting a new tool closes a prior unfinished one as failure
            _close_pending(success=False)
            pending_tool = m.group(1).strip()
            pending_kwargs = False
            continue

        # Tool payload (detect kwargs fallback)
        m = _RE_PAYLOAD.search(line)
        if m and pending_tool is not None:
            payload = m.group(1)
            if "'kwargs'" in payload or '"kwargs"' in payload:
                pending_kwargs = True
            continue

        # Validation error => the pending tool failed
        if _VALIDATION_ERROR in line and pending_tool is not None:
            _close_pending(success=False)
            continue

        # Tool output => success unless the body is a real error
        m = _RE_TOOL_OUT.search(line)
        if m and pending_tool is not None:
            body = m.group(1)
            _close_pending(success=not _tool_output_failed(body))
            continue

        # Run-level error
        if _RUN_ERROR in line:
            run_error = True
            continue

        # Successful completion
        if _FINAL_OUTPUT in line or _ROUTER_OUTPUT in line:
            completed = True
            continue

    # Any tool still pending at end never reported output -> treat as failure
    _close_pending(success=False)

    return {
        "agents":    dict(agents),
        "tools":     tools,
        "run_error": run_error,
        "completed": completed,
    }


@router.get("/api/executions/stats/agent-performance")
def get_agent_performance(period: int = 7, ctx: AuthContext = Depends(require_user)):
    """
    Operator dashboard: per-agent and per-tool reliability over `period` days.

    Read-only. Computes entirely from the execution `logs` already stored.
    Never raises on a single bad record — bad rows are skipped.
    """
    try:
        # get_recent_executions projection EXCLUDES logs (kept lean for lists),
        # so we need full records. Pull recent, then fetch logs per session.
        recent = db_utils.get_recent_executions()

        now    = datetime.utcnow()
        cutoff = (now - timedelta(days=period)).isoformat()
        in_window = [e for e in recent if e.get("start_time", "") >= cutoff]

        # Per-agent accumulator
        agent_stats = defaultdict(lambda: {
            "invocations":     0,
            "tool_calls":      0,
            "tool_successes":  0,
            "tool_failures":   0,
            "kwargs_fallbacks": 0,
        })
        # Per-tool accumulator
        tool_stats = defaultdict(lambda: {
            "calls":     0,
            "successes": 0,
            "failures":  0,
            "kwargs_fallbacks": 0,
        })

        runs_parsed     = 0
        runs_completed  = 0
        runs_with_error = 0
        durations_sec   = []   # turnaround per run (start->end)

        for e in in_window:
            sid = e.get("session_id")
            if not sid:
                continue

            # Turnaround time (start -> end), computed from existing fields
            st = e.get("start_time", "")
            et = e.get("end_time", "")
            if st and et:
                try:
                    d = (datetime.fromisoformat(et) - datetime.fromisoformat(st)).total_seconds()
                    if d >= 0:
                        durations_sec.append(d)
                except Exception:
                    pass

            # Fetch the full record (with logs) for this session
            try:
                full = db_utils.get_execution_by_id(sid)
            except Exception:
                full = None
            if not full:
                continue

            lines  = _as_lines(full.get("logs"))
            if not lines:
                continue

            parsed = _parse_execution_logs(lines)
            runs_parsed += 1
            if parsed["completed"]:
                runs_completed += 1
            if parsed["run_error"]:
                runs_with_error += 1

            # Roll up agent invocations
            for agent_name, info in parsed["agents"].items():
                agent_stats[agent_name]["invocations"] += info.get("invocations", 0)

            # Roll up tool calls
            for t in parsed["tools"]:
                agent = t["agent"]
                tool  = t["tool"]
                ok    = t["success"]
                kf    = t["kwargs_fallback"]

                a = agent_stats[agent]
                a["tool_calls"] += 1
                a["tool_successes"] += 1 if ok else 0
                a["tool_failures"]  += 0 if ok else 1
                a["kwargs_fallbacks"] += 1 if kf else 0

                ts = tool_stats[tool]
                ts["calls"] += 1
                ts["successes"] += 1 if ok else 0
                ts["failures"]  += 0 if ok else 1
                ts["kwargs_fallbacks"] += 1 if kf else 0

        # ── Shape agent rows ──────────────────────────────────────────────────
        agents_out = []
        for name, s in agent_stats.items():
            calls = s["tool_calls"]
            succ  = s["tool_successes"]
            success_rate = round((succ / calls) * 100, 1) if calls else None
            # Health: green >=95%, amber 80-95%, red <80% (only if it has tool calls)
            if success_rate is None:
                health = "idle"
            elif success_rate >= 95:
                health = "healthy"
            elif success_rate >= 80:
                health = "warning"
            else:
                health = "critical"
            agents_out.append({
                "agent":            name,
                "invocations":      s["invocations"],
                "tool_calls":       calls,
                "tool_successes":   succ,
                "tool_failures":    s["tool_failures"],
                "kwargs_fallbacks": s["kwargs_fallbacks"],
                "success_rate":     success_rate,
                "health":           health,
            })
        agents_out.sort(key=lambda x: (x["tool_failures"], -(x["tool_calls"])), reverse=True)

        # ── Shape tool rows ───────────────────────────────────────────────────
        tools_out = []
        for name, s in tool_stats.items():
            calls = s["calls"]
            rate  = round((s["successes"] / calls) * 100, 1) if calls else None
            tools_out.append({
                "tool":             name,
                "calls":            calls,
                "successes":        s["successes"],
                "failures":         s["failures"],
                "kwargs_fallbacks": s["kwargs_fallbacks"],
                "success_rate":     rate,
            })
        tools_out.sort(key=lambda x: x["failures"], reverse=True)

        # ── Turnaround aggregates ─────────────────────────────────────────────
        durations_sec.sort()
        n = len(durations_sec)
        avg_turnaround = round(sum(durations_sec) / n, 1) if n else None
        median_turnaround = round(durations_sec[n // 2], 1) if n else None

        total_tool_calls   = sum(a["tool_calls"] for a in agents_out)
        total_failures     = sum(a["tool_failures"] for a in agents_out)
        total_kwargs       = sum(a["kwargs_fallbacks"] for a in agents_out)
        overall_tool_rate  = (round(((total_tool_calls - total_failures) / total_tool_calls) * 100, 1)
                              if total_tool_calls else None)

        return {
            "period_days":        period,
            "runs_parsed":        runs_parsed,
            "runs_completed":     runs_completed,
            "runs_with_error":    runs_with_error,
            "run_success_rate":   (round((runs_completed / runs_parsed) * 100, 1)
                                   if runs_parsed else None),
            "total_tool_calls":   total_tool_calls,
            "total_tool_failures": total_failures,
            "total_kwargs_fallbacks": total_kwargs,
            "overall_tool_success_rate": overall_tool_rate,
            "avg_turnaround_sec":    avg_turnaround,
            "median_turnaround_sec": median_turnaround,
            "agents":             agents_out,
            "tools":              tools_out,
            "checked_at":         now.isoformat(),
        }

    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))
