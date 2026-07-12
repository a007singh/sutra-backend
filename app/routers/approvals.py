"""
app/routers/approvals.py
─────────────────────────────────────────────────────────────────────────────
Multi-channel approval router for Sutra.

Design invariants:
  • ALWAYS resumes an existing session — never fires a new trigger.
  • Token IS the mapping key: UUID-v4 → session_id.
  • First-response-wins: atomic DynamoDB conditional write.
  • Token in POST body for action — never in URL — prevents log leakage.
  • WhatsApp route is a STUB: logs payload, does nothing.
    Activate: add WHATSAPP_APP_SECRET + Business API creds to .env.

Routes:
  GET  /api/approvals/respond/{token}   → HTML confirmation page (preview only)
  POST /api/approvals/respond           → consume token + resume session
  GET  /api/approvals/pending           → list pending tokens (admin/debug)
  POST /api/approvals/remind/{token}    → resend approval email
  DELETE /api/approvals/{token}         → manually expire a token
  POST /api/approvals/whatsapp-webhook  → WhatsApp Business API webhook (STUB)
"""

import json
import os
import time as _time
import urllib.request
from collections import defaultdict
from datetime import datetime

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import HTMLResponse, JSONResponse
from pydantic import BaseModel

import db_utils_workflow_trigger_STABLE_1 as db_utils

router = APIRouter()

# ── Rate limiter: max 5 attempts per IP per 60 seconds ───────────────────────
_rate_store: dict = defaultdict(list)

def _check_rate_limit(ip: str) -> bool:
    now    = _time.time()
    cutoff = now - 60
    hits   = [t for t in _rate_store[ip] if t > cutoff]
    hits.append(now)
    _rate_store[ip] = hits
    return len(hits) <= 5


# ── Internal session-resume helper ───────────────────────────────────────────
def _resume_session(session_id: str, answer: str) -> bool:
    """
    Resumes a waiting HITL session. Mirrors submit_hitl_answer() in executions.py
    exactly — same branching logic, same payload shape.

    AgentCore mode (agentcore_runtime_arn set in settings):
        Sends answer back to the remote AgentCore container via invoke_agent_runtime.
        The agent runs INSIDE AgentCore — FastAPI _active_channels is always empty
        in this mode. No HTTP round-trip to localhost; no deadlock; no module confusion.

    Local mode (no runtime_arn):
        Calls submit_answer() directly on the in-process HumanChannel via
        agent_backend._active_channels — same as what submit_hitl_answer does.
    """
    try:
        settings    = db_utils.get_settings()
        runtime_arn = settings.get("agentcore_runtime_arn", "")
        region      = settings.get("aws_region", "us-east-1")

        if runtime_arn:
            # ── AgentCore mode ────────────────────────────────────────────────
            import boto3 as _boto3
            client = _boto3.client("bedrock-agentcore", region_name=region)
            response = client.invoke_agent_runtime(
                agentRuntimeArn  = runtime_arn,
                runtimeSessionId = session_id,
                qualifier        = "DEFAULT",
                payload          = json.dumps({
                    "session_id":  session_id,
                    "hitl_answer": answer,        # same key as submit_hitl_answer
                }).encode("utf-8"),
            )
            for _ in response.get("response", []):  # drain streaming response
                pass
            print(f"   ✅ Session {session_id[:8]}... resumed via AgentCore HITL")
            return True

        else:
            # ── Local mode ────────────────────────────────────────────────────
            import sys as _sys
            mod = _sys.modules.get("agent_backend_workflow_trigger_STABLE_1")
            if mod:
                channel = mod._active_channels.get(session_id)
                if channel and channel.is_waiting:
                    channel.submit_answer(answer)
                    print(f"   ✅ Session {session_id[:8]}... resumed via local channel")
                    return True
            print(f"   ⚠️  Local mode: no active channel for {session_id[:8]}...")
            return False

    except Exception as e:
        print(f"_resume_session error: {e}")
        return False


# ── Confirmation page HTML ────────────────────────────────────────────────────
def _render_confirmation_page(record: dict) -> str:
    question   = record.get('question', 'Approval required')
    approver   = record.get('approver_email', '')
    token_val  = record['token']
    expires_raw = record.get('expires_at', '')
    expires_str = (expires_raw[:16].replace('T', ' ') + ' UTC') if expires_raw else 'Unknown'

    # Context table — only rendered if context field is non-empty JSON object
    context_html = ''
    ctx_raw = record.get('context', '{}')
    try:
        ctx = json.loads(ctx_raw) if isinstance(ctx_raw, str) else ctx_raw
        if ctx and isinstance(ctx, dict):
            rows = ''.join(
                f'<tr><td class="ctx-key">{k}</td>'
                f'<td class="ctx-val">{v}</td></tr>'
                for k, v in ctx.items()
            )
            context_html = f'<table class="ctx-table">{rows}</table>'
    except Exception:
        pass

    # Safely escape question for HTML
    safe_q = (question
              .replace('&', '&amp;')
              .replace('<', '&lt;')
              .replace('>', '&gt;'))

    return f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Sutra — Approval Required</title>
  <style>
    *, *::before, *::after {{ box-sizing: border-box; margin: 0; padding: 0; }}
    body {{
      font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif;
      background: #0f1117; color: #e2e8f0;
      min-height: 100vh; display: flex;
      align-items: center; justify-content: center; padding: 24px;
    }}
    .card {{
      background: #1e2130; border: 1px solid #2d3250;
      border-radius: 16px; max-width: 560px; width: 100%; padding: 40px;
    }}
    .logo {{ font-size: 22px; font-weight: 700; color: #6366f1; margin-bottom: 28px; }}
    h1 {{ font-size: 19px; font-weight: 600; color: #f8fafc; margin-bottom: 16px; }}
    .question {{
      background: #12141f; border-left: 4px solid #6366f1; border-radius: 8px;
      padding: 16px 18px; margin-bottom: 24px;
      font-size: 14px; line-height: 1.7; color: #cbd5e1; white-space: pre-wrap;
    }}
    .ctx-table {{
      width: 100%; border-collapse: collapse; margin-bottom: 24px; font-size: 13px;
    }}
    .ctx-table td {{ padding: 8px 12px; border-bottom: 1px solid #2d3250; }}
    .ctx-key {{ color: #94a3b8; width: 40%; }}
    .ctx-val {{ color: #e2e8f0; font-weight: 500; }}
    .ctx-table tr:last-child td {{ border-bottom: none; }}
    .meta {{ font-size: 13px; color: #64748b; margin-bottom: 32px; line-height: 1.6; }}
    .actions {{ display: flex; gap: 12px; }}
    button {{
      flex: 1; padding: 14px 20px; border: none; border-radius: 10px;
      font-size: 15px; font-weight: 600; cursor: pointer;
      transition: opacity .15s, transform .1s;
    }}
    button:hover:not(:disabled) {{ opacity: 0.88; transform: translateY(-1px); }}
    button:active:not(:disabled) {{ transform: translateY(0); }}
    .btn-approve {{ background: #22c55e; color: #fff; }}
    .btn-reject  {{ background: #ef4444; color: #fff; }}
    button:disabled {{ opacity: .45; cursor: not-allowed; }}
    .result {{
      margin-top: 20px; padding: 18px; border-radius: 10px;
      font-size: 15px; font-weight: 600; text-align: center;
      display: none;
    }}
    .result.ok  {{ background: #14532d; color: #86efac; border: 1px solid #22c55e44; }}
    .result.err {{ background: #7f1d1d; color: #fca5a5; border: 1px solid #ef444444; }}
  </style>
</head>
<body>
  <div class="card">
    <div class="logo">⚡ Sutra</div>
    <h1>Approval Required</h1>
    <div class="question">{safe_q}</div>
    {context_html}
    <div class="meta">
      Approver: {approver}<br>
      Link expires: {expires_str}
    </div>
    <div class="actions">
      <button class="btn-approve" onclick="respond('approve')">✅ Approve</button>
      <button class="btn-reject"  onclick="respond('reject')">❌ Reject</button>
    </div>
    <div class="result" id="result"></div>
  </div>

  <script>
    const TOKEN = "{token_val}";

    async function respond(action) {{
      document.querySelectorAll('button').forEach(b => b.disabled = true);
      const el = document.getElementById('result');

      try {{
        const res = await fetch('/api/approvals/respond', {{
          method: 'POST',
          headers: {{ 'Content-Type': 'application/json' }},
          body: JSON.stringify({{ token: TOKEN, response: action }})
        }});
        const data = await res.json();

        el.style.display = 'block';
        if (res.ok) {{
          el.className = 'result ok';
          el.textContent = action === 'approve'
            ? '✅ Approved — the workflow will continue.'
            : '❌ Rejected — the workflow has been notified.';
        }} else {{
          el.className = 'result err';
          el.textContent = data.detail || 'Something went wrong. Please try again.';
          document.querySelectorAll('button').forEach(b => b.disabled = false);
        }}
      }} catch (e) {{
        el.style.display = 'block';
        el.className = 'result err';
        el.textContent = 'Network error. Please try again.';
        document.querySelectorAll('button').forEach(b => b.disabled = false);
      }}
    }}
  </script>
</body>
</html>"""


def _error_page(message: str) -> str:
    return f"""<!DOCTYPE html>
<html lang="en"><head><meta charset="UTF-8"><title>Sutra</title>
<style>
  body{{font-family:sans-serif;background:#0f1117;color:#e2e8f0;
    display:flex;align-items:center;justify-content:center;min-height:100vh;padding:24px;}}
  .box{{background:#1e2130;padding:40px;border-radius:16px;text-align:center;
    max-width:400px;width:100%;border:1px solid #2d3250;}}
  h1{{color:#ef4444;margin-bottom:12px;font-size:20px;}}
  p{{color:#94a3b8;font-size:14px;line-height:1.6;}}
</style></head>
<body><div class="box">
  <div style="font-size:20px;font-weight:700;color:#6366f1;margin-bottom:20px;">⚡ Sutra</div>
  <h1>⚠️ Error</h1>
  <p>{message}</p>
</div></body></html>"""


def _already_responded_page(record: dict) -> str:
    resp  = record.get('response', 'responded')
    via   = record.get('responded_via', 'unknown channel')
    at    = (record.get('responded_at', '') or '')[:16].replace('T', ' ')
    color = '#22c55e' if resp == 'approve' else '#ef4444'
    label = 'APPROVED ✅' if resp == 'approve' else 'REJECTED ❌'
    return f"""<!DOCTYPE html>
<html lang="en"><head><meta charset="UTF-8"><title>Sutra</title>
<style>
  body{{font-family:sans-serif;background:#0f1117;color:#e2e8f0;
    display:flex;align-items:center;justify-content:center;min-height:100vh;padding:24px;}}
  .box{{background:#1e2130;padding:40px;border-radius:16px;text-align:center;
    max-width:400px;width:100%;border:1px solid #2d3250;}}
  h1{{color:{color};margin-bottom:12px;font-size:20px;}}
  p{{color:#94a3b8;font-size:14px;line-height:1.6;}}
</style></head>
<body><div class="box">
  <div style="font-size:20px;font-weight:700;color:#6366f1;margin-bottom:20px;">⚡ Sutra</div>
  <h1>{label}</h1>
  <p>This request was already {resp}d<br>via {via} at {at} UTC.</p>
</div></body></html>"""


# ═══════════════════════════════════════════════════════════════════════════════
# ROUTES
# ═══════════════════════════════════════════════════════════════════════════════

@router.get("/respond/{token}", response_class=HTMLResponse)
async def approval_confirmation_page(token: str, request: Request):
    """
    GET /api/approvals/respond/{token}

    Shows a styled HTML confirmation page.
    Token is in the URL path for this GET — this is safe because:
      • No action is taken here — this is a preview only.
      • The actual approve/reject action is POST /respond (token in body).
    """
    client_ip = request.client.host
    if not _check_rate_limit(client_ip):
        raise HTTPException(status_code=429, detail="Too many requests")

    record = db_utils.get_approval_token(token)
    if not record:
        return HTMLResponse(
            _error_page("Invalid or expired approval link. This link may have already been used."),
            status_code=404,
        )

    if record.get('status') != 'PENDING':
        return HTMLResponse(_already_responded_page(record), status_code=200)

    # Expiry check — DynamoDB TTL deletes the record eventually but may lag
    expires_at = record.get('expires_at', '')
    if expires_at and datetime.utcnow().isoformat() > expires_at:
        db_utils.expire_token(token)
        return HTMLResponse(
            _error_page("This approval link has expired (24-hour limit)."),
            status_code=410,
        )

    return HTMLResponse(_render_confirmation_page(record))


class ApprovalResponseBody(BaseModel):
    token: str
    response: str   # "approve" | "reject"


@router.post("/respond")
async def submit_approval(body: ApprovalResponseBody, request: Request):
    """
    POST /api/approvals/respond
    { "token": "...", "response": "approve" | "reject" }

    1. Rate-limit check
    2. Validate token exists + is PENDING + not expired
    3. Atomic consume (first-wins DynamoDB conditional write)
    4. Resume the waiting agent session
    """
    client_ip = request.client.host
    if not _check_rate_limit(client_ip):
        raise HTTPException(status_code=429, detail="Too many requests")

    if body.response not in ("approve", "reject"):
        raise HTTPException(status_code=400, detail="response must be 'approve' or 'reject'")

    record = db_utils.get_approval_token(body.token)
    if not record:
        raise HTTPException(status_code=404, detail="Invalid or expired token")

    if record.get('status') != 'PENDING':
        return JSONResponse(
            {"ok": False, "detail": "This request has already been responded to."},
            status_code=409,
        )

    expires_at = record.get('expires_at', '')
    if expires_at and datetime.utcnow().isoformat() > expires_at:
        db_utils.expire_token(body.token)
        raise HTTPException(status_code=410, detail="This approval link has expired.")

    # ── Atomic consume — first-wins ───────────────────────────────────────────
    approver_identity = record.get('approver_email', 'unknown')
    consumed = db_utils.consume_approval_token(
        token         = body.token,
        response      = body.response,
        responded_via = "email",
        responded_by  = approver_identity,
    )
    if not consumed:
        return JSONResponse(
            {"ok": False, "detail": "This request has already been responded to (concurrent)."},
            status_code=409,
        )

    # ── Resume the waiting agent session ─────────────────────────────────────
    session_id  = record['session_id']
    action_word = "APPROVED" if body.response == "approve" else "REJECTED"
    answer_text = f"{action_word} via email by {approver_identity}"

    ok = _resume_session(session_id, answer_text)
    if not ok:
        # Token is already consumed — log but don't error out.
        # The session may have timed out separately; the approval is still recorded.
        print(f"⚠️  Token consumed but resume call failed for session {session_id[:8]}...")

    return {"ok": True, "message": f"Response recorded: {body.response}"}


@router.get("/pending")
async def list_pending(session_id: str = None):
    """
    GET /api/approvals/pending?session_id=<id>
    Returns pending tokens for a session. session_id is required (full scan is expensive).
    """
    if not session_id:
        return {"tokens": [], "note": "Pass ?session_id=... to filter"}
    tokens = db_utils.get_pending_tokens_by_session(session_id)
    # Omit token value from list response — only expose for admin debugging
    safe = [{k: v for k, v in t.items() if k != 'token'} for t in tokens]
    return {"tokens": safe, "count": len(safe)}


@router.post("/remind/{token}")
async def resend_reminder(token: str):
    """
    POST /api/approvals/remind/{token}
    Resends the approval email for a still-pending token.
    """
    record = db_utils.get_approval_token(token)
    if not record:
        raise HTTPException(status_code=404, detail="Token not found")
    if record.get('status') != 'PENDING':
        raise HTTPException(status_code=409, detail="Token is no longer pending")

    try:
        # Import here to avoid module-level circular dependency
        from agent_backend_workflow_trigger_STABLE_1 import _send_approval_email
        _send_approval_email(
            to_email    = record['approver_email'],
            to_name     = record.get('approver_email', 'Approver'),
            token_value = token,
            question    = record.get('question', ''),
            expires_at  = record.get('expires_at', ''),
        )
        return {"ok": True, "message": "Reminder sent"}
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to send reminder: {e}")


@router.delete("/{token}")
async def expire_approval(token: str):
    """
    DELETE /api/approvals/{token}
    Manually cancels/expires a pending token.
    """
    record = db_utils.get_approval_token(token)
    if not record:
        raise HTTPException(status_code=404, detail="Token not found")
    ok = db_utils.expire_token(token)
    return {
        "ok": ok,
        "message": "Token expired" if ok else "Token was not in PENDING state",
    }


@router.post("/whatsapp-webhook")
async def whatsapp_webhook(request: Request):
    """
    POST /api/approvals/whatsapp-webhook
    ─────────────────────────────────────
    STUB — logs the payload, takes no action.

    To activate:
      1. Add WHATSAPP_APP_SECRET to .env
      2. Uncomment HMAC-SHA256 verification block below
      3. Implement phone-number matching + consume_approval_token call
      4. Register this URL in Meta / WhatsApp Business Dashboard
    ─────────────────────────────────────
    """
    # ── HMAC verification (uncomment when activating) ─────────────────────
    # app_secret = os.environ.get('WHATSAPP_APP_SECRET', '')
    # if app_secret:
    #     import hmac, hashlib
    #     sig_header = request.headers.get('X-Hub-Signature-256', '')
    #     body_bytes = await request.body()
    #     expected = 'sha256=' + hmac.new(
    #         app_secret.encode(), body_bytes, hashlib.sha256
    #     ).hexdigest()
    #     if not hmac.compare_digest(sig_header, expected):
    #         raise HTTPException(status_code=403, detail="Invalid signature")
    # ─────────────────────────────────────────────────────────────────────
    try:
        body = await request.json()
        print(f"📱 WhatsApp webhook received (STUB — no action taken):")
        print(f"   {json.dumps(body)[:300]}")
    except Exception:
        pass

    # WhatsApp requires 200 OK within 20 seconds — always return it
    return {"ok": True}