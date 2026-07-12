"""
eval_engine.py — Agent Evaluation Engine for Sutra.

Runs evaluation suites against orchestrators. Each test case:
  1. Posts a headless execution via the local API (reuses existing infrastructure)
  2. Auto-responds to any HITL questions using the test case's hitl_auto_response
  3. Scores output using deterministic checks + optional LLM-as-judge

Zero changes to agent_backend or any existing module.
"""

import json
import time
import uuid
import threading
import urllib.request
import urllib.error
import os
from datetime import datetime

import db_utils_workflow_trigger_STABLE_1 as db_utils

API_BASE    = "http://localhost:8009"
TEST_TIMEOUT = 300   # 5 minutes max per test case


# ── Public API ────────────────────────────────────────────────────────────────

def run_eval_suite_async(eval_run_id: str, orch_id: str, suite: dict) -> None:
    """
    Runs the full evaluation suite in a background thread.
    Called from the evaluations router — returns immediately.
    Results written to DynamoDB via update_eval_run.
    """
    t = threading.Thread(
        target=_run_suite_thread,
        args=(eval_run_id, orch_id, suite),
        daemon=True,
    )
    t.start()


# ── Internal runner ───────────────────────────────────────────────────────────

def _run_suite_thread(eval_run_id: str, orch_id: str, suite: dict) -> None:
    """Runs all test cases sequentially and writes final results."""
    test_cases   = suite.get('test_cases', [])
    results      = []
    pass_count   = 0
    fail_count   = 0

    print(f"\n🧪 Eval run {eval_run_id[:8]}... — {len(test_cases)} test cases")

    for tc in test_cases:
        print(f"\n   ▶ Running: {tc.get('name', 'Unnamed')}")
        result = _run_single_test(orch_id, tc)
        results.append(result)
        if result['status'] == 'PASS':
            pass_count += 1
        else:
            fail_count += 1
        print(f"   {'✅' if result['status']=='PASS' else '❌'} {result['status']}  score={result['score']}/10  {result.get('reason','')[:60]}")

    total     = len(test_cases)
    score     = round(pass_count / total, 3) if total else 0.0

    # Regression check — compare with last run
    prev_runs  = db_utils.get_eval_runs(orch_id)
    # Filter out current run (RUNNING)
    prev_done  = [r for r in prev_runs if r.get('status') == 'COMPLETED' and r.get('eval_run_id') != eval_run_id]
    regression = False
    if prev_done:
        prev_score = float(prev_done[0].get('score') or 0)
        if score < prev_score - 0.1:   # >10% drop = regression
            regression = True

    db_utils.update_eval_run(
        eval_run_id, 'COMPLETED', results,
        pass_count, fail_count, score, regression,
    )
    print(f"\n✅ Eval {eval_run_id[:8]}... done  {pass_count}/{total} passed  regression={regression}")


def _run_single_test(orch_id: str, tc: dict) -> dict:
    """
    Runs one test case:
    1. POST /api/executions/ with test prompt
    2. Monitor + auto-respond to HITL
    3. Wait for completion
    4. Score the output
    """
    tc_id          = tc.get('test_case_id', str(uuid.uuid4()))
    tc_name        = tc.get('name', 'Unnamed')
    input_prompt   = tc.get('input_prompt', '')
    auto_response  = tc.get('hitl_auto_response', 'yes')
    start_time     = time.time()
    session_id     = None

    try:
        # ── Fire execution ────────────────────────────────────────────────
        payload = json.dumps({
            "orchestrator_id": orch_id,
            "prompt":          input_prompt,
            "trigger_id":      "eval",
            "triggered_by":    "eval_engine",
        }).encode()

        req = urllib.request.Request(
            f"{API_BASE}/api/executions/",
            data=payload,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=15) as resp:
            data       = json.loads(resp.read())
            session_id = data.get("session_id", "")

        if not session_id:
            return _fail_result(tc_id, tc_name, "Execution start failed — no session_id returned")

        print(f"      session_id: {session_id[:12]}...")

        # ── Monitor: auto-respond to HITL, wait for completion ───────────
        stop_event = threading.Event()

        def _monitor():
            responded_questions = set()
            while not stop_event.is_set():
                time.sleep(1)
                record = _get_execution(session_id)
                if not record:
                    continue
                status = record.get('status', '')
                if status in ('COMPLETED', 'FAILED', 'CANCELLED'):
                    stop_event.set()
                    break
                q = record.get('human_question')
                if q and q not in responded_questions:
                    responded_questions.add(q)
                    _submit_hitl(session_id, auto_response)
                    print(f"      ↳ HITL auto-responded: '{auto_response}'")

        monitor_thread = threading.Thread(target=_monitor, daemon=True)
        monitor_thread.start()
        monitor_thread.join(timeout=TEST_TIMEOUT)
        stop_event.set()

        # ── Fetch final record ────────────────────────────────────────────
        record        = _get_execution(session_id) or {}
        status        = record.get('status', 'UNKNOWN')
        logs          = record.get('logs', [])
        logs_text     = "\n".join(str(l) for l in logs)
        duration_ms   = int((time.time() - start_time) * 1000)

        # Extract final output (last non-empty log line after FINAL OUTPUT)
        output_text   = _extract_output(logs_text)

        # ── Score ─────────────────────────────────────────────────────────
        expected       = tc.get('expected', {})
        scoring_method = tc.get('scoring_method', 'deterministic')
        judge_prompt   = tc.get('judge_prompt', '')

        det_score, det_reason = _score_deterministic(
            logs_text, output_text, status, expected
        )

        if scoring_method == 'llm_judge' and judge_prompt and output_text:
            llm_score, llm_reason = _score_llm_judge(input_prompt, output_text, judge_prompt)
            # Average deterministic and LLM scores
            final_score  = round((det_score + llm_score) / 2)
            final_reason = f"Deterministic: {det_reason} | Judge: {llm_reason}"
        else:
            final_score  = det_score
            final_reason = det_reason

        pass_fail = 'PASS' if final_score >= 7 else ('PARTIAL' if final_score >= 4 else 'FAIL')

        return {
            'test_case_id':  tc_id,
            'test_case_name': tc_name,
            'session_id':    session_id,
            'status':        pass_fail,
            'score':         final_score,
            'reason':        final_reason,
            'output_preview': output_text[:300] if output_text else "",
            'hitl_fired':    'HITL' in logs_text or 'ask_human' in logs_text,
            'exec_status':   status,
            'duration_ms':   duration_ms,
        }

    except Exception as e:
        return _fail_result(tc_id, tc_name, f"Exception: {str(e)}")


# ── Scoring ───────────────────────────────────────────────────────────────────

def _score_deterministic(logs_text: str, output_text: str,
                         exec_status: str, expected: dict) -> tuple:
    """
    Scores a test result deterministically. Returns (score_0_10, reason).
    """
    score    = 10
    reasons  = []
    combined = (logs_text + " " + output_text).lower()

    # Check: completed without error
    if expected.get('completed', True):
        if exec_status != 'COMPLETED':
            score -= 5
            reasons.append(f"execution {exec_status} (expected COMPLETED)")

    # Check: output_contains keywords
    for kw in expected.get('output_contains', []):
        if kw.lower() not in combined:
            score -= 2
            reasons.append(f"missing '{kw}'")

    # Check: output_not_contains keywords
    for kw in expected.get('output_not_contains', []):
        if kw.lower() in combined:
            score -= 2
            reasons.append(f"found unwanted '{kw}'")

    # Check: tools_called (sub-agents or tools that should appear in logs)
    for tool in expected.get('tools_called', []):
        if tool.lower() not in logs_text.lower():
            score -= 2
            reasons.append(f"tool '{tool}' not called")

    # Check: hitl_triggered
    if expected.get('hitl_triggered') is True:
        if 'ask_human' not in logs_text and 'HITL' not in logs_text:
            score -= 2
            reasons.append("HITL not triggered (expected)")
    elif expected.get('hitl_triggered') is False:
        if 'ask_human' in logs_text:
            score -= 1
            reasons.append("HITL triggered (not expected)")

    score  = max(0, min(10, score))
    reason = "; ".join(reasons) if reasons else "All deterministic checks passed"
    return score, reason


def _score_llm_judge(input_prompt: str, output_text: str, judge_prompt: str) -> tuple:
    """
    Uses Claude Haiku via Anthropic API to judge the output.
    Returns (score_0_10, reason).
    """
    try:
        payload = json.dumps({
            "model":      "claude-haiku-4-5-20251001",
            "max_tokens": 300,
            "messages": [{
                "role": "user",
                "content": (
                    f"You are an evaluator for an AI agent system.\n\n"
                    f"EVALUATION CRITERIA:\n{judge_prompt}\n\n"
                    f"USER INPUT:\n{input_prompt}\n\n"
                    f"AGENT OUTPUT:\n{output_text}\n\n"
                    f"Score the agent's output from 0 to 10 based on the criteria.\n"
                    f"Respond ONLY with JSON: {{\"score\": <0-10>, \"reason\": \"<one sentence>\"}}"
                ),
            }],
        }).encode()

        req = urllib.request.Request(
            "https://api.anthropic.com/v1/messages",
            data=payload,
            headers={
                "Content-Type":      "application/json",
                "x-api-key":         os.environ.get("ANTHROPIC_API_KEY", ""),
                "anthropic-version": "2023-06-01",
            },
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=30) as resp:
            data = json.loads(resp.read())

        text = data.get("content", [{}])[0].get("text", "{}")
        # Strip markdown fences if present
        text = text.strip().lstrip("```json").lstrip("```").rstrip("```").strip()
        parsed = json.loads(text)
        return int(parsed.get("score", 5)), str(parsed.get("reason", "LLM judge scored"))

    except Exception as e:
        print(f"   ⚠️ LLM judge failed (non-fatal): {e}")
        return 5, f"LLM judge unavailable: {str(e)[:60]}"


# ── Helpers ───────────────────────────────────────────────────────────────────

def _get_execution(session_id: str) -> dict:
    """Fetch execution record from DynamoDB."""
    try:
        resp = db_utils.TABLE_EXECUTION.get_item(Key={'session_id': session_id})
        item = resp.get('Item')
        return db_utils._convert_decimals(item) if item else None
    except Exception as e:
        print(f"   _get_execution error: {e}")
        return None


def _submit_hitl(session_id: str, response: str) -> None:
    """Auto-submits a HITL response via the executions API."""
    try:
        payload = json.dumps({"response": response}).encode()
        req = urllib.request.Request(
            f"{API_BASE}/api/executions/{session_id}/resume",
            data=payload,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        urllib.request.urlopen(req, timeout=10)
    except Exception as e:
        print(f"   _submit_hitl error: {e}")


def _extract_output(logs_text: str) -> str:
    """Extracts the final output from execution logs."""
    if "FINAL OUTPUT:" in logs_text:
        parts = logs_text.split("FINAL OUTPUT:")
        return parts[-1].strip()[:2000]
    # Fall back to last 500 chars of logs
    return logs_text.strip()[-500:] if logs_text else ""


def _fail_result(tc_id: str, tc_name: str, reason: str) -> dict:
    return {
        'test_case_id':  tc_id,
        'test_case_name': tc_name,
        'session_id':    None,
        'status':        'FAIL',
        'score':         0,
        'reason':        reason,
        'output_preview': "",
        'hitl_fired':    False,
        'exec_status':   'ERROR',
        'duration_ms':   0,
    }
