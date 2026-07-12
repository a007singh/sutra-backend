"""
execution_ws.py — AgentCore branch
Polls DynamoDB every second and pushes events to connected WebSocket clients.
Required because the agent runs in AWS and cannot push directly to local FastAPI.
"""
import asyncio
import sys
import os
from fastapi import WebSocket, WebSocketDisconnect
from collections import defaultdict

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../.."))
import db_utils_workflow_trigger_STABLE_1 as db_utils

_connections: dict[str, set[WebSocket]] = defaultdict(set)

TERMINAL_STATUSES = {"COMPLETED", "FAILED", "CANCELLED"}


async def ws_execution_endpoint(websocket: WebSocket, session_id: str):
    await websocket.accept()
    _connections[session_id].add(websocket)
    try:
        await _poll_and_stream(session_id, websocket)
    except WebSocketDisconnect:
        pass
    except Exception as e:
        print(f"WS endpoint error [{session_id}]: {e}")
    finally:
        _connections[session_id].discard(websocket)


async def _poll_and_stream(session_id: str, websocket: WebSocket):
    """
    Polls DynamoDB every second.
    Streams new log lines and status changes to the frontend in real-time.
    """
    last_log_count = 0
    last_status    = None

    while True:
        await asyncio.sleep(1)

        try:
            record = db_utils.get_execution_by_id(session_id)
            if not record:
                continue

            current_status = record.get("status", "RUNNING")
            logs           = record.get("logs", [])

            # ── Stream any new log lines ─────────────────────────────────
            new_logs = logs[last_log_count:]
            for line in new_logs:
                if not line.strip():
                    continue
                await websocket.send_json({"type": "log", "line": line})

                # Detect HITL from log content (backup detection)
                if "PAUSING for Human Input:" in line:
                    question = line.split("PAUSING for Human Input:", 1)[-1].strip()
                    await websocket.send_json({
                        "type":     "hitl_question",
                        "question": question,
                    })

            last_log_count = len(logs)

            # ── Detect status change ─────────────────────────────────────
            if current_status == last_status:
                continue

            last_status = current_status

            if current_status == "WAITING_FOR_HUMAN":
                human_q = record.get("human_question", "")
                await websocket.send_json({
                    "type":     "hitl_question",
                    "question": human_q,
                })

            elif current_status == "COMPLETED":
                final_line = next(
                    (l for l in reversed(logs) if "FINAL OUTPUT" in l),
                    logs[-1] if logs else "Execution completed",
                )
                # Send usage FIRST so COMPLETED is always the last event
                if record.get("total_tokens"):
                    def _sf(v):
                        try: return float(v) if v else 0.0
                        except: return 0.0
                    await websocket.send_json({
                        "type":               "usage",
                        "input_tokens":        int(record.get("input_tokens",  0) or 0),
                        "output_tokens":       int(record.get("output_tokens", 0) or 0),
                        "total_tokens":        int(record.get("total_tokens",  0) or 0),
                        "estimated_cost_usd":  _sf(record.get("cost_usd", 0)),
                    })
                # COMPLETED is always last — this is what triggers setRunning(false)
                await websocket.send_json({
                    "type":   "status",
                    "status": "COMPLETED",
                    "line":   final_line,
                })
                return

            elif current_status == "FAILED":
                err_line = next(
                    (l for l in reversed(logs) if "ERROR" in l),
                    logs[-1] if logs else "Execution failed",
                )
                await websocket.send_json({
                    "type":   "status",
                    "status": "FAILED",
                    "line":   err_line,
                })
                return

            elif current_status == "CANCELLED":
                await websocket.send_json({
                    "type":   "status",
                    "status": "CANCELLED",
                    "line":   "Execution cancelled",
                })
                return

        except WebSocketDisconnect:
            return
        except Exception as e:
            print(f"WS poll error [{session_id}]: {e}")
            await asyncio.sleep(2)  # back off on error


async def broadcast_to_session(session_id: str, event: dict):
    """
    Legacy push broadcast — kept for compatibility.
    Primary mechanism on AgentCore branch is polling, not push.
    Used by local fallback path if AgentCore ARN is not set.
    """
    dead = set()
    for ws in _connections.get(session_id, set()):
        try:
            await ws.send_json(event)
        except Exception:
            dead.add(ws)
    for ws in dead:
        _connections[session_id].discard(ws)