"""
agentcore_memory.py — AgentCore Memory integration for Sutra.

ENABLE via .env:
    AGENTCORE_MEMORY_ENABLED=true
    AGENTCORE_MEMORY_REGION=us-east-1

Design:
- save_memory_event  → batch_create_memory_records (direct write, no strategy needed,
                        immediately retrievable — bypasses consolidation delay)
- retrieve_memories  → retrieve_memory_records with searchCriteria (semantic search)
- Namespace: /actors/{orchestrator_id}/ (no strategy required)

All public functions are no-ops when disabled — zero impact on existing code.
"""

import os
import uuid
from datetime import datetime
from strands import tool

MEMORY_ENABLED = os.environ.get("AGENTCORE_MEMORY_ENABLED", "").lower() == "true"
MEMORY_REGION  = os.environ.get("AGENTCORE_MEMORY_REGION", "us-east-1")


def is_enabled() -> bool:
    return MEMORY_ENABLED


def _data_client():
    import boto3
    return boto3.client("bedrock-agentcore", region_name=MEMORY_REGION)


def retrieve_memories(orchestrator_id: str, memory_id: str) -> str:
    """
    Semantic search over memory records for this orchestrator.
    Returns formatted context block or "" on any failure / no records.
    """
    if not is_enabled() or not memory_id:
        return ""
    try:
        namespace = f"/actors/{orchestrator_id}/"
        response  = _data_client().retrieve_memory_records(
            memoryId=memory_id,
            namespace=namespace,
            searchCriteria={
                "searchQuery": "vendor preferences reorder quantity replenishment decisions",
                "topK": 10,
            },
            maxResults=10,
        )
        records = response.get("memoryRecordSummaries", [])
        print(f"   ℹ️ retrieve_memory_records: namespace={namespace}, found={len(records)}")

        if not records:
            return ""

        lines = []
        for r in records:
            content = r.get("content", {})
            text    = content.get("text", "") if isinstance(content, dict) else str(content)
            ts      = r.get("createdAt", "")
            date    = str(ts)[:10] if ts else ""
            if text:
                lines.append(f"• [{date}] {text}")

        if not lines:
            return ""

        block = (
            "\n═══════════════════════════════════════\n"
            "MEMORY FROM PREVIOUS RUNS\n"
            "═══════════════════════════════════════\n"
            + "\n".join(lines)
            + "\n═══════════════════════════════════════\n"
            "Use this context to make better recommendations this run.\n\n"
        )
        print(f"   ✅ Memory context: {len(lines)} records loaded")
        return block

    except Exception as e:
        print(f"   ⚠️ Memory retrieval failed (non-fatal): {e}")
        return ""


def save_memory_event(memory_id: str, orchestrator_id: str,
                      session_id: str, event_text: str) -> None:
    """
    Writes a memory record directly via batch_create_memory_records.

    Why batch_create_memory_records instead of create_event:
    - create_event feeds the extraction pipeline which requires a memoryStrategy
      to produce retrievable long-term records (consolidation takes 2-10 min)
    - batch_create_memory_records writes records directly — immediately retrievable,
      no strategy required, works with existing memory resource
    """
    if not is_enabled() or not memory_id or not event_text:
        return
    try:
        namespace = f"/actors/{orchestrator_id}/"
        _data_client().batch_create_memory_records(
            memoryId=memory_id,
            records=[{
                "content":   {"text": event_text},
                "namespace": namespace,
            }],
            clientToken=str(uuid.uuid4()),
        )
        print(f"   ✅ Memory saved: {event_text[:80]}...")
    except Exception as e:
        print(f"   ⚠️ Memory save failed (non-fatal): {e}")


def build_save_memory_tool(memory_id: str, orchestrator_id: str, session_id: str):
    """
    Returns a Strands @tool the orchestrator LLM can call to save decisions.
    Returns None if memory is disabled.
    """
    if not is_enabled() or not memory_id:
        return None

    _mid = memory_id
    _oid = orchestrator_id
    _sid = session_id

    @tool(
        name="save_memory",
        description=(
            "Save an important decision or preference to long-term memory "
            "so it can be recalled in future runs. "
            "Use after significant user decisions: vendor approvals, "
            "quantity overrides, skipped items, expressed preferences. "
            "Do NOT save routine tool results or intermediate steps. "
            "REQUIRED ARGUMENT: event_text (plain English, 1-2 sentences)."
        )
    )
    def save_memory_tool(event_text: str) -> str:
        """
        Save a decision to long-term memory.
        event_text: plain English, e.g.
        'User approved Delta Accessories India for Aura Smartwatch, qty 200.'
        """
        if not event_text or not event_text.strip():
            return "Nothing to save — event_text was empty."
        save_memory_event(_mid, _oid, _sid, event_text)
        return f"✅ Saved to memory: {event_text[:120]}"

    return save_memory_tool