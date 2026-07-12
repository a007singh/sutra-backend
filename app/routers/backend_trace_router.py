"""
backend_trace_router.py
========================
FastAPI router that accepts raw trace events and returns
human-readable summaries for each tool call via Bedrock Nova Pro.

Mount in your main FastAPI app:
    from backend_trace_router import router as trace_router
    app.include_router(trace_router)

Endpoint: POST /api/trace/summarise
"""

import json
import logging
import re
from typing import Any

import boto3
from fastapi import APIRouter, HTTPException
from pydantic import BaseModel

logger = logging.getLogger(__name__)
router = APIRouter()

BEDROCK_REGION  = "us-east-1"

_bedrock = None


def _client():
    global _bedrock
    if _bedrock is None:
        _bedrock = boto3.client("bedrock-runtime", region_name=BEDROCK_REGION)
    return _bedrock


# ── Request / Response models ─────────────────────────────────────────────────

class ToolEntry(BaseModel):
    agent:  str
    tool:   str
    input:  str | None = None
    output: str | None = None


NOVA_PRO_FALLBACK = "us.amazon.nova-pro-v1:0"   # fallback if no model passed

class SummariseRequest(BaseModel):
    tools:    list[ToolEntry]
    model_id: str | None = None   # orchestrator model; falls back to Nova Pro


class ToolSummary(BaseModel):
    agent:         str
    tool:          str
    inputSummary:  str
    outputSummary: str


class SummariseResponse(BaseModel):
    summaries: list[ToolSummary]


# ── Helpers ───────────────────────────────────────────────────────────────────

def _clean(text: str | None, max_chars: int = 600) -> str:
    """Strip noise prefixes and truncate."""
    if not text:
        return ""
    text = re.sub(r"^(Final Payload:|Result:|Tool Output:)\s*", "", text, flags=re.IGNORECASE).strip()
    return text[:max_chars]


def _build_prompt(tools: list[ToolEntry]) -> str:
    blocks = []
    for t in tools:
        lines = [f"AGENT: {t.agent}", f"TOOL:  {t.tool}"]
        if t.input:
            lines.append(f"INPUT: {_clean(t.input)}")
        if t.output:
            lines.append(f"OUTPUT: {_clean(t.output)}")
        blocks.append("\n".join(lines))

    trace_text = "\n\n".join(blocks)

    return f"""You are summarising AI agent execution traces for a compliance intelligence platform.

For EACH tool call in the trace, write TWO short plain-English sentences:
  inputSummary  — what the agent was trying to do / what data it sent
  outputSummary — what came back / the key result or decision

Rules:
- Be specific: mention actual values (patient IDs, amounts, doc names, counts, decisions)
- Keep each summary under 20 words
- If the output is an error, start outputSummary with "Error:"
- Use natural language, not technical jargon
- Do NOT mention JSON, fields, or API terms

Return ONLY a valid JSON array — no markdown, no explanation, no backticks:
[{{"agent": "...", "tool": "...", "inputSummary": "...", "outputSummary": "..."}}]

One object per tool call, in the same order as the trace.

TRACE:
{trace_text}"""


def _invoke_nova(prompt: str, model_id: str) -> list[dict[str, Any]]:
    """Call Bedrock with the specified model and parse JSON array from response."""
    body = {
        "messages": [{"role": "user", "content": [{"text": prompt}]}],
        "inferenceConfig": {"maxTokens": 2000, "temperature": 0.1, "topP": 0.9},
    }
    response = _client().invoke_model(
        modelId=model_id,
        body=json.dumps(body),
        contentType="application/json",
        accept="application/json",
    )
    raw = json.loads(response["body"].read())
    text = raw["output"]["message"]["content"][0]["text"].strip()

    # Strip possible markdown fences
    text = re.sub(r"^```(?:json)?\s*", "", text).rstrip("`").strip()

    return json.loads(text)


# ── Endpoint ──────────────────────────────────────────────────────────────────

@router.post("/api/trace/summarise", response_model=SummariseResponse)
async def summarise_trace(body: SummariseRequest):
    """
    Accepts a list of tool calls from an execution trace.
    Returns human-readable inputSummary + outputSummary for each.
    Uses Bedrock Nova Pro in a single call.
    """
    if not body.tools:
        return SummariseResponse(summaries=[])

    # Filter to tools that have something to summarise
    meaningful = [t for t in body.tools if t.input or t.output]
    if not meaningful:
        return SummariseResponse(summaries=[])

    model = (body.model_id or NOVA_PRO_FALLBACK).strip()
    logger.info("Trace summarisation using model: %s (%d tools)", model, len(meaningful))

    try:
        prompt    = _build_prompt(meaningful)
        raw_list  = _invoke_nova(prompt, model)
    except Exception as exc:
        logger.error("Nova Pro trace summarisation failed: %s", exc, exc_info=True)
        raise HTTPException(status_code=500, detail=f"Summarisation failed: {exc}")

    # Align response back to input order (Nova respects order but may skip)
    summaries: list[ToolSummary] = []
    for i, entry in enumerate(meaningful):
        if i < len(raw_list):
            row = raw_list[i]
            summaries.append(ToolSummary(
                agent        = row.get("agent",        entry.agent),
                tool         = row.get("tool",         entry.tool),
                inputSummary = row.get("inputSummary", ""),
                outputSummary= row.get("outputSummary",""),
            ))
        else:
            summaries.append(ToolSummary(
                agent=entry.agent, tool=entry.tool,
                inputSummary="", outputSummary="",
            ))

    return SummariseResponse(summaries=summaries)
