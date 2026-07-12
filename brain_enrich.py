"""
brain_enrich.py — Second Brain ingest-time intelligence
=======================================================
One Bedrock call per uploaded document that produces:
  - a concise summary
  - key decisions / facts extracted
  - a suggested folder (auto-classification into the company's folder taxonomy)
  - suggested tags
  - a document title (if we couldn't derive one)

This is the "AI librarian" step. It runs once at upload (not on every query), and
its output is stored on the document record so the library, search, and dashboard
can use it.

Note: the regulatory KB deliberately keeps "the LLM out of ingestion." The Second
Brain intentionally adds this single, well-scoped LLM enrichment step at upload —
it does not change the regulatory pipeline (separate code path).

Model is configurable via BRAIN_ENRICH_MODEL (defaults to a Nova/Claude model id).
"""

import os
import re
import json
import logging

logger = logging.getLogger("brain_enrich")

REGION = os.environ.get("AWS_REGION", "us-east-1")
# A cheaper/faster model is ideal for enrichment; override as needed.
ENRICH_MODEL = os.environ.get("BRAIN_ENRICH_MODEL", "us.amazon.nova-lite-v1:0")

# The company's folder taxonomy. Founders can extend this later; the classifier is
# instructed to pick the single best fit from this list (or "Uncategorized").
DEFAULT_FOLDERS = [
    "Sales", "Finance", "HR", "Operations",
    "Pricing", "SOPs", "Clients", "Product",
    "Legal", "Marketing", "Strategy", "Uncategorized",
]

ENRICH_PROMPT = """You are a meticulous knowledge librarian for a company's internal "second brain".
You are given the text of a business document. Analyze it and return STRICT JSON only — no prose, no markdown fences.

Return exactly this shape:
{{
  "title": "<a clear, specific title for this document, max 12 words>",
  "summary": "<3-5 sentence plain-language summary of what this document contains and why it matters>",
  "key_decisions": ["<a decision, commitment, number, deadline, or key fact>", "..."],
  "folder": "<the SINGLE best-fit folder from this exact list: {folders}>",
  "tags": ["<short topical tag>", "..."],
  "doc_kind": "<one of: policy, contract, deck, financial_model, meeting_notes, email, report, sop, proposal, other>"
}}

Rules:
- "folder" MUST be exactly one value from the provided list. If nothing fits, use "Uncategorized".
- "key_decisions" should capture concrete, quotable specifics (amounts, dates, owners, commitments, decisions). 3-8 items. If none exist, return [].
- "tags" are 3-6 short topical labels (e.g. "Q3 budget", "renewal", "onboarding").
- Base everything ONLY on the document text. Do not invent facts.
- Output MUST be valid JSON parseable by json.loads. No commentary.

DOCUMENT TEXT:
---
{text}
---
JSON:"""


def _bedrock_client():
    import boto3
    return boto3.client("bedrock-runtime", region_name=REGION)


def _invoke_model(prompt: str) -> str:
    """Invoke Bedrock and return raw text. Uses the Converse API for model-agnostic
    calling (works across Nova and Claude)."""
    client = _bedrock_client()
    # Resolve the model at CALL time: stored Settings config → env var → default.
    try:
        import brain_settings
        model_id = brain_settings.resolve_enrich_model()
    except Exception:
        model_id = ENRICH_MODEL
    resp = client.converse(
        modelId=model_id,
        messages=[{"role": "user", "content": [{"text": prompt}]}],
        inferenceConfig={"maxTokens": 1200, "temperature": 0.0},
    )
    out = resp["output"]["message"]["content"]
    return "".join(part.get("text", "") for part in out)


def _safe_json(raw: str) -> dict:
    """Parse JSON from a model response, tolerating stray fences or prose."""
    if not raw:
        return {}
    # strip markdown fences if present
    cleaned = re.sub(r"^```(?:json)?|```$", "", raw.strip(), flags=re.M).strip()
    try:
        return json.loads(cleaned)
    except Exception:
        # try to grab the outermost {...}
        m = re.search(r"\{.*\}", cleaned, re.S)
        if m:
            try:
                return json.loads(m.group(0))
            except Exception:
                return {}
    return {}


def enrich_document(text: str, filename: str = "", folders: list = None) -> dict:
    """
    Produce enrichment for a document. Always returns a dict with safe defaults,
    even if the model call fails (so ingestion never blocks on enrichment).
    """
    folders = folders or DEFAULT_FOLDERS
    fallback_title = os.path.splitext(os.path.basename(filename or ""))[0] or "Untitled document"

    # Empty/tiny text → skip the model, return minimal enrichment
    if not text or len(text.strip()) < 20:
        return {
            "title": fallback_title,
            "summary": "No extractable text content.",
            "key_decisions": [],
            "folder": "Uncategorized",
            "tags": [],
            "doc_kind": "other",
            "enriched": False,
        }

    # Cap the text we send to the model (enough for classification/summary)
    snippet = text[:12000]
    prompt = ENRICH_PROMPT.format(folders=", ".join(folders), text=snippet)

    try:
        raw = _invoke_model(prompt)
        data = _safe_json(raw)
    except Exception as e:
        logger.error(f"enrich model call failed: {e}")
        data = {}

    # Validate + coerce with safe fallbacks
    folder = data.get("folder", "Uncategorized")
    if folder not in folders:
        folder = "Uncategorized"

    decisions = data.get("key_decisions", [])
    if not isinstance(decisions, list):
        decisions = []
    decisions = [str(d).strip() for d in decisions if str(d).strip()][:8]

    tags = data.get("tags", [])
    if not isinstance(tags, list):
        tags = []
    tags = [str(t).strip() for t in tags if str(t).strip()][:6]

    title = (data.get("title") or "").strip() or fallback_title

    return {
        "title": title[:140],
        "summary": (data.get("summary") or "").strip()[:1200] or "No summary generated.",
        "key_decisions": decisions,
        "folder": folder,
        "tags": tags,
        "doc_kind": (data.get("doc_kind") or "other").strip(),
        "enriched": bool(data),
    }
