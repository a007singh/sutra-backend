"""
brain_kb.py — Second Brain ↔ KB bridge
======================================
Talks to the EXISTING inner KB Lambda (agentflow-rag-kb-mcp) using its existing
contract — no Lambda changes. Handles:
  - ingest:   hand the KB Lambda a presigned S3 URL of the extracted text
              (reuses its unchanged URL-ingest path)
  - retrieve: query_knowledge_base, scoped by workspace/folder tags
  - stats / list / delete: passthrough to the KB Lambda tools

Plus the grounded RAG answer: retrieve chunks → synthesize an answer with Bedrock
that uses ONLY those chunks, returning citations + a confidence signal. If nothing
is retrieved, it reports a knowledge gap instead of inventing an answer.

Index isolation (REQUIRED):
  The Second Brain uses its OWN separate vector DB — a dedicated KB Lambda distinct
  from the general/regulatory KB. This is enforced here: BRAIN_KB_LAMBDA must be set
  to the Second Brain KB Lambda (e.g. "sutra-brain-kb-mcp"). There is deliberately
  NO fallback to the regulatory Lambda, so a misconfiguration can never pollute or
  read the general KB. The brain tag/category below are belt-and-suspenders scoping
  on top of the already-separate store.

  KB target is resolved from config/env here (direct mode). The orchestrator path
  (added later) will resolve kb_target from the orchestrator's own config, so any
  number of orchestrators can point at this same Second Brain KB.

Config:
  BRAIN_KB_LAMBDA    — Second Brain KB Lambda name (REQUIRED, no default)
  BRAIN_ANSWER_MODEL — model for answer synthesis (default a Claude id)
  AWS_REGION
"""

import os
import re
import json
import logging

logger = logging.getLogger("brain_kb")

REGION       = os.environ.get("AWS_REGION", "us-east-1")
# REQUIRED: the Second Brain's OWN KB Lambda (separate vector DB). No fallback to
# the regulatory Lambda — a separate store is a hard requirement, not a default.
KB_LAMBDA    = os.environ.get("BRAIN_KB_LAMBDA", "").strip()
ANSWER_MODEL = os.environ.get("BRAIN_ANSWER_MODEL", "us.anthropic.claude-3-5-sonnet-20241022-v2:0")

# The Second Brain KB is already a SEPARATE store, so these are belt-and-suspenders:
# every brain doc still carries this category + tag, and queries still scope to them,
# so even within the brain KB the content is clearly marked as Second Brain.
BRAIN_CATEGORY = "second_brain"
BRAIN_TAG      = "brain"


def _lambda():
    import boto3
    return boto3.client("lambda", region_name=REGION)


def _bedrock():
    import boto3
    return boto3.client("bedrock-runtime", region_name=REGION)


def _require_kb_lambda() -> str:
    """Return the Second Brain KB Lambda name, or raise a clear error. This is what
    guarantees the Second Brain never touches the general/regulatory KB."""
    if not KB_LAMBDA:
        raise RuntimeError(
            "BRAIN_KB_LAMBDA is not set. The Second Brain requires its OWN separate "
            "KB Lambda / vector DB (e.g. 'sutra-brain-kb-mcp'). Refusing to fall back "
            "to the general KB."
        )
    return KB_LAMBDA


def brain_kb_configured() -> bool:
    """True if the Second Brain KB is configured (for a clean health check)."""
    return bool(KB_LAMBDA)


def _invoke_kb(tool: str, payload: dict) -> dict:
    """Call the Second Brain's OWN KB Lambda with the same envelope the KB uses."""
    event = {"tool_name": tool, **payload}
    resp = _lambda().invoke(
        FunctionName=_require_kb_lambda(),
        InvocationType="RequestResponse",
        Payload=json.dumps(event).encode(),
    )
    raw = resp["Payload"].read().decode()
    try:
        outer = json.loads(raw)
        return json.loads(outer) if isinstance(outer, str) else outer
    except Exception:
        return {"error": raw[:300]}


# ── Ingest ────────────────────────────────────────────────────────────────────
def ingest_text(doc_id: str, full_text: str, title: str, workspace: str,
                folder: str, extra_tags: list, metadata: dict) -> dict:
    """Ingest a document's extracted text into the Second Brain KB.

    The KB Lambda's ingest_document accepts `full_text` directly, so we pass the
    extracted text straight through — no presigned-URL round-trip. The KB Lambda
    chunks, embeds (Bedrock Titan), and persists its FAISS index to ITS OWN S3
    bucket (separate vector DB from regulatory).
    """
    tags = [BRAIN_TAG, f"ws:{workspace}", f"folder:{folder}"] + list(extra_tags or [])
    tags = [t for t in dict.fromkeys(tags) if t]  # dedupe, drop empties
    result = _invoke_kb("ingest_document", {
        "doc_id":    doc_id,
        "source_id": doc_id,
        "full_text": full_text,          # ← text passed directly (no URL fetch)
        "title":     title or doc_id,
        "tags":      json.dumps(tags),
        "category":  BRAIN_CATEGORY,
        "metadata":  json.dumps(metadata or {}),
    })
    return {
        "doc_id": doc_id,
        "chunks": result.get("chunks", 0),
        "ok":     result.get("ok", False),
        "error":  result.get("error"),
        "tags":   tags,
    }


def delete_doc(doc_id: str) -> dict:
    return _invoke_kb("delete_document", {"doc_id": doc_id})


def kb_stats() -> dict:
    return _invoke_kb("get_kb_stats", {})


# ── Retrieve ──────────────────────────────────────────────────────────────────
def retrieve(query: str, workspace: str, folder: str = None, k: int = 8) -> list:
    """Semantic retrieval scoped to a workspace (and optionally a folder). Always
    constrained to Second Brain content via the brain tag + workspace tag."""
    tags = [BRAIN_TAG, f"ws:{workspace}"]
    if folder and folder != "All":
        tags.append(f"folder:{folder}")
    # The KB Lambda's query tool expects "limit" (not "k") and tags as a JSON list.
    payload = {"query": query, "tags": json.dumps(tags), "limit": k}
    result = _invoke_kb("query_knowledge_base", payload)
    globals()["_LAST_KB_RESPONSE"] = result  # diagnostic: raw KB response
    globals()["_LAST_KB_PAYLOAD"] = payload   # diagnostic: what we sent

    # Parse the KB Lambda's ACTUAL response shape. Each result is:
    #   {doc_id, title, url, tags, category, snippet, score, ingested_at}
    # The chunk text lives under "snippet" — this is the field we must read.
    chunks = []
    if isinstance(result, dict):
        raw = result.get("results")
        if not isinstance(raw, list):
            # tolerate alternative shapes just in case
            raw = result.get("chunks") or result.get("matches") or []
        for r in raw:
            if isinstance(r, dict):
                text = (r.get("snippet") or r.get("text") or r.get("content")
                        or r.get("chunk") or "")
                chunks.append({
                    "text":   text,
                    "doc_id": r.get("doc_id") or r.get("document_id") or "",
                    "title":  r.get("title") or r.get("doc_title") or "",
                    "score":  r.get("score") or r.get("distance") or r.get("similarity"),
                    "tags":   r.get("tags") or [],
                })
            elif isinstance(r, str):
                chunks.append({"text": r, "doc_id": "", "title": "", "score": None, "tags": []})
    return chunks


# ── Grounded answer (RAG synthesis) ───────────────────────────────────────────
ANSWER_PROMPT = """You are the company's "Second Brain" assistant. Answer the employee's question
using ONLY the knowledge excerpts provided below. These excerpts come from the
company's internal documents.

HOW TO ANSWER:
- Read the excerpts carefully and REASON over them. Drawing a logical conclusion FROM
  the excerpts is expected and is NOT "outside knowledge." For example, if the excerpts
  give ranges or brackets (e.g. "3-5 years: 23 days") and the question asks about a
  specific value within a range (e.g. "4 years"), work out the answer from the bracket.
- Use ONLY facts contained in the excerpts. Do not add information from outside knowledge.
- Only say "I don't have information on that in the company knowledge base" if the
  excerpts genuinely do not contain the facts needed to answer. Do not refuse when the
  answer is derivable from the excerpts.
- Cite the source document(s) you used by their [n] reference numbers.
- Be concise and direct.

Return STRICT JSON only (no markdown, no prose outside JSON):
{{
  "answer": "<your grounded answer, citing [n] references inline>",
  "used_sources": [<list of the [n] numbers you actually used>],
  "confidence": "<high | medium | low>",
  "grounded": <true if the answer came from the excerpts, false if no relevant info>
}}

Confidence guidance:
- high: excerpts directly and completely answer the question.
- medium: excerpts partially answer, or require light inference.
- low: excerpts are only tangentially related.

EMPLOYEE QUESTION:
{question}

KNOWLEDGE EXCERPTS:
{excerpts}

JSON:"""


def _safe_json(raw: str) -> dict:
    if not raw:
        return {}
    cleaned = re.sub(r"^```(?:json)?|```$", "", raw.strip(), flags=re.M).strip()
    try:
        return json.loads(cleaned)
    except Exception:
        m = re.search(r"\{.*\}", cleaned, re.S)
        if m:
            try:
                return json.loads(m.group(0))
            except Exception:
                return {}
    return {}


def answer_question(question: str, workspace: str, folder: str = None, k: int = 8) -> dict:
    """Full grounded RAG: retrieve → synthesize with citations + confidence.
    Never hallucinates: with no retrieved context, returns a knowledge-gap answer."""
    chunks = retrieve(question, workspace, folder, k)

    if not chunks:
        return {
            "answer": "I don't have information on that in the company knowledge base.",
            "citations": [],
            "confidence": "none",
            "grounded": False,
            "chunks_found": 0,
            "knowledge_gap": True,
        }

    # Build a numbered excerpt block + a citation map
    excerpt_lines = []
    citations = []
    for i, c in enumerate(chunks, 1):
        title = c.get("title") or c.get("doc_id") or f"Source {i}"
        # pull the folder out of the chunk's tags (stored as "folder:HR")
        folder_name = ""
        for t in (c.get("tags") or []):
            if isinstance(t, str) and t.startswith("folder:"):
                folder_name = t.split("folder:", 1)[1]
                break
        excerpt_lines.append(f"[{i}] (from: {title})\n{c.get('text','')}")
        citations.append({
            "n": i,
            "doc_id": c.get("doc_id", ""),
            "title": title,
            "folder": folder_name,
            "score": c.get("score"),
        })
    excerpts = "\n\n".join(excerpt_lines)

    prompt = ANSWER_PROMPT.format(question=question, excerpts=excerpts[:16000])

    synthesis_error = None
    # Resolve the answer model at CALL time: stored Settings config → env var → default.
    try:
        import brain_settings
        answer_model_id = brain_settings.resolve_answer_model()
    except Exception:
        answer_model_id = ANSWER_MODEL
    try:
        resp = _bedrock().converse(
            modelId=answer_model_id,
            messages=[{"role": "user", "content": [{"text": prompt}]}],
            inferenceConfig={"maxTokens": 900, "temperature": 0.0},
        )
        out = resp["output"]["message"]["content"]
        raw = "".join(part.get("text", "") for part in out).strip()
        data = _safe_json(raw)
    except Exception as e:
        logger.error(f"answer synthesis failed: {e}")
        synthesis_error = str(e)
        raw = ""
        data = {}

    # A model/synthesis failure (exception) is NOT a knowledge gap — we DID retrieve
    # context, we just couldn't call the model. Surface a distinct error.
    if synthesis_error is not None:
        return {
            "answer": ("I found relevant information, but couldn't generate an answer "
                       "right now (the answer model is unavailable). Please try again, "
                       "or check the answer model in Settings."),
            "citations": citations,
            "confidence": "none",
            "grounded": False,
            "chunks_found": len(chunks),
            "knowledge_gap": False,
            "error": "synthesis_failed",
            "error_detail": synthesis_error[:300],
        }

    # ── Interpret the model output — JSON-OPTIONAL ────────────────────────────
    # Some models (e.g. Nova) don't reliably return strict JSON. Rather than
    # discard a perfectly good plain-text answer (which previously caused a false
    # "knowledge gap"), we fall back to using the raw text as the answer.
    KG_PHRASE = "i don't have information on that"

    if data and (data.get("answer") or "").strip():
        # Clean JSON path
        answer = data["answer"].strip()
        used = data.get("used_sources", [])
        if not isinstance(used, list):
            used = []
        used_citations = [c for c in citations if c["n"] in used] or citations
        grounded = data.get("grounded", True)
        confidence = data.get("confidence", "medium")
        # honor an explicit in-text knowledge-gap statement
        if KG_PHRASE in answer.lower():
            grounded = False
    else:
        # JSON failed or had no 'answer' — use the raw text the model produced.
        answer = raw.strip()
        used_citations = citations
        if not answer:
            # truly nothing came back → treat as a real gap
            return {
                "answer": "I don't have information on that in the company knowledge base.",
                "citations": [], "confidence": "none", "grounded": False,
                "chunks_found": len(chunks), "knowledge_gap": True,
            }
        # the model answered in prose. Did it signal a gap, or actually answer?
        grounded = KG_PHRASE not in answer.lower()
        confidence = "medium" if grounded else "none"
        logger.info("answer synthesis: used non-JSON text fallback")

    if not grounded:
        answer = "I don't have information on that in the company knowledge base."

    return {
        "answer": answer,
        "citations": used_citations if grounded else [],
        "confidence": confidence if grounded else "none",
        "grounded": bool(grounded),
        "chunks_found": len(chunks),
        "knowledge_gap": not grounded,
    }


# ── Diagnostics ───────────────────────────────────────────────────────────────
def debug_answer(question: str, workspace: str, folder: str = None, k: int = 8) -> dict:
    """Diagnostic version of answer_question that surfaces every step, so we can
    see WHERE a 'knowledge gap' really comes from: retrieval or synthesis."""
    info = {"question": question, "workspace": workspace, "folder": folder,
            "kb_lambda": KB_LAMBDA, "answer_model": None}
    try:
        import brain_settings
        info["answer_model"] = brain_settings.resolve_answer_model()
    except Exception as e:
        info["answer_model"] = f"(resolve failed: {e}) {ANSWER_MODEL}"

    # step 1: retrieval
    chunks = retrieve(question, workspace, folder, k)
    info["chunks_found"] = len(chunks)
    info["kb_payload_sent"] = globals().get("_LAST_KB_PAYLOAD")
    kb_resp = globals().get("_LAST_KB_RESPONSE")
    # summarize the raw KB response shape
    if isinstance(kb_resp, dict):
        info["kb_response_keys"] = list(kb_resp.keys())
        info["kb_response_error"] = kb_resp.get("error")
        results = kb_resp.get("results")
        info["kb_results_type"] = type(results).__name__
        info["kb_results_count"] = len(results) if isinstance(results, list) else None
        if isinstance(results, list) and results:
            info["kb_first_result_keys"] = list(results[0].keys()) if isinstance(results[0], dict) else str(type(results[0]))
    else:
        info["kb_response_type"] = str(type(kb_resp))
        info["kb_response_sample"] = str(kb_resp)[:400]

    if chunks:
        info["first_chunk_title"] = chunks[0].get("title")
        info["first_chunk_text_len"] = len(chunks[0].get("text",""))
        info["first_chunk_text_sample"] = chunks[0].get("text","")[:200]
        # Show ALL retrieved chunks' full text so we can see whether the answer
        # is present anywhere in what was retrieved (diagnoses chunk-size issues).
        info["all_chunks"] = [
            {"n": i+1, "title": ch.get("title"), "len": len(ch.get("text","")),
             "text": ch.get("text","")}
            for i, ch in enumerate(chunks)
        ]
        # convenience: does ANY chunk contain the PTO bracket numbers?
        joined = " ".join(ch.get("text","") for ch in chunks).lower()
        info["contains_23_days"] = "23 day" in joined
        info["contains_pto_bracket"] = "3-5 year" in joined or "3–5 year" in joined or "years of service" in joined

    # step 2: synthesis (only if we have chunks)
    if not chunks:
        info["verdict"] = "RETRIEVAL EMPTY — the KB returned no chunks. Synthesis never ran."
        return info

    excerpt_lines=[]; 
    for i,ch in enumerate(chunks,1):
        excerpt_lines.append(f"[{i}] (from: {ch.get('title') or ch.get('doc_id')})\n{ch.get('text','')}")
    excerpts="\n\n".join(excerpt_lines)
    prompt=ANSWER_PROMPT.format(question=question, excerpts=excerpts[:16000])
    try:
        resp=_bedrock().converse(modelId=info["answer_model"],
            messages=[{"role":"user","content":[{"text":prompt}]}],
            inferenceConfig={"maxTokens":900,"temperature":0.0})
        raw="".join(p.get("text","") for p in resp["output"]["message"]["content"]).strip()
        info["model_raw_output"]=raw[:600]
        info["model_output_len"]=len(raw)
        info["verdict"]="RETRIEVAL OK + MODEL RESPONDED — check model_raw_output above to see if it answered or said 'gap'."
    except Exception as e:
        info["synthesis_exception"]=str(e)
        info["verdict"]=f"SYNTHESIS CALL FAILED: {e}"
    return info
