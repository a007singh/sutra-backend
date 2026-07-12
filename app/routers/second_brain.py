"""
second_brain.py — Second Brain API router
==========================================
The company's institutional-memory API. Reuses the platform's RBAC + tenancy +
the existing FAISS KB; adds file upload, AI enrichment, S3 archival, grounded
cited chat, and a dashboard. NEW router — no existing endpoint is touched.

Permission model (maps onto existing RBAC; presented with friendly labels):
  Founder (OPERATOR) / Admin (ADMIN) / Manager (CLIENT_ADMIN)  → upload + manage
  Team Member (VIEWER/APPROVER/AUDITOR)                        → chat only
  Everyone                                                     → ask questions

Workspace scoping:
  Non-operators are pinned to their own tenant (workspace). Operators may pass a
  workspace to act across clients/departments. Mirrors the billing dashboard.

Mount in main.py:
    from app.routers.second_brain import router as second_brain_router
    app.include_router(second_brain_router)

Endpoints:
  GET    /api/brain/config                 — folders, role label, capabilities
  POST   /api/brain/upload                 — upload a file (multipart)
  POST   /api/brain/ingest-url             — ingest a URL
  GET    /api/brain/documents              — list docs (workspace/folder scoped)
  GET    /api/brain/document/{doc_id}      — one doc's record (metadata only)
  DELETE /api/brain/document/{doc_id}      — remove a doc (KB + archive + record)
  GET    /api/brain/folders                — folder list + counts
  POST   /api/brain/ask                    — grounded, cited answer
  GET    /api/brain/dashboard              — docs / questions / topics / gaps
"""

import os
import sys
import json
import logging
from collections import Counter

from fastapi import APIRouter, HTTPException, Depends, UploadFile, File, Form
from pydantic import BaseModel
from typing import Optional

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../.."))
from auth import require_role, require_user, AuthContext

import brain_extract
import brain_enrich
import brain_archive
import brain_kb
import brain_db
import brain_settings

logger = logging.getLogger("second_brain")
router = APIRouter()

UPLOAD_ROLES = ("OPERATOR", "ADMIN", "CLIENT_ADMIN")   # Founder / Admin / Manager
MANAGE_ROLES = ("OPERATOR", "ADMIN")                    # delete/manage
# chat/ask: any authenticated user


def _workspace_for(ctx: AuthContext, requested: str = None) -> str:
    """Operators may target any workspace; everyone else is pinned to their tenant.
    Falls back to 'default' when a user has no tenant."""
    if ctx.role in ("OPERATOR", "ADMIN") and requested:
        return requested
    return ctx.tenant_id or "default"


# ── Config ────────────────────────────────────────────────────────────────────
@router.get("/api/brain/config")
def brain_config(ctx: AuthContext = Depends(require_user)):
    return {
        "role":         ctx.role,
        "role_label":   brain_db.role_label(ctx.role),
        "can_upload":   ctx.role in UPLOAD_ROLES,
        "can_manage":   ctx.role in MANAGE_ROLES,
        "folders":      brain_enrich.DEFAULT_FOLDERS,
        "workspace":    ctx.tenant_id or "default",
        "archival_ready": brain_archive.archival_available(),
        "kb_ready":     brain_kb.brain_kb_configured(),   # separate Second Brain KB configured?
    }


# ── Upload (file) ─────────────────────────────────────────────────────────────
@router.post("/api/brain/upload")
async def upload_document(
    file: UploadFile = File(...),
    workspace: Optional[str] = Form(None),
    folder: Optional[str] = Form(None),           # optional manual folder override
    ctx: AuthContext = Depends(require_role(*UPLOAD_ROLES)),
):
    """Upload → extract text → AI enrich (summary/decisions/folder/tags) →
    archive original + text to S3 → ingest text into FAISS. Returns the doc record."""
    if not brain_archive.archival_available():
        raise HTTPException(status_code=503, detail="Archival storage not configured (set BRAIN_S3_BUCKET).")

    ws = _workspace_for(ctx, workspace)
    filename = file.filename or "upload"
    data = await file.read()
    if not data:
        raise HTTPException(status_code=400, detail="Empty file.")

    # 1. extract text
    text, doc_type, ex_meta = brain_extract.extract_text(filename, data)
    if not text.strip():
        raise HTTPException(status_code=422, detail=f"Could not extract text: {ex_meta.get('error', 'no text found')}")

    # 2. AI enrichment (summary, decisions, folder, tags) — never blocks on failure
    enrich = brain_enrich.enrich_document(text, filename)
    chosen_folder = folder or enrich["folder"]

    # 3. archive original + extracted text to S3 (the "originals" store — never
    #    served to employees; only used for record-of-source + admin retrieval)
    doc_id = brain_db.make_doc_id(ws)
    backend = brain_archive.get_backend()
    try:
        s3_orig = backend.store_original(ws, chosen_folder, doc_id, filename, data)
        s3_text = backend.store_text(ws, doc_id, text)
    except Exception as e:
        raise HTTPException(status_code=502, detail=f"Archival failed: {e}")

    # 4. ingest the extracted text into the Second Brain KB (text passed directly)
    kb = brain_kb.ingest_text(
        doc_id=doc_id, full_text=text, title=enrich["title"],
        workspace=ws, folder=chosen_folder, extra_tags=enrich["tags"],
        metadata={"title": enrich["title"], "doc_type": doc_type, "uploaded_by": ctx.user_id},
    )
    if not kb.get("ok"):
        # best-effort: keep the record but flag ingest failure
        logger.error(f"KB ingest failed for {doc_id}: {kb.get('error')}")

    # 5. store the document record
    record = brain_db.put_document({
        "doc_id":          doc_id,
        "workspace_id":    ws,
        "folder":          chosen_folder,
        "title":           enrich["title"],
        "filename":        filename,
        "doc_type":        doc_type,
        "doc_kind":        enrich["doc_kind"],
        "summary":         enrich["summary"],
        "key_decisions":   enrich["key_decisions"],
        "tags":            kb.get("tags", []),
        "s3_key_original": s3_orig,
        "s3_key_text":     s3_text,
        "chunks":          kb.get("chunks", 0),
        "uploaded_by":     ctx.user_id,
        "source":          "upload",
        "ingest_ok":       bool(kb.get("ok")),
    })
    return {"document": record, "ingest": kb, "extract_meta": ex_meta}


# ── Ingest (URL) ──────────────────────────────────────────────────────────────
class UrlIngest(BaseModel):
    url: str
    workspace: Optional[str] = None
    folder: Optional[str] = None


@router.post("/api/brain/ingest-url")
def ingest_url(body: UrlIngest, ctx: AuthContext = Depends(require_role(*UPLOAD_ROLES))):
    if not brain_archive.archival_available():
        raise HTTPException(status_code=503, detail="Archival storage not configured (set BRAIN_S3_BUCKET).")
    if not body.url.strip():
        raise HTTPException(status_code=400, detail="url required")

    ws = _workspace_for(ctx, body.workspace)
    text, doc_type, ex_meta = brain_extract.extract_url(body.url)
    if not text.strip():
        raise HTTPException(status_code=422, detail=f"Could not extract text from URL: {ex_meta.get('error','no text')}")

    enrich = brain_enrich.enrich_document(text, body.url)
    chosen_folder = body.folder or enrich["folder"]

    doc_id = brain_db.make_doc_id(ws)
    backend = brain_archive.get_backend()
    try:
        s3_text = backend.store_text(ws, doc_id, text)
    except Exception as e:
        raise HTTPException(status_code=502, detail=f"Archival failed: {e}")

    kb = brain_kb.ingest_text(
        doc_id=doc_id, full_text=text, title=enrich["title"],
        workspace=ws, folder=chosen_folder, extra_tags=enrich["tags"],
        metadata={"title": enrich["title"], "doc_type": doc_type, "source_url": body.url},
    )
    record = brain_db.put_document({
        "doc_id":          doc_id,
        "workspace_id":    ws,
        "folder":          chosen_folder,
        "title":           enrich["title"],
        "filename":        body.url,
        "doc_type":        "url",
        "doc_kind":        enrich["doc_kind"],
        "summary":         enrich["summary"],
        "key_decisions":   enrich["key_decisions"],
        "tags":            kb.get("tags", []),
        "s3_key_original": "",
        "s3_key_text":     s3_text,
        "chunks":          kb.get("chunks", 0),
        "uploaded_by":     ctx.user_id,
        "source":          "url",
        "source_url":      body.url,
        "ingest_ok":       bool(kb.get("ok")),
    })
    return {"document": record, "ingest": kb}


# ── List / get / delete documents ─────────────────────────────────────────────
@router.get("/api/brain/documents")
def list_docs(workspace: Optional[str] = None, folder: Optional[str] = None,
              ctx: AuthContext = Depends(require_user)):
    ws = _workspace_for(ctx, workspace)
    docs = brain_db.list_documents(ws, folder)
    # Team members see metadata (title/summary/folder) but never the original file
    # location — strip S3 keys for non-managers.
    can_manage = ctx.role in UPLOAD_ROLES
    for d in docs:
        if not can_manage:
            d.pop("s3_key_original", None)
            d.pop("s3_key_text", None)
    return {"documents": docs, "count": len(docs), "workspace": ws}


@router.get("/api/brain/document/{doc_id}")
def get_doc(doc_id: str, ctx: AuthContext = Depends(require_user)):
    d = brain_db.get_document(doc_id)
    if not d:
        raise HTTPException(status_code=404, detail="Document not found")
    # workspace guard: non-operators only see their own workspace's docs
    if ctx.role not in ("OPERATOR", "ADMIN") and d.get("workspace_id") != (ctx.tenant_id or "default"):
        raise HTTPException(status_code=404, detail="Document not found")
    if ctx.role not in UPLOAD_ROLES:
        d.pop("s3_key_original", None)
        d.pop("s3_key_text", None)
    return d


@router.delete("/api/brain/document/{doc_id}")
def delete_doc(doc_id: str, ctx: AuthContext = Depends(require_role(*MANAGE_ROLES))):
    d = brain_db.get_document(doc_id)
    if not d:
        raise HTTPException(status_code=404, detail="Document not found")
    # remove from KB (FAISS), archive (S3), and the record
    try:
        brain_kb.delete_doc(doc_id)
    except Exception as e:
        logger.error(f"KB delete failed for {doc_id}: {e}")
    try:
        backend = brain_archive.get_backend()
        for key in (d.get("s3_key_original"), d.get("s3_key_text")):
            if key:
                backend.delete(key)
    except Exception as e:
        logger.error(f"S3 delete failed for {doc_id}: {e}")
    brain_db.delete_document(doc_id)
    return {"deleted": True, "doc_id": doc_id}


# ── Folders ───────────────────────────────────────────────────────────────────
@router.get("/api/brain/folders")
def folders(workspace: Optional[str] = None, ctx: AuthContext = Depends(require_user)):
    ws = _workspace_for(ctx, workspace)
    counts = brain_db.folder_counts(ws)
    # always include the canonical folders (even with 0 docs) for a stable UI
    out = []
    for f in brain_enrich.DEFAULT_FOLDERS:
        out.append({"folder": f, "count": counts.get(f, 0)})
    # include any ad-hoc folders that exist in data but aren't canonical
    for f, c in counts.items():
        if f not in brain_enrich.DEFAULT_FOLDERS:
            out.append({"folder": f, "count": c})
    return {"folders": out, "workspace": ws}


# ── Ask (grounded, cited) ─────────────────────────────────────────────────────
class AskBody(BaseModel):
    question: str
    workspace: Optional[str] = None
    folder: Optional[str] = None
    conversation_id: Optional[str] = None   # if set, persist this turn to that thread


@router.post("/api/brain/ask")
def ask(body: AskBody, ctx: AuthContext = Depends(require_user)):
    """Grounded, cited answer from the company KB. Everyone (incl. Team Members)
    may ask. Never returns original files — only synthesized answers + citations.

    If conversation_id is provided (and owned by this user), the Q&A turn is
    persisted to that conversation thread."""
    if not body.question.strip():
        raise HTTPException(status_code=400, detail="question required")
    ws = _workspace_for(ctx, body.workspace)

    result = brain_kb.answer_question(body.question, ws, body.folder)

    # log for the dashboard (topics + knowledge gaps)
    brain_db.log_question(ws, ctx.user_id, body.question, result)

    # persist the turn to the conversation thread if one was supplied and owned by user
    if body.conversation_id:
        conv = brain_db.get_conversation(body.conversation_id)
        if conv and conv.get("user_id") == ctx.user_id:
            updated = brain_db.append_turn(body.conversation_id, {
                "question":      body.question,
                "answer":        result.get("answer"),
                "citations":     result.get("citations", []),
                "confidence":    result.get("confidence"),
                "grounded":      result.get("grounded"),
                "knowledge_gap": result.get("knowledge_gap"),
                "folder":        body.folder,
            })
            if updated:
                result["conversation_id"] = body.conversation_id
                result["conversation_title"] = updated.get("title")

    return result


# ── Diagnostic (temporary — remove after debugging) ───────────────────────────
class DebugAskBody(BaseModel):
    question: str
    workspace: Optional[str] = None
    folder: Optional[str] = None


@router.post("/api/brain/debug-ask")
def debug_ask(body: DebugAskBody, ctx: AuthContext = Depends(require_role(*MANAGE_ROLES))):
    """Surfaces every step of answering (retrieval count, raw KB response shape, raw
    model output) so we can see exactly where a 'knowledge gap' comes from.
    Restricted to managers/leadership. Remove this endpoint after debugging."""
    ws = _workspace_for(ctx, body.workspace)
    return brain_kb.debug_answer(body.question, ws, body.folder)


# ── Ask conversations (per-user threads) ──────────────────────────────────────
@router.get("/api/brain/conversations")
def list_convs(workspace: Optional[str] = None, ctx: AuthContext = Depends(require_user)):
    """This user's Ask conversation threads (metadata only), newest first."""
    ws = _workspace_for(ctx, workspace)
    return {"conversations": brain_db.list_conversations(ws, ctx.user_id)}


class NewConvBody(BaseModel):
    workspace: Optional[str] = None
    title: Optional[str] = None


@router.post("/api/brain/conversations")
def new_conv(body: NewConvBody, ctx: AuthContext = Depends(require_user)):
    """Start a new Ask conversation thread for this user."""
    ws = _workspace_for(ctx, body.workspace)
    return brain_db.create_conversation(ws, ctx.user_id, body.title or "New conversation")


@router.get("/api/brain/conversation/{conversation_id}")
def get_conv(conversation_id: str, ctx: AuthContext = Depends(require_user)):
    """Full thread (with turns). Only the owner may read it."""
    conv = brain_db.get_conversation(conversation_id)
    if not conv or conv.get("user_id") != ctx.user_id:
        raise HTTPException(status_code=404, detail="Conversation not found")
    return conv


@router.delete("/api/brain/conversation/{conversation_id}")
def del_conv(conversation_id: str, ctx: AuthContext = Depends(require_user)):
    """Delete a thread. Only the owner may delete it."""
    conv = brain_db.get_conversation(conversation_id)
    if not conv or conv.get("user_id") != ctx.user_id:
        raise HTTPException(status_code=404, detail="Conversation not found")
    brain_db.delete_conversation(conversation_id)
    return {"deleted": True, "conversation_id": conversation_id}


class RenameConvBody(BaseModel):
    title: str


@router.patch("/api/brain/conversation/{conversation_id}")
def rename_conv(conversation_id: str, body: RenameConvBody, ctx: AuthContext = Depends(require_user)):
    """Rename a thread. Only the owner may rename it."""
    conv = brain_db.get_conversation(conversation_id)
    if not conv or conv.get("user_id") != ctx.user_id:
        raise HTTPException(status_code=404, detail="Conversation not found")
    return brain_db.rename_conversation(conversation_id, body.title)


# ── Settings: model configuration ─────────────────────────────────────────────
@router.get("/api/brain/models")
def available_models(ctx: AuthContext = Depends(require_role(*MANAGE_ROLES))):
    """List the models the account can invoke, for the Settings dropdowns."""
    return {"models": brain_settings.list_available_models()}


@router.get("/api/brain/settings")
def get_settings(ctx: AuthContext = Depends(require_role(*MANAGE_ROLES))):
    """Current effective model config (what's in effect + where it comes from)."""
    return brain_settings.get_effective_config()


class BrainSettingsBody(BaseModel):
    enrich_model: Optional[str] = None
    answer_model: Optional[str] = None


@router.put("/api/brain/settings")
def put_settings(body: BrainSettingsBody, ctx: AuthContext = Depends(require_role(*MANAGE_ROLES))):
    """Set enrich/answer models. Empty string clears a field (back to env/default)."""
    return brain_settings.save_config(enrich_model=body.enrich_model, answer_model=body.answer_model)


# ── Dashboard ─────────────────────────────────────────────────────────────────
_STOPWORDS = set("the a an of to in for on and or is are was what how do does can "
                 "our we i you my me with about which that this from at by as be "
                 "have has need want".split())


def _topics_from_questions(questions: list, top: int = 8) -> list:
    words = Counter()
    for q in questions:
        for w in (q.get("question", "") or "").lower().split():
            w = "".join(ch for ch in w if ch.isalnum())
            if len(w) > 3 and w not in _STOPWORDS:
                words[w] += 1
    return [{"topic": w, "count": c} for w, c in words.most_common(top)]


@router.get("/api/brain/dashboard")
def dashboard(workspace: Optional[str] = None, ctx: AuthContext = Depends(require_role(*UPLOAD_ROLES))):
    """Founder/Manager view: documents, questions, popular topics, knowledge gaps."""
    ws = _workspace_for(ctx, workspace)
    docs = brain_db.list_documents(ws)
    questions = brain_db.list_questions(ws)

    gaps = [q for q in questions if q.get("knowledge_gap")]
    fcounts = brain_db.folder_counts(ws)

    # doc-type distribution
    kinds = Counter(d.get("doc_kind", "other") for d in docs)

    return {
        "workspace":       ws,
        "documents_total": len(docs),
        "chunks_total":    sum(int(d.get("chunks", 0)) for d in docs),
        "questions_total": len(questions),
        "questions_answered": len([q for q in questions if q.get("grounded")]),
        "knowledge_gaps":  len(gaps),
        "folders":         [{"folder": f, "count": c} for f, c in sorted(fcounts.items(), key=lambda x: -x[1])],
        "doc_kinds":       [{"kind": k, "count": c} for k, c in kinds.most_common()],
        "popular_topics":  _topics_from_questions(questions),
        "recent_gaps":     [{"question": q.get("question"), "asked_at": q.get("asked_at")} for q in gaps[:10]],
        "recent_questions":[{"question": q.get("question"), "grounded": q.get("grounded"),
                             "confidence": q.get("confidence"), "asked_at": q.get("asked_at")} for q in questions[:10]],
    }
