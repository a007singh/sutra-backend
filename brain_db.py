"""
brain_db.py — Second Brain data model
======================================
DynamoDB tables (NEW — never touches regulatory or tenancy tables):
  sutra-brain-documents   (PK doc_id)      — document records + enrichment
  sutra-brain-questions   (PK question_id) — question log for the dashboard

Workspaces reuse the platform's tenancy: a workspace_id is a tenant_id (or
"default" when a user has no tenant). No new workspace table — we lean on what
exists, tagged into the KB.

Role labels: the Second Brain presents friendlier role names mapped onto the
platform's existing RBAC roles, so nothing about auth changes:
  OPERATOR      → Leadership (founders, CEO, CxOs, senior leadership)
  ADMIN         → Admin
  CLIENT_ADMIN  → Manager
  VIEWER        → Team Member
"""

import os
import time
import uuid
import decimal
import logging
from datetime import datetime, timezone

import boto3

logger = logging.getLogger("brain_db")

REGION = os.environ.get("AWS_REGION", "us-east-1")
dynamodb = boto3.resource("dynamodb", region_name=REGION)

DOCS_TABLE      = os.environ.get("BRAIN_DOCS_TABLE", "sutra-brain-documents")
QUESTIONS_TABLE = os.environ.get("BRAIN_QUESTIONS_TABLE", "sutra-brain-questions")

CONVERSATIONS_TABLE = os.environ.get("BRAIN_CONVERSATIONS_TABLE", "sutra-brain-conversations")

TABLE_DOCS          = dynamodb.Table(DOCS_TABLE)
TABLE_QUESTIONS     = dynamodb.Table(QUESTIONS_TABLE)
TABLE_CONVERSATIONS = dynamodb.Table(CONVERSATIONS_TABLE)


# ── Role labels (presentation only; RBAC unchanged) ──────────────────────────
ROLE_LABELS = {
    # "Leadership" intentionally covers founders, CEO, CxOs, and senior leadership —
    # the people who own the company's knowledge and control uploads/permissions.
    "OPERATOR":     "Leadership",
    "ADMIN":        "Admin",
    "CLIENT_ADMIN": "Manager",
    "VIEWER":       "Team Member",
    "APPROVER":     "Team Member",
    "AUDITOR":      "Team Member",
}

def role_label(role: str) -> str:
    return ROLE_LABELS.get((role or "").upper(), "Team Member")


def _utc_now_iso() -> str:
    """Timezone-aware UTC ISO timestamp (ends with +00:00) so clients render local time."""
    return datetime.now(timezone.utc).isoformat()


# ── Decimal helpers (DynamoDB rejects floats) ────────────────────────────────
def _floats_to_decimal(obj):
    if isinstance(obj, float):
        return decimal.Decimal(str(obj))
    if isinstance(obj, dict):
        return {k: _floats_to_decimal(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_floats_to_decimal(i) for i in obj]
    return obj

def _decimals_to_native(obj):
    if isinstance(obj, decimal.Decimal):
        # int if whole, else float
        return int(obj) if obj % 1 == 0 else float(obj)
    if isinstance(obj, dict):
        return {k: _decimals_to_native(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_decimals_to_native(i) for i in obj]
    return obj


# ── Documents ────────────────────────────────────────────────────────────────
def make_doc_id(workspace: str) -> str:
    return f"BRAIN-{(workspace or 'default')[:12].upper()}-{uuid.uuid4().hex[:10].upper()}"


def put_document(doc: dict) -> dict:
    """Store a document record. Expects keys: doc_id, workspace_id, folder, title,
    filename, doc_type, summary, key_decisions, tags, s3_key_original, s3_key_text,
    chunks, uploaded_by, source."""
    item = dict(doc)
    item.setdefault("created_at", _utc_now_iso())
    item.setdefault("ts", int(time.time()))
    TABLE_DOCS.put_item(Item=_floats_to_decimal(item))
    return _decimals_to_native(item)


def get_document(doc_id: str) -> dict:
    r = TABLE_DOCS.get_item(Key={"doc_id": doc_id})
    return _decimals_to_native(r.get("Item")) if r.get("Item") else None


def delete_document(doc_id: str):
    TABLE_DOCS.delete_item(Key={"doc_id": doc_id})


def list_documents(workspace_id: str = None, folder: str = None, limit: int = 500) -> list:
    """List documents, optionally scoped to a workspace/folder. Uses scan with a
    filter (fine for the document volumes a company second-brain will hold; can be
    swapped for a GSI later)."""
    from boto3.dynamodb.conditions import Attr
    kwargs = {}
    fe = None
    if workspace_id:
        fe = Attr("workspace_id").eq(workspace_id)
    if folder and folder != "All":
        cond = Attr("folder").eq(folder)
        fe = cond if fe is None else (fe & cond)
    if fe is not None:
        kwargs["FilterExpression"] = fe

    items = []
    resp = TABLE_DOCS.scan(**kwargs)
    items.extend(resp.get("Items", []))
    while "LastEvaluatedKey" in resp and len(items) < limit:
        resp = TABLE_DOCS.scan(ExclusiveStartKey=resp["LastEvaluatedKey"], **kwargs)
        items.extend(resp.get("Items", []))

    items = [_decimals_to_native(i) for i in items]
    # skip the reserved single-row config item (stored in this table)
    items = [i for i in items if not i.get("is_config") and i.get("doc_id") != "__brain_config__"]
    items.sort(key=lambda x: x.get("ts", 0), reverse=True)
    return items[:limit]


def folder_counts(workspace_id: str = None) -> dict:
    """Count documents per folder (for the library + dashboard)."""
    docs = list_documents(workspace_id)
    counts = {}
    for d in docs:
        f = d.get("folder", "Uncategorized")
        counts[f] = counts.get(f, 0) + 1
    return counts


# ── Question log (dashboard: questions asked, topics, knowledge gaps) ─────────
def log_question(workspace_id: str, user_id: str, question: str, result: dict):
    """Record a question + how it was answered, for dashboard analytics."""
    qid = f"Q-{uuid.uuid4().hex[:12].upper()}"
    item = {
        "question_id":   qid,
        "workspace_id":  workspace_id or "default",
        "user_id":       user_id or "unknown",
        "question":      (question or "")[:1000],
        "grounded":      bool(result.get("grounded")),
        "knowledge_gap": bool(result.get("knowledge_gap")),
        "confidence":    result.get("confidence", "none"),
        "chunks_found":  int(result.get("chunks_found", 0)),
        "asked_at":      _utc_now_iso(),
        "ts":            int(time.time()),
    }
    try:
        TABLE_QUESTIONS.put_item(Item=_floats_to_decimal(item))
    except Exception as e:
        logger.error(f"log_question failed: {e}")
    return qid


def list_questions(workspace_id: str = None, limit: int = 1000) -> list:
    from boto3.dynamodb.conditions import Attr
    kwargs = {}
    if workspace_id:
        kwargs["FilterExpression"] = Attr("workspace_id").eq(workspace_id)
    items = []
    resp = TABLE_QUESTIONS.scan(**kwargs)
    items.extend(resp.get("Items", []))
    while "LastEvaluatedKey" in resp and len(items) < limit:
        resp = TABLE_QUESTIONS.scan(ExclusiveStartKey=resp["LastEvaluatedKey"], **kwargs)
        items.extend(resp.get("Items", []))
    items = [_decimals_to_native(i) for i in items]
    items.sort(key=lambda x: x.get("ts", 0), reverse=True)
    return items[:limit]


# ── Ask conversations (per-user chat threads) ────────────────────────────────
# Separate from sutra-brain-questions (which is a cross-user analytics log for the
# dashboard). This stores the actual back-and-forth threads, one per user.

def make_conversation_id() -> str:
    return f"BC-{uuid.uuid4().hex[:14].upper()}"


def create_conversation(workspace_id: str, user_id: str, title: str = "New conversation") -> dict:
    cid = make_conversation_id()
    now = _utc_now_iso()
    item = {
        "conversation_id": cid,
        "workspace_id":    workspace_id or "default",
        "user_id":         user_id or "unknown",
        "title":           (title or "New conversation")[:120],
        "turns":           [],
        "created_at":      now,
        "updated_at":      now,
        "ts":              int(time.time()),
    }
    TABLE_CONVERSATIONS.put_item(Item=_floats_to_decimal(item))
    return _decimals_to_native(item)


def get_conversation(conversation_id: str) -> dict:
    r = TABLE_CONVERSATIONS.get_item(Key={"conversation_id": conversation_id})
    return _decimals_to_native(r.get("Item")) if r.get("Item") else None


def list_conversations(workspace_id: str, user_id: str, limit: int = 100) -> list:
    """List a single user's conversations in a workspace, newest first.
    Metadata only (no turns) — for the sidebar."""
    from boto3.dynamodb.conditions import Attr
    fe = Attr("workspace_id").eq(workspace_id or "default") & Attr("user_id").eq(user_id or "unknown")
    items = []
    resp = TABLE_CONVERSATIONS.scan(FilterExpression=fe)
    items.extend(resp.get("Items", []))
    while "LastEvaluatedKey" in resp and len(items) < limit:
        resp = TABLE_CONVERSATIONS.scan(FilterExpression=fe, ExclusiveStartKey=resp["LastEvaluatedKey"])
        items.extend(resp.get("Items", []))
    items = [_decimals_to_native(i) for i in items]
    # strip turns for the list view (keep it light)
    for i in items:
        i["turn_count"] = len(i.get("turns", []))
        i.pop("turns", None)
    items.sort(key=lambda x: x.get("updated_at", ""), reverse=True)
    return items[:limit]


def append_turn(conversation_id: str, turn: dict) -> dict:
    """Append a Q&A turn to a conversation and bump updated_at. If it's the first
    turn, set the title from the question."""
    conv = get_conversation(conversation_id)
    if not conv:
        return None
    turns = conv.get("turns", [])
    turn = dict(turn)
    turn["ts"] = int(time.time())
    turns.append(turn)
    now = _utc_now_iso()
    title = conv.get("title") or "New conversation"
    if len([t for t in turns]) == 1 and (title == "New conversation" or not title):
        # derive a title from the first question
        q = (turn.get("question") or "").strip()
        title = (q[:60] + "…") if len(q) > 60 else (q or "New conversation")
    TABLE_CONVERSATIONS.update_item(
        Key={"conversation_id": conversation_id},
        UpdateExpression="SET turns = :t, updated_at = :u, title = :ti",
        ExpressionAttributeValues={
            ":t": _floats_to_decimal(turns), ":u": now, ":ti": title[:120],
        },
    )
    conv["turns"] = turns
    conv["updated_at"] = now
    conv["title"] = title
    return _decimals_to_native(conv)


def delete_conversation(conversation_id: str):
    TABLE_CONVERSATIONS.delete_item(Key={"conversation_id": conversation_id})


def rename_conversation(conversation_id: str, title: str) -> dict:
    TABLE_CONVERSATIONS.update_item(
        Key={"conversation_id": conversation_id},
        UpdateExpression="SET title = :ti, updated_at = :u",
        ExpressionAttributeValues={":ti": (title or "Untitled")[:120], ":u": _utc_now_iso()},
    )
    return get_conversation(conversation_id)
