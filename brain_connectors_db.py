"""
brain_connectors_db.py — Connector storage & per-item sync state
================================================================
DynamoDB access for the sync layer. Two kinds of records in ONE table
(sutra-brain-connectors, PK connector_id):

1. Connector config records:
     connector_id = "CONN-...."          (the connector itself)
     record_type  = "connector"
     fields: connector_type, name, workspace_id, config (creds+scope), enabled,
             created_at, last_synced, last_status, item_count

2. Per-item sync-state records (children of a connector):
     connector_id = "CONN-....#item#<external_id>"   (composite so they share PK space)
     record_type  = "sync_item"
     fields: parent_connector_id, external_id, doc_id, version, title, last_synced

The engine reads sync_item records to know each item's last-synced version (delta
detection) and which brain doc_id it maps to (so edits update, deletes remove).

Secrets note: config (including tokens) is stored in the item. For production you'd
encrypt tokens (KMS) or store them in Secrets Manager and keep only a reference here.
Phase 1 stores them directly; the read path never returns them to non-admins.
"""

import os
import time
import uuid
import logging
from datetime import datetime, timezone
from decimal import Decimal

import boto3
from boto3.dynamodb.conditions import Attr

logger = logging.getLogger("brain_connectors_db")

REGION = os.environ.get("AWS_REGION", "us-east-1")
CONNECTORS_TABLE = os.environ.get("BRAIN_CONNECTORS_TABLE", "sutra-brain-connectors")

_dynamodb = boto3.resource("dynamodb", region_name=REGION)
TABLE = _dynamodb.Table(CONNECTORS_TABLE)


# ── float/Decimal helpers (DynamoDB rejects floats) ──────────────────────────
def _to_decimal(obj):
    if isinstance(obj, float):
        return Decimal(str(obj))
    if isinstance(obj, dict):
        return {k: _to_decimal(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_to_decimal(v) for v in obj]
    return obj


def _to_native(obj):
    if isinstance(obj, Decimal):
        return int(obj) if obj % 1 == 0 else float(obj)
    if isinstance(obj, dict):
        return {k: _to_native(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_to_native(v) for v in obj]
    return obj


def _utc_now_iso() -> str:
    """Timezone-aware UTC timestamp (ends with +00:00) so clients convert to local time."""
    return datetime.now(timezone.utc).isoformat()


def _item_pk(connector_id: str, external_id: str) -> str:
    return f"{connector_id}#item#{external_id}"


# ── Connector config CRUD ────────────────────────────────────────────────────
def make_connector_id() -> str:
    return f"CONN-{uuid.uuid4().hex[:12].upper()}"


def create_connector(workspace_id: str, connector_type: str, name: str, config: dict) -> dict:
    cid = make_connector_id()
    now = _utc_now_iso()
    item = {
        "connector_id":   cid,
        "record_type":    "connector",
        "workspace_id":   workspace_id or "default",
        "connector_type": connector_type,
        "name":           name or connector_type,
        "config":         config or {},
        "enabled":        True,
        "created_at":     now,
        "last_synced":    None,
        "last_status":    "never_synced",
        "item_count":     0,
        "ts":             int(time.time()),
    }
    TABLE.put_item(Item=_to_decimal(item))
    return _redact(_to_native(item))


def _redact(conn: dict) -> dict:
    """Strip secret-bearing config fields before returning to a client."""
    if not conn:
        return conn
    c = dict(conn)
    cfg = dict(c.get("config", {}))
    for secret_key in ("api_token", "access_token", "refresh_token", "client_secret", "password"):
        if secret_key in cfg:
            cfg[secret_key] = "••••••••"
    c["config"] = cfg
    return c


def get_connector(connector_id: str, with_secrets: bool = False) -> dict:
    r = TABLE.get_item(Key={"connector_id": connector_id})
    item = r.get("Item")
    if not item:
        return None
    item = _to_native(item)
    return item if with_secrets else _redact(item)


def list_connectors(workspace_id: str) -> list:
    """List connector config records for a workspace (redacted)."""
    fe = Attr("record_type").eq("connector") & Attr("workspace_id").eq(workspace_id or "default")
    items = []
    resp = TABLE.scan(FilterExpression=fe)
    items.extend(resp.get("Items", []))
    while "LastEvaluatedKey" in resp:
        resp = TABLE.scan(FilterExpression=fe, ExclusiveStartKey=resp["LastEvaluatedKey"])
        items.extend(resp.get("Items", []))
    items = [_redact(_to_native(i)) for i in items]
    items.sort(key=lambda x: x.get("created_at", ""), reverse=True)
    return items


def list_all_connectors() -> list:
    """All connector config records across every workspace (with secrets — for the
    scheduled sync engine only, never a client path). Used by sync_all_enabled()."""
    fe = Attr("record_type").eq("connector")
    items = []
    resp = TABLE.scan(FilterExpression=fe)
    items.extend(resp.get("Items", []))
    while "LastEvaluatedKey" in resp:
        resp = TABLE.scan(FilterExpression=fe, ExclusiveStartKey=resp["LastEvaluatedKey"])
        items.extend(resp.get("Items", []))
    return [_to_native(i) for i in items]


def update_connector_status(connector_id: str, status: str, item_count: int = None):
    expr = "SET last_status = :s, last_synced = :t"
    vals = {":s": status, ":t": _utc_now_iso()}
    if item_count is not None:
        expr += ", item_count = :c"
        vals[":c"] = item_count
    TABLE.update_item(Key={"connector_id": connector_id},
                      UpdateExpression=expr, ExpressionAttributeValues=vals)


def set_connector_enabled(connector_id: str, enabled: bool) -> dict:
    TABLE.update_item(Key={"connector_id": connector_id},
                      UpdateExpression="SET enabled = :e",
                      ExpressionAttributeValues={":e": bool(enabled)})
    return get_connector(connector_id)


def delete_connector(connector_id: str):
    """Delete the connector config AND all its sync-item records."""
    # delete item records first
    for si in list_sync_items(connector_id):
        TABLE.delete_item(Key={"connector_id": _item_pk(connector_id, si["external_id"])})
    TABLE.delete_item(Key={"connector_id": connector_id})


# ── Per-item sync-state CRUD ─────────────────────────────────────────────────
def list_sync_items(connector_id: str) -> list:
    """All sync-item records for a connector."""
    fe = Attr("record_type").eq("sync_item") & Attr("parent_connector_id").eq(connector_id)
    items = []
    resp = TABLE.scan(FilterExpression=fe)
    items.extend(resp.get("Items", []))
    while "LastEvaluatedKey" in resp:
        resp = TABLE.scan(FilterExpression=fe, ExclusiveStartKey=resp["LastEvaluatedKey"])
        items.extend(resp.get("Items", []))
    return [_to_native(i) for i in items]


def get_sync_item(connector_id: str, external_id: str) -> dict:
    r = TABLE.get_item(Key={"connector_id": _item_pk(connector_id, external_id)})
    return _to_native(r.get("Item")) if r.get("Item") else None


def upsert_sync_item(connector_id: str, external_id: str, doc_id: str, version: str, title: str):
    now = _utc_now_iso()
    item = {
        "connector_id":        _item_pk(connector_id, external_id),
        "record_type":         "sync_item",
        "parent_connector_id": connector_id,
        "external_id":         external_id,
        "doc_id":              doc_id,
        "version":             version,
        "title":               title,
        "last_synced":         now,
    }
    TABLE.put_item(Item=_to_decimal(item))


def delete_sync_item(connector_id: str, external_id: str):
    TABLE.delete_item(Key={"connector_id": _item_pk(connector_id, external_id)})
