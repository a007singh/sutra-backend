"""
brain_sync.py — The sync engine (delta detection + ingest)
==========================================================
Given a configured connector, this:
  1. instantiates the connector from stored config,
  2. lists items (external_id + version) from the source,
  3. compares each item's version against the last-synced version (DynamoDB),
  4. for NEW or CHANGED items → fetches content, runs it through the EXISTING
     ingestion pipeline (brain_extract → brain_enrich → brain_kb.ingest_text),
     and records the mapping external_id → doc_id + version,
  5. for items that VANISHED from the source → deletes them from the brain (KB +
     archive + doc record) and removes the sync-item record,
  6. updates the connector's status/last_synced/item_count.

This reuses the Second Brain's existing ingestion — a connector is just another way
to get a (filename, bytes) pair into the same pipeline as a manual upload. So sync'd
documents behave identically to uploaded ones (enrichment, folders, citations, KB).

Delta detection = compare stored version vs. current version. Unchanged items are
skipped entirely (no re-fetch, no re-embed) — cheap and fast on repeat syncs.
"""

import logging
from datetime import datetime

import brain_connectors_db as cdb
from brain_connectors_base import get_connector_class

# Existing Second Brain ingestion modules (already deployed in the backend).
import brain_extract
import brain_enrich
import brain_kb
import brain_db
import brain_archive

logger = logging.getLogger("brain_sync")


def _build_connector(conn_record: dict):
    """Instantiate a connector object from a stored connector record (with secrets)."""
    ctype = conn_record.get("connector_type")
    cls = get_connector_class(ctype)
    if not cls:
        raise ValueError(f"Unknown connector type: {ctype}")
    return cls(conn_record.get("config", {}))


def _ingest_one(workspace_id: str, connector_id: str, item, fetched, existing_doc_id=None) -> str:
    """Run one fetched item through the EXISTING ingestion pipeline — mirroring the
    real upload handler in second_brain.py exactly (same function signatures).
    Returns the new doc_id.

    If existing_doc_id is provided (a CHANGED item), we delete the old doc first
    (KB vectors + archive + record) then ingest fresh, so the KB stays consistent.
    """
    # 1. get text: connector may provide pre-extracted text, else extract from bytes.
    #    brain_extract.extract_text returns a TUPLE: (text, doc_type, meta).
    if fetched.text:
        text, doc_type, ex_meta = fetched.text, "text", {}
    else:
        text, doc_type, ex_meta = brain_extract.extract_text(fetched.filename, fetched.data)

    if not text or not text.strip():
        logger.info(f"[{connector_id}] '{item.title}' produced no text — skipping "
                    f"({ex_meta.get('error','no text')})")
        return None

    # 2. if replacing a changed doc, remove the old version first (idempotent update)
    if existing_doc_id:
        try:
            brain_kb.delete_doc(existing_doc_id)          # KB uses delete_doc(doc_id)
        except Exception as e:
            logger.warning(f"[{connector_id}] delete old KB doc {existing_doc_id}: {e}")
        try:
            brain_db.delete_document(existing_doc_id)     # db uses delete_document(doc_id)
        except Exception as e:
            logger.warning(f"[{connector_id}] delete old record {existing_doc_id}: {e}")

    # 3. AI enrichment — enrich_document(text, filename) — text FIRST
    enrich = brain_enrich.enrich_document(text, fetched.filename)
    # folder: connector's forced folder wins, else the enrichment's choice
    chosen_folder = item.folder_hint or enrich["folder"]

    # 4. new doc_id + archive original + text to S3 (same as upload path)
    doc_id = brain_db.make_doc_id(workspace_id)
    if brain_archive.archival_available():
        backend = brain_archive.get_backend()
        try:
            s3_orig = backend.store_original(workspace_id, chosen_folder, doc_id,
                                             fetched.filename, fetched.data or text.encode("utf-8"))
            s3_text = backend.store_text(workspace_id, doc_id, text)
        except Exception as e:
            logger.warning(f"[{connector_id}] archival failed for {doc_id}: {e}")
            s3_orig = s3_text = None
    else:
        s3_orig = s3_text = None

    # 5. ingest text into the brain KB — exact signature from second_brain.py
    kb = brain_kb.ingest_text(
        doc_id=doc_id, full_text=text, title=enrich["title"],
        workspace=workspace_id, folder=chosen_folder, extra_tags=enrich["tags"],
        metadata={"title": enrich["title"], "doc_type": doc_type,
                  "source": f"connector:{connector_id}", "source_url": item.url},
    )
    if not kb.get("ok"):
        logger.error(f"[{connector_id}] KB ingest failed for {doc_id}: {kb.get('error')}")

    # 6. store the document record via put_document (same shape as upload)
    brain_db.put_document({
        "doc_id":          doc_id,
        "workspace_id":    workspace_id,
        "folder":          chosen_folder,
        "title":           enrich["title"],
        "filename":        fetched.filename,
        "doc_type":        doc_type,
        "doc_kind":        enrich["doc_kind"],
        "summary":         enrich["summary"],
        "key_decisions":   enrich["key_decisions"],
        "tags":            kb.get("tags", []),
        "s3_key_original": s3_orig,
        "s3_key_text":     s3_text,
        "chunks":          kb.get("chunks", 0),
        "uploaded_by":     f"connector:{connector_id}",
        "source":          "connector",
        "source_url":      item.url,
        "origin_connector": connector_id,
        "ingest_ok":       bool(kb.get("ok")),
    })
    return doc_id


def sync_connector(connector_id: str) -> dict:
    """Run a full sync for one connector. Returns a summary dict."""
    conn = cdb.get_connector(connector_id, with_secrets=True)
    if not conn:
        return {"error": "connector not found"}
    # NOTE: we intentionally do NOT check conn["enabled"] here. The enabled flag
    # controls only BACKGROUND auto-sync (see sync_all_enabled). A direct call to
    # sync_connector() is a MANUAL "Sync now" and must always work, even when the
    # connector's auto-sync is paused.
    workspace_id = conn.get("workspace_id", "default")
    summary = {"connector_id": connector_id, "added": 0, "updated": 0,
               "unchanged": 0, "deleted": 0, "errors": 0, "error_details": []}

    cdb.update_connector_status(connector_id, "syncing")

    try:
        connector = _build_connector(conn)
        source_items = connector.list_items()
    except Exception as e:
        logger.error(f"[{connector_id}] list_items failed: {e}", exc_info=True)
        cdb.update_connector_status(connector_id, f"error: {str(e)[:120]}")
        return {**summary, "error": f"list failed: {e}"}

    # index existing sync-state by external_id
    existing = {si["external_id"]: si for si in cdb.list_sync_items(connector_id)}
    seen_external_ids = set()

    for item in source_items:
        seen_external_ids.add(item.external_id)
        prior = existing.get(item.external_id)
        try:
            if prior is None:
                # NEW item
                fetched = connector.fetch_content(item)
                doc_id = _ingest_one(workspace_id, connector_id, item, fetched)
                if doc_id:
                    cdb.upsert_sync_item(connector_id, item.external_id, doc_id, item.version, item.title)
                    summary["added"] += 1
            elif str(prior.get("version")) != str(item.version):
                # CHANGED item → re-ingest, replacing the old doc
                fetched = connector.fetch_content(item)
                doc_id = _ingest_one(workspace_id, connector_id, item, fetched,
                                     existing_doc_id=prior.get("doc_id"))
                if doc_id:
                    cdb.upsert_sync_item(connector_id, item.external_id, doc_id, item.version, item.title)
                    summary["updated"] += 1
            else:
                # UNCHANGED → skip (delta detection saves the work)
                summary["unchanged"] += 1
        except Exception as e:
            logger.error(f"[{connector_id}] item '{item.title}' failed: {e}", exc_info=True)
            summary["errors"] += 1
            summary["error_details"].append({"title": item.title, "error": str(e)[:200]})

    # DELETED items: in prior state but no longer present in the source
    for ext_id, si in existing.items():
        if ext_id not in seen_external_ids:
            try:
                doc_id = si.get("doc_id")
                if doc_id:
                    try: brain_kb.delete_doc(doc_id)
                    except Exception: pass
                    try: brain_db.delete_document(doc_id)
                    except Exception: pass
                cdb.delete_sync_item(connector_id, ext_id)
                summary["deleted"] += 1
            except Exception as e:
                logger.warning(f"[{connector_id}] delete of {ext_id} failed: {e}")

    total_items = len(seen_external_ids)
    status = "ok" if summary["errors"] == 0 else f"completed with {summary['errors']} errors"
    cdb.update_connector_status(connector_id, status, item_count=total_items)
    summary["status"] = status
    summary["total_items"] = total_items
    return summary


def sync_all_enabled() -> dict:
    """Scheduled-sync entrypoint: sync every ENABLED connector across all workspaces.
    Error-isolated — one connector failing does not stop the others. Skips connectors
    already in 'syncing' state (concurrency guard vs. a manual sync in progress).

    Returns a per-connector summary. Called by the scheduled Lambda / cron trigger.
    """
    results = {"synced": [], "skipped": [], "failed": [], "count": 0}
    try:
        connectors = cdb.list_all_connectors()
    except Exception as e:
        logger.error(f"sync_all_enabled: could not list connectors: {e}", exc_info=True)
        return {**results, "error": str(e)}

    for conn in connectors:
        cid = conn.get("connector_id")
        if not conn.get("enabled", True):
            # auto-sync paused for this connector (manual sync still works)
            results["skipped"].append({"connector_id": cid, "reason": "auto-sync paused"})
            continue
        if conn.get("last_status") == "syncing":
            # a manual or prior scheduled sync is mid-flight — don't double-run
            results["skipped"].append({"connector_id": cid, "reason": "already syncing"})
            continue
        try:
            summary = sync_connector(cid)
            results["synced"].append(summary)
            results["count"] += 1
        except Exception as e:
            logger.error(f"sync_all_enabled: connector {cid} failed: {e}", exc_info=True)
            results["failed"].append({"connector_id": cid, "error": str(e)[:200]})
            try:
                cdb.update_connector_status(cid, f"error: {str(e)[:120]}")
            except Exception:
                pass
    return results
