"""
brain_connectors_base.py — Connector abstraction for the Second Brain sync layer
================================================================================
The pluggable interface every knowledge-source connector implements (Confluence,
Google Drive, SharePoint, Notion, S3, …). A connector's ONLY job is to enumerate
and fetch documents from an external system. The sync engine (brain_sync.py) handles
delta detection and feeds fetched content into the existing ingestion pipeline
(brain_extract → brain_enrich → brain_kb.ingest_text).

Design goals:
- Adding a new source = implement this interface. No changes to the sync engine or
  ingestion pipeline.
- Reuses the regulatory scrape→delta→ingest philosophy: connectors provide a stable
  external_id + a version marker per item, so the engine can detect what changed.

Every connector returns ConnectorItem objects. The engine compares each item's
`version` against the last-synced version (stored in DynamoDB) to decide whether it
is new, changed, unchanged, or deleted.
"""

from dataclasses import dataclass, field
from typing import Optional


@dataclass
class ConnectorItem:
    """One document in an external system, as seen by a connector."""
    external_id: str                    # stable ID in the source system (e.g. Confluence page id, Drive file id)
    title: str                          # human-readable title
    version: str                        # a marker that CHANGES when the doc changes
                                        #   (Confluence: version.number; Drive: modifiedTime/headRevisionId; S3: ETag)
    mime_type: str = ""                 # if known, helps extraction pick a parser
    url: str = ""                       # source URL (for reference/citation)
    folder_hint: str = ""               # optional folder suggestion from the source (e.g. Confluence space)
    extra: dict = field(default_factory=dict)  # connector-specific metadata


@dataclass
class FetchedContent:
    """The actual content of an item, fetched on demand."""
    filename: str                       # a filename with an extension so the extractor picks the right parser
    data: bytes = b""                   # raw bytes (for binary formats: pdf/docx/xlsx)
    text: str = ""                      # OR already-extracted text (for native-text sources like Confluence HTML)
    mime_type: str = ""


class BaseConnector:
    """Interface every connector implements.

    A connector is constructed with its config (credentials + scope, e.g. which
    Confluence space or Drive folder). It must implement list_items() and
    fetch_content(); everything else (delta, ingest, state) is the engine's job.
    """

    # a short, stable type key used in storage + the UI (e.g. "confluence", "gdrive")
    connector_type: str = "base"

    def __init__(self, config: dict):
        """config holds credentials + scope. Shape is connector-specific; see each
        connector's docstring. Never log secrets."""
        self.config = config or {}

    def validate(self) -> tuple:
        """Cheap connectivity/credential check. Returns (ok: bool, message: str).
        Called when a connector is added, before the first sync."""
        raise NotImplementedError

    def list_items(self) -> list:
        """Enumerate all documents in scope. Returns list[ConnectorItem].
        Should include a `version` per item that changes when the item changes, so
        the engine can detect deltas without fetching full content."""
        raise NotImplementedError

    def fetch_content(self, item: ConnectorItem) -> FetchedContent:
        """Fetch one item's content. Return EITHER raw bytes + a filename with the
        right extension (binary formats), OR already-extracted text (native-text
        sources). The engine routes bytes through brain_extract; text is used directly."""
        raise NotImplementedError

    # optional: connectors may override to report a display label
    def describe(self) -> str:
        return f"{self.connector_type} connector"


# ── Connector registry ────────────────────────────────────────────────────────
# Maps a connector_type string to its class. brain_sync uses this to instantiate
# the right connector from stored config. New connectors register here.
_REGISTRY: dict = {}


def register_connector(cls):
    """Class decorator (or call) to register a connector implementation."""
    _REGISTRY[cls.connector_type] = cls
    return cls


def get_connector_class(connector_type: str):
    return _REGISTRY.get(connector_type)


def available_connector_types() -> list:
    return sorted(_REGISTRY.keys())
