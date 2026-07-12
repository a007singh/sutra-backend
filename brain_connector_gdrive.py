"""
brain_connector_gdrive.py — Google Drive knowledge-source connector
===================================================================
Pulls files from a Google Drive folder into the Second Brain. Uses the Drive v3
REST API. Delta detection uses each file's modifiedTime (and headRevisionId when
available) — when a file changes, its modifiedTime advances and the sync engine
re-ingests only that file.

Config shape (stored per connector):
{
  "access_token": "<OAuth access token>",   # a Google OAuth2 access token with drive.readonly
  "folder_id":    "<Drive folder id>",        # which folder to sync (files directly under it)
  "folder":       "Product",                  # optional: force a Second Brain folder for all files
  "recursive":    false                        # optional: also descend into subfolders
}

Auth note (Phase 1): we accept a caller-provided OAuth access token (drive.readonly
scope). Token refresh / full OAuth handshake is a Phase-2 concern — for now the
token is provided in config (e.g. via a service-account flow the operator runs, or
a short-lived token for a first sync). The tool contract does not change when we add
refresh later.

Google Workspace native files (Docs/Sheets/Slides) are EXPORTED to a portable format
(docx/xlsx/pdf) so the existing extractor can parse them. Binary files (pdf/docx/...)
are downloaded as-is.

No third-party SDK required — uses urllib (stdlib).
"""

import json
import logging
import urllib.request
import urllib.parse
from typing import Optional

from brain_connectors_base import (
    BaseConnector, ConnectorItem, FetchedContent, register_connector
)

logger = logging.getLogger("brain_connector_gdrive")

# Google Workspace native types → export MIME + file extension the extractor understands
_EXPORT_MAP = {
    "application/vnd.google-apps.document":     ("application/vnd.openxmlformats-officedocument.wordprocessingml.document", "docx"),
    "application/vnd.google-apps.spreadsheet":  ("application/vnd.openxmlformats-officedocument.spreadsheetml.sheet", "xlsx"),
    "application/vnd.google-apps.presentation": ("application/pdf", "pdf"),
}

# common binary types we ingest directly → extension for the extractor
_EXT_BY_MIME = {
    "application/pdf": "pdf",
    "application/vnd.openxmlformats-officedocument.wordprocessingml.document": "docx",
    "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet": "xlsx",
    "application/vnd.openxmlformats-officedocument.presentationml.presentation": "pptx",
    "text/plain": "txt",
    "text/html": "html",
    "text/csv": "csv",
    "text/markdown": "md",
}


@register_connector
class GoogleDriveConnector(BaseConnector):
    connector_type = "gdrive"

    def _headers(self) -> dict:
        return {"Authorization": f"Bearer {self.config.get('access_token','')}"}

    def _get_json(self, url: str, params: dict = None) -> dict:
        if params:
            url += "?" + urllib.parse.urlencode(params)
        req = urllib.request.Request(url, headers={**self._headers(), "Accept": "application/json"})
        with urllib.request.urlopen(req, timeout=30) as r:
            return json.loads(r.read().decode())

    def _get_bytes(self, url: str, params: dict = None) -> bytes:
        if params:
            url += "?" + urllib.parse.urlencode(params)
        req = urllib.request.Request(url, headers=self._headers())
        with urllib.request.urlopen(req, timeout=60) as r:
            return r.read()

    def validate(self) -> tuple:
        for k in ("access_token", "folder_id"):
            if not self.config.get(k):
                return False, f"Missing required config: {k}"
        try:
            # cheap call: get folder metadata
            meta = self._get_json(
                f"https://www.googleapis.com/drive/v3/files/{self.config['folder_id']}",
                {"fields": "id,name,mimeType", "supportsAllDrives": "true"},
            )
            return True, f"Connected to Drive folder '{meta.get('name', self.config['folder_id'])}'"
        except Exception as e:
            return False, f"Google Drive connection failed: {e}"

    def _list_folder(self, folder_id: str, recursive: bool, acc: list, depth: int = 0):
        if depth > 20:
            return
        page_token = None
        while True:
            params = {
                "q": f"'{folder_id}' in parents and trashed = false",
                "fields": "nextPageToken, files(id,name,mimeType,modifiedTime,headRevisionId)",
                "pageSize": 100,
                "supportsAllDrives": "true",
                "includeItemsFromAllDrives": "true",
            }
            if page_token:
                params["pageToken"] = page_token
            resp = self._get_json("https://www.googleapis.com/drive/v3/files", params)
            for f in resp.get("files", []):
                mime = f.get("mimeType", "")
                if mime == "application/vnd.google-apps.folder":
                    if recursive:
                        self._list_folder(f["id"], recursive, acc, depth + 1)
                    continue
                acc.append(f)
            page_token = resp.get("nextPageToken")
            if not page_token:
                break

    def list_items(self) -> list:
        """Enumerate files in the folder with a version marker (headRevisionId or modifiedTime)."""
        files = []
        self._list_folder(
            self.config["folder_id"],
            bool(self.config.get("recursive", False)),
            files,
        )
        items = []
        for f in files:
            mime = f.get("mimeType", "")
            # skip types we can't handle (unless it's an exportable Google-native type)
            if mime not in _EXPORT_MAP and mime not in _EXT_BY_MIME:
                logger.info(f"Skipping unsupported Drive file type: {mime} ({f.get('name')})")
                continue
            version = f.get("headRevisionId") or f.get("modifiedTime", "")
            items.append(ConnectorItem(
                external_id=str(f["id"]),
                title=f.get("name", f["id"]),
                version=str(version),                  # changes on edit → delta signal
                mime_type=mime,
                url=f"https://drive.google.com/file/d/{f['id']}/view",
                folder_hint=self.config.get("folder", ""),
                extra={},
            ))
        return items

    def fetch_content(self, item: ConnectorItem) -> FetchedContent:
        """Download (binary) or export (Google-native) the file's content as bytes."""
        fid = item.external_id
        mime = item.mime_type
        if mime in _EXPORT_MAP:
            export_mime, ext = _EXPORT_MAP[mime]
            data = self._get_bytes(
                f"https://www.googleapis.com/drive/v3/files/{fid}/export",
                {"mimeType": export_mime},
            )
        else:
            ext = _EXT_BY_MIME.get(mime, "bin")
            data = self._get_bytes(
                f"https://www.googleapis.com/drive/v3/files/{fid}",
                {"alt": "media", "supportsAllDrives": "true"},
            )
        # build a filename with the right extension so brain_extract picks the parser
        base = item.title or f"file-{fid}"
        if not base.lower().endswith(f".{ext}"):
            base = f"{base}.{ext}"
        return FetchedContent(filename=base, data=data, mime_type=mime)
