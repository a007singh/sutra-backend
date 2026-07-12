"""
brain_connector_box.py — Box (enterprise file storage) connector
================================================================
Pulls files from a Box folder into the Second Brain. Uses the Box v2 REST API.
Delta detection uses each file's `etag`, which Box changes whenever the file is
modified — so the sync engine re-ingests only changed files (analogous to Google
Drive's headRevisionId).

Config shape (stored per connector):
{
  "access_token": "<Box access token>",   # OAuth2 access token or developer token
  "folder_id":    "0",                       # Box folder ID to sync ("0" = All Files root)
  "folder":       "Product",                 # optional: force a Second Brain folder
  "recursive":    false                       # optional: descend into subfolders
}

Auth (Phase 1): a caller-provided Box access token (developer token for quick tests,
or an OAuth2 access token with read scope). Box access tokens expire in ~60 min;
OAuth refresh is a Phase-2 enhancement — the connector contract doesn't change when
we add it.

Finding the folder ID: open the folder in the Box web app; the URL is
https://*.app.box.com/folder/123 → the folder_id is 123. The root ("All Files") is 0.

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

logger = logging.getLogger("brain_connector_box")

# file extensions the existing extractor understands (by lowercase suffix)
_SUPPORTED_EXT = {
    "pdf", "docx", "doc", "xlsx", "xls", "pptx", "ppt",
    "txt", "md", "html", "htm", "csv", "eml",
}


@register_connector
class BoxConnector(BaseConnector):
    connector_type = "box"

    _API = "https://api.box.com/2.0"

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
        # Box /content returns a 302 redirect to the real download URL; urllib
        # follows redirects automatically. The Authorization header is only needed
        # for the initial api.box.com call.
        req = urllib.request.Request(url, headers=self._headers())
        with urllib.request.urlopen(req, timeout=60) as r:
            return r.read()

    @staticmethod
    def _ext_of(name: str) -> str:
        return name.rsplit(".", 1)[-1].lower() if "." in name else ""

    def validate(self) -> tuple:
        for k in ("access_token", "folder_id"):
            if not self.config.get(k):
                return False, f"Missing required config: {k}"
        try:
            # cheap call: get the folder's basic info
            meta = self._get_json(f"{self._API}/folders/{self.config['folder_id']}",
                                  {"fields": "id,name"})
            return True, f"Connected to Box folder '{meta.get('name', self.config['folder_id'])}'"
        except Exception as e:
            return False, f"Box connection failed: {e}"

    def _list_folder(self, folder_id: str, recursive: bool, acc: list, depth: int = 0):
        if depth > 20:
            return
        marker = None
        while True:
            params = {
                "fields": "id,name,type,etag,sha1,size,modified_at",
                "usemarker": "true",
                "limit": 200,
            }
            if marker:
                params["marker"] = marker
            resp = self._get_json(f"{self._API}/folders/{folder_id}/items", params)
            for entry in resp.get("entries", []):
                etype = entry.get("type")
                if etype == "folder":
                    if recursive:
                        self._list_folder(entry["id"], recursive, acc, depth + 1)
                    continue
                if etype == "file":
                    acc.append(entry)
            marker = resp.get("next_marker")
            if not marker:
                break

    def list_items(self) -> list:
        """Enumerate files in the folder with etag as the delta marker."""
        files = []
        self._list_folder(
            str(self.config["folder_id"]),
            bool(self.config.get("recursive", False)),
            files,
        )
        items = []
        for f in files:
            name = f.get("name", f["id"])
            ext = self._ext_of(name)
            if ext not in _SUPPORTED_EXT:
                logger.info(f"Skipping unsupported Box file type: {name}")
                continue
            # version marker: etag changes on every modification. Fall back to
            # file_version sha1 or modified_at if etag is somehow absent.
            version = f.get("etag")
            if version is None:
                version = f.get("sha1") or f.get("modified_at", "")
            items.append(ConnectorItem(
                external_id=str(f["id"]),
                title=name,
                version=str(version),
                mime_type="",
                url=f"https://app.box.com/file/{f['id']}",
                folder_hint=self.config.get("folder", ""),
                extra={"size": f.get("size")},
            ))
        return items

    def fetch_content(self, item: ConnectorItem) -> FetchedContent:
        """Download the file's bytes from Box."""
        data = self._get_bytes(f"{self._API}/files/{item.external_id}/content")
        # ensure filename has the right extension so brain_extract picks the parser
        name = item.title or f"box-{item.external_id}"
        return FetchedContent(filename=name, data=data, mime_type="")
