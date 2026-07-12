"""
brain_connector_confluence.py — Confluence knowledge-source connector
=====================================================================
Pulls pages from a Confluence space into the Second Brain. Uses the Confluence
Cloud REST API. Delta detection uses each page's version.number — when someone
edits a page, its version bumps, and the sync engine re-ingests only that page.

Config shape (stored per connector):
{
  "base_url":  "https://your-domain.atlassian.net/wiki",
  "email":     "you@company.com",          # Atlassian account email
  "api_token": "<atlassian API token>",     # from id.atlassian.com/manage/api-tokens
  "space_key": "ENG",                        # which space to sync
  "folder":    "Product"                     # optional: force a Second Brain folder for all pages
}

Auth: Confluence Cloud uses HTTP Basic with email + API token.
No third-party SDK required — uses urllib (stdlib) so it runs anywhere.
"""

import json
import base64
import logging
import urllib.request
import urllib.parse
from typing import Optional

from brain_connectors_base import (
    BaseConnector, ConnectorItem, FetchedContent, register_connector
)

logger = logging.getLogger("brain_connector_confluence")


@register_connector
class ConfluenceConnector(BaseConnector):
    connector_type = "confluence"

    def _auth_header(self) -> str:
        email = self.config.get("email", "")
        token = self.config.get("api_token", "")
        raw = f"{email}:{token}".encode()
        return "Basic " + base64.b64encode(raw).decode()

    def _base(self) -> str:
        return self.config.get("base_url", "").rstrip("/")

    def _get(self, path: str, params: dict = None) -> dict:
        url = self._base() + path
        if params:
            url += "?" + urllib.parse.urlencode(params)
        req = urllib.request.Request(url, headers={
            "Authorization": self._auth_header(),
            "Accept": "application/json",
        })
        with urllib.request.urlopen(req, timeout=30) as r:
            return json.loads(r.read().decode())

    def validate(self) -> tuple:
        for k in ("base_url", "email", "api_token", "space_key"):
            if not self.config.get(k):
                return False, f"Missing required config: {k}"
        try:
            # cheap call: fetch the space
            space = self._get(f"/rest/api/space/{self.config['space_key']}")
            name = space.get("name", self.config["space_key"])
            return True, f"Connected to Confluence space '{name}'"
        except Exception as e:
            return False, f"Confluence connection failed: {e}"

    def list_items(self) -> list:
        """Enumerate all pages in the space with their version numbers (for delta)."""
        space_key = self.config["space_key"]
        items = []
        start = 0
        limit = 50
        while True:
            resp = self._get("/rest/api/content", {
                "spaceKey": space_key,
                "type": "page",
                "status": "current",
                "expand": "version",
                "start": start,
                "limit": limit,
            })
            results = resp.get("results", [])
            for pg in results:
                ver = str(pg.get("version", {}).get("number", "1"))
                items.append(ConnectorItem(
                    external_id=str(pg["id"]),
                    title=pg.get("title", f"Page {pg['id']}"),
                    version=ver,                       # bumps on every edit → delta signal
                    mime_type="text/html",
                    url=f"{self._base()}/spaces/{space_key}/pages/{pg['id']}",
                    folder_hint=self.config.get("folder", ""),
                    extra={"space_key": space_key},
                ))
            # pagination
            if len(results) < limit:
                break
            start += limit
            if start > 5000:  # safety cap
                logger.warning("Confluence list_items hit 5000-page safety cap")
                break
        return items

    def fetch_content(self, item: ConnectorItem) -> FetchedContent:
        """Fetch a page's body as HTML → return as text (Confluence is native text)."""
        pg = self._get(f"/rest/api/content/{item.external_id}", {
            "expand": "body.storage",
        })
        html = pg.get("body", {}).get("storage", {}).get("value", "")
        # We return the HTML as bytes with a .html filename so brain_extract's HTML
        # path strips tags — OR return text directly. We give bytes+.html so the
        # existing extractor handles entity/tag cleanup uniformly.
        title = item.title or f"page-{item.external_id}"
        return FetchedContent(
            filename=f"{title}.html",
            data=html.encode("utf-8"),
            mime_type="text/html",
        )
