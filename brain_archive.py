"""
brain_archive.py — Second Brain archival storage
=================================================
The "original files" store. Core principle of the Second Brain: employees NEVER
access original files — only the AI's grounded answers. So originals are archived
here (S3), and only extracted text is embedded into the KB.

Pluggable design: an ArchivalBackend interface with an S3 implementation now, and
room to add Confluence / SharePoint / GDrive later (Phase C) without touching
callers.

Two things get archived per document:
  1. the ORIGINAL file bytes (so the company retains the source of record)
  2. the EXTRACTED TEXT as a .txt object — this is what we hand to the KB Lambda's
     URL ingest path (via a presigned URL), keeping the KB Lambda unchanged.

Config:
  BRAIN_S3_BUCKET   — the archival bucket (required for S3 backend)
  BRAIN_S3_PREFIX   — key prefix (default "second-brain")
  AWS_REGION        — region (default us-east-1)
"""

import os
import io
import json
import logging
from datetime import datetime

logger = logging.getLogger("brain_archive")

REGION    = os.environ.get("AWS_REGION", "us-east-1")
S3_BUCKET = os.environ.get("BRAIN_S3_BUCKET", "")
S3_PREFIX = os.environ.get("BRAIN_S3_PREFIX", "second-brain")
PRESIGN_TTL = int(os.environ.get("BRAIN_PRESIGN_TTL", "3600"))  # seconds


class ArchivalBackend:
    """Interface every archival backend implements."""
    def store_original(self, workspace: str, folder: str, doc_id: str, filename: str, data: bytes) -> str:
        raise NotImplementedError

    def store_text(self, workspace: str, doc_id: str, text: str) -> str:
        raise NotImplementedError

    def presign(self, key: str) -> str:
        raise NotImplementedError

    def delete(self, key: str) -> bool:
        raise NotImplementedError


def _safe(seg: str) -> str:
    """Make a path segment S3-safe."""
    import re
    return re.sub(r"[^A-Za-z0-9._-]", "-", (seg or "").strip()) or "x"


class S3Backend(ArchivalBackend):
    def __init__(self, bucket: str = None, prefix: str = None):
        self.bucket = bucket or S3_BUCKET
        self.prefix = prefix or S3_PREFIX
        if not self.bucket:
            raise RuntimeError("BRAIN_S3_BUCKET is not set — cannot use S3 archival backend.")
        import boto3
        self.s3 = boto3.client("s3", region_name=REGION)

    def _key(self, *parts) -> str:
        return "/".join([self.prefix] + [_safe(p) for p in parts])

    def store_original(self, workspace: str, folder: str, doc_id: str, filename: str, data: bytes) -> str:
        key = self._key(workspace, "originals", folder, f"{doc_id}__{filename}")
        self.s3.put_object(Bucket=self.bucket, Key=key, Body=data)
        logger.info(f"archived original → s3://{self.bucket}/{key}")
        return key

    def store_text(self, workspace: str, doc_id: str, text: str) -> str:
        key = self._key(workspace, "text", f"{doc_id}.txt")
        self.s3.put_object(
            Bucket=self.bucket, Key=key,
            Body=text.encode("utf-8"), ContentType="text/plain; charset=utf-8",
        )
        logger.info(f"archived text → s3://{self.bucket}/{key}")
        return key

    def presign(self, key: str) -> str:
        return self.s3.generate_presigned_url(
            "get_object",
            Params={"Bucket": self.bucket, "Key": key},
            ExpiresIn=PRESIGN_TTL,
        )

    def delete(self, key: str) -> bool:
        try:
            self.s3.delete_object(Bucket=self.bucket, Key=key)
            return True
        except Exception as e:
            logger.error(f"S3 delete failed for {key}: {e}")
            return False


# ── Backend selector ──────────────────────────────────────────────────────────
_BACKEND = None

def get_backend() -> ArchivalBackend:
    """Return the configured archival backend (singleton). S3 for now."""
    global _BACKEND
    if _BACKEND is None:
        backend = os.environ.get("BRAIN_ARCHIVAL_BACKEND", "s3").lower()
        if backend == "s3":
            _BACKEND = S3Backend()
        else:
            raise RuntimeError(f"Unknown archival backend '{backend}'. Only 's3' is available in this build.")
    return _BACKEND


def archival_available() -> bool:
    """True if archival is configured (so the router can give a clean error if not)."""
    return bool(S3_BUCKET)
