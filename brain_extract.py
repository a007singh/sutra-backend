"""
brain_extract.py — Second Brain text extraction
================================================
Turns an uploaded file (or URL) into plain text for embedding into the KB.

Supported: PDF, Word (.docx), Excel (.xlsx), PowerPoint (.pptx), images
(via AWS Textract OCR), email (.eml), plain text/markdown/csv, and URLs.

Design notes:
- Extraction happens in the FastAPI backend (not the KB Lambda) so we control it
  and can iterate. The extracted text is then archived to S3 and ingested into the
  existing FAISS KB via its unchanged URL path.
- Each extractor degrades gracefully: if a library is unavailable or a file is
  malformed, it returns a clear error string rather than raising, so one bad
  upload never takes down the endpoint.
- Images/scanned docs use AWS Textract (native, no binary dependency). If Textract
  isn't desired, the caller can skip image types.

Optional dependencies (install what you need):
  pip install pypdf python-docx openpyxl python-pptx
Textract uses boto3 (already present). Email/txt/csv use the stdlib.
"""

import io
import os
import re
import json
import logging
from typing import Tuple

logger = logging.getLogger("brain_extract")

REGION = os.environ.get("AWS_REGION", "us-east-1")

# Map extensions to a normalized doc_type
EXT_TYPE = {
    ".pdf": "pdf", ".docx": "word", ".doc": "word",
    ".xlsx": "excel", ".xls": "excel", ".csv": "csv",
    ".pptx": "powerpoint", ".ppt": "powerpoint",
    ".png": "image", ".jpg": "image", ".jpeg": "image", ".tiff": "image", ".tif": "image",
    ".eml": "email", ".msg": "email",
    ".txt": "text", ".md": "text", ".markdown": "text", ".log": "text",
    ".html": "html", ".htm": "html",
}

MAX_TEXT_CHARS = 500_000  # safety cap on extracted text


def doc_type_for(filename: str) -> str:
    ext = os.path.splitext(filename or "")[1].lower()
    return EXT_TYPE.get(ext, "unknown")


def _cap(text: str) -> str:
    text = (text or "").strip()
    if len(text) > MAX_TEXT_CHARS:
        return text[:MAX_TEXT_CHARS] + "\n\n[...truncated...]"
    return text


# ── PDF ───────────────────────────────────────────────────────────────────────
def _extract_pdf(data: bytes) -> Tuple[str, dict]:
    try:
        from pypdf import PdfReader
    except Exception:
        try:
            from PyPDF2 import PdfReader  # fallback name
        except Exception:
            return "", {"error": "pypdf not installed (pip install pypdf)"}
    try:
        reader = PdfReader(io.BytesIO(data))
        pages = []
        for i, page in enumerate(reader.pages):
            try:
                pages.append(page.extract_text() or "")
            except Exception:
                pages.append("")
        text = "\n\n".join(pages)
        meta = {"pages": len(reader.pages)}
        if not text.strip():
            # Likely a scanned PDF — fall back to Textract OCR
            ocr, ocr_meta = _extract_image_textract(data)
            if ocr.strip():
                meta.update({"ocr": True, **ocr_meta})
                return _cap(ocr), meta
            meta["note"] = "No embedded text; OCR yielded nothing."
        return _cap(text), meta
    except Exception as e:
        return "", {"error": f"PDF parse failed: {e}"}


# ── Word ──────────────────────────────────────────────────────────────────────
def _extract_docx(data: bytes) -> Tuple[str, dict]:
    try:
        import docx  # python-docx
    except Exception:
        return "", {"error": "python-docx not installed (pip install python-docx)"}
    try:
        d = docx.Document(io.BytesIO(data))
        parts = [p.text for p in d.paragraphs if p.text]
        # include table text
        for tbl in d.tables:
            for row in tbl.rows:
                cells = [c.text for c in row.cells if c.text]
                if cells:
                    parts.append(" | ".join(cells))
        return _cap("\n".join(parts)), {"paragraphs": len(d.paragraphs)}
    except Exception as e:
        return "", {"error": f"DOCX parse failed: {e}"}


# ── Excel ─────────────────────────────────────────────────────────────────────
def _extract_xlsx(data: bytes) -> Tuple[str, dict]:
    try:
        import openpyxl
    except Exception:
        return "", {"error": "openpyxl not installed (pip install openpyxl)"}
    try:
        wb = openpyxl.load_workbook(io.BytesIO(data), read_only=True, data_only=True)
        parts = []
        for ws in wb.worksheets:
            parts.append(f"# Sheet: {ws.title}")
            for row in ws.iter_rows(values_only=True):
                vals = [str(c) for c in row if c is not None]
                if vals:
                    parts.append(" | ".join(vals))
        return _cap("\n".join(parts)), {"sheets": len(wb.worksheets)}
    except Exception as e:
        return "", {"error": f"XLSX parse failed: {e}"}


# ── CSV ───────────────────────────────────────────────────────────────────────
def _extract_csv(data: bytes) -> Tuple[str, dict]:
    try:
        text = data.decode("utf-8", errors="replace")
        return _cap(text), {"note": "csv as text"}
    except Exception as e:
        return "", {"error": f"CSV parse failed: {e}"}


# ── PowerPoint ────────────────────────────────────────────────────────────────
def _extract_pptx(data: bytes) -> Tuple[str, dict]:
    try:
        from pptx import Presentation  # python-pptx
    except Exception:
        return "", {"error": "python-pptx not installed (pip install python-pptx)"}
    try:
        prs = Presentation(io.BytesIO(data))
        parts = []
        for i, slide in enumerate(prs.slides, 1):
            parts.append(f"# Slide {i}")
            for shape in slide.shapes:
                if shape.has_text_frame:
                    for para in shape.text_frame.paragraphs:
                        line = "".join(run.text for run in para.runs)
                        if line:
                            parts.append(line)
        return _cap("\n".join(parts)), {"slides": len(prs.slides)}
    except Exception as e:
        return "", {"error": f"PPTX parse failed: {e}"}


# ── Image / scanned (AWS Textract) ────────────────────────────────────────────
def _extract_image_textract(data: bytes) -> Tuple[str, dict]:
    try:
        import boto3
        tx = boto3.client("textract", region_name=REGION)
        resp = tx.detect_document_text(Document={"Bytes": data})
        lines = [b["Text"] for b in resp.get("Blocks", []) if b.get("BlockType") == "LINE"]
        return _cap("\n".join(lines)), {"ocr": True, "lines": len(lines)}
    except Exception as e:
        return "", {"error": f"Textract OCR failed: {e}"}


# ── Email (.eml) ──────────────────────────────────────────────────────────────
def _extract_email(data: bytes) -> Tuple[str, dict]:
    try:
        from email import message_from_bytes
        from email.policy import default as default_policy
        msg = message_from_bytes(data, policy=default_policy)
        headers = []
        for h in ("From", "To", "Cc", "Date", "Subject"):
            v = msg.get(h)
            if v:
                headers.append(f"{h}: {v}")
        body = ""
        if msg.is_multipart():
            for part in msg.walk():
                if part.get_content_type() == "text/plain":
                    body += part.get_content()
        else:
            body = msg.get_content()
        text = "\n".join(headers) + "\n\n" + (body or "")
        return _cap(text), {"subject": msg.get("Subject", ""), "from": msg.get("From", "")}
    except Exception as e:
        return "", {"error": f"Email parse failed: {e}"}


# ── Plain text / markdown ─────────────────────────────────────────────────────
def _extract_text(data: bytes) -> Tuple[str, dict]:
    try:
        return _cap(data.decode("utf-8", errors="replace")), {}
    except Exception as e:
        return "", {"error": f"Text decode failed: {e}"}


# ── HTML ──────────────────────────────────────────────────────────────────────
def _extract_html(data: bytes) -> Tuple[str, dict]:
    try:
        raw = data.decode("utf-8", errors="replace")
        # strip scripts/styles then tags (lightweight, no bs4 dependency)
        raw = re.sub(r"<(script|style)[^>]*>.*?</\1>", " ", raw, flags=re.S | re.I)
        text = re.sub(r"<[^>]+>", " ", raw)
        text = re.sub(r"\s+", " ", text)
        return _cap(text), {"note": "html stripped"}
    except Exception as e:
        return "", {"error": f"HTML parse failed: {e}"}


# ── Dispatch ──────────────────────────────────────────────────────────────────
def extract_text(filename: str, data: bytes) -> Tuple[str, str, dict]:
    """
    Extract text from a file's bytes.
    Returns (text, doc_type, meta). On failure text == "" and meta['error'] is set.
    """
    dtype = doc_type_for(filename)
    ext = os.path.splitext(filename or "")[1].lower()

    if dtype == "pdf":
        text, meta = _extract_pdf(data)
    elif dtype == "word":
        text, meta = _extract_docx(data)
    elif dtype == "excel":
        text, meta = _extract_xlsx(data)
    elif dtype == "csv":
        text, meta = _extract_csv(data)
    elif dtype == "powerpoint":
        text, meta = _extract_pptx(data)
    elif dtype == "image":
        text, meta = _extract_image_textract(data)
    elif dtype == "email":
        text, meta = _extract_email(data)
    elif dtype == "html":
        text, meta = _extract_html(data)
    elif dtype == "text":
        text, meta = _extract_text(data)
    else:
        # last resort: try to decode as text
        text, meta = _extract_text(data)
        meta["note"] = f"Unknown type '{ext}', decoded as text"
        dtype = "text"

    meta["doc_type"] = dtype
    return text, dtype, meta


# ── URL fetch (for the URL upload path) ───────────────────────────────────────
def extract_url(url: str) -> Tuple[str, str, dict]:
    """Fetch a URL and extract text. Uses urllib (stdlib) to avoid a hard requests
    dependency. HTML is stripped; PDFs are parsed."""
    try:
        import urllib.request
        req = urllib.request.Request(url, headers={"User-Agent": "Sutra-SecondBrain/1.0"})
        with urllib.request.urlopen(req, timeout=30) as r:
            ctype = r.headers.get("Content-Type", "")
            raw = r.read()
        if "pdf" in ctype or url.lower().endswith(".pdf"):
            text, meta = _extract_pdf(raw)
            return text, "pdf", meta
        # assume html/text
        text, meta = _extract_html(raw)
        return text, "url", {**meta, "content_type": ctype}
    except Exception as e:
        return "", "url", {"error": f"URL fetch failed: {e}"}
