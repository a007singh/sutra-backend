# ── Sutra backend (FastAPI) container ─────────────────────────────────────────
# Builds the FastAPI backend for AWS deployment (App Runner, or ECS/EC2).
#
# PLACEMENT: put this file at the BACKEND ROOT — the same folder that holds app/
# and the brain_*.py files. Docker COPY paths are relative to the build context
# (the folder you run `docker build` from), so it must sit alongside your code.
#
# Backend root layout this expects:
#   backend/
#     Dockerfile            <- this file
#     .dockerignore         <- excludes .venv/.env from the image
#     requirements.txt      <- generate from your venv (see README_deploy_backend.md)
#     app/                  <- main.py, routers/, ws/
#     brain_*.py            <- the Second Brain + connector modules (outside app/)

FROM python:3.12-slim

# Clean, predictable Python in containers
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

# ── (Optional) system build deps ──────────────────────────────────────────────
# Most of your deps (boto3, fastapi, uvicorn, faiss-cpu, python-docx, jinja2)
# install from prebuilt wheels and need nothing extra. If `pip install` later
# fails building a package from source, uncomment this block:
# RUN apt-get update && apt-get install -y --no-install-recommends build-essential \
#     && rm -rf /var/lib/apt/lists/*

# ── Python dependencies (copied first for layer caching) ──────────────────────
# Deps change less often than app code; copying requirements.txt alone here means
# Docker reuses the cached install layer whenever only your code changes.
COPY requirements.txt .
RUN pip install -r requirements.txt

# ── Application code ──────────────────────────────────────────────────────────
# Copies everything in the build context EXCEPT what .dockerignore excludes
# (crucially .venv and .env). This captures both app/ and the root brain_*.py files.
COPY . .

# ── Run as non-root (security best practice) ──────────────────────────────────
RUN useradd -m appuser && chown -R appuser:appuser /app
USER appuser

# ── Serve ─────────────────────────────────────────────────────────────────────
# App Runner/ECS send traffic to this port. Two production-critical differences
# from your local command:
#   --host 0.0.0.0  → accept connections from outside the container (NOT 127.0.0.1)
#   NO --reload     → reload is a dev-only feature; never in production
# (Your in-process scheduler starts fine here — startup events fire once. See the
#  README note about single-instance vs. scaling.)
EXPOSE 8009
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8009"]
