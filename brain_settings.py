"""
brain_settings.py — Second Brain runtime configuration
======================================================
Makes the enrich + answer models runtime-configurable from Settings, instead of
being baked into env vars. When a model reaches end-of-life (as they periodically
do on Bedrock), an admin just picks a new one from a dropdown — no redeploy.

Model resolution order (per model role):
    stored config (DynamoDB)  →  env var  →  built-in default

So nothing breaks if Settings is never touched (env var / default still apply),
and a Settings choice overrides the env var when present.

Config is stored as a single item in the existing sutra-brain-documents table
under a reserved doc_id (no new table needed) — a pragmatic single-row config.

Also lists the Anthropic + Nova models the account can actually invoke, so the
Settings dropdown is always current and never offers a model you lack access to.

Config:
  BRAIN_ENRICH_MODEL  — env fallback for the enrichment model
  BRAIN_ANSWER_MODEL  — env fallback for the answer-synthesis model
  AWS_REGION
"""

import os
import logging

import boto3

logger = logging.getLogger("brain_settings")

REGION = os.environ.get("AWS_REGION", "us-east-1")

# Built-in defaults (last-resort if neither stored config nor env var is set).
DEFAULT_ENRICH_MODEL = os.environ.get("BRAIN_ENRICH_MODEL", "us.amazon.nova-lite-v1:0")
DEFAULT_ANSWER_MODEL = os.environ.get("BRAIN_ANSWER_MODEL", "us.amazon.nova-pro-v1:0")

# Reuse the documents table with a reserved key for a single config row.
DOCS_TABLE = os.environ.get("BRAIN_DOCS_TABLE", "sutra-brain-documents")
CONFIG_DOC_ID = "__brain_config__"

_dynamodb = boto3.resource("dynamodb", region_name=REGION)
_table = _dynamodb.Table(DOCS_TABLE)


# ── Stored config (single row) ───────────────────────────────────────────────
def _get_stored() -> dict:
    try:
        r = _table.get_item(Key={"doc_id": CONFIG_DOC_ID})
        item = r.get("Item") or {}
        return {
            "enrich_model": item.get("enrich_model") or None,
            "answer_model": item.get("answer_model") or None,
        }
    except Exception as e:
        logger.error(f"read brain config failed: {e}")
        return {"enrich_model": None, "answer_model": None}


def save_config(enrich_model: str = None, answer_model: str = None) -> dict:
    """Persist model choices. Empty/None clears that field (falls back to env/default)."""
    stored = _get_stored()
    new_enrich = (enrich_model if enrich_model is not None else stored["enrich_model"]) or ""
    new_answer = (answer_model if answer_model is not None else stored["answer_model"]) or ""
    try:
        _table.put_item(Item={
            "doc_id":       CONFIG_DOC_ID,
            "enrich_model": new_enrich,
            "answer_model": new_answer,
            "is_config":    True,   # marker so list_documents can skip this row
        })
    except Exception as e:
        logger.error(f"save brain config failed: {e}")
        raise
    return get_effective_config()


# ── Effective model resolution (stored → env → default) ──────────────────────
def resolve_enrich_model() -> str:
    return _get_stored()["enrich_model"] or DEFAULT_ENRICH_MODEL


def resolve_answer_model() -> str:
    return _get_stored()["answer_model"] or DEFAULT_ANSWER_MODEL


def get_effective_config() -> dict:
    """What's actually in effect + where each value comes from (for the UI)."""
    stored = _get_stored()
    return {
        "enrich_model": {
            "effective": stored["enrich_model"] or DEFAULT_ENRICH_MODEL,
            "source":    "settings" if stored["enrich_model"] else "env_or_default",
            "stored":    stored["enrich_model"],
            "fallback":  DEFAULT_ENRICH_MODEL,
        },
        "answer_model": {
            "effective": stored["answer_model"] or DEFAULT_ANSWER_MODEL,
            "source":    "settings" if stored["answer_model"] else "env_or_default",
            "stored":    stored["answer_model"],
            "fallback":  DEFAULT_ANSWER_MODEL,
        },
    }


# ── Live model listing (for the dropdown) ────────────────────────────────────
def list_available_models() -> list:
    """List text models the account can invoke (Anthropic + Amazon Nova), returning
    the ID to actually pass to Converse. Prefers inference-profile IDs (us.â€¦) when
    a model requires them; falls back to the on-demand model ID.

    Returns: [{"id": <invoke id>, "name": <label>, "provider": <str>}]
    """
    out = []
    seen = set()
    try:
        bedrock = boto3.client("bedrock", region_name=REGION)

        # 1) Inference profiles (these are the us.â€¦ IDs Converse wants for newer models)
        try:
            profiles = bedrock.list_inference_profiles().get("inferenceProfileSummaries", [])
            for p in profiles:
                pid = p.get("inferenceProfileId", "")
                if not pid:
                    continue
                low = pid.lower()
                if ("anthropic" in low or "nova" in low) and pid not in seen:
                    seen.add(pid)
                    provider = "Anthropic" if "anthropic" in low else "Amazon"
                    out.append({"id": pid, "name": p.get("inferenceProfileName", pid), "provider": provider})
        except Exception as e:
            logger.info(f"list_inference_profiles unavailable: {e}")

        # 2) On-demand foundation models (bare IDs) — add any not covered by a profile
        try:
            fms = bedrock.list_foundation_models(byOutputModality="TEXT").get("modelSummaries", [])
            for m in fms:
                mid = m.get("modelId", "")
                prov = (m.get("providerName") or "").lower()
                inf = m.get("inferenceTypesSupported", []) or []
                if not mid or mid in seen:
                    continue
                if prov not in ("anthropic", "amazon"):
                    continue
                # only on-demand-invocable bare IDs here (profile IDs already added above)
                if "ON_DEMAND" in inf:
                    seen.add(mid)
                    out.append({"id": mid, "name": m.get("modelName", mid),
                                "provider": m.get("providerName", prov.title())})
        except Exception as e:
            logger.info(f"list_foundation_models unavailable: {e}")

    except Exception as e:
        logger.error(f"list_available_models failed: {e}")

    # Sort: Anthropic first, then by name
    out.sort(key=lambda x: (x["provider"] != "Anthropic", x["name"]))
    return out
