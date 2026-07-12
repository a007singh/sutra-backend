"""
auth.py
=======
Phase 2.2c — Cognito JWT validation (the security core).

Validates a Cognito-issued JWT on an incoming request, then resolves the
caller's AUTHORIZATION context (tenant, role, org-unit scope) from the
`users` table.

CRITICAL — this module is STANDALONE and OPT-IN:
  * Importing it changes nothing.
  * No existing endpoint requires auth because of this file.
  * Enforcement happens ONLY where YOU add `Depends(require_user)` — which is
    Phase 2.3, applied endpoint-by-endpoint. Until then your platform runs
    exactly as before. This prevents any big-bang lock-out.

What it does:
  1. Reads the Bearer token from the Authorization header.
  2. Verifies signature against the Cognito pool JWKS, plus issuer + expiry
     + token_use + audience (app client id).
  3. Looks up the user's authorization record (tenant/role/org_unit scope).
  4. Returns an AuthContext the route can use.

Dependencies: PyJWT with crypto  ->  pip install "pyjwt[crypto]"
(falls back to a clear error if not installed, so it never silently passes.)

Config: reads cognito_users_config.json (written by setup_cognito_users.py),
or env SUTRA_USER_POOL_ID / SUTRA_USER_POOL_REGION / SUTRA_APP_CLIENT_ID.
"""

import os
import json
import time
import urllib.request
from dataclasses import dataclass, field
from typing import Optional

from fastapi import Header, HTTPException, Depends

import db_utils_tenancy as t

# ── Config ────────────────────────────────────────────────────────────────────

_CONFIG_PATH = os.environ.get("COGNITO_USERS_CONFIG", "cognito_users_config.json")


def _load_cfg() -> dict:
    if os.environ.get("SUTRA_USER_POOL_ID") and os.environ.get("SUTRA_USER_POOL_REGION"):
        region  = os.environ["SUTRA_USER_POOL_REGION"]
        pool_id = os.environ["SUTRA_USER_POOL_ID"]
        return {
            "region":        region,
            "user_pool_id":  pool_id,
            "app_client_id": os.environ.get("SUTRA_APP_CLIENT_ID", ""),
            "issuer":        f"https://cognito-idp.{region}.amazonaws.com/{pool_id}",
            "jwks_uri":      f"https://cognito-idp.{region}.amazonaws.com/{pool_id}/.well-known/jwks.json",
        }
    with open(_CONFIG_PATH) as f:
        return json.load(f)


# ── JWKS cache (Cognito rotates rarely; cache with TTL) ───────────────────────

_JWKS_CACHE: dict = {"keys": None, "fetched_at": 0.0}
_JWKS_TTL = 3600.0  # 1 hour


def _get_jwks(jwks_uri: str) -> dict:
    now = time.time()
    if _JWKS_CACHE["keys"] and (now - _JWKS_CACHE["fetched_at"] < _JWKS_TTL):
        return _JWKS_CACHE["keys"]
    with urllib.request.urlopen(jwks_uri, timeout=5) as resp:
        keys = json.loads(resp.read())
    _JWKS_CACHE["keys"] = keys
    _JWKS_CACHE["fetched_at"] = now
    return keys


# ── Auth context ──────────────────────────────────────────────────────────────

@dataclass
class AuthContext:
    user_id:       str
    email:         str
    tenant_id:     str
    role:          str
    org_unit_ids:  list = field(default_factory=list)
    is_operator:   bool = False     # True for OPERATOR/ADMIN role (any tenant)
    claims:        dict = field(default_factory=dict)

    def visible_unit_ids(self) -> Optional[list]:
        """
        Org units this user may see, expanded to include nested descendants.
        None => tenant-wide visibility (no unit restriction).
        """
        if not self.org_unit_ids:
            return None  # tenant-wide (CLIENT_ADMIN / AUDITOR / operator)
        seen = []
        for uid in self.org_unit_ids:
            for d in t.get_descendant_unit_ids(uid, self.tenant_id):
                if d not in seen:
                    seen.append(d)
        return seen


# ── Token verification ────────────────────────────────────────────────────────

def _verify_jwt(token: str) -> dict:
    try:
        import jwt
        from jwt import algorithms
    except ImportError:
        raise HTTPException(
            status_code=500,
            detail="Auth dependency missing: install with  pip install \"pyjwt[crypto]\"",
        )

    cfg = _load_cfg()

    # Header tells us which key (kid) signed this token
    try:
        header = jwt.get_unverified_header(token)
    except Exception:
        raise HTTPException(status_code=401, detail="Malformed token")

    kid = header.get("kid")
    jwks = _get_jwks(cfg["jwks_uri"])
    key_data = next((k for k in jwks.get("keys", []) if k.get("kid") == kid), None)
    if not key_data:
        # kid not found — refresh JWKS once (key rotation) and retry
        _JWKS_CACHE["fetched_at"] = 0.0
        jwks = _get_jwks(cfg["jwks_uri"])
        key_data = next((k for k in jwks.get("keys", []) if k.get("kid") == kid), None)
    if not key_data:
        raise HTTPException(status_code=401, detail="Unknown signing key")

    public_key = algorithms.RSAAlgorithm.from_jwk(json.dumps(key_data))

    try:
        claims = jwt.decode(
            token,
            public_key,
            algorithms=["RS256"],
            issuer=cfg["issuer"],
            options={"verify_aud": False},  # Cognito access tokens use client_id, not aud
        )
    except jwt.ExpiredSignatureError:
        raise HTTPException(status_code=401, detail="Token expired")
    except jwt.InvalidIssuerError:
        raise HTTPException(status_code=401, detail="Invalid token issuer")
    except Exception as e:
        raise HTTPException(status_code=401, detail=f"Invalid token: {e}")

    # token_use must be 'access' or 'id'; reject anything else
    if claims.get("token_use") not in ("access", "id"):
        raise HTTPException(status_code=401, detail="Wrong token type")

    # Audience / client check (access tokens carry client_id; id tokens carry aud)
    app_client_id = cfg.get("app_client_id")
    if app_client_id:
        token_client = claims.get("client_id") or claims.get("aud")
        if token_client and token_client != app_client_id:
            raise HTTPException(status_code=401, detail="Token not for this app")

    return claims


# ── FastAPI dependencies (OPT-IN — used only where YOU add them) ──────────────

def _extract_bearer(authorization: Optional[str]) -> str:
    if not authorization or not authorization.lower().startswith("bearer "):
        raise HTTPException(status_code=401, detail="Missing bearer token")
    return authorization.split(" ", 1)[1].strip()


def require_user(authorization: Optional[str] = Header(default=None)) -> AuthContext:
    """
    FastAPI dependency: require a valid Cognito token + known user.
    Use as:  @router.get(...);  def handler(ctx: AuthContext = Depends(require_user))

    Adding this to a route is what turns ON auth for that route (Phase 2.3).
    """
    token  = _extract_bearer(authorization)
    claims = _verify_jwt(token)

    sub = claims.get("sub")
    if not sub:
        raise HTTPException(status_code=401, detail="Token missing subject")

    user = t.get_user(sub)
    if not user:
        raise HTTPException(status_code=403, detail="User not provisioned")
    if user.get("status") == "DISABLED":
        raise HTTPException(status_code=403, detail="User disabled")

    role      = user.get("role", "")
    tenant_id = t.record_tenant(user)
    # Model change: operators live IN their client tenant (no platform tenant).
    # is_operator is now determined by ROLE alone, not tenant.
    is_operator = role in t.PLATFORM_ROLES   # {"OPERATOR", "ADMIN"}

    return AuthContext(
        user_id      = sub,
        email        = user.get("email", claims.get("email", "")),
        tenant_id    = tenant_id,
        role         = role,
        org_unit_ids = user.get("org_unit_ids", []),
        is_operator  = is_operator,
        claims       = claims,
    )


def require_role(*allowed_roles: str):
    """
    Dependency factory: require the user to hold one of `allowed_roles`.
    Use as:  Depends(require_role("ADMIN", "CLIENT_ADMIN"))
    """
    def _dep(ctx: AuthContext = Depends(require_user)) -> AuthContext:
        if ctx.role not in allowed_roles:
            raise HTTPException(status_code=403, detail="Insufficient role")
        return ctx
    return _dep


def require_operator(ctx: AuthContext = Depends(require_user)) -> AuthContext:
    """Dependency: require a platform-tenant operator/admin (cross-tenant reach)."""
    if not ctx.is_operator:
        raise HTTPException(status_code=403, detail="Operator access required")
    return ctx


# ── Optional auth (resolves user if present, else None — never blocks) ────────

def optional_user(authorization: Optional[str] = Header(default=None)) -> Optional[AuthContext]:
    """
    Like require_user but returns None instead of raising when no/invalid token.
    Useful for routes that behave differently when authenticated but must still
    serve unauthenticated callers during the gradual 2.3 rollout.
    """
    if not authorization:
        return None
    try:
        return require_user(authorization)
    except HTTPException:
        return None
