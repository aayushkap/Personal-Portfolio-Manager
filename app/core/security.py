"""Shared-secret authentication and response hardening for the API.

Only the pfe server holds ``PBE_API_SECRET``; browsers never call this API
directly.  Every route requires the secret through a global dependency, and the
app refuses to start when the secret is missing or too short.
"""

from __future__ import annotations

import hmac
import os

from fastapi import HTTPException, Request, status

SECRET_ENV = "PBE_API_SECRET"
SECRET_HEADER = "X-PBE-Secret"
# secrets.token_urlsafe(32) -> 43 characters encoding 32 random bytes.
MIN_SECRET_LENGTH = 43

SECURITY_HEADERS = {
    "Cache-Control": "no-store",
    "X-Content-Type-Options": "nosniff",
    "X-Frame-Options": "DENY",
    "Content-Security-Policy": "default-src 'none'; frame-ancestors 'none'",
    "Referrer-Policy": "no-referrer",
    "Strict-Transport-Security": "max-age=63072000; includeSubDomains",
}


def load_api_secret() -> bytes:
    """Return the configured secret, or raise so the process cannot serve."""
    secret = os.getenv(SECRET_ENV, "")
    if len(secret) < MIN_SECRET_LENGTH:
        raise RuntimeError(
            f"{SECRET_ENV} must be set to at least {MIN_SECRET_LENGTH} characters. "
            'Generate one with: python -c "import secrets; '
            'print(secrets.token_urlsafe(32))"'
        )
    return secret.encode("utf-8")


def require_api_secret(request: Request) -> None:
    """Reject any request that does not carry the exact shared secret."""
    provided = request.headers.get(SECRET_HEADER, "")
    try:
        expected = load_api_secret()
    except RuntimeError:
        # Fail closed if the environment changed after startup.
        raise HTTPException(status.HTTP_503_SERVICE_UNAVAILABLE) from None
    if not hmac.compare_digest(provided.encode("utf-8"), expected):
        raise HTTPException(status.HTTP_401_UNAUTHORIZED, detail="Not authenticated")
