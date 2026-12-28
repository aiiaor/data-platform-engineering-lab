"""Shared control token for the trusted local lab."""

import hmac
import os

from fastapi import Header, HTTPException


def require_control_token(authorization: str | None = Header(default=None)) -> None:
    expected = os.getenv("PLATFORM_CONTROL_TOKEN", "")
    if not expected:
        raise HTTPException(status_code=503, detail="Pipeline controls are not configured")
    scheme, _, token = (authorization or "").partition(" ")
    if scheme.lower() != "bearer" or not token or not hmac.compare_digest(token.encode(), expected.encode()):
        raise HTTPException(status_code=401, detail="Invalid control token", headers={"WWW-Authenticate": "Bearer"})
