"""Sign short-lived playback links for stored quote clips."""

import base64
import hmac
import json
import os
from time import time

from dotenv import dotenv_values

from .auth import PROJECT_ENV_FILE

CLIP_LINK_TTL_SECONDS = 300


def load_clip_signing_key(value: str | None) -> bytes | None:
    if value is None:
        local = dotenv_values(PROJECT_ENV_FILE, interpolate=False)
        value = os.getenv("CLIP_LINK_SIGNING_KEY", local.get("CLIP_LINK_SIGNING_KEY") or "")
    if not value:
        return None
    key = value.encode()
    if len(key) < 32:
        raise ValueError("CLIP_LINK_SIGNING_KEY must be at least 32 bytes.")
    return key


def _signature(key: bytes, job_id: str, quote_id: str, claims: str) -> str:
    message = json.dumps([job_id, quote_id, claims], separators=(",", ":")).encode()
    return hmac.digest(key, message, "sha256").hex()


def issue_clip_ticket(key: bytes, job_id: str, quote_id: str, owner_id: str) -> tuple[str, int]:
    expires = int(time()) + CLIP_LINK_TTL_SECONDS
    claims = base64.urlsafe_b64encode(json.dumps([owner_id, expires], separators=(",", ":")).encode()).decode()
    return f"{claims}.{_signature(key, job_id, quote_id, claims)}", expires


def verify_clip_ticket(key: bytes, job_id: str, quote_id: str, ticket: str) -> str | None:
    claims, separator, signature = ticket.rpartition(".")
    if not separator or not hmac.compare_digest(
        signature.encode(), _signature(key, job_id, quote_id, claims).encode(),
    ):
        return None
    owner_id, expires = json.loads(base64.urlsafe_b64decode(claims))
    return owner_id if time() < expires else None
