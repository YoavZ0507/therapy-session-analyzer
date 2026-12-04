"""Identify test users by their configured bearer credentials."""

import os
from collections.abc import Mapping
from hashlib import sha256
from hmac import compare_digest
from pathlib import Path
from typing import Annotated

from dotenv import dotenv_values
from fastapi import Depends, HTTPException, Request
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

PROJECT_ENV_FILE = Path(__file__).resolve().parents[1] / ".env"
bearer = HTTPBearer(auto_error=False)


def load_owner_token_hashes(owner_tokens: Mapping[str, str] | None) -> dict[str, bytes]:
    if owner_tokens is None:
        local = dotenv_values(PROJECT_ENV_FILE, interpolate=False)
        configured = [
            (
                os.getenv(f"SESSION_USER_{slot}_ID", local.get(f"SESSION_USER_{slot}_ID") or f"reviewer-{slot}"),
                os.getenv(f"SESSION_USER_{slot}_TOKEN", local.get(f"SESSION_USER_{slot}_TOKEN") or ""),
            )
            for slot in (1, 2)
        ]
    else:
        configured = owner_tokens.items()

    owner_hashes = {}
    for owner_id, token in configured:
        if not token:
            continue
        if not owner_id.strip() or owner_id != owner_id.strip() or owner_id in owner_hashes:
            raise ValueError("Configured session users must have distinct, nonblank owner IDs.")
        if not token.isascii() or not token.isprintable() or any(character.isspace() for character in token):
            raise ValueError("Session user tokens must be printable ASCII without whitespace.")
        token_hash = sha256(token.encode()).digest()
        if token_hash in owner_hashes.values():
            raise ValueError("Configured session users must have distinct tokens.")
        owner_hashes[owner_id] = token_hash
    return owner_hashes


async def read_owner_id(
    request: Request, credentials: Annotated[HTTPAuthorizationCredentials | None, Depends(bearer)],
) -> str:
    if credentials is not None:
        presented = sha256(credentials.credentials.encode()).digest()
        for owner_id, token_hash in request.app.state.owner_token_hashes.items():
            if compare_digest(presented, token_hash):
                return owner_id
    raise HTTPException(401, "Valid bearer token required.", headers={"WWW-Authenticate": "Bearer"})


OwnerId = Annotated[str, Depends(read_owner_id)]
