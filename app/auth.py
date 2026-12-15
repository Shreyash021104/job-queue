"""API tokens with two roles, so the API and dashboard can leave localhost.

- An **admin** token can do everything (enqueue, retry, edit schedules, ...).
- A **read** token can only look: GET endpoints and the dashboard in read-only mode.

Tokens are sent as `Authorization: Bearer <token>`. They come from the
environment (`API_TOKEN`, `API_READ_TOKEN`, comma-separated so you can rotate:
add the new token, move clients over, remove the old one).

With no tokens configured the API runs in *open mode* (everyone is admin). That
is only allowed on a loopback address unless you opt in with `ALLOW_NO_AUTH=1`
(the docker compose quick start does, because it publishes the port on
127.0.0.1 only). See `check_startup`.

Comparison is constant time: every presented token is hashed and compared with
`hmac.compare_digest` against the hash of every configured token, so response
time leaks neither which token matched nor how many leading characters were right.
"""
from __future__ import annotations

import hashlib
import hmac
import ipaddress
import secrets
from dataclasses import dataclass, field
from typing import Literal, Optional

Role = Literal["admin", "read"]

MIN_TOKEN_LENGTH = 16


class AuthConfigError(ValueError):
    """The token configuration is unsafe or invalid; the API refuses to start."""


def parse_tokens(raw: str | None) -> list[str]:
    return [t.strip() for t in (raw or "").split(",") if t.strip()]


def _digest(token: str) -> bytes:
    return hashlib.sha256(token.encode()).digest()


def generate_token() -> str:
    """A fresh random token (43 URL-safe characters, 256 bits)."""
    return secrets.token_urlsafe(32)


@dataclass(frozen=True)
class Auth:
    admin_tokens: tuple[str, ...] = ()
    read_tokens: tuple[str, ...] = ()
    _admin: tuple[bytes, ...] = field(init=False, repr=False)
    _read: tuple[bytes, ...] = field(init=False, repr=False)

    def __post_init__(self) -> None:
        object.__setattr__(self, "_admin", tuple(_digest(t) for t in self.admin_tokens))
        object.__setattr__(self, "_read", tuple(_digest(t) for t in self.read_tokens))

    @classmethod
    def from_strings(cls, admin: str | None, read: str | None) -> "Auth":
        return cls(tuple(parse_tokens(admin)), tuple(parse_tokens(read)))

    @property
    def enabled(self) -> bool:
        return bool(self.admin_tokens or self.read_tokens)

    def role_for(self, token: Optional[str]) -> Optional[Role]:
        """The role a presented token grants, or None. Open mode grants admin."""
        if not self.enabled:
            return "admin"
        if not token:
            return None
        d = _digest(token)
        # Check every configured token (no early exit) so timing is uniform.
        is_admin = False
        for h in self._admin:
            is_admin |= hmac.compare_digest(d, h)
        is_read = False
        for h in self._read:
            is_read |= hmac.compare_digest(d, h)
        if is_admin:
            return "admin"
        if is_read:
            return "read"
        return None

    def validate(self) -> None:
        for t in (*self.admin_tokens, *self.read_tokens):
            if len(t) < MIN_TOKEN_LENGTH:
                raise AuthConfigError(
                    f"API tokens must be at least {MIN_TOKEN_LENGTH} characters; "
                    f"generate one with: python -m app token")
        if set(self.admin_tokens) & set(self.read_tokens):
            raise AuthConfigError("the same token is listed in both API_TOKEN and API_READ_TOKEN")
        if self.read_tokens and not self.admin_tokens:
            raise AuthConfigError(
                "API_READ_TOKEN is set but API_TOKEN is not: nobody could make changes. "
                "Set an admin token too (python -m app token).")


def is_loopback(host: str) -> bool:
    if host == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def check_startup(auth: Auth, host: str, allow_no_auth: bool) -> str:
    """Validate the configuration before the API starts. Returns a one-line
    status for the log; raises AuthConfigError if starting would be unsafe."""
    auth.validate()
    if auth.enabled:
        return (f"auth: on ({len(auth.admin_tokens)} admin, "
                f"{len(auth.read_tokens)} read-only token(s))")
    if is_loopback(host):
        return "auth: OFF (open mode, loopback only). Set API_TOKEN before exposing the API."
    if allow_no_auth:
        return (f"auth: OFF on {host} because ALLOW_NO_AUTH=1. Anyone who can reach "
                f"this port can enqueue jobs and edit schedules.")
    raise AuthConfigError(
        f"refusing to serve the API on {host} without authentication. Set API_TOKEN "
        f"(and optionally API_READ_TOKEN), generate one with `python -m app token`, "
        f"or set ALLOW_NO_AUTH=1 if a firewall or proxy already protects this port.")
