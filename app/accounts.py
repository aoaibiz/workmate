"""WorkMate — multi-member account model, password hashing, signed sessions,
rate-limiting and CSRF/OAuth-state helpers.

PURE LOGIC ONLY (stdlib, no http.server / no network). The HTTP wiring lives in
``webapp/server.py``; everything here is import-safe + unit-testable so the
security-critical primitives (PBKDF2 hashing, HMAC session signing, anti-
enumeration dummy hash, token-bucket rate-limit) can be exercised in isolation.

Security floor:
- Passwords are PBKDF2-HMAC-SHA256 with a per-password random salt + >=200k
  iterations. We NEVER store or log plaintext.
- Sessions are HMAC-SHA256 signed tokens over ``{aid, exp}`` with a server secret;
  the secret is NEVER embedded in the token and NEVER logged.
- Login is constant-time (``hmac.compare_digest``) with an equal-cost dummy hash
  on unknown e-mail so timing can't enumerate accounts.

Stores are tiny on-disk JSON dirs (member-scale): each account is
``<root>/<account_id>/account.json`` and is mirrored in an in-memory index for
O(1) lookup by id / e-mail / discord_id. All mutations are serialized by a lock.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import os
import re
import secrets
import threading
import time
import uuid
from datetime import datetime
from pathlib import Path

# --------------------------------------------------------------------------- #
# Password hashing (PBKDF2-HMAC-SHA256)
# --------------------------------------------------------------------------- #
PBKDF2_ALGO = "sha256"
PBKDF2_ITERS = 200_000          # security floor (>=200k)
PBKDF2_SALT_BYTES = 16
_PW_MIN_LEN = 8
_PW_MAX_LEN = 256               # bound PBKDF2 input so a huge body can't DoS us
_EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")


def hash_password(password: str, *, iters: int = PBKDF2_ITERS) -> str:
    """Hash a password to ``pbkdf2_sha256$<iters>$<salt_b64>$<dk_b64>``.

    Random per-password salt; never returns plaintext. The stored string carries
    its own algo/iters/salt so verification needs no extra state and the iteration
    count can be raised later without breaking old hashes.
    """
    salt = secrets.token_bytes(PBKDF2_SALT_BYTES)
    dk = hashlib.pbkdf2_hmac(PBKDF2_ALGO, password.encode("utf-8"), salt, iters)
    return "pbkdf2_{algo}${iters}${salt}${dk}".format(
        algo=PBKDF2_ALGO,
        iters=iters,
        salt=base64.b64encode(salt).decode("ascii"),
        dk=base64.b64encode(dk).decode("ascii"),
    )


def verify_password(password: str, stored: str) -> bool:
    """Constant-time verify a password against a stored PBKDF2 string.

    Returns False (never raises) on any malformed stored value. The compare uses
    ``hmac.compare_digest`` so timing never reveals how close a wrong password was.
    """
    if not isinstance(stored, str):
        return False
    try:
        algo_tag, iters_s, salt_b64, dk_b64 = stored.split("$")
        iters = int(iters_s)
        salt = base64.b64decode(salt_b64)
        expected = base64.b64decode(dk_b64)
    except (ValueError, TypeError, base64.binascii.Error):  # type: ignore[attr-defined]
        return False
    algo = algo_tag.split("_", 1)[1] if "_" in algo_tag else PBKDF2_ALGO
    try:
        dk = hashlib.pbkdf2_hmac(algo, password.encode("utf-8"), salt, iters)
    except (ValueError, TypeError):
        return False
    return hmac.compare_digest(dk, expected)


# A pre-computed dummy hash so an UNKNOWN-email login still pays one PBKDF2 cost
# (equal-cost) — anti-enumeration: a missing account can't be timed apart from a
# present one with a wrong password.
_DUMMY_STORED = hash_password("cw-dummy-anti-enumeration-" + secrets.token_hex(8))


def dummy_verify(password: str) -> bool:
    """Burn one PBKDF2 verification against a throwaway hash (equal-cost path for
    unknown-email logins). Always returns False."""
    verify_password(password if isinstance(password, str) else "", _DUMMY_STORED)
    return False


def valid_email(email) -> bool:
    return isinstance(email, str) and bool(_EMAIL_RE.match(email.strip())) and len(email) <= 254


def valid_password(password) -> bool:
    return isinstance(password, str) and _PW_MIN_LEN <= len(password) <= _PW_MAX_LEN


# --------------------------------------------------------------------------- #
# Signed session tokens (HMAC-SHA256 over {aid, exp})
# --------------------------------------------------------------------------- #
def _b64url(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")


def _b64url_decode(text: str) -> bytes:
    pad = "=" * (-len(text) % 4)
    return base64.urlsafe_b64decode(text + pad)


def make_session_token(account_id: str, secret: bytes, ttl_sec: int) -> str:
    """Build a signed session token ``<b64url(payload)>.<b64url(hmac)>``.

    payload = ``{"aid": <account_id>, "exp": <unix_ts>}``. The server ``secret`` is
    used only to compute the HMAC — it is NEVER part of the token.
    """
    payload = {"aid": account_id, "exp": int(time.time()) + int(ttl_sec)}
    body = _b64url(json.dumps(payload, separators=(",", ":"), sort_keys=True).encode("utf-8"))
    sig = hmac.new(secret, body.encode("ascii"), hashlib.sha256).digest()
    return f"{body}.{_b64url(sig)}"


def verify_session_token(token, secret: bytes) -> str | None:
    """Return the account_id from a valid, unexpired token, else None.

    Verifies the HMAC in constant time and rejects an expired/garbled token.
    Never raises.
    """
    if not isinstance(token, str) or "." not in token:
        return None
    body, _, sig_b64 = token.partition(".")
    if not body or not sig_b64:
        return None
    expected = hmac.new(secret, body.encode("ascii"), hashlib.sha256).digest()
    try:
        got = _b64url_decode(sig_b64)
    except (ValueError, base64.binascii.Error):  # type: ignore[attr-defined]
        return None
    if not hmac.compare_digest(expected, got):
        return None
    try:
        payload = json.loads(_b64url_decode(body))
    except (ValueError, base64.binascii.Error):  # type: ignore[attr-defined]
        return None
    if not isinstance(payload, dict):
        return None
    aid = payload.get("aid")
    exp = payload.get("exp")
    if not isinstance(aid, str) or not aid or not isinstance(exp, (int, float)):
        return None
    if time.time() >= float(exp):
        return None
    return aid


def load_or_create_secret(path: Path, env_value: str | None = None) -> bytes:
    """Resolve the server secret: prefer ``env_value`` (e.g. CW_SESSION_SECRET);
    otherwise read a persisted secret at ``path`` or generate + persist one (0600).

    Returns raw bytes. The secret is never logged by this module.
    """
    if env_value:
        return env_value.encode("utf-8")
    try:
        existing = path.read_text(encoding="utf-8").strip()
        if existing:
            return existing.encode("utf-8")
    except (FileNotFoundError, OSError):
        pass
    generated = secrets.token_hex(32)
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        # Write 0600 so a generated secret is owner-only.
        fd = os.open(str(path), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        try:
            os.write(fd, generated.encode("utf-8"))
        finally:
            os.close(fd)
    except OSError:
        pass  # fall back to an in-memory ephemeral secret (sessions reset on restart)
    return generated.encode("utf-8")


# --------------------------------------------------------------------------- #
# Token-bucket rate limiter (in-memory, per key e.g. IP+email)
# --------------------------------------------------------------------------- #
class RateLimiter:
    """A simple thread-safe token-bucket rate limiter.

    ``allow(key)`` returns False when ``key`` has exhausted its bucket. Buckets
    refill continuously at ``refill_per_sec`` up to ``capacity``. Idle buckets are
    garbage-collected lazily so the dict can't grow unbounded.
    """

    def __init__(self, capacity: int = 5, refill_per_sec: float = 1.0 / 12.0) -> None:
        self.capacity = float(capacity)
        self.refill = float(refill_per_sec)
        self._buckets: dict[str, tuple[float, float]] = {}
        self._lock = threading.Lock()
        self._last_gc = time.monotonic()

    def allow(self, key: str) -> bool:
        now = time.monotonic()
        with self._lock:
            tokens, last = self._buckets.get(key, (self.capacity, now))
            tokens = min(self.capacity, tokens + (now - last) * self.refill)
            if tokens < 1.0:
                self._buckets[key] = (tokens, now)
                return False
            self._buckets[key] = (tokens - 1.0, now)
            # Opportunistic GC of fully-refilled idle buckets (every ~5 min).
            if now - self._last_gc > 300:
                self._gc(now)
                self._last_gc = now
            return True

    def _gc(self, now: float) -> None:
        stale = [
            k for k, (tok, last) in self._buckets.items()
            if min(self.capacity, tok + (now - last) * self.refill) >= self.capacity
        ]
        for k in stale:
            self._buckets.pop(k, None)


# --------------------------------------------------------------------------- #
# Short-lived nonce store (Discord OAuth `state` CSRF protection)
# --------------------------------------------------------------------------- #
class NonceStore:
    """TTL set of single-use nonces (for OAuth ``state``). ``issue()`` mints one;
    ``consume()`` checks-and-removes it (single use). Thread-safe, self-pruning."""

    def __init__(self, ttl_sec: float = 600.0) -> None:
        self.ttl = ttl_sec
        self._items: dict[str, float] = {}
        self._lock = threading.Lock()

    def issue(self) -> str:
        nonce = secrets.token_urlsafe(24)
        now = time.monotonic()
        with self._lock:
            self._prune(now)
            self._items[nonce] = now + self.ttl
        return nonce

    def consume(self, nonce: str) -> bool:
        if not isinstance(nonce, str) or not nonce:
            return False
        now = time.monotonic()
        with self._lock:
            self._prune(now)
            exp = self._items.pop(nonce, None)
        return exp is not None and exp >= now

    def _prune(self, now: float) -> None:
        for k in [k for k, exp in self._items.items() if exp < now]:
            self._items.pop(k, None)


# --------------------------------------------------------------------------- #
# Account model + on-disk store
# --------------------------------------------------------------------------- #
def _now_iso() -> str:
    return datetime.now().astimezone().isoformat(timespec="seconds")


def public_account(rec: dict) -> dict:
    """Safe projection of an account for API responses.

    NEVER exposes ``password_hash`` or the raw ``dispatch_webhook_url`` (a secret).
    Only booleans/labels describing configuration are surfaced.
    """
    rec = rec or {}
    return {
        "account_id": rec.get("account_id"),
        "email": rec.get("email"),
        "email_verified": bool(rec.get("email_verified")),
        "display_name": rec.get("display_name") or rec.get("email") or "メンバー",
        "discord_linked": bool(rec.get("discord_id")),
        "has_password": bool(rec.get("password_hash")),
        "created_at": rec.get("created_at"),
        "dispatch": {
            "configured": bool(rec.get("dispatch_webhook_url")),
            "channel_label": rec.get("dispatch_channel_label"),
        },
    }


class AccountStore:
    """Tiny durable account store. Source of truth = per-account ``account.json``;
    an in-memory index gives O(1) lookup by id / email / discord_id. All mutations
    are serialized; reads return COPIES so callers can never mutate the index."""

    def __init__(self, root: Path) -> None:
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._by_id: dict[str, dict] = {}
        self._by_email: dict[str, str] = {}
        self._by_discord: dict[str, str] = {}
        self._load_all()

    # ---- internal ---- #
    def _account_dir(self, account_id: str) -> Path:
        return self.root / account_id

    def _load_all(self) -> None:
        if not self.root.is_dir():
            return
        for child in self.root.iterdir():
            if not child.is_dir():
                continue
            f = child / "account.json"
            if not f.is_file():
                continue
            try:
                rec = json.loads(f.read_text(encoding="utf-8"))
            except (ValueError, OSError):
                continue
            if isinstance(rec, dict) and isinstance(rec.get("account_id"), str):
                self._index(rec)

    def _index(self, rec: dict) -> None:
        aid = rec["account_id"]
        self._by_id[aid] = rec
        email = rec.get("email")
        if isinstance(email, str) and email:
            self._by_email[email.lower()] = aid
        did = rec.get("discord_id")
        if did:
            self._by_discord[str(did)] = aid

    def _persist(self, rec: dict) -> None:
        d = self._account_dir(rec["account_id"])
        d.mkdir(parents=True, exist_ok=True)
        f = d / "account.json"
        tmp = f.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(rec, ensure_ascii=False, indent=2), encoding="utf-8")
        os.replace(tmp, f)  # atomic on POSIX

    # ---- public API ---- #
    def get(self, account_id) -> dict | None:
        if not isinstance(account_id, str):
            return None
        with self._lock:
            rec = self._by_id.get(account_id)
            return dict(rec) if rec else None

    def find_by_email(self, email) -> dict | None:
        if not isinstance(email, str) or not email.strip():
            return None
        with self._lock:
            aid = self._by_email.get(email.strip().lower())
            return dict(self._by_id[aid]) if aid and aid in self._by_id else None

    def find_by_discord_id(self, discord_id) -> dict | None:
        if not discord_id:
            return None
        with self._lock:
            aid = self._by_discord.get(str(discord_id))
            return dict(self._by_id[aid]) if aid and aid in self._by_id else None

    def create(
        self,
        *,
        email: str | None = None,
        password_hash: str | None = None,
        discord_id: str | None = None,
        display_name: str = "",
        email_verified: bool = False,
        dispatch_webhook_url: str | None = None,
        dispatch_channel_label: str | None = None,
    ) -> dict:
        """Create + persist a new account. Raises ValueError on a uniqueness clash
        (``email_exists`` / ``discord_exists``) so the caller can respond safely."""
        norm_email = email.strip().lower() if isinstance(email, str) and email.strip() else None
        with self._lock:
            if norm_email and norm_email in self._by_email:
                raise ValueError("email_exists")
            if discord_id and str(discord_id) in self._by_discord:
                raise ValueError("discord_exists")
            aid = uuid.uuid4().hex
            rec = {
                "account_id": aid,
                "email": norm_email,
                "email_verified": bool(email_verified),
                "password_hash": password_hash,
                "discord_id": str(discord_id) if discord_id else None,
                "display_name": display_name or "",
                "created_at": _now_iso(),
                "updated_at": _now_iso(),
                "dispatch_webhook_url": dispatch_webhook_url,
                "dispatch_channel_label": dispatch_channel_label,
            }
            self._persist(rec)
            self._index(rec)
            return dict(rec)

    def update(self, account_id: str, **fields) -> dict | None:
        """Patch fields on an existing account (re-indexing email/discord if they
        change). Returns the updated copy, or None if the account is unknown."""
        with self._lock:
            rec = self._by_id.get(account_id)
            if not rec:
                return None
            old_email = rec.get("email")
            old_discord = rec.get("discord_id")
            updated = dict(rec)
            updated.update(fields)
            updated["updated_at"] = _now_iso()
            # Normalize a (possibly new) email.
            new_email = updated.get("email")
            if isinstance(new_email, str) and new_email.strip():
                updated["email"] = new_email.strip().lower()
            self._persist(updated)
            self._by_id[account_id] = updated
            # Re-index identity keys if they moved.
            if old_email and old_email.lower() != (updated.get("email") or ""):
                self._by_email.pop(old_email.lower(), None)
            if updated.get("email"):
                self._by_email[updated["email"]] = account_id
            if old_discord and str(old_discord) != str(updated.get("discord_id") or ""):
                self._by_discord.pop(str(old_discord), None)
            if updated.get("discord_id"):
                self._by_discord[str(updated["discord_id"])] = account_id
            return dict(updated)
