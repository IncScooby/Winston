"""
accounts.py -- Winston user accounts: sign-up, log-in, sessions, terms acceptance, encrypted exchange keys and the
owner's sign-up email. No web framework code here (bot.py exposes the endpoints), so it can be tested on its own.

Storage: DATA_DIR/users.json (atomic writes). Passwords are hashed with scrypt (Python standard library) and never
stored or logged in clear. Session tokens are random 32-byte strings; only their SHA-256 is stored. Polymarket keys
are encrypted with a key derived from APP_SECRET (falls back to ADMIN_TOKEN) using PyNaCl SecretBox, or Fernet if
PyNaCl is missing; with neither, keys are kept in memory only.

Environment: APP_SECRET, RESEND_API_KEY, NOTIFY_EMAIL (default lukashaak@gmail.com), NOTIFY_FROM.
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
from pathlib import Path
from typing import Any, Dict, Optional, Tuple

import requests

USERNAME_RE = re.compile(r"^[A-Za-z0-9_]{3,24}$")
EMAIL_RE = re.compile(r"^[^@\s]{1,64}@[^@\s]{1,190}\.[A-Za-z]{2,24}$")
SESSION_SHORT = 12 * 3600          # no "remember me": 12 hours
SESSION_LONG = 30 * 24 * 3600      # "remember me": 30 days
MAX_USERS = int(os.environ.get("MAX_USERS", "200"))
NOTIFY_EMAIL = os.environ.get("NOTIFY_EMAIL", "lukashaak@gmail.com").strip()
NOTIFY_FROM = os.environ.get("NOTIFY_FROM", "Winston <onboarding@resend.dev>").strip()


class AuthError(Exception):
    """A problem to show the person (bad password, name taken, ...). `status` is the HTTP status to use."""

    def __init__(self, msg: str, status: int = 400):
        super().__init__(msg)
        self.status = status


# ------------------------------------------------------------------ hashing ----
def hash_password(pw: str) -> str:
    salt = secrets.token_bytes(16)
    n, r, p = 2 ** 14, 8, 1
    h = hashlib.scrypt(pw.encode(), salt=salt, n=n, r=r, p=p, maxmem=64 * 1024 * 1024, dklen=32)
    return f"scrypt${n}${r}${p}${base64.b64encode(salt).decode()}${base64.b64encode(h).decode()}"


def check_password(pw: str, stored: str) -> bool:
    try:
        _, n, r, p, salt, h = stored.split("$")
        got = hashlib.scrypt(pw.encode(), salt=base64.b64decode(salt), n=int(n), r=int(r), p=int(p),
                             maxmem=64 * 1024 * 1024, dklen=32)
        return hmac.compare_digest(got, base64.b64decode(h))
    except Exception:  # noqa: BLE001
        return False


def token_id(token: str) -> str:
    return hashlib.sha256(token.encode()).hexdigest()


# --------------------------------------------------------------- encryption ----
class Vault:
    """Encrypts small secrets (exchange keys) at rest."""

    def __init__(self, secret: str):
        self.key = hashlib.sha256(("winston-vault:" + secret).encode()).digest() if secret else b""
        self.kind = "none"
        if not self.key:
            return
        try:
            import nacl.secret  # type: ignore
            self._box = nacl.secret.SecretBox(self.key)
            self.kind = "nacl"
        except Exception:  # noqa: BLE001
            try:
                from cryptography.fernet import Fernet  # type: ignore
                self._f = Fernet(base64.urlsafe_b64encode(self.key))
                self.kind = "fernet"
            except Exception:  # noqa: BLE001
                self.kind = "none"

    @property
    def ok(self) -> bool:
        return self.kind != "none"

    def seal(self, data: Dict[str, Any]) -> str:
        raw = json.dumps(data).encode()
        if self.kind == "nacl":
            return "nacl:" + base64.b64encode(bytes(self._box.encrypt(raw))).decode()
        if self.kind == "fernet":
            return "fernet:" + self._f.encrypt(raw).decode()
        raise AuthError("Encrypted key storage isn't available on this server, so keys can't be saved.")

    def open(self, blob: str) -> Optional[Dict[str, Any]]:
        try:
            kind, body = blob.split(":", 1)
            if kind == "nacl" and self.kind == "nacl":
                return json.loads(self._box.decrypt(base64.b64decode(body)))
            if kind == "fernet" and self.kind == "fernet":
                return json.loads(self._f.decrypt(body.encode()))
        except Exception:  # noqa: BLE001
            return None
        return None


# -------------------------------------------------------------------- store ----
class Accounts:
    def __init__(self, data_dir: Path, secret: str, terms_version: str, live_version: str):
        self.path = Path(data_dir) / "users.json"
        self.lock = threading.RLock()
        self.vault = Vault(secret)
        self.terms_version, self.live_version = terms_version, live_version
        self.fails: Dict[str, list] = {}  # username/ip -> recent failed log-in times
        self.db: Dict[str, Any] = {"users": {}, "sessions": {}}
        self.load()

    # -- persistence
    def load(self) -> None:
        try:
            if self.path.exists():
                d = json.loads(self.path.read_text())
                self.db = {"users": dict(d.get("users", {})), "sessions": dict(d.get("sessions", {}))}
        except Exception:  # noqa: BLE001
            pass

    def save(self) -> None:
        with self.lock:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            tmp = self.path.with_suffix(".tmp")
            tmp.write_text(json.dumps(self.db))
            tmp.replace(self.path)

    # -- views
    def public(self, u: Dict[str, Any]) -> Dict[str, Any]:
        return {"id": u["id"], "username": u["username"], "role": u.get("role", "user"),
                "live_approved": bool(u.get("live_approved")),
                "live_risk_accepted": u.get("live_risk_version") == self.live_version,
                "terms_version": u.get("terms_version"), "created": u.get("created"),
                "needs_terms": u.get("terms_version") != self.terms_version}

    def get(self, uid: str) -> Optional[Dict[str, Any]]:
        return self.db["users"].get(uid)

    def by_name(self, username: str) -> Optional[Dict[str, Any]]:
        lc = username.strip().lower()
        return next((u for u in self.db["users"].values() if u["username"].lower() == lc), None)

    def users(self):
        return list(self.db["users"].values())

    # -- sign-up / log-in
    def _throttled(self, key: str) -> bool:
        now = time.time()
        recent = [t for t in self.fails.get(key, []) if now - t < 600]
        self.fails[key] = recent
        return len(recent) >= 6

    def _session(self, uid: str, remember: bool) -> Tuple[str, float]:
        tok = secrets.token_urlsafe(32)
        exp = time.time() + (SESSION_LONG if remember else SESSION_SHORT)
        self.db["sessions"][token_id(tok)] = {"uid": uid, "expires": exp, "created": time.time()}
        now = time.time()  # tidy expired sessions
        self.db["sessions"] = {k: v for k, v in self.db["sessions"].items() if v["expires"] > now}
        return tok, exp

    def signup(self, username: str, password: str, email: str, accept_terms: bool, terms_version: str,
               remember: bool, ip: str = "") -> Tuple[str, float, Dict[str, Any]]:
        username, email = (username or "").strip(), (email or "").strip()
        if not USERNAME_RE.match(username):
            raise AuthError("Pick a username of 3-24 letters, numbers or underscores.")
        if len(password or "") < 8:
            raise AuthError("Use a password of at least 8 characters.")
        if email and not EMAIL_RE.match(email):
            raise AuthError("That email address doesn't look right.")
        if not accept_terms or terms_version != self.terms_version:
            raise AuthError("Please read and accept the current Terms of Use and Risk Disclosure.")
        with self.lock:
            if self.by_name(username):
                raise AuthError("That username is taken.")
            if len(self.db["users"]) >= MAX_USERS:
                raise AuthError("Sign-ups are full right now.", 403)
            uid = "u" + secrets.token_hex(6)
            now = time.time()
            u = {"id": uid, "username": username, "email": email, "pw": hash_password(password), "role": "user",
                 "created": now, "last_login": now, "terms_version": terms_version, "terms_at": now,
                 "terms_ip": ip[:64], "live_approved": False, "live_risk_version": None, "keys": None}
            self.db["users"][uid] = u
            tok, exp = self._session(uid, remember)
            self.save()
        return tok, exp, u

    def login(self, username: str, password: str, remember: bool, ip: str = "") -> Tuple[str, float, Dict[str, Any]]:
        key = f"{(username or '').lower()}|{ip}"
        if self._throttled(key):
            raise AuthError("Too many wrong tries. Wait 10 minutes and try again.", 429)
        u = self.by_name(username or "")
        if not u or not check_password(password or "", u["pw"]):
            self.fails.setdefault(key, []).append(time.time())
            raise AuthError("Wrong username or password.", 401)
        with self.lock:
            u["last_login"] = time.time()
            tok, exp = self._session(u["id"], remember)
            self.save()
        return tok, exp, u

    def session_uid(self, token: str) -> Optional[str]:
        if not token:
            return None
        s = self.db["sessions"].get(token_id(token))
        if not s or s["expires"] < time.time() or s["uid"] not in self.db["users"]:
            return None
        return s["uid"]

    def logout(self, token: str) -> None:
        with self.lock:
            if self.db["sessions"].pop(token_id(token or ""), None):
                self.save()

    # -- agreements / access
    def accept_terms(self, uid: str, version: str, ip: str = "") -> None:
        if version != self.terms_version:
            raise AuthError("Those aren't the current terms. Reload and try again.")
        with self.lock:
            u = self.db["users"][uid]
            u.update(terms_version=version, terms_at=time.time(), terms_ip=ip[:64])
            self.save()

    def accept_live_risk(self, uid: str, version: str) -> None:
        if version != self.live_version:
            raise AuthError("That isn't the current live-trading disclosure. Reload and try again.")
        with self.lock:
            self.db["users"][uid].update(live_risk_version=version, live_risk_at=time.time())
            self.save()

    def set_live(self, uid: str, approved: bool) -> None:
        with self.lock:
            u = self.db["users"].get(uid)
            if not u:
                raise AuthError("No such user.", 404)
            u["live_approved"] = bool(approved)
            self.save()

    def delete(self, uid: str) -> None:
        with self.lock:
            if self.db["users"].pop(uid, None) is None:
                raise AuthError("No such user.", 404)
            self.db["sessions"] = {k: v for k, v in self.db["sessions"].items() if v["uid"] != uid}
            self.save()

    # -- exchange keys (encrypted)
    def store_keys(self, uid: str, key_id: str, secret_key: str) -> None:
        with self.lock:
            self.db["users"][uid]["keys"] = self.vault.seal({"key_id": key_id, "secret_key": secret_key})
            self.save()

    def clear_keys(self, uid: str) -> None:
        with self.lock:
            if uid in self.db["users"]:
                self.db["users"][uid]["keys"] = None
                self.save()

    def load_keys(self, uid: str) -> Optional[Tuple[str, str]]:
        u = self.db["users"].get(uid)
        if not u or not u.get("keys"):
            return None
        d = self.vault.open(u["keys"])
        return (d["key_id"], d["secret_key"]) if d else None


# -------------------------------------------------------------------- email ----
def notify_signup(user: Dict[str, Any], total: int) -> str:
    """Email the owner about a new sign-up through Resend's HTTPS API (Railway blocks SMTP on its cheaper plans).
    Returns a short status for the log. Never includes the password."""
    key = os.environ.get("RESEND_API_KEY", "").strip()
    if not key:
        return "sign-up email skipped (RESEND_API_KEY not set)"
    when = time.strftime("%Y-%m-%d %H:%M UTC", time.gmtime(user.get("created", time.time())))
    body = (f"New Winston sign-up\n\nUsername: {user['username']}\nEmail: {user.get('email') or '(none given)'}\n"
            f"Joined: {when}\nAccepted terms version: {user.get('terms_version')}\nTotal accounts: {total}\n\n"
            f"Live trading stays off for this person until you approve them in the Users tab.")
    try:
        r = requests.post("https://api.resend.com/emails", timeout=8,
                          headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"},
                          json={"from": NOTIFY_FROM, "to": [NOTIFY_EMAIL],
                                "subject": f"Winston: new sign-up ({user['username']})", "text": body})
        return f"sign-up email sent ({r.status_code})" if r.ok else f"sign-up email failed ({r.status_code}: {r.text[:120]})"
    except Exception as e:  # noqa: BLE001
        return f"sign-up email failed ({type(e).__name__})"
