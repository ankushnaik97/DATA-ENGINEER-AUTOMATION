"""Credential encryption utilities using Fernet symmetric encryption."""

from __future__ import annotations

import json
import base64
import hashlib
from cryptography.fernet import Fernet
from config.settings import settings


def _get_fernet() -> Fernet:
    """Derive a Fernet key from the app secret key."""
    key = hashlib.sha256(settings.secret_key.encode()).digest()
    fernet_key = base64.urlsafe_b64encode(key)
    return Fernet(fernet_key)


def encrypt_credentials(credentials: dict) -> str:
    """Encrypt a credentials dict to a string for DB storage."""
    f = _get_fernet()
    plaintext = json.dumps(credentials).encode()
    return f.encrypt(plaintext).decode()


def decrypt_credentials(encrypted: str) -> dict:
    """Decrypt a stored credential string back to dict."""
    f = _get_fernet()
    plaintext = f.decrypt(encrypted.encode())
    return json.loads(plaintext.decode())
