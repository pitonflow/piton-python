from __future__ import annotations

import base64
import json
import os
from typing import Any, Protocol

ENVELOPE_ALG_KEY = "_piton_enc"
ALG_AES_256_GCM = "aes-256-gcm"


class PayloadCodec(Protocol):
    """Client-side codec for encrypting/decrypting workflow inputs, outputs, and checkpoints."""

    def encode(self, value: Any) -> Any: ...

    def decode(self, value: Any) -> Any: ...


def is_encrypted_envelope(value: Any) -> bool:
    """Return True if value is a Piton E2EE envelope dict."""
    return isinstance(value, dict) and isinstance(value.get(ENVELOPE_ALG_KEY), str)


class AESGCMCodec:
    """Cross-language AES-256-GCM PayloadCodec with kid-based key rotation.

    Requires optional dependency: ``pip install 'piton-sdk[crypto]'`` (or ``cryptography``).
    """

    def __init__(
        self,
        primary_kid: str,
        primary_key: bytes,
        additional_keys: dict[str, bytes] | None = None,
    ) -> None:
        try:
            from cryptography.hazmat.primitives.ciphers.aead import AESGCM
        except ImportError as exc:
            raise ImportError(
                "AESGCMCodec requires the 'cryptography' package: pip install 'piton-sdk[crypto]'"
            ) from exc

        self.primary_kid = primary_kid or "default"
        self._keys: dict[str, Any] = {}
        self._keys[self.primary_kid] = self._make_aead(AESGCM, self.primary_kid, primary_key)
        for kid, raw in (additional_keys or {}).items():
            if not kid or kid == self.primary_kid:
                continue
            self._keys[kid] = self._make_aead(AESGCM, kid, raw)

    @staticmethod
    def _make_aead(aead_cls: Any, kid: str, key: bytes) -> Any:
        if len(key) != 32:
            raise ValueError(
                f"piton: key {kid!r} must be 32 bytes for AES-256-GCM, got {len(key)} bytes"
            )
        return aead_cls(key)

    def encode(self, value: Any) -> Any:
        if value is None or is_encrypted_envelope(value):
            return value
        plaintext = json.dumps(value, separators=(",", ":")).encode("utf-8")
        nonce = os.urandom(12)
        ciphertext = self._keys[self.primary_kid].encrypt(nonce, plaintext, None)
        return {
            ENVELOPE_ALG_KEY: ALG_AES_256_GCM,
            "kid": self.primary_kid,
            "nonce": base64.b64encode(nonce).decode("ascii"),
            "ct": base64.b64encode(ciphertext).decode("ascii"),
        }

    def decode(self, value: Any) -> Any:
        if not is_encrypted_envelope(value):
            return value
        alg = value[ENVELOPE_ALG_KEY]
        if alg != ALG_AES_256_GCM:
            raise ValueError(f"piton: unsupported encryption algorithm {alg!r}")
        kid = str(value.get("kid", ""))
        aead = self._keys.get(kid)
        if aead is None:
            raise ValueError(f"piton: unknown encryption key id {kid!r}")
        nonce = base64.b64decode(str(value.get("nonce", "")))
        if len(nonce) != 12:
            raise ValueError(f"piton: invalid nonce length {len(nonce)}")
        ct = base64.b64decode(str(value.get("ct", "")))
        try:
            plaintext = aead.decrypt(nonce, ct, None)
        except Exception as exc:
            raise ValueError(
                "piton: decrypt payload failed (wrong key or tampered ciphertext)"
            ) from exc
        return json.loads(plaintext.decode("utf-8"))
