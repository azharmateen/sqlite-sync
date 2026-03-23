"""AES-256 encryption at rest, key derivation from passphrase."""

import os
import base64
from typing import Optional

from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from cryptography.hazmat.primitives.kdf.pbkdf2 import PBKDF2HMAC
from cryptography.hazmat.primitives import hashes


class Encryptor:
    """AES-256-GCM encryption for data at rest."""

    def __init__(self, key: Optional[bytes] = None, passphrase: Optional[str] = None,
                 salt: Optional[bytes] = None):
        """
        Initialize with either a raw key or derive from passphrase.

        Args:
            key: Raw 32-byte AES key
            passphrase: Human-readable passphrase to derive key from
            salt: Salt for key derivation (generated if not provided)
        """
        self.salt = salt or os.urandom(16)

        if key:
            self.key = key
        elif passphrase:
            self.key = self._derive_key(passphrase, self.salt)
        else:
            self.key = AESGCM.generate_key(bit_length=256)

    def _derive_key(self, passphrase: str, salt: bytes) -> bytes:
        """Derive a 256-bit key from a passphrase using PBKDF2."""
        kdf = PBKDF2HMAC(
            algorithm=hashes.SHA256(),
            length=32,
            salt=salt,
            iterations=480000,
        )
        return kdf.derive(passphrase.encode("utf-8"))

    def encrypt(self, plaintext: bytes) -> bytes:
        """Encrypt data with AES-256-GCM.

        Returns: nonce (12 bytes) + ciphertext + tag
        """
        nonce = os.urandom(12)
        aesgcm = AESGCM(self.key)
        ciphertext = aesgcm.encrypt(nonce, plaintext, None)
        return nonce + ciphertext

    def decrypt(self, data: bytes) -> bytes:
        """Decrypt data encrypted with encrypt().

        Args:
            data: nonce (12 bytes) + ciphertext + tag
        """
        nonce = data[:12]
        ciphertext = data[12:]
        aesgcm = AESGCM(self.key)
        return aesgcm.decrypt(nonce, ciphertext, None)

    def encrypt_string(self, text: str) -> str:
        """Encrypt a string and return base64-encoded result."""
        encrypted = self.encrypt(text.encode("utf-8"))
        return base64.b64encode(encrypted).decode("ascii")

    def decrypt_string(self, encoded: str) -> str:
        """Decrypt a base64-encoded encrypted string."""
        data = base64.b64decode(encoded)
        decrypted = self.decrypt(data)
        return decrypted.decode("utf-8")

    def get_salt_b64(self) -> str:
        """Get the salt as base64 for storage."""
        return base64.b64encode(self.salt).decode("ascii")

    @classmethod
    def from_passphrase(cls, passphrase: str, salt_b64: Optional[str] = None) -> "Encryptor":
        """Create encryptor from passphrase with optional stored salt."""
        salt = base64.b64decode(salt_b64) if salt_b64 else None
        return cls(passphrase=passphrase, salt=salt)
