"""Shared utilities — single source of truth for cross-module functions.

Fix #26: compute_object_hash was duplicated in indexer.py and lookup.py.
Now lives here and is imported by both.
"""

import hashlib


def compute_object_hash(bucket: str, key: str) -> bytes:
    """SHA-256(bucket/key) → 32 raw bytes for indexed lookup.

    Uses surrogateescape for the encode step so non-UTF-8 keys
    (rare but possible in S3) produce a consistent hash.
    """
    return hashlib.sha256(
        f"{bucket}/{key}".encode("utf-8", errors="surrogateescape")
    ).digest()


def encode_object_key(key: str) -> bytes:
    """Encode an S3 key string to bytes for VARBINARY storage.

    Uses surrogateescape so keys that boto3 decoded with surrogates
    (non-UTF-8 byte sequences) round-trip correctly.
    Fix #17: handles non-UTF-8 S3 keys.
    """
    return key.encode("utf-8", errors="surrogateescape")


def decode_object_key(key_bytes: bytes) -> str:
    """Decode VARBINARY key bytes back to a Python string."""
    return key_bytes.decode("utf-8", errors="surrogateescape")
