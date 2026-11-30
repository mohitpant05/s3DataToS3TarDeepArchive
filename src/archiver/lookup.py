"""Hash-based object lookup by key.

Lookup flow:
  1. Take the key (bucket comes from config or --bucket override)
  2. Compute SHA-256(bucket/key) → 32 bytes
  3. Query archive_objects WHERE object_hash = <hash>
     → hits the UNIQUE index, single B-tree traversal
  4. Compare full bucket_name + object_key (collision guard)
  5. JOIN archive_files for the TAR location and storage class

One index.  One join.  One row back.
"""

import hashlib
import logging

from sqlalchemy import select
from sqlalchemy.orm import Session

from .config import Config
from .models import ArchiveFile, ArchiveObject

logger = logging.getLogger(__name__)


def compute_object_hash(bucket: str, key: str) -> bytes:
    """SHA-256(bucket/key) → 32 raw bytes."""
    return hashlib.sha256(f"{bucket}/{key}".encode("utf-8")).digest()


def lookup_object(
    session: Session,
    key: str,
    config: Config,
    bucket: str | None = None,
) -> dict | None:
    """Find which archive contains a given S3 object key.

    Returns a dict with object metadata and TAR location, or None if
    the object is not in the index.
    """
    target_bucket = bucket or config.s3.source_bucket
    object_hash = compute_object_hash(target_bucket, key)

    result = session.execute(
        select(ArchiveObject, ArchiveFile)
        .join(ArchiveFile, ArchiveObject.archive_id == ArchiveFile.archive_id)
        .where(ArchiveObject.object_hash == object_hash)
    ).first()

    if not result:
        logger.info("Object not found in index: %s/%s", target_bucket, key)
        return None

    obj, archive = result

    # Collision guard: compare full key, not just hash
    stored_key = (
        obj.object_key.decode("utf-8")
        if isinstance(obj.object_key, bytes)
        else obj.object_key
    )
    if obj.bucket_name != target_bucket or stored_key != key:
        logger.warning(
            "Hash collision: searched %s/%s but found %s/%s",
            target_bucket, key, obj.bucket_name, stored_key,
        )
        return None

    return {
        "bucket": obj.bucket_name,
        "key": stored_key,
        "object_size": obj.object_size,
        "etag": obj.original_etag,
        "archive_bucket": archive.archive_bucket,
        "archive_key": archive.archive_key,
        "archive_size": archive.archive_size,
        "storage_class": archive.storage_class,
        "archived_at": obj.created_at.isoformat(),
    }
