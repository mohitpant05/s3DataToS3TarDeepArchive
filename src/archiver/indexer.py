"""Chunked bulk indexer for MySQL.

Inserts object-to-archive mappings using SQLAlchemy Core bulk inserts
(INSERT ... VALUES (...), (...), ...) in chunks of 5 000 rows.

Why Core insert instead of ORM session.add():
  ORM emits one INSERT per object.  At 65 000 objects (10 GB pilot)
  that's 65 000 round-trips.  Core bulk insert sends 13 chunks of
  5 000 rows each — 13 round-trips.

Why not LOAD DATA INFILE:
  Requires file-system access on the MySQL server or LOCAL INFILE
  privileges.  Bulk insert via Core is fast enough for the pilot.
  LOAD DATA is documented as a production optimization.

The entire batch insert runs inside a single transaction:
  - Success: all rows committed atomically
  - Failure: all rows rolled back, batch stays at ARCHIVE_VALIDATED
  - On retry the full batch is re-inserted (no partial state)
"""

import hashlib
import logging

from sqlalchemy import insert
from sqlalchemy.orm import Session

from .inventory import S3Object
from .models import ArchiveObject

logger = logging.getLogger(__name__)

CHUNK_SIZE = 5_000


def compute_object_hash(bucket: str, key: str) -> bytes:
    """SHA-256(bucket/key) → 32 raw bytes for indexed lookup."""
    return hashlib.sha256(f"{bucket}/{key}".encode("utf-8")).digest()


def bulk_insert_mappings(
    session: Session,
    objects: list[S3Object],
    archive_id: int,
) -> int:
    """Insert object→archive mappings in chunked bulk operations.

    Returns the number of rows inserted.
    """
    total = 0

    for i in range(0, len(objects), CHUNK_SIZE):
        chunk = objects[i : i + CHUNK_SIZE]
        rows = [
            {
                "object_hash": compute_object_hash(obj.bucket, obj.key),
                "bucket_name": obj.bucket,
                "object_key": obj.key.encode("utf-8"),
                "object_size": obj.size,
                "original_etag": obj.etag,
                "archive_id": archive_id,
            }
            for obj in chunk
        ]

        session.execute(insert(ArchiveObject), rows)
        total += len(chunk)

        logger.info(
            "Inserted %s / %s object mappings (archive_id=%d)",
            f"{total:,}",
            f"{len(objects):,}",
            archive_id,
        )

    # Caller owns the transaction (session context manager commits)
    logger.info(
        "Bulk insert complete: %s mappings for archive_id=%d",
        f"{total:,}",
        archive_id,
    )
    return total
