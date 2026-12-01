"""Chunked bulk indexer for MySQL.

Inserts object-to-archive mappings using SQLAlchemy Core bulk inserts
(INSERT ... VALUES (...), (...), ...) in chunks of 5 000 rows.

The entire batch insert runs inside a single transaction:
  - Success: all rows committed atomically
  - Failure: all rows rolled back, batch stays at ARCHIVE_VALIDATED
  - On retry the full batch is re-inserted (no partial state)
"""

import logging
import time

from sqlalchemy.dialects.mysql import insert
from sqlalchemy.orm import Session

from .inventory import S3Object
from .models import ArchiveObject
from .utils import compute_object_hash, encode_object_key

logger = logging.getLogger(__name__)

CHUNK_SIZE = 5_000
DEADLOCK_MAX_RETRIES = 3
DEADLOCK_RETRY_BASE_S = 0.5


def _is_deadlock(exc: Exception) -> bool:
    err_str = str(exc).lower()
    return "deadlock" in err_str or "1213" in err_str


def bulk_insert_mappings(
    session: Session,
    objects: list[S3Object],
    archive_id: int,
) -> int:
    """Insert object→archive mappings in chunked bulk operations.

    Returns the number of rows inserted.  Retries individual chunks
    on MySQL deadlock (error 1213) with exponential backoff.
    """
    total = 0

    for i in range(0, len(objects), CHUNK_SIZE):
        chunk = objects[i : i + CHUNK_SIZE]
        rows = [
            {
                "object_hash": compute_object_hash(obj.bucket, obj.key),
                "bucket_name": obj.bucket,
                "object_key": encode_object_key(obj.key),
                "object_size": obj.size,
                "original_etag": obj.etag,
                "archive_id": archive_id,
            }
            for obj in chunk
        ]

        stmt = insert(ArchiveObject).values(rows).prefix_with("IGNORE")

        for attempt in range(DEADLOCK_MAX_RETRIES + 1):
            try:
                session.execute(stmt)
                break
            except Exception as e:
                if _is_deadlock(e) and attempt < DEADLOCK_MAX_RETRIES:
                    wait = DEADLOCK_RETRY_BASE_S * (2 ** attempt)
                    logger.warning(
                        "Deadlock on chunk %d–%d (archive_id=%d), "
                        "retry %d/%d in %.1fs",
                        i, i + len(chunk), archive_id,
                        attempt + 1, DEADLOCK_MAX_RETRIES, wait,
                    )
                    session.rollback()
                    time.sleep(wait)
                else:
                    raise

        total += len(chunk)

        logger.info(
            "Inserted %s / %s object mappings (archive_id=%d)",
            f"{total:,}",
            f"{len(objects):,}",
            archive_id,
        )

    logger.info(
        "Bulk insert complete: %s mappings for archive_id=%d",
        f"{total:,}",
        archive_id,
    )
    return total
