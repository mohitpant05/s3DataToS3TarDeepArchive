"""Index backup export to S3 as gzipped CSV.

The MySQL database must not be the only copy of the object-to-archive
mapping.  This module exports the mapping to S3 Standard as a gzipped
CSV that can be re-imported with LOAD DATA INFILE or parsed by any tool.

Fix for review finding #7: writes to a temp file on disk instead of
BytesIO to avoid OOM at 363M rows.  Uses yield_per(10_000) so
SQLAlchemy doesn't load all rows into memory either.
"""

import csv
import gzip
import logging
import os
import tempfile
from datetime import datetime, timezone

from sqlalchemy import select
from sqlalchemy.orm import Session

from .aws import get_s3_client
from .config import Config
from .models import ArchiveFile, ArchiveObject

logger = logging.getLogger(__name__)


def export_index_to_s3(
    session: Session,
    config: Config,
    batch_id: int | None = None,
) -> str:
    """Export object→archive mappings as gzipped CSV to S3.

    Streams rows from MySQL to a temp file on disk, then uploads.
    Never holds the full result set in memory.
    """
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S")

    if batch_id is not None:
        export_key = (
            f"{config.s3.dest_prefix}backups/"
            f"index-export-batch-{batch_id:06d}-{timestamp}.csv.gz"
        )
    else:
        export_key = (
            f"{config.s3.dest_prefix}backups/"
            f"index-export-full-{timestamp}.csv.gz"
        )

    query = (
        select(
            ArchiveObject.bucket_name,
            ArchiveObject.object_key,
            ArchiveObject.object_size,
            ArchiveObject.original_etag,
            ArchiveFile.archive_bucket,
            ArchiveFile.archive_key,
        )
        .join(ArchiveFile, ArchiveObject.archive_id == ArchiveFile.archive_id)
    )

    if batch_id is not None:
        query = query.where(ArchiveFile.batch_id == batch_id)

    # Stream to temp file on disk — avoids OOM at 363M rows
    tmp_fd, tmp_path = tempfile.mkstemp(suffix=".csv.gz")
    os.close(tmp_fd)
    row_count = 0

    try:
        with gzip.open(tmp_path, "wt", encoding="utf-8", newline="") as gz:
            writer = csv.writer(gz)
            writer.writerow([
                "bucket_name", "object_key", "object_size",
                "original_etag", "archive_bucket", "archive_key",
            ])

            # yield_per streams 10K rows at a time from MySQL
            for row in session.execute(query).yield_per(10_000):
                obj_key = row.object_key
                if isinstance(obj_key, bytes):
                    obj_key = obj_key.decode("utf-8", errors="surrogateescape")

                writer.writerow([
                    row.bucket_name,
                    obj_key,
                    row.object_size,
                    row.original_etag,
                    row.archive_bucket,
                    row.archive_key,
                ])
                row_count += 1

        # Upload temp file to S3
        s3 = get_s3_client(config)
        s3.upload_file(tmp_path, config.s3.dest_bucket, export_key)

    finally:
        os.unlink(tmp_path)

    s3_uri = f"s3://{config.s3.dest_bucket}/{export_key}"
    logger.info("Index exported: %s (%s rows)", s3_uri, f"{row_count:,}")

    return s3_uri
