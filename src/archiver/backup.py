"""Index backup export to S3 as gzipped CSV.

The MySQL database must not be the only copy of the object-to-archive
mapping.  This module exports the mapping to S3 Standard as a gzipped
CSV that can be re-imported with LOAD DATA INFILE or parsed by any tool.

Backups are stored separately from the Deep Archive TAR objects:
  {dest_prefix}backups/index-export-{batch|full}-{timestamp}.csv.gz
"""

import csv
import gzip
import io
import logging
from datetime import datetime

import boto3
from sqlalchemy import select
from sqlalchemy.orm import Session

from .config import Config
from .models import ArchiveFile, ArchiveObject

logger = logging.getLogger(__name__)


def export_index_to_s3(
    session: Session,
    config: Config,
    batch_id: int | None = None,
) -> str:
    """Export object→archive mappings as gzipped CSV to S3.

    If batch_id is provided, exports only that batch's mappings.
    Otherwise exports the full index.

    Returns the S3 URI of the exported file.
    """
    timestamp = datetime.utcnow().strftime("%Y%m%d-%H%M%S")

    if batch_id:
        export_key = (
            f"{config.s3.dest_prefix}backups/"
            f"index-export-batch-{batch_id:06d}-{timestamp}.csv.gz"
        )
    else:
        export_key = (
            f"{config.s3.dest_prefix}backups/"
            f"index-export-full-{timestamp}.csv.gz"
        )

    # Build query: join archive_objects with archive_files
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

    if batch_id:
        query = query.where(ArchiveFile.batch_id == batch_id)

    # Stream results into gzipped CSV in memory
    buffer = io.BytesIO()
    row_count = 0

    with gzip.GzipFile(fileobj=buffer, mode="wb") as gz:
        text_wrapper = io.TextIOWrapper(gz, encoding="utf-8", newline="")
        writer = csv.writer(text_wrapper)

        # Header
        writer.writerow([
            "bucket_name", "object_key", "object_size",
            "original_etag", "archive_bucket", "archive_key",
        ])

        for row in session.execute(query):
            obj_key = row.object_key
            if isinstance(obj_key, bytes):
                obj_key = obj_key.decode("utf-8")

            writer.writerow([
                row.bucket_name,
                obj_key,
                row.object_size,
                row.original_etag,
                row.archive_bucket,
                row.archive_key,
            ])
            row_count += 1

        text_wrapper.flush()

    buffer.seek(0)

    # Upload to S3 Standard
    s3 = boto3.client("s3", region_name=config.s3.source_region)
    s3.upload_fileobj(buffer, config.s3.dest_bucket, export_key)

    s3_uri = f"s3://{config.s3.dest_bucket}/{export_key}"
    logger.info("Index exported: %s (%s rows)", s3_uri, f"{row_count:,}")

    return s3_uri
