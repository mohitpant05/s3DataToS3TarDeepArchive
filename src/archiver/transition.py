"""Deep Archive storage class transition with dry-run support.

Transitions only VALIDATED archives in STANDARD storage class to
Glacier Deep Archive.  Uses S3 CopyObject to copy the object to
itself with the new storage class.

boto3's managed copy handles multipart automatically for TARs > 5 GB.

A --dry-run mode lists what would be transitioned without touching
anything — required by the design before the first production run.
"""

import logging

import boto3
from sqlalchemy import select
from sqlalchemy.orm import Session

from .aws import get_s3_client
from .config import Config
from .models import ArchiveFile

logger = logging.getLogger(__name__)


def transition_to_deep_archive(
    session: Session,
    config: Config,
    batch_id: int | None = None,
    dry_run: bool = False,
) -> list[dict]:
    """Move verified TAR archives from STANDARD to DEEP_ARCHIVE.

    Returns a list of result dicts with archive_key and action taken.
    """
    query = select(ArchiveFile).where(
        ArchiveFile.archive_status == "VALIDATED",
        ArchiveFile.storage_class == "STANDARD",
    )
    if batch_id:
        query = query.where(ArchiveFile.batch_id == batch_id)

    archives = list(session.execute(query).scalars().all())

    if not archives:
        logger.info("No archives eligible for Deep Archive transition")
        return []

    s3 = get_s3_client(config)
    results: list[dict] = []

    for archive in archives:
        if dry_run:
            logger.info(
                "[DRY RUN] Would transition %s/%s (%s bytes)",
                archive.archive_bucket,
                archive.archive_key,
                f"{archive.archive_size:,}",
            )
            results.append({
                "archive_key": archive.archive_key,
                "archive_size": archive.archive_size,
                "action": "dry_run",
            })
            continue

        try:
            # CopyObject to itself with new storage class
            copy_source = {
                "Bucket": archive.archive_bucket,
                "Key": archive.archive_key,
            }
            s3.copy(
                CopySource=copy_source,
                Bucket=archive.archive_bucket,
                Key=archive.archive_key,
                ExtraArgs={"StorageClass": "DEEP_ARCHIVE"},
            )

            archive.storage_class = "DEEP_ARCHIVE"
            session.flush()

            logger.info(
                "Transitioned %s to DEEP_ARCHIVE", archive.archive_key,
            )
            results.append({
                "archive_key": archive.archive_key,
                "archive_size": archive.archive_size,
                "action": "transitioned",
            })

        except Exception as e:
            logger.error(
                "Failed to transition %s: %s", archive.archive_key, e,
            )
            results.append({
                "archive_key": archive.archive_key,
                "action": "failed",
                "error": str(e),
            })

    # Caller owns the transaction — do NOT commit here.
    # session.flush() per archive above makes changes visible within
    # the session; the pipeline commits when it's ready.

    logger.info(
        "Transition complete: %d archives processed", len(results),
    )
    return results
