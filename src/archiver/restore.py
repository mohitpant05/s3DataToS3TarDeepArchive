"""Glacier restore initiation and status checking.

Deep Archive objects must be restored before access.  AWS documents:
  Standard retrieval: ~12 hours
  Bulk retrieval:     ~48 hours

This module initiates restores and checks their status.  It does NOT
block/wait for completion — the user polls with ``archiver restore-status``.
"""

import logging

import boto3
from botocore.exceptions import ClientError

from .aws import get_s3_client
from .config import Config

logger = logging.getLogger(__name__)


def initiate_restore(
    archive_bucket: str,
    archive_key: str,
    config: Config,
    tier: str = "Standard",
    days: int = 7,
) -> dict:
    """Start a Glacier Deep Archive restore request.

    Returns a status dict.  Does not wait for completion.
    """
    s3 = get_s3_client(config)

    # Check current state
    head = s3.head_object(Bucket=archive_bucket, Key=archive_key)
    storage_class = head.get("StorageClass", "STANDARD")

    if storage_class not in ("DEEP_ARCHIVE", "GLACIER"):
        return {
            "status": "already_available",
            "storage_class": storage_class,
            "message": f"Object is in {storage_class} — no restore needed",
        }

    # Check for existing restore
    restore_header = head.get("Restore", "")

    if 'ongoing-request="true"' in restore_header:
        return {
            "status": "in_progress",
            "storage_class": storage_class,
            "message": "Restore already in progress",
        }

    if 'ongoing-request="false"' in restore_header:
        return {
            "status": "restored",
            "storage_class": storage_class,
            "message": "Object is already restored and accessible",
        }

    # Initiate new restore
    try:
        s3.restore_object(
            Bucket=archive_bucket,
            Key=archive_key,
            RestoreRequest={
                "Days": days,
                "GlacierJobParameters": {"Tier": tier},
            },
        )
    except ClientError as e:
        error_code = e.response["Error"]["Code"]
        if error_code == "RestoreAlreadyInProgress":
            return {
                "status": "in_progress",
                "storage_class": storage_class,
                "message": "Restore already in progress",
            }
        if error_code == "ObjectAlreadyInActiveTierError":
            return {
                "status": "restored",
                "storage_class": storage_class,
                "message": "Object is already in an active tier",
            }
        raise

    estimate = "~12 hours" if tier == "Standard" else "~48 hours"

    logger.info(
        "Restore initiated: s3://%s/%s (tier=%s, days=%d, est. %s)",
        archive_bucket, archive_key, tier, days, estimate,
    )

    return {
        "status": "initiated",
        "storage_class": storage_class,
        "tier": tier,
        "days": days,
        "message": f"Restore initiated — estimated availability: {estimate}",
    }


def check_restore_status(
    archive_bucket: str,
    archive_key: str,
    config: Config,
) -> dict:
    """Poll the restore status of a Glacier object."""
    s3 = get_s3_client(config)
    head = s3.head_object(Bucket=archive_bucket, Key=archive_key)

    storage_class = head.get("StorageClass", "STANDARD")
    restore_header = head.get("Restore", "")

    if storage_class not in ("DEEP_ARCHIVE", "GLACIER") and not restore_header:
        return {"status": "available", "storage_class": storage_class}

    if 'ongoing-request="true"' in restore_header:
        return {"status": "in_progress", "storage_class": storage_class}

    if 'ongoing-request="false"' in restore_header:
        return {"status": "restored", "storage_class": storage_class}

    return {"status": "not_restored", "storage_class": storage_class}
