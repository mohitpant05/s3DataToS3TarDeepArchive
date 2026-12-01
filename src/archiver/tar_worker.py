"""s3tar subprocess wrapper with optional ETag pre-verification.

Wraps the amazon-s3-tar-tool (s3tar) Go binary as a subprocess.
Before creating an archive, optionally HEAD-checks every source object
to verify nothing has changed since the manifest was generated.

The design document requires this because a source object changing
between manifest generation and archive creation would silently
produce incorrect archive contents.
"""

import logging
import os
import subprocess
from pathlib import Path

from .aws import get_s3_client
from .config import Config
from .inventory import S3Object

logger = logging.getLogger(__name__)


def verify_objects_unchanged(
    objects: list[S3Object],
    config: Config,
) -> list[S3Object]:
    """HEAD each object; return a list of objects whose ETag or size changed.

    An empty return means all objects match the manifest.  Any entries
    in the returned list should cause the batch to be marked FAILED.

    Enabled by default for the pilot (VERIFY_BEFORE_ARCHIVE=true).
    Can be disabled for production runs behind a write freeze.
    """
    s3 = get_s3_client(config)
    changed: list[S3Object] = []
    checked = 0

    for obj in objects:
        try:
            response = s3.head_object(Bucket=obj.bucket, Key=obj.key)
            current_etag = response["ETag"].strip('"')
            current_size = response["ContentLength"]

            if current_etag != obj.etag or current_size != obj.size:
                changed.append(obj)
                logger.warning(
                    "Object changed since manifest: %s "
                    "(etag: %s → %s, size: %d → %d)",
                    obj.key,
                    obj.etag,
                    current_etag,
                    obj.size,
                    current_size,
                )
        except Exception as e:
            # If we can't verify, treat it as changed — fail safe
            changed.append(obj)
            logger.warning("Cannot verify object %s: %s", obj.key, e)

        checked += 1
        if checked % 1_000 == 0:
            logger.info("Verified %d / %d objects", checked, len(objects))

    if changed:
        logger.warning(
            "%d of %d objects changed since manifest", len(changed), len(objects),
        )
    else:
        logger.info("All %d objects verified unchanged", len(objects))

    return changed


def create_archive(
    manifest_path: Path,
    archive_key: str,
    config: Config,
    timeout: int = 7200,
) -> dict:
    """Invoke s3tar to create a TAR archive from a manifest.

    Returns a dict with archive_bucket, archive_key, archive_size,
    and storage_class.  Raises RuntimeError on failure.
    """
    # Fix #8: validate s3tar binary before execution
    import shutil

    binary = config.archive.s3tar_binary
    resolved = shutil.which(binary)
    if not resolved:
        raise RuntimeError(
            f"s3tar binary not found: '{binary}'. "
            f"Install from https://github.com/awslabs/amazon-s3-tar-tool"
        )
    if not os.access(resolved, os.X_OK):
        raise RuntimeError(f"s3tar binary not executable: '{resolved}'")

    source_path = f"s3://{config.s3.source_bucket}/{config.s3.source_prefix}".rstrip("/")
    dest_file = f"s3://{config.s3.dest_bucket}/{archive_key}"

    cmd = [
        resolved,
        "--region", config.s3.source_region,
        "--create",
        "--manifest", str(manifest_path),
        "--skipManifestHeader",
        "-f", dest_file,
        source_path,
    ]

    if config.archive.s3tar_mode == "in-memory":
        cmd.append("--concat-in-memory")

    logger.info("Running s3tar: %s", " ".join(cmd))

    result = subprocess.run(
        cmd,
        capture_output=True,
        text=True,
        timeout=timeout,
    )

    if result.returncode != 0:
        logger.error("s3tar stderr: %s", result.stderr)
        raise RuntimeError(
            f"s3tar exited with code {result.returncode}: {result.stderr}"
        )

    if result.stdout:
        logger.info("s3tar stdout: %s", result.stdout.strip())

    # Confirm the archive now exists in S3
    s3 = get_s3_client(config)
    head = s3.head_object(Bucket=config.s3.dest_bucket, Key=archive_key)

    archive_info = {
        "archive_bucket": config.s3.dest_bucket,
        "archive_key": archive_key,
        "archive_size": head["ContentLength"],
        "storage_class": head.get("StorageClass", "STANDARD"),
    }

    logger.info(
        "Archive created: s3://%s/%s (%s bytes)",
        archive_info["archive_bucket"],
        archive_info["archive_key"],
        f"{archive_info['archive_size']:,}",
    )

    return archive_info
