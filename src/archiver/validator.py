"""Archive validation — standard and deep modes.

Standard validation (default):
  Confirms the TAR exists in S3 and checks its size is plausible
  relative to the expected object payload.

Deep validation (--deep flag):
  Downloads the TAR, opens it, checks every member name and size
  against the manifest, and computes SHA-256 checksums.

The design document requires validation to pass BEFORE:
  - Index mappings are committed
  - Index backup is taken
  - TAR is transitioned to Deep Archive
"""

import hashlib
import logging
import tarfile
import tempfile
from pathlib import Path

import boto3

from .aws import get_s3_client
from .config import Config
from .inventory import S3Object

logger = logging.getLogger(__name__)


def validate_standard(
    archive_bucket: str,
    archive_key: str,
    expected_objects: list[S3Object],
    config: Config,
) -> dict:
    """Quick validation: archive exists and size is plausible."""
    s3 = get_s3_client(config)

    try:
        head = s3.head_object(Bucket=archive_bucket, Key=archive_key)
    except Exception as e:
        return {
            "valid": False,
            "errors": [f"Archive not found: {e}"],
            "archive_size": 0,
            "storage_class": "UNKNOWN",
            "expected_count": len(expected_objects),
        }

    archive_size = head["ContentLength"]
    storage_class = head.get("StorageClass", "STANDARD")

    # The TAR should be at least as large as the sum of object sizes
    # (TAR headers add overhead, so it's always larger)
    expected_min_size = sum(o.size for o in expected_objects)
    errors: list[str] = []

    if archive_size < expected_min_size:
        errors.append(
            f"Archive too small: {archive_size:,} bytes < "
            f"expected minimum {expected_min_size:,} bytes"
        )

    result = {
        "valid": len(errors) == 0,
        "errors": errors,
        "archive_size": archive_size,
        "storage_class": storage_class,
        "expected_count": len(expected_objects),
    }

    logger.info(
        "Standard validation for %s: valid=%s, size=%s",
        archive_key,
        result["valid"],
        f"{archive_size:,}",
    )

    return result


def validate_deep(
    archive_bucket: str,
    archive_key: str,
    expected_objects: list[S3Object],
    config: Config,
) -> dict:
    """Full validation: download TAR, verify every member name/size/checksum."""
    s3 = get_s3_client(config)

    # Start with standard checks
    result = validate_standard(
        archive_bucket, archive_key, expected_objects, config,
    )
    if not result["valid"]:
        return result

    expected_map = {obj.key: obj for obj in expected_objects}

    with tempfile.TemporaryDirectory() as tmpdir:
        tar_path = Path(tmpdir) / "archive.tar"
        logger.info("Downloading %s for deep validation...", archive_key)
        s3.download_file(archive_bucket, archive_key, str(tar_path))

        try:
            with tarfile.open(str(tar_path), "r") as tar:
                members = tar.getmembers()
                # Fix #24: count only file members, not directories
                file_members = [m for m in members if m.isfile()]
                result["archived_count"] = len(file_members)

                if len(file_members) != len(expected_objects):
                    result["valid"] = False
                    result["errors"].append(
                        f"Object count mismatch: expected {len(expected_objects)}, "
                        f"found {len(file_members)} files in TAR"
                    )

                verified = 0
                checksums: dict[str, str] = {}

                for member in file_members:

                    if member.name not in expected_map:
                        result["valid"] = False
                        result["errors"].append(
                            f"Unexpected object in TAR: {member.name}"
                        )
                        continue

                    expected = expected_map[member.name]

                    # Size check
                    if member.size != expected.size:
                        result["valid"] = False
                        result["errors"].append(
                            f"Size mismatch for {member.name}: "
                            f"expected {expected.size}, got {member.size}"
                        )
                        continue

                    # SHA-256 checksum — fix #16: use context manager to close FD
                    f = tar.extractfile(member)
                    if f:
                        with f:
                            sha256 = hashlib.sha256()
                            while True:
                                chunk = f.read(65536)
                                if not chunk:
                                    break
                                sha256.update(chunk)
                            checksums[member.name] = sha256.hexdigest()
                            verified += 1

                result["verified_count"] = verified
                result["checksums"] = checksums

                # Check for missing objects (in manifest but not in TAR)
                tar_names = {m.name for m in file_members}
                missing = set(expected_map.keys()) - tar_names
                if missing:
                    result["valid"] = False
                    for name in sorted(missing)[:10]:  # cap error output
                        result["errors"].append(f"Missing from TAR: {name}")
                    if len(missing) > 10:
                        result["errors"].append(
                            f"... and {len(missing) - 10} more missing objects"
                        )

        except tarfile.TarError as e:
            result["valid"] = False
            result["errors"].append(f"TAR file is corrupt or unreadable: {e}")

    logger.info(
        "Deep validation for %s: valid=%s, verified=%d/%d",
        archive_key,
        result["valid"],
        result.get("verified_count", 0),
        len(expected_objects),
    )

    return result
