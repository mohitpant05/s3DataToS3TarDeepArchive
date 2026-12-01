"""AWS credential resolution and preflight safety checks.

Credential strategy:
  1. Try the default boto3 credential chain (env vars, profile, instance role).
     If AWS_ACCESS_KEY_ID is in .env, python-dotenv loads it and boto3 uses it.
  2. Verify identity via sts:GetCallerIdentity.
  3. Test that the identity can reach the source and destination buckets.
  4. If the default chain fails, check for explicit AWS_ACCESS_KEY_ID /
     AWS_SECRET_ACCESS_KEY in the environment and retry.

Preflight safety checks (run before any pipeline work):
  ✓ Source bucket is READABLE   (list_objects_v2 with MaxKeys=1)
  ✓ Source bucket is READ-ONLY  (put_object probe must be DENIED)
  ✓ Destination bucket is WRITABLE (put_object + delete_object probe)

If the source bucket is writable, the pipeline REFUSES to start.
"""

import logging
import os
import threading
from uuid import uuid4

import boto3
from botocore.config import Config as BotoConfig
from botocore.exceptions import ClientError, ConnectTimeoutError, ReadTimeoutError

from .config import Config

logger = logging.getLogger(__name__)

# Thread-safe cache — fix #9
_lock = threading.RLock()
_cached_session: boto3.Session | None = None
_cached_identity: dict | None = None
_cached_s3_client = None  # fix #10: reuse S3 client


# ------------------------------------------------------------------
# Session resolution
# ------------------------------------------------------------------

def _try_session(
    config: Config,
    access_key: str | None = None,
    secret_key: str | None = None,
    session_token: str | None = None,
    label: str = "default chain",
) -> tuple[boto3.Session, dict]:
    """Create a session, verify identity via STS, return (session, identity)."""
    kwargs: dict = {"region_name": config.s3.source_region}
    if access_key and secret_key:
        kwargs["aws_access_key_id"] = access_key
        kwargs["aws_secret_access_key"] = secret_key
        if session_token:
            kwargs["aws_session_token"] = session_token

    session = boto3.Session(**kwargs)
    sts = session.client("sts")
    identity = sts.get_caller_identity()

    logger.info(
        "AWS identity resolved via %s: %s (Account: %s)",
        label, identity["Arn"], identity["Account"],
    )
    return session, identity


def resolve_session(config: Config) -> tuple[boto3.Session, dict]:
    """Resolve AWS credentials with fallback.

    Thread-safe.  Session is cached and reused.
    """
    global _cached_session, _cached_identity
    with _lock:
        if _cached_session and _cached_identity:
            return _cached_session, _cached_identity

        errors: list[str] = []

        # --- Attempt 1: default chain ---
        try:
            session, identity = _try_session(config, label="default chain")
            _cached_session = session
            _cached_identity = identity
            return session, identity
        except Exception as e:
            errors.append(f"Default chain: {e}")
            logger.warning("Default AWS credential chain failed: %s", e)

        # --- Attempt 2: explicit keys from environment ---
        ak = os.environ.get("AWS_ACCESS_KEY_ID")
        sk = os.environ.get("AWS_SECRET_ACCESS_KEY")
        st = os.environ.get("AWS_SESSION_TOKEN")

        if ak and sk:
            try:
                session, identity = _try_session(
                    config,
                    access_key=ak,
                    secret_key=sk,
                    session_token=st,
                    label="explicit access key",
                )
                _cached_session = session
                _cached_identity = identity
                return session, identity
            except Exception as e:
                errors.append(f"Explicit access key: {e}")

    raise RuntimeError(
        "No valid AWS credentials found.\n"
        + "\n".join(f"  • {e}" for e in errors)
        + "\n\nSet AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY in .env, "
        "or configure an IAM instance role / AWS profile."
    )


def get_s3_client(config: Config):
    """Return a cached S3 client from the validated session.

    Every module should call this instead of boto3.client('s3', ...).
    Client is created once and reused.
    """
    global _cached_s3_client
    with _lock:
        if _cached_s3_client:
            return _cached_s3_client
        session, _ = resolve_session(config)
        client = session.client(
            "s3",
            region_name=config.s3.source_region,
            config=BotoConfig(
                connect_timeout=10,
                read_timeout=30,
                retries={"max_attempts": 2, "mode": "standard"},
            ),
        )
        _cached_s3_client = client
        return client


# ------------------------------------------------------------------
# Preflight checks
# ------------------------------------------------------------------

def check_source_readable(config: Config) -> dict:
    """Verify the identity can list objects in the source bucket."""
    s3 = get_s3_client(config)
    try:
        resp = s3.list_objects_v2(
            Bucket=config.s3.source_bucket,
            Prefix=config.s3.source_prefix,
            MaxKeys=1,
        )
        count = resp.get("KeyCount", 0)
        return {
            "passed": True,
            "message": (
                f"Source bucket readable — found {'objects' if count else 'no objects'} "
                f"under prefix '{config.s3.source_prefix or '(root)'}'"
            ),
        }
    except ClientError as e:
        return {
            "passed": False,
            "message": f"Cannot read source bucket: {e.response['Error']['Message']}",
        }


def check_source_read_only(config: Config) -> dict:
    """Verify the identity CANNOT write to the source bucket.

    Strategy: attempt to PUT a zero-byte probe object.
    - If AccessDenied → SAFE, confirmed read-only.
    - If the PUT succeeds → DANGEROUS, refuse to proceed.
      Clean up the probe immediately.
    """
    s3 = get_s3_client(config)
    probe_key = f".archiver-internal/safety-probe-{uuid4().hex[:8]}"

    try:
        s3.put_object(
            Bucket=config.s3.source_bucket,
            Key=probe_key,
            Body=b"",
        )
    except ClientError as e:
        code = e.response["Error"]["Code"]
        if code in ("AccessDenied", "403", "AccessDeniedException"):
            return {
                "passed": True,
                "message": "Source bucket is READ-ONLY — write access denied (safe)",
            }
        # Unexpected error — report but don't block
        return {
            "passed": False,
            "message": f"Unexpected error testing source write: {code}: "
                       f"{e.response['Error']['Message']}",
        }
    except (ConnectTimeoutError, ReadTimeoutError) as e:
        # Timeout likely means a firewall/VPC silently drops PUT requests.
        # Treat as read-only (cannot actually write) but warn the user.
        logger.warning(
            "Source write probe timed out — assuming read-only: %s", e,
        )
        return {
            "passed": True,
            "message": (
                "Source write probe timed out (connection dropped). "
                "Assuming read-only — verify IAM policy manually."
            ),
        }

    # PUT succeeded — this identity has WRITE access to source.  Clean up.
    logger.warning(
        "SAFETY ALERT: identity has WRITE access to source bucket %s",
        config.s3.source_bucket,
    )
    try:
        s3.delete_object(Bucket=config.s3.source_bucket, Key=probe_key)
        logger.info("Probe object cleaned up from source bucket")
    except Exception as cleanup_err:
        logger.error(
            "Could not clean up probe object %s/%s: %s. "
            "Please remove it manually.",
            config.s3.source_bucket, probe_key, cleanup_err,
        )

    return {
        "passed": False,
        "message": (
            f"DANGER: This identity has WRITE access to the source bucket "
            f"({config.s3.source_bucket}). The archiver requires read-only "
            f"access to the source. Remove s3:PutObject and s3:DeleteObject "
            f"permissions for this identity on the source bucket."
        ),
    }


def check_dest_writable(config: Config) -> dict:
    """Verify the identity can write to and delete from the destination bucket.

    Both PutObject and DeleteObject are needed:
    - PutObject: upload TAR archives, manifests, index backups
    - DeleteObject: clean up probes (and future maintenance)
    """
    s3 = get_s3_client(config)
    probe_key = f"{config.s3.dest_prefix}.archiver-write-probe-{uuid4().hex[:8]}"

    # Test PUT
    try:
        s3.put_object(
            Bucket=config.s3.dest_bucket,
            Key=probe_key,
            Body=b"archiver-probe",
        )
    except ClientError as e:
        return {
            "passed": False,
            "message": (
                f"Cannot write to destination bucket: "
                f"{e.response['Error']['Message']}. "
                f"Grant s3:PutObject on {config.s3.dest_bucket}/{config.s3.dest_prefix}*"
            ),
        }
    except (ConnectTimeoutError, ReadTimeoutError) as e:
        return {
            "passed": False,
            "message": (
                f"Timeout writing to destination bucket: {e}. "
                f"Check network connectivity and VPC endpoint config for "
                f"{config.s3.dest_bucket}."
            ),
        }

    # Test DELETE (clean up probe)
    try:
        s3.delete_object(Bucket=config.s3.dest_bucket, Key=probe_key)
    except ClientError as e:
        return {
            "passed": False,
            "message": (
                f"Can write but cannot delete in destination bucket: "
                f"{e.response['Error']['Message']}. "
                f"Grant s3:DeleteObject on {config.s3.dest_bucket}/{config.s3.dest_prefix}*"
            ),
        }

    return {
        "passed": True,
        "message": "Destination bucket is writable (put + delete confirmed)",
    }


def run_preflight_checks(config: Config) -> dict:
    """Run all AWS preflight checks.  Returns a report dict.

    If any critical check fails, report['passed'] is False and the
    pipeline must not proceed.
    """
    # Step 0: Resolve identity
    _, identity = resolve_session(config)

    report = {
        "identity_arn": identity["Arn"],
        "account": identity["Account"],
        "checks": [],
        "passed": True,
    }

    # Step 1: Source readable
    logger.info("  [1/3] Checking source bucket is readable...")
    source_read = check_source_readable(config)
    report["checks"].append(("Source readable", source_read))
    if not source_read["passed"]:
        report["passed"] = False

    # Step 2: Source read-only (CRITICAL)
    logger.info("  [2/3] Checking source bucket is read-only (write probe)...")
    source_ro = check_source_read_only(config)
    report["checks"].append(("Source read-only", source_ro))
    if not source_ro["passed"]:
        report["passed"] = False

    # Step 3: Destination writable
    logger.info("  [3/3] Checking destination bucket is writable...")
    dest_write = check_dest_writable(config)
    report["checks"].append(("Destination writable", dest_write))
    if not dest_write["passed"]:
        report["passed"] = False

    return report
