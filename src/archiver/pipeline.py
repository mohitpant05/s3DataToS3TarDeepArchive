"""Full pipeline orchestrator with state machine.

Runs all stages in sequence for each batch:
  PENDING → MANIFEST_READY → ARCHIVE_CREATING → ARCHIVE_CREATED
  → ARCHIVE_VALIDATED → INDEX_COMMITTED → BACKUP_CONFIRMED
  → DEEP_ARCHIVE_TRANSITIONED → COMPLETED

The pipeline processes one batch at a time — the batcher yields batches
as a generator, so memory holds only the current batch's objects.

Supports two modes:
  - Fresh run: inventory → batch → process each batch end-to-end
  - Resume:    find unfinished batches in DB, resume from last state

Each batch is claimed with an atomic SELECT … FOR UPDATE to prevent
duplicate processing if two workers start accidentally.
"""

import logging
import os
import socket
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path

from sqlalchemy import select
from sqlalchemy.orm import Session

from .aws import get_s3_client, run_preflight_checks
from .backup import export_index_to_s3
from .batcher import create_batches
from .config import Config
from .db import Database
from .indexer import bulk_insert_mappings
from .inventory import S3Object, list_objects, read_manifest
from .models import ArchiveBatch, ArchiveFile
from . import notify
from .tar_worker import create_archive, verify_objects_unchanged
from .transition import transition_to_deep_archive
from .validator import validate_deep, validate_standard

logger = logging.getLogger(__name__)

LOCK_TIMEOUT = timedelta(hours=1)

# States that indicate the previous worker crashed mid-operation —
# the batch may have partial S3 artifacts with no DB record.
_UNSAFE_RECLAIM_STATES = frozenset({"ARCHIVE_CREATING"})


def _worker_id() -> str:
    """Unique identifier for this worker process."""
    return f"{socket.gethostname()}:{os.getpid()}"


def _utcnow() -> datetime:
    """Timezone-aware UTC now."""
    return datetime.now(timezone.utc)


def _claim_batch(session: Session, batch: ArchiveBatch) -> bool:
    """Atomically claim a batch using SELECT … FOR UPDATE.

    Fixes review findings #2 (race condition) and #3 (unsafe reclaim).
    """
    worker = _worker_id()
    now = _utcnow()

    # Re-fetch with row lock to prevent race between concurrent workers
    locked_batch = session.execute(
        select(ArchiveBatch)
        .where(ArchiveBatch.batch_id == batch.batch_id)
        .with_for_update()
    ).scalar_one()

    if locked_batch.locked_by and locked_batch.locked_at:
        if now - locked_batch.locked_at < LOCK_TIMEOUT:
            if locked_batch.locked_by != worker:
                logger.warning(
                    "Batch %d locked by %s (since %s) — skipping",
                    batch.batch_id, locked_batch.locked_by, locked_batch.locked_at,
                )
                return False
        else:
            # Lock expired — check if the batch is in an unsafe state
            if locked_batch.batch_status in _UNSAFE_RECLAIM_STATES:
                expired_state = locked_batch.batch_status
                logger.error(
                    "Batch %d lock expired in unsafe state %s — "
                    "previous worker may have left partial S3 artifacts. "
                    "Manual investigation required. Marking FAILED.",
                    batch.batch_id, expired_state,
                )
                locked_batch.batch_status = "FAILED"
                locked_batch.error_message = (
                    f"Lock expired in state {expired_state}. "
                    f"Previous worker: {locked_batch.locked_by}. "
                    f"Manual reconciliation required."
                )
                locked_batch.locked_by = None
                locked_batch.locked_at = None
                session.flush()
                return False

    locked_batch.locked_by = worker
    locked_batch.locked_at = now
    session.flush()
    return True


def _process_batch(
    session: Session,
    db_batch: ArchiveBatch,
    objects: list[S3Object],
    manifest_path: Path,
    config: Config,
    deep_validate: bool = False,
    dry_run_transition: bool = False,
) -> dict:
    """Drive a single batch through the state machine.

    Returns a result dict with status and indexed count.
    """
    batch_id = db_batch.batch_id
    result = {"batch_id": batch_id, "status": "ok", "errors": [], "objects_indexed": 0}

    # --- Claim ---
    if not _claim_batch(session, db_batch):
        result["status"] = "skipped"
        return result

    # --- Pre-archive verification ---
    # Fix #5: only accept MANIFEST_READY, not PENDING
    if (
        config.archive.verify_before_archive
        and db_batch.batch_status == "MANIFEST_READY"
    ):
        logger.info("[Batch %d] Verifying source objects unchanged", batch_id)
        changed = verify_objects_unchanged(objects, config)
        if changed:
            db_batch.batch_status = "FAILED"
            db_batch.error_message = f"{len(changed)} objects changed since manifest"
            session.flush()
            result["status"] = "failed"
            result["errors"].append(db_batch.error_message)
            return result

    # --- Archive creation ---
    # Fix #5: only MANIFEST_READY is a valid entry point for creation
    if db_batch.batch_status == "MANIFEST_READY":
        logger.info("[Batch %d] Creating archive", batch_id)
        db_batch.batch_status = "ARCHIVE_CREATING"
        db_batch.started_at = _utcnow()
        session.flush()

        archive_key = (
            f"{config.s3.dest_prefix}batch-{batch_id:06d}/"
            f"archive-{batch_id:06d}.tar"
        )

        try:
            archive_info = create_archive(manifest_path, archive_key, config)
        except Exception as e:
            db_batch.batch_status = "FAILED"
            db_batch.error_message = str(e)
            session.flush()
            result["status"] = "failed"
            result["errors"].append(f"s3tar failed: {e}")
            return result

        # Record the archive
        db_archive = ArchiveFile(
            archive_bucket=archive_info["archive_bucket"],
            archive_key=archive_info["archive_key"],
            archive_size=archive_info["archive_size"],
            object_count=len(objects),
            storage_class=archive_info["storage_class"],
            archive_status="CREATED",
            batch_id=batch_id,
        )
        session.add(db_archive)
        db_batch.batch_status = "ARCHIVE_CREATED"
        session.flush()

    # --- Load the archive record if resuming past creation ---
    db_archive = session.execute(
        select(ArchiveFile).where(ArchiveFile.batch_id == batch_id)
    ).scalar_one_or_none()

    if not db_archive:
        db_batch.batch_status = "FAILED"
        db_batch.error_message = "No archive_file record found for this batch"
        session.flush()
        result["status"] = "failed"
        result["errors"].append("Missing archive record")
        return result

    # --- Validation ---
    if db_batch.batch_status == "ARCHIVE_CREATED":
        logger.info("[Batch %d] Validating archive", batch_id)

        if deep_validate:
            validation = validate_deep(
                db_archive.archive_bucket, db_archive.archive_key,
                objects, config,
            )
        else:
            validation = validate_standard(
                db_archive.archive_bucket, db_archive.archive_key,
                objects, config,
            )

        if not validation["valid"]:
            db_batch.batch_status = "FAILED"
            db_archive.archive_status = "VALIDATION_FAILED"
            db_batch.error_message = "; ".join(validation["errors"])
            session.flush()
            result["status"] = "failed"
            result["errors"].extend(validation["errors"])
            return result

        db_archive.archive_status = "VALIDATED"
        db_archive.verified_at = _utcnow()
        db_batch.batch_status = "ARCHIVE_VALIDATED"
        session.flush()

    # --- Index mappings ---
    if db_batch.batch_status == "ARCHIVE_VALIDATED":
        logger.info("[Batch %d] Indexing object mappings", batch_id)
        indexed = bulk_insert_mappings(session, objects, db_archive.archive_id)
        db_batch.processed_objects = indexed
        db_batch.batch_status = "INDEX_COMMITTED"
        session.flush()
        result["objects_indexed"] = indexed

    # --- Backup index ---
    if db_batch.batch_status == "INDEX_COMMITTED":
        logger.info("[Batch %d] Backing up index", batch_id)
        export_index_to_s3(session, config, batch_id=batch_id)
        db_batch.batch_status = "BACKUP_CONFIRMED"
        session.flush()

    # --- Deep Archive transition ---
    if db_batch.batch_status == "BACKUP_CONFIRMED":
        logger.info("[Batch %d] Transitioning to Deep Archive", batch_id)
        transition_results = transition_to_deep_archive(
            session, config, batch_id=batch_id, dry_run=dry_run_transition,
        )

        if not dry_run_transition:
            failed = [r for r in transition_results if r.get("action") == "failed"]
            if failed:
                db_batch.batch_status = "FAILED"
                db_batch.error_message = (
                    f"{len(failed)} of {len(transition_results)} archives "
                    f"failed Deep Archive transition"
                )
                session.flush()
                result["status"] = "failed"
                result["errors"].append(db_batch.error_message)
                return result
            db_batch.batch_status = "DEEP_ARCHIVE_TRANSITIONED"
            session.flush()

    # --- Complete ---
    # Fix #4: only mark COMPLETED after actual transition, not dry-run
    if db_batch.batch_status == "DEEP_ARCHIVE_TRANSITIONED":
        db_batch.batch_status = "COMPLETED"
        db_batch.completed_at = _utcnow()
        db_batch.locked_by = None
        db_batch.locked_at = None
        session.flush()
        result["status"] = "completed"
        logger.info("[Batch %d] Completed successfully", batch_id)
    elif dry_run_transition and db_batch.batch_status == "BACKUP_CONFIRMED":
        # Dry-run: leave at BACKUP_CONFIRMED so real transition can run later
        db_batch.locked_by = None
        db_batch.locked_at = None
        session.flush()
        result["status"] = "dry_run_complete"
        logger.info("[Batch %d] Dry-run complete — batch stays at BACKUP_CONFIRMED", batch_id)
    else:
        result["status"] = "completed"

    return result


def run_pipeline(
    config: Config,
    db: Database,
    size_limit_bytes: int | None = None,
    source_prefix: str | None = None,
    deep_validate: bool = False,
    dry_run_transition: bool = False,
) -> dict:
    """Run the full archival pipeline — inventory, batch, process."""
    notify.configure(config.google_webhook_url)
    manifest_dir = Path(tempfile.mkdtemp(prefix="archiver-manifests-"))

    stats = {
        "batches_created": 0,
        "batches_completed": 0,
        "batches_failed": 0,
        "objects_indexed": 0,
        "errors": [],
    }

    try:
        # --- Preflight checks ---
        logger.info("Running AWS preflight checks...")
        preflight = run_preflight_checks(config)
        if not preflight["passed"]:
            failed = [
                f"  {name}: {check['message']}"
                for name, check in preflight["checks"]
                if not check["passed"]
            ]
            raise RuntimeError(
                "Preflight checks FAILED — pipeline will not start:\n"
                + "\n".join(failed)
            )
        logger.info("Preflight checks passed for identity %s", preflight["identity_arn"])

        logger.info("Starting pipeline — inventory from s3://%s/%s",
                    config.s3.source_bucket, source_prefix or config.s3.source_prefix)

        objects = list_objects(config, size_limit_bytes=size_limit_bytes,
                              source_prefix=source_prefix)

        notify.pipeline_started(config.s3.source_bucket)

        with db.session() as session:
            for batch_info, manifest_path in create_batches(objects, config, manifest_dir):
                # Create the batch record
                db_batch = ArchiveBatch(
                    expected_objects=batch_info.object_count,
                    expected_bytes=batch_info.total_size,
                    batch_status="MANIFEST_READY",
                )

                session.add(db_batch)
                session.flush()  # assigns batch_id

                # Fix #11: use batch_id for manifest S3 key, not local counter
                manifest_s3_key = (
                    f"{config.s3.dest_prefix}manifests/"
                    f"batch-{db_batch.batch_id:06d}.csv"
                )
                s3 = get_s3_client(config)
                s3.upload_file(
                    str(manifest_path), config.s3.dest_bucket, manifest_s3_key,
                )
                db_batch.manifest_key = manifest_s3_key
                session.flush()

                stats["batches_created"] += 1
                logger.info(
                    "[Batch %d] Created — %d objects, %s bytes",
                    db_batch.batch_id,
                    batch_info.object_count,
                    f"{batch_info.total_size:,}",
                )

                # Process this batch end-to-end
                batch_result = _process_batch(
                    session=session,
                    db_batch=db_batch,
                    objects=batch_info.objects,
                    manifest_path=manifest_path,
                    config=config,
                    deep_validate=deep_validate,
                    dry_run_transition=dry_run_transition,
                )

                # Fix #12: use objects_indexed from result, not stale db_batch field
                if batch_result["status"] in ("completed", "dry_run_complete"):
                    stats["batches_completed"] += 1
                    stats["objects_indexed"] += batch_result["objects_indexed"]
                    notify.batch_completed(
                        db_batch.batch_id, batch_result["objects_indexed"],
                        batch_result["status"],
                    )
                elif batch_result["status"] == "failed":
                    stats["batches_failed"] += 1
                    stats["errors"].extend(batch_result["errors"])
                    notify.batch_failed(
                        db_batch.batch_id,
                        "; ".join(batch_result["errors"]),
                    )

                # Commit after each batch — partial progress is preserved
                session.commit()

                # Clean up local manifest after successful S3 upload + commit
                manifest_path.unlink(missing_ok=True)
    except KeyboardInterrupt:
        logger.warning("Pipeline interrupted by user (Ctrl+C)")
        notify.pipeline_interrupted(
            stats["batches_completed"], stats["objects_indexed"],
        )
        raise
    except Exception as e:
        notify.pipeline_error(str(e))
        raise
    finally:
        # Fix #13: clean up temp manifest directory
        import shutil
        shutil.rmtree(manifest_dir, ignore_errors=True)

    logger.info(
        "Pipeline finished: %d batches (%d completed, %d failed)",
        stats["batches_created"],
        stats["batches_completed"],
        stats["batches_failed"],
    )

    notify.pipeline_finished(
        stats["batches_created"],
        stats["batches_completed"],
        stats["batches_failed"],
        stats["objects_indexed"],
    )

    return stats


def resume_pipeline(
    config: Config,
    db: Database,
    deep_validate: bool = False,
    dry_run_transition: bool = False,
) -> dict:
    """Resume processing of unfinished batches."""
    notify.configure(config.google_webhook_url)
    stats = {
        "batches_resumed": 0,
        "batches_completed": 0,
        "batches_failed": 0,
        "objects_indexed": 0,
        "errors": [],
    }

    terminal = {"COMPLETED", "FAILED"}

    with db.session() as session:
        batches = session.execute(
            select(ArchiveBatch).where(
                ArchiveBatch.batch_status.notin_(terminal)
            ).order_by(ArchiveBatch.batch_id)
        ).scalars().all()

        if not batches:
            logger.info("No unfinished batches to resume")
            return stats

        logger.info("Found %d unfinished batches to resume", len(batches))

        s3 = get_s3_client(config)

        for db_batch in batches:
            stats["batches_resumed"] += 1

            if not db_batch.manifest_key:
                logger.error(
                    "Batch %d has no manifest_key — cannot resume",
                    db_batch.batch_id,
                )
                db_batch.batch_status = "FAILED"
                db_batch.error_message = "No manifest_key for resume"
                session.flush()
                stats["batches_failed"] += 1
                continue

            # Fix #27: use try/finally for temp file cleanup
            tmp_path: Path | None = None
            try:
                with tempfile.NamedTemporaryFile(
                    suffix=".csv", delete=False, mode="w",
                ) as tmp:
                    tmp_path = Path(tmp.name)

                s3.download_file(
                    config.s3.dest_bucket, db_batch.manifest_key, str(tmp_path),
                )
                objects = read_manifest(tmp_path)

                logger.info(
                    "[Batch %d] Resuming from state %s (%d objects)",
                    db_batch.batch_id,
                    db_batch.batch_status,
                    len(objects),
                )

                batch_result = _process_batch(
                    session=session,
                    db_batch=db_batch,
                    objects=objects,
                    manifest_path=tmp_path,
                    config=config,
                    deep_validate=deep_validate,
                    dry_run_transition=dry_run_transition,
                )

                if batch_result["status"] in ("completed", "dry_run_complete"):
                    stats["batches_completed"] += 1
                    stats["objects_indexed"] += batch_result["objects_indexed"]
                elif batch_result["status"] == "failed":
                    stats["batches_failed"] += 1
                    stats["errors"].extend(batch_result["errors"])

                session.commit()
            finally:
                if tmp_path:
                    tmp_path.unlink(missing_ok=True)

    logger.info(
        "Resume finished: %d batches (%d completed, %d failed)",
        stats["batches_resumed"],
        stats["batches_completed"],
        stats["batches_failed"],
    )

    notify.pipeline_finished(
        stats["batches_resumed"],
        stats["batches_completed"],
        stats["batches_failed"],
        stats["objects_indexed"],
    )

    return stats
