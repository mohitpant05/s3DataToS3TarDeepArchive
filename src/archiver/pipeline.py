"""Pipeline orchestrator with concurrent batch processing.

State machine per batch:
  MANIFEST_READY → ARCHIVE_CREATING → ARCHIVE_CREATED
  → ARCHIVE_VALIDATED → INDEX_COMMITTED → BACKUP_CONFIRMED
  → DEEP_ARCHIVE_TRANSITIONED → COMPLETED

The main thread streams the object generator and creates batch records
(Phase 1), then worker threads process batches concurrently via
ThreadPoolExecutor (Phase 2).  Each worker owns its own DB session and
downloads its manifest from S3, so memory stays bounded regardless of
concurrency.  BATCH_CONCURRENCY=1 runs sequentially.
"""

import logging
import os
import shutil
import socket
import queue
import tempfile
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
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
from .tar_worker import (
    create_archive, kill_active_processes, reset_stopping,
    verify_objects_unchanged,
)
from .transition import transition_to_deep_archive
from .validator import validate_deep, validate_standard

logger = logging.getLogger(__name__)

LOCK_TIMEOUT = timedelta(hours=3)
ERROR_MESSAGE_MAX_LEN = 1000
SEMAPHORE_MULTIPLIER = 2
SEM_ACQUIRE_TIMEOUT_S = 1

# States that indicate the previous worker crashed mid-operation —
# the batch may have partial S3 artifacts with no DB record.
_UNSAFE_RECLAIM_STATES = frozenset({"ARCHIVE_CREATING"})


def _worker_id() -> str:
    return f"{socket.gethostname()}:{os.getpid()}:{threading.current_thread().name}"


def _utcnow() -> datetime:
    """Naive UTC now — matches MySQL DATETIME (no timezone info)."""
    return datetime.now(timezone.utc).replace(tzinfo=None)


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
                session.commit()
                return False

    locked_batch.locked_by = worker
    locked_batch.locked_at = now
    session.commit()
    return True


def _cleanup_partial_archive(config: Config, batch_id: int) -> None:
    archive_key = (
        f"{config.s3.dest_prefix}batch-{batch_id:06d}/"
        f"archive-{batch_id:06d}.tar"
    )
    try:
        s3 = get_s3_client(config)
        s3.delete_object(Bucket=config.s3.dest_bucket, Key=archive_key)
        logger.info("[Batch %d] Cleaned up partial archive at %s", batch_id, archive_key)
    except Exception:
        logger.warning("[Batch %d] Could not delete partial archive at %s", batch_id, archive_key)


def _release_lock(session: Session, db_batch: ArchiveBatch) -> None:
    db_batch.locked_by = None
    db_batch.locked_at = None
    session.commit()


def _process_batch(
    session: Session,
    db_batch: ArchiveBatch,
    objects: list[S3Object],
    manifest_path: Path,
    config: Config,
    deep_validate: bool = False,
    dry_run_transition: bool = False,
    shutdown: threading.Event | None = None,
) -> dict:
    """Drive a single batch through the state machine.

    Returns a result dict with status and indexed count.
    """
    batch_id = db_batch.batch_id
    result = {"batch_id": batch_id, "status": "ok", "errors": [], "objects_indexed": 0}

    def _interrupted() -> bool:
        return shutdown is not None and shutdown.is_set()

    # --- Claim ---
    if not _claim_batch(session, db_batch):
        result["status"] = "skipped"
        return result

    if _interrupted():
        _release_lock(session, db_batch)
        result["status"] = "interrupted"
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
            _release_lock(session, db_batch)
            result["status"] = "failed"
            result["errors"].append(db_batch.error_message)
            return result

    # --- Archive creation ---
    # Fix #5: only MANIFEST_READY is a valid entry point for creation
    if db_batch.batch_status == "MANIFEST_READY":
        logger.info("[Batch %d] Creating archive", batch_id)
        db_batch.batch_status = "ARCHIVE_CREATING"
        db_batch.started_at = _utcnow()
        session.commit()

        archive_key = (
            f"{config.s3.dest_prefix}batch-{batch_id:06d}/"
            f"archive-{batch_id:06d}.tar"
        )

        try:
            archive_info = create_archive(manifest_path, archive_key, config)
        except Exception as e:
            if _interrupted():
                _cleanup_partial_archive(config, batch_id)
                db_batch.batch_status = "MANIFEST_READY"
                _release_lock(session, db_batch)
                result["status"] = "interrupted"
                return result
            db_batch.batch_status = "FAILED"
            db_batch.error_message = str(e)[:ERROR_MESSAGE_MAX_LEN]
            _release_lock(session, db_batch)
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
        session.commit()

    if _interrupted():
        _release_lock(session, db_batch)
        result["status"] = "interrupted"
        return result

    # --- Load the archive record if resuming past creation ---
    db_archive = session.execute(
        select(ArchiveFile).where(ArchiveFile.batch_id == batch_id)
    ).scalar_one_or_none()

    if not db_archive:
        db_batch.batch_status = "FAILED"
        db_batch.error_message = "No archive_file record found for this batch"
        _release_lock(session, db_batch)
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
            db_batch.error_message = "; ".join(validation["errors"])[:ERROR_MESSAGE_MAX_LEN]
            _release_lock(session, db_batch)
            result["status"] = "failed"
            result["errors"].extend(validation["errors"])
            return result

        db_archive.archive_status = "VALIDATED"
        db_archive.verified_at = _utcnow()
        db_batch.batch_status = "ARCHIVE_VALIDATED"
        session.commit()

    if _interrupted():
        _release_lock(session, db_batch)
        result["status"] = "interrupted"
        return result

    # --- Index mappings ---
    if db_batch.batch_status == "ARCHIVE_VALIDATED":
        logger.info("[Batch %d] Indexing object mappings", batch_id)
        indexed = bulk_insert_mappings(session, objects, db_archive.archive_id)
        db_batch.processed_objects = indexed
        db_batch.batch_status = "INDEX_COMMITTED"
        session.commit()
        result["objects_indexed"] = indexed

    if _interrupted():
        _release_lock(session, db_batch)
        result["status"] = "interrupted"
        return result

    # --- Backup index ---
    if db_batch.batch_status == "INDEX_COMMITTED":
        logger.info("[Batch %d] Backing up index", batch_id)
        export_index_to_s3(session, config, batch_id=batch_id)
        db_batch.batch_status = "BACKUP_CONFIRMED"
        session.commit()

    if _interrupted():
        _release_lock(session, db_batch)
        result["status"] = "interrupted"
        return result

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
                _release_lock(session, db_batch)
                result["status"] = "failed"
                result["errors"].append(db_batch.error_message)
                return result
            db_batch.batch_status = "DEEP_ARCHIVE_TRANSITIONED"
            session.commit()

    # --- Complete ---
    # Fix #4: only mark COMPLETED after actual transition, not dry-run
    if db_batch.batch_status == "DEEP_ARCHIVE_TRANSITIONED":
        db_batch.batch_status = "COMPLETED"
        db_batch.completed_at = _utcnow()
        db_batch.locked_by = None
        db_batch.locked_at = None
        session.commit()
        result["status"] = "completed"
        logger.info("[Batch %d] Completed successfully", batch_id)
    elif dry_run_transition and db_batch.batch_status == "BACKUP_CONFIRMED":
        # Dry-run: leave at BACKUP_CONFIRMED so real transition can run later
        db_batch.locked_by = None
        db_batch.locked_at = None
        session.commit()
        result["status"] = "dry_run_complete"
        logger.info("[Batch %d] Dry-run complete — batch stays at BACKUP_CONFIRMED", batch_id)
    else:
        result["status"] = "completed"

    return result


def _collect_result(future, futures_map: dict, stats: dict) -> None:
    batch_id = futures_map.pop(future)
    if future.cancelled():
        return
    try:
        batch_result = future.result()
    except Exception as e:
        batch_result = {
            "batch_id": batch_id, "status": "failed",
            "errors": [str(e)[:ERROR_MESSAGE_MAX_LEN]], "objects_indexed": 0,
        }

    if batch_result["status"] in ("completed", "dry_run_complete"):
        stats["batches_completed"] += 1
        stats["objects_indexed"] += batch_result["objects_indexed"]
        notify.batch_completed(
            batch_id, batch_result["objects_indexed"],
            batch_result["status"],
        )
    elif batch_result["status"] == "failed":
        stats["batches_failed"] += 1
        stats["errors"].extend(batch_result["errors"])
        notify.batch_failed(
            batch_id, "; ".join(batch_result["errors"]),
        )


def _run_worker_batch(
    batch_id: int,
    manifest_s3_key: str,
    config: Config,
    db: Database,
    deep_validate: bool,
    dry_run_transition: bool,
    shutdown: threading.Event,
) -> dict:
    result = {"batch_id": batch_id, "status": "skipped", "errors": [], "objects_indexed": 0}

    if shutdown.is_set():
        return result

    session = db.new_session()
    tmp_path: Path | None = None
    try:
        db_batch = session.execute(
            select(ArchiveBatch).where(ArchiveBatch.batch_id == batch_id)
        ).scalar_one()

        with tempfile.NamedTemporaryFile(suffix=".csv", delete=False, mode="w") as tmp:
            tmp_path = Path(tmp.name)

        s3 = get_s3_client(config)
        s3.download_file(config.s3.dest_bucket, manifest_s3_key, str(tmp_path))
        objects = read_manifest(tmp_path)

        if shutdown.is_set():
            return result

        result = _process_batch(
            session=session,
            db_batch=db_batch,
            objects=objects,
            manifest_path=tmp_path,
            config=config,
            deep_validate=deep_validate,
            dry_run_transition=dry_run_transition,
            shutdown=shutdown,
        )
    except Exception as e:
        session.rollback()
        status = "interrupted" if shutdown.is_set() else "failed"
        result = {
            "batch_id": batch_id, "status": status,
            "errors": [] if shutdown.is_set() else [str(e)[:ERROR_MESSAGE_MAX_LEN]],
            "objects_indexed": 0,
        }
        if shutdown.is_set():
            logger.info("[Batch %d] Worker interrupted by shutdown", batch_id)
        else:
            logger.error("[Batch %d] Worker failed: %s", batch_id, e)
        cleanup_session = None
        try:
            cleanup_session = db.new_session()
            cleanup_batch = cleanup_session.execute(
                select(ArchiveBatch).where(ArchiveBatch.batch_id == batch_id)
            ).scalar_one()
            if cleanup_batch.batch_status == "ARCHIVE_CREATING":
                _cleanup_partial_archive(config, batch_id)
                cleanup_batch.batch_status = "MANIFEST_READY"
            cleanup_batch.error_message = str(e)[:ERROR_MESSAGE_MAX_LEN] if not shutdown.is_set() else None
            cleanup_batch.locked_by = None
            cleanup_batch.locked_at = None
            cleanup_session.commit()
        except Exception:
            logger.error("[Batch %d] Could not release lock after error", batch_id, exc_info=True)
        finally:
            if cleanup_session is not None:
                cleanup_session.close()
    finally:
        session.close()
        if tmp_path:
            tmp_path.unlink(missing_ok=True)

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
    reset_stopping()
    manifest_dir = Path(tempfile.mkdtemp(prefix="archiver-manifests-"))
    concurrency = config.archive.batch_concurrency
    shutdown = threading.Event()

    stats = {
        "batches_created": 0,
        "batches_completed": 0,
        "batches_failed": 0,
        "objects_indexed": 0,
        "total_objects": 0,
        "total_bytes": 0,
        "errors": [],
    }

    executor = ThreadPoolExecutor(
        max_workers=concurrency, thread_name_prefix="batch",
    )
    futures: dict = {}
    sem = threading.Semaphore(concurrency * SEMAPHORE_MULTIPLIER)
    done_queue: queue.Queue = queue.Queue()

    def _on_batch_done(future):
        sem.release()
        done_queue.put(future)

    def _drain_done():
        while not done_queue.empty():
            try:
                _collect_result(done_queue.get_nowait(), futures, stats)
            except queue.Empty:
                break

    try:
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

        logger.info(
            "Starting pipeline (concurrency=%d) — inventory from s3://%s/%s",
            concurrency,
            config.s3.source_bucket,
            source_prefix or config.s3.source_prefix,
        )

        objects = list_objects(
            config, size_limit_bytes=size_limit_bytes,
            source_prefix=source_prefix,
        )

        notify.pipeline_started(config.s3.source_bucket)

        with db.session() as session:
            for batch_info, manifest_path in create_batches(
                objects, config, manifest_dir,
            ):
                acquired = False
                while not acquired:
                    acquired = sem.acquire(timeout=SEM_ACQUIRE_TIMEOUT_S)
                    if not acquired:
                        _drain_done()
                        if shutdown.is_set():
                            break
                if not acquired:
                    break

                db_batch = ArchiveBatch(
                    expected_objects=batch_info.object_count,
                    expected_bytes=batch_info.total_size,
                    batch_status="MANIFEST_READY",
                )
                session.add(db_batch)
                session.commit()

                manifest_s3_key = (
                    f"{config.s3.dest_prefix}manifests/"
                    f"batch-{db_batch.batch_id:06d}.csv"
                )
                s3 = get_s3_client(config)
                s3.upload_file(
                    str(manifest_path), config.s3.dest_bucket, manifest_s3_key,
                )
                db_batch.manifest_key = manifest_s3_key
                batch_id = db_batch.batch_id
                session.commit()

                stats["batches_created"] += 1
                stats["total_objects"] += batch_info.object_count
                stats["total_bytes"] += batch_info.total_size
                logger.info(
                    "[Batch %d] Created — %d objects, %s bytes",
                    batch_id,
                    batch_info.object_count,
                    f"{batch_info.total_size:,}",
                )

                future = executor.submit(
                    _run_worker_batch,
                    batch_id, manifest_s3_key,
                    config, db,
                    deep_validate, dry_run_transition,
                    shutdown,
                )
                future.add_done_callback(_on_batch_done)
                futures[future] = batch_id

                manifest_path.unlink(missing_ok=True)
                _drain_done()

        notify.pipeline_batches_ready(
            stats["batches_created"],
            stats["total_objects"],
            stats["total_bytes"],
            concurrency,
        )

        executor.shutdown(wait=True)
        _drain_done()

    except KeyboardInterrupt:
        logger.warning("Pipeline interrupted by user (Ctrl+C)")
        shutdown.set()
        notify.pipeline_interrupted(
            stats["batches_completed"], stats["objects_indexed"],
        )
        raise
    except Exception as e:
        shutdown.set()
        notify.pipeline_error(str(e))
        raise
    finally:
        if shutdown.is_set():
            kill_active_processes()
        executor.shutdown(wait=True, cancel_futures=True)
        _drain_done()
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
    retry_failed: bool = False,
) -> dict:
    """Resume processing of unfinished batches."""
    notify.configure(config.google_webhook_url)
    reset_stopping()
    concurrency = config.archive.batch_concurrency
    shutdown = threading.Event()

    stats = {
        "batches_resumed": 0,
        "batches_completed": 0,
        "batches_failed": 0,
        "objects_indexed": 0,
        "errors": [],
    }

    with db.session() as session:
        if retry_failed:
            failed_batches = session.execute(
                select(ArchiveBatch).where(
                    ArchiveBatch.batch_status == "FAILED"
                )
            ).scalars().all()
            for b in failed_batches:
                if b.manifest_key:
                    _cleanup_partial_archive(config, b.batch_id)
                    b.batch_status = "MANIFEST_READY"
                    b.error_message = None
                    b.locked_by = None
                    b.locked_at = None
                    logger.info("Reset FAILED batch %d to MANIFEST_READY", b.batch_id)
            session.commit()
            logger.info("Reset %d failed batches for retry", len(failed_batches))

        terminal = {"COMPLETED", "FAILED", "SOURCE_DELETED"}
        batches = session.execute(
            select(ArchiveBatch).where(
                ArchiveBatch.batch_status.notin_(terminal)
            ).order_by(ArchiveBatch.batch_id)
        ).scalars().all()

        if not batches:
            logger.info("No unfinished batches to resume")
            return stats

        batch_infos = []
        for b in batches:
            if not b.manifest_key:
                logger.error("Batch %d has no manifest_key — cannot resume", b.batch_id)
                b.batch_status = "FAILED"
                b.error_message = "No manifest_key for resume"
                session.commit()
                stats["batches_failed"] += 1
            else:
                batch_infos.append((b.batch_id, b.manifest_key))
        session.commit()

    if not batch_infos:
        return stats

    logger.info(
        "Resuming %d unfinished batches (concurrency=%d)",
        len(batch_infos), concurrency,
    )

    executor = ThreadPoolExecutor(
        max_workers=concurrency, thread_name_prefix="resume",
    )
    futures: dict = {}

    try:
        for batch_id, manifest_key in batch_infos:
            stats["batches_resumed"] += 1
            future = executor.submit(
                _run_worker_batch,
                batch_id, manifest_key,
                config, db,
                deep_validate, dry_run_transition,
                shutdown,
            )
            futures[future] = batch_id

        for future in as_completed(futures):
            _collect_result(future, futures, stats)

    except KeyboardInterrupt:
        logger.warning("Resume interrupted by user (Ctrl+C)")
        shutdown.set()
        notify.pipeline_interrupted(
            stats["batches_completed"], stats["objects_indexed"],
        )
        raise
    except Exception as e:
        shutdown.set()
        notify.pipeline_error(str(e))
        raise
    finally:
        if shutdown.is_set():
            kill_active_processes()
        executor.shutdown(wait=True, cancel_futures=True)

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
