"""Delete successfully archived source objects from S3.

Only touches objects belonging to COMPLETED batches that have entries
in archive_objects.  Uses S3 delete_objects (batch of 1 000) which is
free on S3 Standard.

Safety: every key is verified against archive_objects before deletion.
No archive_objects row = no delete, even if the batch says COMPLETED.

Key-level tracking:
  - Each deleted key is marked in archive_objects.source_deleted_at.
  - On resume, only keys with source_deleted_at IS NULL are processed.
  - Failed deletes are logged to delete_failures for retry/audit.

Continues on errors — a single batch failure does not stop the run.
Every batch result and every error is sent to Google Chat via webhook.
After all keys in a batch are deleted, batch moves to SOURCE_DELETED.
"""

import logging
from datetime import datetime, timezone

from sqlalchemy import select, update, func
from sqlalchemy.dialects.mysql import insert

from .aws import get_s3_client
from .config import Config
from .db import Database
from . import notify
from .models import (
    Base, ArchiveBatch, ArchiveFile, ArchiveObject, DeleteFailure,
)

logger = logging.getLogger(__name__)

DELETE_BATCH_SIZE = 1000
DB_FETCH_SIZE = 10_000
DB_UPDATE_CHUNK = 1000
LOG_INTERVAL = 50_000


def _utcnow() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def _ensure_schema(db: Database) -> None:
    """Create delete_failures table and source_deleted_at column if missing.

    Allows cleanup-source to run without re-running archiver init.
    """
    Base.metadata.create_all(
        db.engine, tables=[DeleteFailure.__table__], checkfirst=True,
    )
    db._apply_migrations()


def _fetch_pending_keys(
    session,
    batch_id: int,
) -> list[tuple[int, str, bytes]]:
    """Return (id, bucket_name, object_key) for keys not yet deleted in a batch."""
    archive_ids = session.execute(
        select(ArchiveFile.archive_id).where(
            ArchiveFile.batch_id == batch_id
        )
    ).scalars().all()

    if not archive_ids:
        return []

    keys: list[tuple[int, str, bytes]] = []
    query = (
        select(
            ArchiveObject.id,
            ArchiveObject.bucket_name,
            ArchiveObject.object_key,
        )
        .where(
            ArchiveObject.archive_id.in_(archive_ids),
            ArchiveObject.source_deleted_at.is_(None),
        )
        .order_by(ArchiveObject.id)
    )
    for row in session.execute(query).yield_per(DB_FETCH_SIZE):
        keys.append((row.id, row.bucket_name, row.object_key))

    return keys


def _mark_deleted(session, obj_ids: list[int]) -> None:
    """Mark archive_objects rows as source-deleted."""
    now = _utcnow()
    for i in range(0, len(obj_ids), DB_UPDATE_CHUNK):
        chunk = obj_ids[i : i + DB_UPDATE_CHUNK]
        session.execute(
            update(ArchiveObject)
            .where(ArchiveObject.id.in_(chunk))
            .values(source_deleted_at=now)
        )
    session.commit()


def _record_failures(
    session,
    batch_id: int,
    failures: list[dict],
) -> None:
    """Insert failed deletes into delete_failures table."""
    if not failures:
        return
    rows = [
        {
            "batch_id": batch_id,
            "bucket_name": f["bucket"],
            "object_key": f["key"].encode("utf-8")
            if isinstance(f["key"], str) else f["key"],
            "error_code": f["code"],
            "error_message": f.get("message", "")[:512],
        }
        for f in failures
    ]
    session.execute(insert(DeleteFailure).values(rows))
    session.commit()


def _delete_and_track(
    config: Config,
    db: Database,
    batch_id: int,
    pending: list[tuple[int, str, bytes]],
) -> dict:
    """Delete keys from S3, mark each in DB, log failures. Returns stats."""
    s3 = get_s3_client(config)
    deleted = 0
    errors = 0
    total = len(pending)

    bucket_groups: dict[str, list[tuple[int, str]]] = {}
    for obj_id, bucket_name, object_key_bytes in pending:
        if isinstance(object_key_bytes, bytes):
            key_str = object_key_bytes.decode("utf-8", errors="surrogateescape")
        else:
            key_str = object_key_bytes
        bucket_groups.setdefault(bucket_name, []).append((obj_id, key_str))

    for bucket, id_key_pairs in bucket_groups.items():
        for i in range(0, len(id_key_pairs), DELETE_BATCH_SIZE):
            chunk = id_key_pairs[i : i + DELETE_BATCH_SIZE]
            chunk_ids = [pair[0] for pair in chunk]
            chunk_keys = [pair[1] for pair in chunk]

            try:
                response = s3.delete_objects(
                    Bucket=bucket,
                    Delete={
                        "Objects": [{"Key": k} for k in chunk_keys],
                        "Quiet": True,
                    },
                )
            except Exception as e:
                errors += len(chunk)
                logger.error(
                    "Batch %d: delete_objects failed at offset %d: %s",
                    batch_id, i, e,
                )
                try:
                    with db.session() as session:
                        _record_failures(session, batch_id, [
                            {"bucket": bucket, "key": k, "code": "ClientError",
                             "message": str(e)[:512]}
                            for k in chunk_keys
                        ])
                except Exception as db_err:
                    logger.error(
                        "Batch %d: failed to log delete failures: %s",
                        batch_id, db_err,
                    )
                continue

            err_set = {e["Key"] for e in response.get("Errors", [])}
            succeeded_ids = []
            failed_records = []

            for obj_id, key in chunk:
                if key in err_set:
                    err_entry = next(
                        (e for e in response["Errors"] if e["Key"] == key),
                        {},
                    )
                    failed_records.append({
                        "bucket": bucket,
                        "key": key,
                        "code": err_entry.get("Code", "Unknown"),
                        "message": err_entry.get("Message", ""),
                    })
                else:
                    succeeded_ids.append(obj_id)

            if succeeded_ids:
                try:
                    with db.session() as session:
                        _mark_deleted(session, succeeded_ids)
                except Exception as db_err:
                    logger.error(
                        "Batch %d: failed to mark %d keys as deleted: %s",
                        batch_id, len(succeeded_ids), db_err,
                    )

            if failed_records:
                try:
                    with db.session() as session:
                        _record_failures(session, batch_id, failed_records)
                except Exception as db_err:
                    logger.error(
                        "Batch %d: failed to log %d delete failures: %s",
                        batch_id, len(failed_records), db_err,
                    )

            deleted += len(succeeded_ids)
            errors += len(failed_records)

            if (deleted + errors) % LOG_INTERVAL < DELETE_BATCH_SIZE:
                logger.info(
                    "Batch %d: %d/%d deleted (%d errors)",
                    batch_id, deleted, total, errors,
                )

    return {"deleted": deleted, "errors": errors}


def _check_batch_fully_deleted(session, batch_id: int) -> bool:
    """Return True if all archive_objects for this batch have source_deleted_at set."""
    archive_ids = session.execute(
        select(ArchiveFile.archive_id).where(
            ArchiveFile.batch_id == batch_id
        )
    ).scalars().all()

    if not archive_ids:
        return True

    remaining = session.execute(
        select(func.count()).select_from(ArchiveObject).where(
            ArchiveObject.archive_id.in_(archive_ids),
            ArchiveObject.source_deleted_at.is_(None),
        )
    ).scalar() or 0

    return remaining == 0


def cleanup_archived_sources(
    config: Config,
    db: Database,
    dry_run: bool = False,
    batch_id: int | None = None,
) -> dict:
    """Delete source objects for COMPLETED batches.

    Key-level resume: only processes keys where source_deleted_at IS NULL.
    Marks each key after S3 delete. Logs failures to delete_failures.
    Batch moves to SOURCE_DELETED only when all keys are done.
    """
    notify.configure(config.google_webhook_url)
    _ensure_schema(db)

    stats = {
        "batches_processed": 0,
        "batches_skipped": 0,
        "batches_errored": 0,
        "batches_fully_deleted": 0,
        "keys_found": 0,
        "keys_deleted": 0,
        "keys_failed": 0,
        "dry_run": dry_run,
    }

    with db.session() as session:
        query = select(ArchiveBatch.batch_id).where(
            ArchiveBatch.batch_status == "COMPLETED"
        ).order_by(ArchiveBatch.batch_id)

        if batch_id is not None:
            query = query.where(ArchiveBatch.batch_id == batch_id)

        batch_ids = session.execute(query).scalars().all()

    if not batch_ids:
        logger.info("No COMPLETED batches to clean up")
        notify.cleanup_event(
            "🧹 *Source cleanup*: no COMPLETED batches found"
        )
        return stats

    logger.info("Found %d COMPLETED batches for source cleanup", len(batch_ids))
    notify.cleanup_event(
        f"🧹 *Source cleanup started*\n"
        f"Batches: {len(batch_ids)}\n"
        f"Dry run: {dry_run}"
    )

    for bid in batch_ids:
        try:
            with db.session() as session:
                pending = _fetch_pending_keys(session, bid)

            if not pending:
                with db.session() as session:
                    if _check_batch_fully_deleted(session, bid):
                        db_batch = session.execute(
                            select(ArchiveBatch).where(
                                ArchiveBatch.batch_id == bid
                            )
                        ).scalar_one()
                        db_batch.batch_status = "SOURCE_DELETED"
                        session.commit()
                        stats["batches_fully_deleted"] += 1
                        logger.info("Batch %d: all keys already deleted — marked SOURCE_DELETED", bid)
                    else:
                        logger.warning("Batch %d: no pending keys but not fully deleted — skipping", bid)
                        stats["batches_skipped"] += 1
                continue

            stats["keys_found"] += len(pending)

            if dry_run:
                logger.info(
                    "[DRY RUN] Batch %d: would delete %d source objects",
                    bid, len(pending),
                )
                notify.cleanup_event(
                    f"🔍 *[DRY RUN] Batch {bid}*: "
                    f"would delete {len(pending):,} source keys"
                )
                stats["batches_processed"] += 1
                continue

            logger.info("Batch %d: deleting %d pending source keys", bid, len(pending))

            result = _delete_and_track(config, db, bid, pending)

            stats["keys_deleted"] += result["deleted"]
            stats["keys_failed"] += result["errors"]
            stats["batches_processed"] += 1

            with db.session() as session:
                if _check_batch_fully_deleted(session, bid):
                    db_batch = session.execute(
                        select(ArchiveBatch).where(
                            ArchiveBatch.batch_id == bid
                        )
                    ).scalar_one()
                    db_batch.batch_status = "SOURCE_DELETED"
                    session.commit()
                    stats["batches_fully_deleted"] += 1

                    notify.cleanup_event(
                        f"✅ *Batch {bid} cleanup done*: "
                        f"{result['deleted']:,} source keys deleted"
                    )
                else:
                    notify.cleanup_event(
                        f"⚠️ *Batch {bid} cleanup partial*\n"
                        f"Deleted: {result['deleted']:,}\n"
                        f"Failed: {result['errors']:,}\n"
                        f"Re-run to retry remaining keys"
                    )

            logger.info(
                "Batch %d: %d deleted, %d failed",
                bid, result["deleted"], result["errors"],
            )

        except Exception as e:
            stats["batches_errored"] += 1
            logger.error(
                "Batch %d: cleanup failed: %s", bid, e, exc_info=True,
            )
            notify.cleanup_event(
                f"❌ *Batch {bid} cleanup error*: {str(e)[:300]}"
            )
            continue

    summary_status = (
        "✅ SUCCESS"
        if stats["keys_failed"] == 0 and stats["batches_errored"] == 0
        else "⚠️ PARTIAL"
    )
    notify.cleanup_event(
        f"{summary_status} *Source cleanup finished*\n"
        f"Batches processed: {stats['batches_processed']}\n"
        f"Batches fully deleted: {stats['batches_fully_deleted']}\n"
        f"Batches skipped: {stats['batches_skipped']}\n"
        f"Batches errored: {stats['batches_errored']}\n"
        f"Keys deleted: {stats['keys_deleted']:,}\n"
        f"Keys failed: {stats['keys_failed']:,}\n"
        f"Dry run: {stats['dry_run']}"
    )

    logger.info(
        "Source cleanup complete: %d batches, %d deleted, %d failed, %d errored",
        stats["batches_processed"],
        stats["keys_deleted"],
        stats["keys_failed"],
        stats["batches_errored"],
    )

    return stats
