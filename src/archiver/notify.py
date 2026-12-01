"""Google Chat webhook notifications for pipeline events.

Per-batch notifications are accumulated in a thread-safe buffer and
flushed as a single summary message every SUMMARY_INTERVAL_S seconds.
Pipeline lifecycle events (start, finish, error, interrupt) are sent
immediately.
"""

import json
import logging
import socket
import threading
import urllib.request
import urllib.error

logger = logging.getLogger(__name__)

SUMMARY_INTERVAL_S = 60

_webhook_url: str | None = None
_lock = threading.Lock()
_timer: threading.Timer | None = None
_pending_completed: list[tuple[int, int, str]] = []
_pending_failed: list[tuple[int, str]] = []


def configure(webhook_url: str | None) -> None:
    global _webhook_url
    _webhook_url = webhook_url.strip() if webhook_url else None


def _send(text: str) -> None:
    if not _webhook_url:
        return
    payload = json.dumps({"text": text}).encode("utf-8")
    req = urllib.request.Request(
        _webhook_url,
        data=payload,
        headers={"Content-Type": "application/json; charset=UTF-8"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=10):
            pass
    except Exception as e:
        logger.warning("Webhook notification failed: %s", e)


def _flush_summary() -> None:
    global _timer
    with _lock:
        completed = list(_pending_completed)
        failed = list(_pending_failed)
        _pending_completed.clear()
        _pending_failed.clear()
        _timer = None

    if not completed and not failed:
        return

    lines = []
    if completed:
        total_objects = sum(obj_count for _, obj_count, _ in completed)
        batch_ids = [str(bid) for bid, _, _ in completed]
        lines.append(
            f"✅ {len(completed)} batches completed "
            f"({total_objects:,} objects indexed)\n"
            f"Batch IDs: {', '.join(batch_ids)}"
        )
    if failed:
        for batch_id, error in failed:
            lines.append(f"❌ Batch {batch_id} FAILED: {error[:200]}")

    _send("\n".join(lines))


def _schedule_flush() -> None:
    global _timer
    if _timer is None:
        _timer = threading.Timer(SUMMARY_INTERVAL_S, _flush_summary)
        _timer.daemon = True
        _timer.start()


def batch_completed(batch_id: int, objects_indexed: int, status: str) -> None:
    with _lock:
        _pending_completed.append((batch_id, objects_indexed, status))
        _schedule_flush()


def batch_failed(batch_id: int, error: str) -> None:
    with _lock:
        _pending_failed.append((batch_id, error))
        _schedule_flush()


def flush() -> None:
    """Force-flush any pending batch summaries. Call before pipeline exit."""
    global _timer
    with _lock:
        if _timer is not None:
            _timer.cancel()
            _timer = None
    _flush_summary()


def pipeline_started(source_bucket: str) -> None:
    host = socket.gethostname()
    _send(
        f"🚀 *Pipeline started* on `{host}`\n"
        f"Source: `s3://{source_bucket}`"
    )


def pipeline_finished(
    batches_created: int,
    batches_completed: int,
    batches_failed: int,
    objects_indexed: int,
) -> None:
    flush()
    status = "✅ SUCCESS" if batches_failed == 0 else "⚠️ PARTIAL"
    _send(
        f"{status} *Pipeline finished*\n"
        f"Batches: {batches_completed}/{batches_created} completed, "
        f"{batches_failed} failed\n"
        f"Objects indexed: {objects_indexed:,}"
    )


def pipeline_error(error: str) -> None:
    flush()
    host = socket.gethostname()
    _send(f"🔥 *Pipeline crashed* on `{host}`\n```{error}```")


def pipeline_interrupted(batches_completed: int, objects_indexed: int) -> None:
    flush()
    host = socket.gethostname()
    _send(
        f"⚠️ *Pipeline interrupted* (Ctrl+C) on `{host}`\n"
        f"Batches completed before interrupt: {batches_completed}\n"
        f"Objects indexed: {objects_indexed:,}"
    )
