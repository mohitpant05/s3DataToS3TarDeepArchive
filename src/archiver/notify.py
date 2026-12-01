"""Google Chat webhook notifications for pipeline events."""

import json
import logging
import socket
import urllib.request
import urllib.error

logger = logging.getLogger(__name__)

_webhook_url: str | None = None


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


def pipeline_started(source_bucket: str) -> None:
    host = socket.gethostname()
    _send(
        f"🚀 *Pipeline started* on `{host}`\n"
        f"Source: `s3://{source_bucket}`"
    )


def batch_completed(batch_id: int, objects_indexed: int, status: str) -> None:
    _send(f"✅ Batch {batch_id} {status} — {objects_indexed} objects indexed")


def batch_failed(batch_id: int, error: str) -> None:
    _send(f"❌ *Batch {batch_id} FAILED*\n```{error}```")


def pipeline_finished(
    batches_created: int,
    batches_completed: int,
    batches_failed: int,
    objects_indexed: int,
) -> None:
    status = "✅ SUCCESS" if batches_failed == 0 else "⚠️ PARTIAL"
    _send(
        f"{status} *Pipeline finished*\n"
        f"Batches: {batches_completed}/{batches_created} completed, "
        f"{batches_failed} failed\n"
        f"Objects indexed: {objects_indexed:,}"
    )


def pipeline_error(error: str) -> None:
    host = socket.gethostname()
    _send(f"🔥 *Pipeline crashed* on `{host}`\n```{error}```")


def pipeline_interrupted(batches_completed: int, objects_indexed: int) -> None:
    host = socket.gethostname()
    _send(
        f"⚠️ *Pipeline interrupted* (Ctrl+C) on `{host}`\n"
        f"Batches completed before interrupt: {batches_completed}\n"
        f"Objects indexed: {objects_indexed:,}"
    )
