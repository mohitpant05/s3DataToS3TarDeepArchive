"""Streaming S3 object listing and manifest generation.

Lists current-version objects from the source bucket using the S3
paginator.  Results are streamed — the full 363 M key set is never
held in memory.  An optional byte-size cap stops listing early for
pilot runs (e.g. --size-limit 10GB).

Manifest CSVs are written in the format s3tar expects:
  Bucket,Key,ContentLength,ETag
"""

import csv
import logging
from dataclasses import dataclass
from pathlib import Path
from typing import Generator

import boto3

from .config import Config

logger = logging.getLogger(__name__)


@dataclass
class S3Object:
    """Lightweight representation of a source S3 object."""

    bucket: str
    key: str
    size: int
    etag: str


def list_objects(
    config: Config,
    size_limit_bytes: int | None = None,
    source_prefix: str | None = None,
) -> Generator[S3Object, None, None]:
    """Stream S3 objects from the source bucket.

    Uses the ListObjectsV2 paginator so only one page (~1 000 keys)
    is in memory at a time.  Stops early if *size_limit_bytes* is
    reached — designed for the 10 GB pilot.
    """
    s3 = boto3.client("s3", region_name=config.s3.source_region)
    paginator = s3.get_paginator("list_objects_v2")

    prefix = source_prefix if source_prefix is not None else config.s3.source_prefix
    params: dict = {"Bucket": config.s3.source_bucket}
    if prefix:
        params["Prefix"] = prefix

    total_bytes = 0
    total_objects = 0

    for page in paginator.paginate(**params):
        for obj in page.get("Contents", []):
            if size_limit_bytes and total_bytes + obj["Size"] > size_limit_bytes:
                logger.info(
                    "Size limit reached: %s bytes across %s objects",
                    f"{total_bytes:,}",
                    f"{total_objects:,}",
                )
                return

            yield S3Object(
                bucket=config.s3.source_bucket,
                key=obj["Key"],
                size=obj["Size"],
                etag=obj["ETag"].strip('"'),
            )
            total_bytes += obj["Size"]
            total_objects += 1

            if total_objects % 10_000 == 0:
                logger.info(
                    "Listed %s objects (%s bytes so far)",
                    f"{total_objects:,}",
                    f"{total_bytes:,}",
                )

    logger.info(
        "Inventory complete: %s objects, %s bytes",
        f"{total_objects:,}",
        f"{total_bytes:,}",
    )


def write_manifest(objects: list[S3Object], path: Path) -> Path:
    """Write objects to a CSV manifest in s3tar's expected format."""
    path.parent.mkdir(parents=True, exist_ok=True)

    with open(path, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["Bucket", "Key", "ContentLength", "ETag"])
        for obj in objects:
            writer.writerow([obj.bucket, obj.key, obj.size, obj.etag])

    logger.info("Manifest written: %s (%d objects)", path, len(objects))
    return path


def read_manifest(path: Path) -> list[S3Object]:
    """Read a manifest CSV back into S3Object instances."""
    objects: list[S3Object] = []
    with open(path, newline="") as f:
        reader = csv.DictReader(f)
        for row in reader:
            objects.append(
                S3Object(
                    bucket=row["Bucket"],
                    key=row["Key"],
                    size=int(row["ContentLength"]),
                    etag=row["ETag"],
                )
            )
    return objects
