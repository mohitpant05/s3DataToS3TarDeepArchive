"""SQLAlchemy ORM models for archive tracking.

Four tables:
  archive_batches  — processing state machine (one row per batch)
  archive_files    — one row per TAR archive
  archive_objects  — one row per original S3 object (363 M at full scale)
  delete_failures  — failed source-key deletions (for retry)

Indexing strategy for archive_objects:
  - Auto-increment BIGINT PK: sequential inserts → InnoDB pages fill in order,
    ~75 % fill factor, optimal for bulk loading.
  - UNIQUE index on object_hash (BINARY 32): fixed-width SHA-256, O(log n) lookup.
    At 363 M rows this index is ~19 GB regardless of key length.
  - Separate index on archive_id: supports joins back to archive_files.

  Why not PK on object_hash?  SHA-256 is random → random page splits during bulk
  inserts → 50-60 % fill factor → nearly double the storage.  Sequential PK avoids
  this entirely.
"""

from datetime import datetime, timezone
from typing import Optional

from sqlalchemy import (
    DateTime,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
)
from sqlalchemy.dialects.mysql import BIGINT, VARBINARY
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship


class Base(DeclarativeBase):
    """Shared declarative base for all models."""


# ---------------------------------------------------------------------------
# archive_batches
# ---------------------------------------------------------------------------

class ArchiveBatch(Base):
    """Processing batch — tracks state machine transitions."""

    __tablename__ = "archive_batches"

    batch_id: Mapped[int] = mapped_column(
        BIGINT(unsigned=True), primary_key=True, autoincrement=True,
    )
    expected_objects: Mapped[int] = mapped_column(
        Integer().with_variant(BIGINT(unsigned=True), "mysql"), nullable=False,
    )
    processed_objects: Mapped[int] = mapped_column(
        Integer().with_variant(BIGINT(unsigned=True), "mysql"),
        nullable=False, default=0,
    )
    failed_objects: Mapped[int] = mapped_column(
        Integer().with_variant(BIGINT(unsigned=True), "mysql"),
        nullable=False, default=0,
    )
    expected_bytes: Mapped[int] = mapped_column(
        BIGINT(unsigned=True), nullable=False,
    )
    batch_status: Mapped[str] = mapped_column(
        String(32), nullable=False, default="PENDING",
    )
    manifest_key: Mapped[Optional[str]] = mapped_column(
        String(1024), nullable=True,
        comment="S3 key of the manifest CSV — needed for pipeline resume",
    )
    locked_by: Mapped[Optional[str]] = mapped_column(
        String(255), nullable=True,
        comment="hostname:pid of the worker that claimed this batch",
    )
    locked_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime, nullable=True,
    )
    error_message: Mapped[Optional[str]] = mapped_column(
        Text, nullable=True,
    )
    started_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime, nullable=True,
    )
    completed_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime, nullable=True,
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime, nullable=False, default=lambda: datetime.now(timezone.utc),
    )

    # Relationships
    archives: Mapped[list["ArchiveFile"]] = relationship(
        back_populates="batch", cascade="all, delete-orphan",
    )

    __table_args__ = (
        Index("idx_batch_status", "batch_status"),
    )


# ---------------------------------------------------------------------------
# archive_files
# ---------------------------------------------------------------------------

class ArchiveFile(Base):
    """One row per TAR archive stored in S3."""

    __tablename__ = "archive_files"

    archive_id: Mapped[int] = mapped_column(
        BIGINT(unsigned=True), primary_key=True, autoincrement=True,
    )
    archive_bucket: Mapped[str] = mapped_column(
        String(63), nullable=False,
    )
    archive_key: Mapped[str] = mapped_column(
        String(1024), nullable=False,
    )
    archive_size: Mapped[int] = mapped_column(
        BIGINT(unsigned=True), nullable=False, default=0,
    )
    object_count: Mapped[int] = mapped_column(
        Integer().with_variant(BIGINT(unsigned=True), "mysql"),
        nullable=False, default=0,
    )
    storage_class: Mapped[str] = mapped_column(
        String(32), nullable=False, default="STANDARD",
    )
    archive_status: Mapped[str] = mapped_column(
        String(32), nullable=False, default="CREATED",
    )
    batch_id: Mapped[int] = mapped_column(
        BIGINT(unsigned=True),
        ForeignKey("archive_batches.batch_id"),
        nullable=False,
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime, nullable=False, default=lambda: datetime.now(timezone.utc),
    )
    verified_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime, nullable=True,
    )

    # Relationships
    batch: Mapped["ArchiveBatch"] = relationship(back_populates="archives")
    objects: Mapped[list["ArchiveObject"]] = relationship(
        back_populates="archive", cascade="all, delete-orphan",
    )

    __table_args__ = (
        Index("idx_archive_status", "archive_status"),
        Index("idx_archive_batch", "batch_id"),
    )


# ---------------------------------------------------------------------------
# archive_objects
# ---------------------------------------------------------------------------

class ArchiveObject(Base):
    """One row per original S3 object — the core lookup table.

    Lookup flow:
      1. SHA-256(bucket + "/" + key) → object_hash
      2. SELECT by object_hash (hits UNIQUE index)
      3. Compare full bucket_name + object_key (collision guard)
      4. Follow archive_id → archive_files for TAR location
    """

    __tablename__ = "archive_objects"

    id: Mapped[int] = mapped_column(
        BIGINT(unsigned=True), primary_key=True, autoincrement=True,
    )
    object_hash: Mapped[bytes] = mapped_column(
        VARBINARY(32), nullable=False,
        comment="SHA-256 of bucket/key — indexed for O(log n) lookup",
    )
    bucket_name: Mapped[str] = mapped_column(
        String(63), nullable=False,
    )
    object_key: Mapped[bytes] = mapped_column(
        VARBINARY(1024), nullable=False,
        comment="Raw S3 key bytes — VARBINARY because keys are byte sequences",
    )
    object_size: Mapped[int] = mapped_column(
        BIGINT(unsigned=True), nullable=False,
    )
    original_etag: Mapped[str] = mapped_column(
        String(128), nullable=False,
    )
    archive_id: Mapped[int] = mapped_column(
        BIGINT(unsigned=True),
        ForeignKey("archive_files.archive_id"),
        nullable=False,
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime, nullable=False, default=lambda: datetime.now(timezone.utc),
    )
    source_deleted_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime, nullable=True,
        comment="When the source S3 object was deleted — NULL means not yet deleted",
    )

    # Relationships
    archive: Mapped["ArchiveFile"] = relationship(back_populates="objects")

    __table_args__ = (
        Index("idx_object_hash", "object_hash", unique=True),
        Index("idx_obj_archive_id", "archive_id"),
        {"mysql_row_format": "DYNAMIC"},
    )


# ---------------------------------------------------------------------------
# delete_failures
# ---------------------------------------------------------------------------

class DeleteFailure(Base):
    """Failed source-key deletions — kept for retry and audit."""

    __tablename__ = "delete_failures"

    id: Mapped[int] = mapped_column(
        BIGINT(unsigned=True), primary_key=True, autoincrement=True,
    )
    batch_id: Mapped[int] = mapped_column(
        BIGINT(unsigned=True), nullable=False,
    )
    bucket_name: Mapped[str] = mapped_column(
        String(63), nullable=False,
    )
    object_key: Mapped[bytes] = mapped_column(
        VARBINARY(1024), nullable=False,
    )
    error_code: Mapped[str] = mapped_column(
        String(64), nullable=False,
    )
    error_message: Mapped[Optional[str]] = mapped_column(
        String(512), nullable=True,
    )
    failed_at: Mapped[datetime] = mapped_column(
        DateTime, nullable=False, default=lambda: datetime.now(timezone.utc),
    )

    __table_args__ = (
        Index("idx_df_batch_id", "batch_id"),
    )
