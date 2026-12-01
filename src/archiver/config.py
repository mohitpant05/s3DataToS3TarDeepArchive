"""Environment-based configuration with fail-fast validation.

All settings come from environment variables (or a .env file loaded via
python-dotenv).  Every required variable is checked at startup — if any
are missing the process exits immediately with a clear message listing
every missing key, not just the first one.
"""

import os
from dataclasses import dataclass
from urllib.parse import quote_plus

from dotenv import load_dotenv


@dataclass(frozen=True)
class MySQLConfig:
    """MySQL connection parameters."""

    host: str
    port: int
    user: str
    password: str
    database: str

    @property
    def server_url(self) -> str:
        """Connection URL without a database — used to CREATE DATABASE."""
        return (
            f"mysql+pymysql://{quote_plus(self.user)}:{quote_plus(self.password)}"
            f"@{self.host}:{self.port}/"
            f"?charset=utf8mb4"
        )

    @property
    def url(self) -> str:
        """SQLAlchemy connection URL with special-character-safe encoding."""
        return (
            f"mysql+pymysql://{quote_plus(self.user)}:{quote_plus(self.password)}"
            f"@{self.host}:{self.port}/{self.database}"
            f"?charset=utf8mb4"
        )


@dataclass(frozen=True)
class S3Config:
    """Source and destination S3 bucket settings."""

    source_bucket: str
    source_prefix: str
    source_region: str
    dest_bucket: str
    dest_prefix: str


@dataclass(frozen=True)
class ArchiveConfig:
    """Archive creation settings."""

    tar_size_gb: float
    s3tar_binary: str
    s3tar_mode: str  # "standard" (S3 server-side copy) or "in-memory"
    verify_before_archive: bool
    batch_concurrency: int


@dataclass(frozen=True)
class Config:
    """Root configuration — assembled from environment variables."""

    mysql: MySQLConfig
    s3: S3Config
    archive: ArchiveConfig
    log_level: str
    google_webhook_url: str | None

    @classmethod
    def from_env(cls, env_file: str | None = None) -> "Config":
        """Build config from environment.  Raises ValueError if anything is missing."""
        if env_file:
            load_dotenv(env_file)
        else:
            load_dotenv()

        missing: list[str] = []
        errors: list[str] = []

        def require(key: str) -> str:
            """Return env var value.  None → missing.  Empty string is allowed."""
            val = os.environ.get(key)
            if val is None:
                missing.append(key)
                return ""
            return val

        def safe_int(key: str, default: str) -> int:
            raw = os.environ.get(key, default)
            try:
                return int(raw)
            except (ValueError, TypeError):
                errors.append(f"{key}={raw!r} is not a valid integer")
                return int(default)

        def safe_float(key: str, default: str) -> float:
            raw = os.environ.get(key, default)
            try:
                return float(raw)
            except (ValueError, TypeError):
                errors.append(f"{key}={raw!r} is not a valid number")
                return float(default)

        # Collect all values — require() and safe_* never raise
        mysql_host = require("MYSQL_HOST")
        mysql_port = safe_int("MYSQL_PORT", "3306")
        mysql_user = require("MYSQL_USER")
        mysql_password = require("MYSQL_PASSWORD")
        mysql_database = os.environ.get("MYSQL_DATABASE", "s3_archiver")

        source_bucket = require("SOURCE_BUCKET")
        dest_bucket = require("DEST_BUCKET")

        tar_size_gb = safe_float("TAR_SIZE_GB", "1")
        batch_concurrency = safe_int("BATCH_CONCURRENCY", "1")
        max_concurrency = os.cpu_count() or 4
        if batch_concurrency < 1:
            errors.append(f"BATCH_CONCURRENCY must be >= 1, got {batch_concurrency}")
            batch_concurrency = 1
        elif batch_concurrency > max_concurrency:
            import logging as _log
            _log.getLogger(__name__).warning(
                "BATCH_CONCURRENCY=%d exceeds CPU count (%d), clamping",
                batch_concurrency, max_concurrency,
            )
            batch_concurrency = max_concurrency

        # Report all problems at once
        all_problems = []
        if missing:
            all_problems.append(
                f"Missing required environment variables: {', '.join(missing)}"
            )
        if errors:
            all_problems.extend(errors)
        if all_problems:
            raise ValueError("\n".join(all_problems))

        mysql = MySQLConfig(
            host=mysql_host,
            port=mysql_port,
            user=mysql_user,
            password=mysql_password,
            database=mysql_database,
        )

        s3 = S3Config(
            source_bucket=source_bucket,
            source_prefix=os.environ.get("SOURCE_PREFIX", ""),
            source_region=os.environ.get("SOURCE_REGION", "us-west-2"),
            dest_bucket=dest_bucket,
            dest_prefix=os.environ.get("DEST_PREFIX", "archives/"),
        )

        archive = ArchiveConfig(
            tar_size_gb=tar_size_gb,
            s3tar_binary=os.environ.get("S3TAR_BINARY", "s3tar"),
            s3tar_mode=os.environ.get("S3TAR_MODE", "standard"),
            verify_before_archive=(
                os.environ.get("VERIFY_BEFORE_ARCHIVE", "true").lower() == "true"
            ),
            batch_concurrency=batch_concurrency,
        )

        log_level = os.environ.get("LOG_LEVEL", "INFO")
        google_webhook_url = os.environ.get("GOOGLE_WEBHOOK_URL")

        return cls(mysql=mysql, s3=s3, archive=archive, log_level=log_level,
                   google_webhook_url=google_webhook_url)
