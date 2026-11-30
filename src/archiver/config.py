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
    s3tar_mode: str  # "in-memory" or "default"
    verify_before_archive: bool
    batch_concurrency: int


@dataclass(frozen=True)
class Config:
    """Root configuration — assembled from environment variables."""

    mysql: MySQLConfig
    s3: S3Config
    archive: ArchiveConfig
    log_level: str

    @classmethod
    def from_env(cls, env_file: str | None = None) -> "Config":
        """Build config from environment.  Raises ValueError if anything is missing."""
        if env_file:
            load_dotenv(env_file)
        else:
            load_dotenv()

        missing: list[str] = []

        def require(key: str) -> str:
            val = os.environ.get(key)
            if not val:
                missing.append(key)
                return ""
            return val

        mysql = MySQLConfig(
            host=require("MYSQL_HOST"),
            port=int(os.environ.get("MYSQL_PORT", "3306")),
            user=require("MYSQL_USER"),
            password=require("MYSQL_PASSWORD"),
            database=os.environ.get("MYSQL_DATABASE", "s3_archiver"),
        )

        s3 = S3Config(
            source_bucket=require("SOURCE_BUCKET"),
            source_prefix=os.environ.get("SOURCE_PREFIX", ""),
            source_region=os.environ.get("SOURCE_REGION", "us-west-2"),
            dest_bucket=require("DEST_BUCKET"),
            dest_prefix=os.environ.get("DEST_PREFIX", "archives/"),
        )

        archive = ArchiveConfig(
            tar_size_gb=float(os.environ.get("TAR_SIZE_GB", "1")),
            s3tar_binary=os.environ.get("S3TAR_BINARY", "s3tar"),
            s3tar_mode=os.environ.get("S3TAR_MODE", "in-memory"),
            verify_before_archive=(
                os.environ.get("VERIFY_BEFORE_ARCHIVE", "true").lower() == "true"
            ),
            batch_concurrency=int(os.environ.get("BATCH_CONCURRENCY", "1")),
        )

        log_level = os.environ.get("LOG_LEVEL", "INFO")

        if missing:
            raise ValueError(
                f"Missing required environment variables: {', '.join(missing)}"
            )

        return cls(mysql=mysql, s3=s3, archive=archive, log_level=log_level)
