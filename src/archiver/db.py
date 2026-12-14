"""Database engine and session management.

Creates the SQLAlchemy engine from Config, provides a context-managed
session, and exposes explicit table-creation and health-check methods.

The ``create_database`` method connects to MySQL WITHOUT a database name
and issues CREATE DATABASE IF NOT EXISTS.  This is called by
``archiver init`` so the user never has to run manual SQL.

Tables are ONLY created by ``archiver init``.  The pipeline checks for
their existence and exits with a helpful message if they are missing —
no silent auto-creation.
"""

from contextlib import contextmanager
from typing import Generator

from sqlalchemy import create_engine, inspect, text
from sqlalchemy.orm import Session, sessionmaker

from .config import Config
from .models import Base


POOL_RECYCLE_S = 3600
MIN_POOL_SIZE = 5
POOL_HEADROOM = 2
POOL_MAX_OVERFLOW = 10


class Database:
    """Thin wrapper around a SQLAlchemy engine + session factory."""

    def __init__(self, config: Config) -> None:
        self._config = config
        self.engine = self._make_engine(config)
        self._session_factory = sessionmaker(bind=self.engine)
        self._worker_session_factory = sessionmaker(
            bind=self.engine, expire_on_commit=False,
        )

    @staticmethod
    def _make_engine(config: Config):
        pool_size = max(config.archive.batch_concurrency + POOL_HEADROOM, MIN_POOL_SIZE)
        return create_engine(
            config.mysql.url,
            pool_size=pool_size,
            max_overflow=POOL_MAX_OVERFLOW,
            pool_recycle=POOL_RECYCLE_S,
            pool_pre_ping=True,
            echo=(config.log_level == "DEBUG"),
        )

    # ------------------------------------------------------------------
    # Schema management
    # ------------------------------------------------------------------

    def create_database(self) -> None:
        """Connect to MySQL server (no DB) and CREATE DATABASE IF NOT EXISTS.

        Uses utf8mb4 charset and unicode_ci collation for full Unicode
        support in S3 object keys.
        """
        db_name = self._config.mysql.database
        server_engine = create_engine(self._config.mysql.server_url)

        with server_engine.connect() as conn:
            # Identifier can't be parameterised — but it comes from our
            # own config, not user input.  Still, guard against injection.
            safe_name = db_name.replace("`", "``")
            conn.execute(text(
                f"CREATE DATABASE IF NOT EXISTS `{safe_name}` "
                f"CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci"
            ))
            conn.commit()

        server_engine.dispose()

        self.engine = self._make_engine(self._config)
        self._session_factory = sessionmaker(bind=self.engine)
        self._worker_session_factory = sessionmaker(
            bind=self.engine, expire_on_commit=False,
        )

    def create_tables(self) -> None:
        """Issue CREATE TABLE IF NOT EXISTS for every model."""
        Base.metadata.create_all(self.engine)
        self._apply_migrations()

    def _apply_migrations(self) -> None:
        """Add columns/tables that create_all cannot add to existing tables.

        Tries ALGORITHM=INSTANT (MySQL 8.0.12+) first to avoid a full
        table rebuild on the 86M-row archive_objects table.  Falls back
        to a regular ALTER if INSTANT is not supported.
        """
        inspector = inspect(self.engine)

        if "archive_objects" in inspector.get_table_names():
            columns = {c["name"] for c in inspector.get_columns("archive_objects")}
            if "source_deleted_at" not in columns:
                alter_sql = (
                    "ALTER TABLE archive_objects "
                    "ADD COLUMN source_deleted_at DATETIME NULL "
                    "COMMENT 'When the source S3 object was deleted'"
                )
                with self.engine.connect() as conn:
                    try:
                        conn.execute(text(alter_sql + ", ALGORITHM=INSTANT"))
                    except Exception:
                        conn.rollback()
                        conn.execute(text(alter_sql))
                    conn.commit()

    def check_tables_exist(self) -> bool:
        """Return True if all required tables are present."""
        required = {"archive_batches", "archive_files", "archive_objects"}
        existing = set(inspect(self.engine).get_table_names())
        return required.issubset(existing)

    # ------------------------------------------------------------------
    # Session helpers
    # ------------------------------------------------------------------

    def new_session(self) -> Session:
        """Create an unmanaged session for use in worker threads.

        Uses expire_on_commit=False to avoid extra SELECTs after each
        commit in the multi-commit-per-batch state machine.
        """
        return self._worker_session_factory()

    @contextmanager
    def session(self) -> Generator[Session, None, None]:
        """Provide a transactional session scope.

        Commits on clean exit, rolls back on exception, always closes.
        """
        session: Session = self._session_factory()
        try:
            yield session
            session.commit()
        except Exception:
            session.rollback()
            raise
        finally:
            session.close()

    # ------------------------------------------------------------------
    # Health check
    # ------------------------------------------------------------------

    def test_connection(self) -> bool:
        """Return True if the MySQL server is reachable (ignores database)."""
        try:
            server_engine = create_engine(self._config.mysql.server_url)
            with server_engine.connect() as conn:
                conn.execute(text("SELECT 1"))
            server_engine.dispose()
            return True
        except Exception:
            return False
