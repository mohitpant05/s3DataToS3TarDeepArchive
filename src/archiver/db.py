"""Database engine and session management.

Creates the SQLAlchemy engine from Config, provides a context-managed
session, and exposes explicit table-creation and health-check methods.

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


class Database:
    """Thin wrapper around a SQLAlchemy engine + session factory."""

    def __init__(self, config: Config) -> None:
        self.engine = create_engine(
            config.mysql.url,
            pool_size=5,
            pool_recycle=3600,       # reconnect before MySQL wait_timeout
            pool_pre_ping=True,      # validate connection before checkout
            echo=(config.log_level == "DEBUG"),
        )
        self._session_factory = sessionmaker(bind=self.engine)

    # ------------------------------------------------------------------
    # Schema management
    # ------------------------------------------------------------------

    def create_tables(self) -> None:
        """Issue CREATE TABLE IF NOT EXISTS for every model."""
        Base.metadata.create_all(self.engine)

    def check_tables_exist(self) -> bool:
        """Return True if all three required tables are present."""
        required = {"archive_batches", "archive_files", "archive_objects"}
        existing = set(inspect(self.engine).get_table_names())
        return required.issubset(existing)

    # ------------------------------------------------------------------
    # Session helpers
    # ------------------------------------------------------------------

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
        """Return True if the database is reachable."""
        try:
            with self.engine.connect() as conn:
                conn.execute(text("SELECT 1"))
            return True
        except Exception:
            return False
