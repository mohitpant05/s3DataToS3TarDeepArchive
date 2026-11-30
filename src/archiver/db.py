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


class Database:
    """Thin wrapper around a SQLAlchemy engine + session factory."""

    def __init__(self, config: Config) -> None:
        self._config = config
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

        # Rebuild the main engine now that the database exists
        self.engine = create_engine(
            self._config.mysql.url,
            pool_size=5,
            pool_recycle=3600,
            pool_pre_ping=True,
            echo=(self._config.log_level == "DEBUG"),
        )
        self._session_factory = sessionmaker(bind=self.engine)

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
        """Return True if the MySQL server is reachable (ignores database)."""
        try:
            server_engine = create_engine(self._config.mysql.server_url)
            with server_engine.connect() as conn:
                conn.execute(text("SELECT 1"))
            server_engine.dispose()
            return True
        except Exception:
            return False
