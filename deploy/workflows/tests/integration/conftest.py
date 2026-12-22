"""A disposable TimescaleDB with every migration, a `workflows` login and a reader login."""

from __future__ import annotations

import io
import secrets
import tarfile
import time
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path

import psycopg
import pytest
from psycopg import sql
from testcontainers.core.container import DockerContainer

from telemetrix_query import ENV_DATABASE_URL, ConnectionSettings
from telemetrix_workflows import connection_settings

SQL = Path(__file__).resolve().parents[3] / "sql"
IMAGE = "timescale/timescaledb:2.30.2-pg17"


@dataclass(frozen=True)
class Database:
    host: str
    port: int
    admin_password: str
    workflows_password: str
    reader_password: str

    def environment(self, port: int | None = None) -> dict[str, str]:
        """The runner's environment variables."""
        return {ENV_DATABASE_URL: f"postgresql://workflows@{self.host}:{port or self.port}/telemetry",
                "WORKFLOWS_DB_PASSWORD": self.workflows_password}

    def settings(self) -> ConnectionSettings:
        return connection_settings(self.environment())

    def _connect(self, user: str, password: str, dbname: str = "telemetry") -> psycopg.Connection:
        return psycopg.connect(host=self.host, port=self.port, dbname=dbname, user=user, password=password,
                               autocommit=True)

    def admin(self, dbname: str = "telemetry") -> psycopg.Connection:
        return self._connect("postgres", self.admin_password, dbname)

    def reader(self) -> psycopg.Connection:
        return self._connect("analyst", self.reader_password)


@pytest.fixture(scope="session")
def database() -> Iterator[Database]:
    admin_password = secrets.token_urlsafe(16)
    container = (DockerContainer(IMAGE)
                 .with_env("POSTGRES_PASSWORD", admin_password)
                 .with_env("POSTGRES_DB", "telemetry")
                 .with_exposed_ports(5432))
    container.start()
    try:
        db = Database(container.get_container_host_ip(), int(container.get_exposed_port(5432)), admin_password,
                      secrets.token_urlsafe(16), secrets.token_urlsafe(16))
        _wait_for_tcp(db)
        _copy_sql(container)
        _exec(container, "psql -v ON_ERROR_STOP=1 -U postgres -d telemetry -f /sql/init.sql")
        _exec(container, "PGUSER=postgres PGDATABASE=telemetry /bin/sh /migrate.sh")
        with db.admin() as admin:
            for login, role, password in (("workflows", "telemetrix_analysis_writer", db.workflows_password),
                                          ("analyst", "telemetrix_reader", db.reader_password)):
                admin.execute(sql.SQL("CREATE ROLE {} LOGIN PASSWORD {} IN ROLE {}").format(
                    sql.Identifier(login), sql.Literal(password), sql.Identifier(role)))
        yield db
    finally:
        container.stop()


@pytest.fixture
def admin(database: Database) -> Iterator[psycopg.Connection]:
    """An owner connection to a database without Measurements or results."""
    with database.admin() as connection:
        for table in ("tag_window_analysis", "analysis_watermark", "measurement"):
            connection.execute(sql.SQL("DELETE FROM {}").format(sql.Identifier(table)))
        yield connection


def _wait_for_tcp(db: Database) -> None:
    # The image initialises on a Unix socket only, so a TCP connection means the final server is up.
    deadline = time.monotonic() + 90
    while True:
        try:
            with db.admin("postgres") as connection:
                connection.execute("SELECT 1")
            return
        except psycopg.OperationalError:
            if time.monotonic() > deadline:
                raise
            time.sleep(0.5)


def _copy_sql(container: DockerContainer) -> None:
    archive = io.BytesIO()
    with tarfile.open(fileobj=archive, mode="w") as tar:
        tar.add(SQL / "init.sql", arcname="sql/init.sql")
        tar.add(SQL / "migrate.sh", arcname="migrate.sh")
        for migration in sorted((SQL / "migrations").glob("*.sql")):
            tar.add(migration, arcname=f"migrations/{migration.name}")
    container.get_wrapped_container().put_archive("/", archive.getvalue())


def _exec(container: DockerContainer, command: str) -> None:
    result = container.exec(["/bin/sh", "-c", command])
    assert result.exit_code == 0, result.output.decode(errors="replace")
