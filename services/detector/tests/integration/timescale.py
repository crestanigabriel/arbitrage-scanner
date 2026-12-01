"""TimescaleDB and dbmate in containers, with the images and migrations compose uses."""

import asyncio
import re
from dataclasses import dataclass
from pathlib import Path

import asyncpg
from testcontainers.core.container import DockerContainer
from testcontainers.core.network import Network

DEPLOY = Path(__file__).resolve().parents[4] / "deploy"
MIGRATIONS = DEPLOY / "migrations"
# The throwaway test container's credentials.
USER = PASSWORD = DATABASE = "arbscanner"  # noqa: S105
ALIAS = "timescale"
# The read-only role Grafana uses, created by a migration with local-only credentials.
GRAFANA_USER = GRAFANA_PASSWORD = "grafana"  # noqa: S105


def compose_image(prefix: str) -> str:
    compose = (DEPLOY / "docker-compose.yml").read_text(encoding="utf-8")
    match = re.search(rf"^\s+image: ({re.escape(prefix)}:\S+)$", compose, re.MULTILINE)
    assert match, f"no {prefix} image in docker-compose.yml"
    return match.group(1)


TIMESCALE_IMAGE = compose_image("timescale/timescaledb")
DBMATE_IMAGE = compose_image("ghcr.io/amacneil/dbmate")


@dataclass(frozen=True)
class Timescale:
    network: Network
    host: str
    port: int

    def url(self, database: str = DATABASE, user: str = USER, password: str = PASSWORD) -> str:
        """The URL from the host running the tests."""
        return f"postgres://{user}:{password}@{self.host}:{self.port}/{database}"

    def dbmate(self, *args: str, database: str = DATABASE) -> tuple[int, str]:
        """Run dbmate on `database` over the container network. Return its exit code and logs."""
        url = f"postgres://{USER}:{PASSWORD}@{ALIAS}:5432/{database}?sslmode=disable"
        container = (
            DockerContainer(DBMATE_IMAGE)
            .with_network(self.network)
            .with_env("DATABASE_URL", url)
            .with_volume_mapping(str(MIGRATIONS), "/db/migrations", "ro")
            .with_command(["--no-dump-schema", "--migrations-dir", "/db/migrations", *args])
        )
        container.start()
        try:
            code = container.wait()
            logs = container.get_wrapped_container().logs().decode()
        finally:
            container.stop()
        return code, logs

    def query(self, sql: str, database: str = DATABASE) -> list[asyncpg.Record]:
        async def fetch() -> list[asyncpg.Record]:
            conn = await asyncpg.connect(self.url(database))
            try:
                return await conn.fetch(sql)
            finally:
                await conn.close()

        return asyncio.run(fetch())
