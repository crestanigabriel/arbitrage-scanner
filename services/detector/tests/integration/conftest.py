"""TimescaleDB in a container, migrated by dbmate from deploy/migrations, as compose does it.

Both images are read from deploy/docker-compose.yml, so the tests run what `make up` runs. The
container starts once per session; each test starts from empty tables.
"""

from collections.abc import Iterator

import pytest
from testcontainers.core.container import DockerContainer
from testcontainers.core.network import Network
from testcontainers.core.wait_strategies import ExecWaitStrategy

from integration.timescale import ALIAS, DATABASE, PASSWORD, TIMESCALE_IMAGE, USER, Timescale


@pytest.fixture(scope="session")
def timescale() -> Iterator[Timescale]:
    with Network() as network:
        container = (
            DockerContainer(TIMESCALE_IMAGE)
            .with_network(network)
            .with_network_aliases(ALIAS)
            .with_envs(
                POSTGRES_USER=USER,
                POSTGRES_PASSWORD=PASSWORD,
                POSTGRES_DB=DATABASE,
                TIMESCALEDB_TELEMETRY="off",
            )
            .with_exposed_ports(5432)
            # Over TCP: the image's init phase runs a server on the Unix socket only.
            .waiting_for(ExecWaitStrategy(["pg_isready", "-h", "127.0.0.1", "-U", USER]))
        )
        with container:
            db = Timescale(
                network, container.get_container_host_ip(), int(container.get_exposed_port(5432))
            )
            code, logs = db.dbmate("--wait", "up")
            assert code == 0, logs
            yield db


@pytest.fixture
def db(timescale: Timescale) -> Timescale:
    """The migrated database, with empty tables."""
    timescale.query("TRUNCATE opportunities, spread_samples, processing_stats")
    return timescale
