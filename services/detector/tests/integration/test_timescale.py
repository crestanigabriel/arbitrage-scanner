"""The migrations and `AsyncpgRepository` against a real TimescaleDB."""

import asyncio
import json
from collections.abc import Awaitable, Callable
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal

import asyncpg
import pytest

from builders import T0, opportunity_row, sample_row, stats_row
from detector.adapters.postgres.repository import AsyncpgRepository
from integration.timescale import GRAFANA_PASSWORD, GRAFANA_USER, MIGRATIONS, Timescale

pytestmark = pytest.mark.integration


def run[T](db: Timescale, scenario: Callable[[AsyncpgRepository], Awaitable[T]]) -> T:
    """Run `scenario` with a repository over a pool configured as `detector.main` does."""

    async def main() -> T:
        pool = await asyncpg.create_pool(db.url(), min_size=0, max_size=2)
        try:
            return await scenario(AsyncpgRepository(pool, timeout=timedelta(seconds=10)))
        finally:
            await pool.close()

    return asyncio.run(main())


def test_the_migrations_create_hypertables_with_their_policies(db: Timescale) -> None:
    hypertables = db.query(
        "SELECT hypertable_name FROM timescaledb_information.hypertables ORDER BY 1"
    )
    jobs = db.query(
        "SELECT hypertable_name, proc_name, config FROM timescaledb_information.jobs"
        " WHERE hypertable_name IS NOT NULL ORDER BY 1, 2"
    )

    assert [r["hypertable_name"] for r in hypertables] == ["processing_stats", "spread_samples"]
    policies = {(r["hypertable_name"], r["proc_name"]): json.loads(r["config"]) for r in jobs}
    for table in ("processing_stats", "spread_samples"):
        assert policies[table, "policy_compression"]["compress_after"] == "1 day"
        assert policies[table, "policy_retention"]["drop_after"] == "30 days"
    assert len(policies) == 4


def test_an_opportunity_lifecycle_leaves_one_row_with_its_final_state(db: Timescale) -> None:
    opened = opportunity_row(observations=1)
    peak = replace(opportunity_row(observations=5), peak_net_bps=Decimal("2.12345678901234567891"))
    closed = replace(
        opportunity_row(observations=9, close_reason="stale"), peak_net_bps=peak.peak_net_bps
    )

    async def scenario(repo: AsyncpgRepository) -> None:
        await repo.upsert_opportunities([opened])
        await repo.upsert_opportunities([peak])
        await repo.upsert_opportunities([closed])
        await repo.upsert_opportunities([closed])  # a retried write is harmless

    run(db, scenario)

    [row] = db.query("SELECT * FROM opportunities")
    stored = {k: v for k, v in row.items() if k != "updated_at"}
    assert stored == {
        "symbol": "BTC-USD",
        "buy_exchange": "kraken",
        "sell_exchange": "coinbase",
        "opened_at": T0,
        "last_seen_at": closed.last_seen_at,
        "closed_at": T0 + timedelta(seconds=1),
        "close_reason": "stale",
        "observations": 9,
        "peak_at": T0,
        "peak_net_bps": Decimal("2.12345678901234567891"),  # exact: numeric, not float
        "peak_gross_bps": Decimal("101.5"),
        "quantity": Decimal("0.170182007799"),
        "notional": Decimal(10000),
        "buy_vwap_price": Decimal("58759.4"),
        "sell_vwap_price": Decimal("58768.21"),
        "buy_last_trade_price": Decimal("58759.4"),
        "sell_last_trade_price": None,
    }


def test_a_closed_opportunity_is_final(db: Timescale) -> None:
    closed = opportunity_row(observations=9, close_reason="below_threshold")

    async def scenario(repo: AsyncpgRepository) -> None:
        await repo.upsert_opportunities([closed])
        await repo.upsert_opportunities([opportunity_row(observations=10)])  # a late, open state

    run(db, scenario)

    [row] = db.query("SELECT observations, close_reason FROM opportunities")
    assert (row["observations"], row["close_reason"]) == (9, "below_threshold")


def test_abandoned_opportunities_close_at_their_last_sighting(db: Timescale) -> None:
    rows = [
        opportunity_row(T0, observations=4),
        opportunity_row(T0, observations=6, buy_exchange="coinbase", sell_exchange="kraken"),
        opportunity_row(T0 - timedelta(minutes=1), close_reason="gone"),
    ]

    async def scenario(repo: AsyncpgRepository) -> tuple[int, int]:
        await repo.upsert_opportunities(rows)
        return (
            await repo.close_abandoned_opportunities(),
            await repo.close_abandoned_opportunities(),
        )

    assert run(db, scenario) == (2, 0)
    stored = db.query(
        "SELECT buy_exchange, last_seen_at, closed_at, close_reason FROM opportunities"
        " ORDER BY opened_at, buy_exchange"
    )
    assert [(r["buy_exchange"], r["closed_at"], r["close_reason"]) for r in stored] == [
        ("kraken", T0 - timedelta(minutes=1) + timedelta(seconds=1), "gone"),
        ("coinbase", T0 + timedelta(milliseconds=6), "detector_stopped"),
        ("kraken", T0 + timedelta(milliseconds=4), "detector_stopped"),
    ]


def test_samples_and_stats_are_copied_into_the_hypertables(db: Timescale) -> None:
    samples = [sample_row(T0 + timedelta(seconds=i)) for i in range(3)]
    samples.append(sample_row(T0 + timedelta(seconds=3), net_bps=None))
    stats = [stats_row(T0), stats_row(T0 + timedelta(seconds=10), books=12)]

    async def scenario(repo: AsyncpgRepository) -> None:
        await repo.insert_spread_samples(samples)
        await repo.insert_processing_stats(stats)

    run(db, scenario)

    stored = db.query("SELECT time, outcome, net_bps, gross_bps FROM spread_samples ORDER BY time")
    assert [(r["time"], r["outcome"], r["net_bps"]) for r in stored] == [
        (s.time, s.outcome, s.net_bps) for s in samples
    ]
    assert stored[0]["gross_bps"] == Decimal("98.75")
    counts = db.query("SELECT bucket_start, books_received FROM processing_stats ORDER BY 1")
    assert [(r["bucket_start"], r["books_received"]) for r in counts] == [
        (T0, 10),
        (T0 + timedelta(seconds=10), 12),
    ]


def test_the_schema_rejects_inconsistent_rows(db: Timescale) -> None:
    async def scenario(repo: AsyncpgRepository) -> None:
        await repo.insert_spread_samples([replace(sample_row(), outcome="stale")])

    with pytest.raises(asyncpg.CheckViolationError):
        run(db, scenario)


def test_grafana_reads_every_table_and_writes_none(db: Timescale) -> None:
    async def scenario(repo: AsyncpgRepository) -> None:
        await repo.upsert_opportunities([opportunity_row()])
        await repo.insert_spread_samples([sample_row(T0), sample_row(T0 + timedelta(days=1))])
        await repo.insert_processing_stats([stats_row()])

    # Compress both chunks, as the columnstore policy does after a day: grants reach them too.
    # The samples are days old, so the policy's own job would compress them too, and racing it
    # fails even with if_not_compressed (between the check and the compression). Pause it.
    policy = (
        "SELECT alter_job(job_id, scheduled => {}) FROM timescaledb_information.jobs"
        " WHERE hypertable_name = 'spread_samples' AND proc_name = 'policy_compression'"
    )
    db.query(policy.format("false"))
    try:
        run(db, scenario)
        db.query("SELECT compress_chunk(c) FROM show_chunks('spread_samples') c")
    finally:
        db.query(policy.format("true"))
    compressed = db.query(
        "SELECT chunk_name FROM timescaledb_information.chunks"
        " WHERE hypertable_name = 'spread_samples' AND is_compressed"
    )
    assert len(compressed) == 2

    async def as_grafana() -> None:
        url = db.url(user=GRAFANA_USER, password=GRAFANA_PASSWORD)
        conn = await asyncpg.connect(url)
        try:
            counts = [
                await conn.fetchval(f"SELECT count(*) FROM {table}")  # noqa: S608
                for table in ("opportunities", "spread_samples", "processing_stats")
            ]
            assert counts == [1, 2, 1]
            insert = "INSERT INTO processing_stats VALUES (now(), 10, 'kraken', 'BTC-USD', 1, 1, 0)"
            with pytest.raises(asyncpg.ReadOnlySQLTransactionError):
                await conn.execute(insert)
            # Read-only is only the role's default, which a session can change: the grants are
            # what keeps the tables safe.
            await conn.execute("SET default_transaction_read_only = off")
            with pytest.raises(asyncpg.InsufficientPrivilegeError):
                await conn.execute(insert)
        finally:
            await conn.close()

    asyncio.run(as_grafana())


def test_the_migrations_roll_back_and_apply_again(timescale: Timescale) -> None:
    timescale.query("CREATE DATABASE migrations_check")
    try:
        # The grafana role is the server's, and the session's database already uses it.
        code, logs = timescale.dbmate("up", database="migrations_check")
        assert code == 0, logs
        for _ in MIGRATIONS.glob("*.sql"):
            code, logs = timescale.dbmate("rollback", database="migrations_check")
            assert code == 0, logs
        tables = timescale.query(
            "SELECT count(*) AS n FROM pg_tables WHERE schemaname = 'public'"
            " AND tablename <> 'schema_migrations'",
            database="migrations_check",
        )
        assert tables[0]["n"] == 0
        # Kept: the session's database still grants it SELECT.
        roles = timescale.query("SELECT count(*) AS n FROM pg_roles WHERE rolname = 'grafana'")
        assert roles[0]["n"] == 1
        code, logs = timescale.dbmate("up", database="migrations_check")
        assert code == 0, logs
    finally:
        timescale.query("DROP DATABASE migrations_check WITH (FORCE)")
