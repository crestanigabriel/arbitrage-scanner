"""The asyncpg repository over a fake pool. tests/integration runs it against TimescaleDB."""

import asyncio
import re
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from datetime import timedelta
from typing import Any

import pytest

from builders import T0, opportunity_row, sample_row, stats_row
from detector.adapters.postgres.repository import (
    CLOSE_ABANDONED,
    OPPORTUNITY_COLUMNS,
    PROCESSING_STATS_COLUMNS,
    SPREAD_SAMPLE_COLUMNS,
    UPSERT_OPPORTUNITY,
    AsyncpgRepository,
)


@dataclass
class FakePool:
    executed: list[tuple[str, list[tuple[Any, ...]]]] = field(default_factory=list)
    queries: list[str] = field(default_factory=list)
    copied: list[tuple[str, list[tuple[Any, ...]], Sequence[str] | None]] = field(
        default_factory=list
    )
    delay: float = 0.0

    async def execute(self, query: str) -> str:
        self.queries.append(query)
        return "UPDATE 2"

    async def executemany(self, command: str, args: Iterable[Sequence[Any]]) -> None:
        await asyncio.sleep(self.delay)
        self.executed.append((command, [tuple(a) for a in args]))

    async def copy_records_to_table(
        self,
        table_name: str,
        *,
        records: Iterable[Sequence[Any]],
        columns: Sequence[str] | None = None,
    ) -> str:
        await asyncio.sleep(self.delay)
        self.copied.append((table_name, [tuple(r) for r in records], columns))
        return "COPY"


def repository(pool: FakePool) -> AsyncpgRepository:
    return AsyncpgRepository(pool, timeout=timedelta(seconds=1))


def test_the_upsert_lists_the_columns_in_row_order() -> None:
    insert = re.search(r"INSERT INTO opportunities \(([^)]*)\)", UPSERT_OPPORTUNITY)
    assert insert is not None
    columns = tuple(c.strip() for c in insert.group(1).split(","))
    placeholders = re.findall(r"\$(\d+)", UPSERT_OPPORTUNITY)

    assert columns == OPPORTUNITY_COLUMNS
    assert [int(p) for p in placeholders] == list(range(1, len(columns) + 1))


def test_opportunities_are_upserted_as_tuples_in_column_order() -> None:
    pool = FakePool()
    row = opportunity_row(close_reason="stale")

    asyncio.run(repository(pool).upsert_opportunities([row]))

    [(command, args)] = pool.executed
    assert command == UPSERT_OPPORTUNITY
    assert args == [tuple(getattr(row, c) for c in OPPORTUNITY_COLUMNS)]
    assert args[0][:4] == ("BTC-USD", "kraken", "coinbase", T0)


def test_closing_abandoned_opportunities_returns_how_many() -> None:
    pool = FakePool()

    closed = asyncio.run(repository(pool).close_abandoned_opportunities())

    assert closed == 2
    assert pool.queries == [CLOSE_ABANDONED]


def test_samples_and_stats_are_copied() -> None:
    pool = FakePool()
    repo = repository(pool)

    asyncio.run(repo.insert_spread_samples([sample_row(), sample_row(net_bps=None)]))
    asyncio.run(repo.insert_processing_stats([stats_row()]))

    (samples_table, samples, samples_cols), (stats_table, stats, stats_cols) = pool.copied
    assert (samples_table, samples_cols) == ("spread_samples", SPREAD_SAMPLE_COLUMNS)
    assert len(samples) == 2
    assert samples[1][4] == "stale"
    assert (stats_table, stats_cols) == ("processing_stats", PROCESSING_STATS_COLUMNS)
    assert stats == [(T0, 10, "kraken", "BTC-USD", 10, 3, 0)]


def test_an_empty_batch_does_not_reach_the_pool() -> None:
    pool = FakePool()
    repo = repository(pool)

    asyncio.run(repo.upsert_opportunities([]))
    asyncio.run(repo.insert_spread_samples([]))

    assert (pool.executed, pool.copied) == ([], [])


def test_a_call_that_takes_too_long_fails() -> None:
    pool = FakePool(delay=1)
    repo = AsyncpgRepository(pool, timeout=timedelta(milliseconds=10))

    with pytest.raises(TimeoutError):
        asyncio.run(repo.insert_processing_stats([stats_row()]))
