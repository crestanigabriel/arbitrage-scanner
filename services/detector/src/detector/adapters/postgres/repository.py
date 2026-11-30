"""The `Repository` over an asyncpg pool.

Opportunities are upserted on their key, the pair and `opened_at`, so writing the same state
twice is harmless. A closed opportunity is final: a late write of an older state can't reopen it.
Spread samples and processing stats go in with COPY, the fastest way into a hypertable.

Every call has a timeout, so a database that hangs fails the write instead of stalling the
writer: `BatchWriter` keeps the rows and retries.
"""

import asyncio
from collections.abc import Iterable, Sequence
from dataclasses import fields
from datetime import timedelta
from typing import Any, Protocol

from detector.persistence.rows import OpportunityRow, ProcessingStatsRow, SpreadSampleRow

UPSERT_OPPORTUNITY = """
INSERT INTO opportunities (
    symbol, buy_exchange, sell_exchange, opened_at, last_seen_at, closed_at, close_reason,
    observations, peak_at, peak_net_bps, peak_gross_bps, quantity, notional,
    buy_vwap_price, sell_vwap_price, buy_last_trade_price, sell_last_trade_price
) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17)
ON CONFLICT (symbol, buy_exchange, sell_exchange, opened_at) DO UPDATE SET
    last_seen_at = EXCLUDED.last_seen_at,
    closed_at = EXCLUDED.closed_at,
    close_reason = EXCLUDED.close_reason,
    observations = EXCLUDED.observations,
    peak_at = EXCLUDED.peak_at,
    peak_net_bps = EXCLUDED.peak_net_bps,
    peak_gross_bps = EXCLUDED.peak_gross_bps,
    quantity = EXCLUDED.quantity,
    notional = EXCLUDED.notional,
    buy_vwap_price = EXCLUDED.buy_vwap_price,
    sell_vwap_price = EXCLUDED.sell_vwap_price,
    buy_last_trade_price = EXCLUDED.buy_last_trade_price,
    sell_last_trade_price = EXCLUDED.sell_last_trade_price,
    updated_at = now()
WHERE opportunities.closed_at IS NULL
"""

CLOSE_ABANDONED = """
UPDATE opportunities
SET closed_at = last_seen_at, close_reason = 'detector_stopped', updated_at = now()
WHERE closed_at IS NULL
"""

OPPORTUNITY_COLUMNS = tuple(f.name for f in fields(OpportunityRow))
SPREAD_SAMPLE_COLUMNS = tuple(f.name for f in fields(SpreadSampleRow))
PROCESSING_STATS_COLUMNS = tuple(f.name for f in fields(ProcessingStatsRow))


class Pool(Protocol):
    """The part of `asyncpg.Pool` the repository uses."""

    async def execute(self, query: str) -> str:
        """Run `query` and return its status, such as "UPDATE 2"."""
        ...

    async def executemany(self, command: str, args: Iterable[Sequence[Any]]) -> None: ...

    async def copy_records_to_table(
        self,
        table_name: str,
        *,
        records: Iterable[Sequence[Any]],
        columns: Sequence[str] | None = None,
    ) -> str: ...


class AsyncpgRepository:
    """Implements `detector.ports.Repository`."""

    def __init__(self, pool: Pool, *, timeout: timedelta) -> None:
        self._pool = pool
        self._timeout = timeout.total_seconds()

    async def upsert_opportunities(self, rows: Sequence[OpportunityRow]) -> None:
        if rows:
            async with asyncio.timeout(self._timeout):
                await self._pool.executemany(
                    UPSERT_OPPORTUNITY, _records(rows, OPPORTUNITY_COLUMNS)
                )

    async def close_abandoned_opportunities(self) -> int:
        async with asyncio.timeout(self._timeout):
            status = await self._pool.execute(CLOSE_ABANDONED)
        return int(status.rsplit(" ", 1)[-1])

    async def insert_spread_samples(self, rows: Sequence[SpreadSampleRow]) -> None:
        await self._copy("spread_samples", rows, SPREAD_SAMPLE_COLUMNS)

    async def insert_processing_stats(self, rows: Sequence[ProcessingStatsRow]) -> None:
        await self._copy("processing_stats", rows, PROCESSING_STATS_COLUMNS)

    async def _copy(self, table: str, rows: Sequence[object], columns: Sequence[str]) -> None:
        if rows:
            async with asyncio.timeout(self._timeout):
                await self._pool.copy_records_to_table(
                    table, records=_records(rows, columns), columns=columns
                )


def _records(rows: Sequence[object], columns: Sequence[str]) -> list[tuple[Any, ...]]:
    return [tuple(getattr(row, c) for c in columns) for row in rows]
