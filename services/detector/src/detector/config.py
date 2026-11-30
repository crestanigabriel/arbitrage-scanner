"""The detector's configuration, read from the environment and validated at startup.

`deploy/detector.env` documents every variable with its default. A test checks that the file
and `Settings` agree.
"""

import re
from datetime import timedelta
from decimal import Decimal, InvalidOperation
from typing import Annotated, Literal
from urllib.parse import urlsplit

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, NoDecode, SettingsConfigDict

from detector.domain.model import BPS

# The exchange token of the subjects (md.book.<exchange>.<symbol>).
_EXCHANGE = re.compile(r"[a-z0-9]+")

type LogLevel = Literal["debug", "info", "warn", "error"]


class Settings(BaseSettings):
    """Every setting is an environment variable of the same name in upper case."""

    model_config = SettingsConfigDict(frozen=True, extra="ignore")

    nats_url: str = "nats://localhost:4222"
    # TimescaleDB, as a libpq URL. The default is the local database of `make up-deps`.
    database_url: str = "postgres://arbscanner:arbscanner@localhost:5432/arbscanner?sslmode=disable"
    # Quote currency spent on the buy leg of every pair, for example 10000 USD.
    notional: Annotated[Decimal, Field(gt=0, allow_inf_nan=False)] = Decimal(10000)
    # Net spread, after both taker fees, from which a pair is an opportunity.
    threshold_bps: Annotated[Decimal, Field(allow_inf_nan=False)] = Decimal(0)
    # Taker fee per exchange, "kraken:40,coinbase:60". It also lists the exchanges the detector
    # accepts; books and trades of any other exchange are dropped.
    taker_fee_bps: Annotated[dict[str, Decimal], NoDecode]
    # Oldest book still used, by its published_ts. 3000 is three ingestor keepalives.
    max_staleness_ms: Annotated[int, Field(gt=0)] = 3000
    # Port of the Prometheus /metrics endpoint.
    metrics_port: Annotated[int, Field(ge=1, le=65535)] = 8081
    log_level: LogLevel = "info"

    @property
    def database(self) -> str:
        """The database URL without its password, for the logs."""
        url = urlsplit(self.database_url)
        host = url.hostname or ""
        port = f":{url.port}" if url.port else ""
        return f"{url.scheme}://{url.username or ''}@{host}{port}{url.path}"

    @field_validator("database_url")
    @classmethod
    def _check_database_url(cls, value: str) -> str:
        if urlsplit(value).scheme not in ("postgres", "postgresql"):
            raise ValueError("want a postgres:// or postgresql:// URL")
        return value

    @field_validator("taker_fee_bps", mode="before")
    @classmethod
    def _parse_fees(cls, value: object) -> object:
        if not isinstance(value, str):
            return value
        fees: dict[str, Decimal] = {}
        if not value.strip():
            return fees  # reported by _check_fees
        for item in value.split(","):
            exchange, sep, bps = item.strip().partition(":")
            if not sep:
                raise ValueError(f"want exchange:bps, got {item!r}")
            exchange = exchange.strip()
            if exchange in fees:
                raise ValueError(f"exchange {exchange!r} is listed twice")
            try:
                fees[exchange] = Decimal(bps.strip())
            except InvalidOperation:
                raise ValueError(f"fee of {exchange!r} is not a number: {bps!r}") from None
        return fees

    @field_validator("taker_fee_bps")
    @classmethod
    def _check_fees(cls, fees: dict[str, Decimal]) -> dict[str, Decimal]:
        if not fees:
            raise ValueError("at least one exchange needs a taker fee")
        for exchange, bps in fees.items():
            if not _EXCHANGE.fullmatch(exchange):
                raise ValueError(f"exchange must be lowercase letters and digits: {exchange!r}")
            if not bps.is_finite() or not 0 <= bps < BPS:
                raise ValueError(f"taker fee of {exchange!r} must be 0-{BPS} bps, got {bps}")
        return fees

    @property
    def max_staleness(self) -> timedelta:
        return timedelta(milliseconds=self.max_staleness_ms)
