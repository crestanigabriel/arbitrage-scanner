import re
from datetime import timedelta
from decimal import Decimal
from pathlib import Path

import pytest
from pydantic import ValidationError

from detector.config import Settings

DEPLOY = Path(__file__).resolve().parents[4] / "deploy"
ENV_FILE = DEPLOY / "detector.env"
COMPOSE_FILE = DEPLOY / "docker-compose.yml"


@pytest.fixture(autouse=True)
def clean_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Start every test without the detector's variables, whatever the shell has."""
    for name in Settings.model_fields:
        monkeypatch.delenv(name.upper(), raising=False)


def load(monkeypatch: pytest.MonkeyPatch, **env: str) -> Settings:
    for key, value in env.items():
        monkeypatch.setenv(key, value)
    return Settings()  # read from the environment


def test_defaults(monkeypatch: pytest.MonkeyPatch) -> None:
    s = load(monkeypatch, TAKER_FEE_BPS="kraken:40")

    assert s.nats_url == "nats://localhost:4222"
    assert s.database_url == (
        "postgres://arbscanner:arbscanner@localhost:5432/arbscanner?sslmode=disable"
    )
    assert s.notional == Decimal(10000)
    assert s.threshold_bps == Decimal(0)
    assert s.max_staleness == timedelta(seconds=3)
    assert s.metrics_port == 8081
    assert s.log_level == "info"


def test_values(monkeypatch: pytest.MonkeyPatch) -> None:
    s = load(
        monkeypatch,
        TAKER_FEE_BPS=" kraken:40, coinbase : 12.5 ",
        NOTIONAL="2500.50",
        THRESHOLD_BPS="-5",
        MAX_STALENESS_MS="1500",
        LOG_LEVEL="warn",
    )

    assert s.taker_fee_bps == {"kraken": Decimal(40), "coinbase": Decimal("12.5")}
    assert s.notional == Decimal("2500.50")
    assert s.threshold_bps == Decimal(-5)
    assert s.max_staleness == timedelta(milliseconds=1500)
    assert s.log_level == "warn"


def test_taker_fees_are_required(monkeypatch: pytest.MonkeyPatch) -> None:
    with pytest.raises(ValidationError, match="taker_fee_bps"):
        load(monkeypatch)


@pytest.mark.parametrize(
    ("fees", "error"),
    [
        ("", "at least one exchange"),
        ("kraken", "want exchange:bps"),
        ("kraken:40,", "want exchange:bps"),
        ("kraken:abc", "not a number"),
        ("kraken:40,kraken:50", "listed twice"),
        ("Kraken:40", "lowercase"),
        ("kraken:-1", "0-10000"),
        ("kraken:10000", "0-10000"),
        ("kraken:NaN", "finite number"),
    ],
)
def test_bad_taker_fees(monkeypatch: pytest.MonkeyPatch, fees: str, error: str) -> None:
    with pytest.raises(ValidationError, match=error):
        load(monkeypatch, TAKER_FEE_BPS=fees)


@pytest.mark.parametrize(
    ("key", "value"),
    [
        ("NOTIONAL", "0"),
        ("NOTIONAL", "-1"),
        ("NOTIONAL", "Infinity"),
        ("THRESHOLD_BPS", "NaN"),
        ("MAX_STALENESS_MS", "0"),
        ("METRICS_PORT", "0"),
        ("METRICS_PORT", "65536"),
        ("LOG_LEVEL", "verbose"),
        ("DATABASE_URL", "mysql://localhost/arbscanner"),
        ("DATABASE_URL", "localhost:5432"),
    ],
)
def test_bad_values(monkeypatch: pytest.MonkeyPatch, key: str, value: str) -> None:
    with pytest.raises(ValidationError, match=key.lower()):
        load(monkeypatch, TAKER_FEE_BPS="kraken:40", **{key: value})


def test_the_logged_database_has_no_password(monkeypatch: pytest.MonkeyPatch) -> None:
    s = load(
        monkeypatch,
        TAKER_FEE_BPS="kraken:40",
        DATABASE_URL="postgresql://scanner:s3cret@db.internal:6543/arb?sslmode=require",
    )

    assert s.database == "postgresql://scanner@db.internal:6543/arb"
    assert "s3cret" not in s.database


def env_file() -> dict[str, str]:
    values: dict[str, str] = {}
    for i, line in enumerate(ENV_FILE.read_text(encoding="utf-8").splitlines(), start=1):
        if not line or line.startswith("#"):
            continue
        key, sep, value = line.partition("=")
        assert sep, f"detector.env line {i} is not KEY=VALUE: {line!r}"
        assert key not in values, f"detector.env sets {key} twice"
        values[key] = value
    return values


def test_env_file_lists_every_setting() -> None:
    """deploy/detector.env, which `make run-detector` and compose load, documents every setting."""
    assert sorted(env_file()) == sorted(name.upper() for name in Settings.model_fields)


def test_env_file_loads_with_the_defaults(monkeypatch: pytest.MonkeyPatch) -> None:
    from_file = load(monkeypatch, **env_file())
    defaults = load(monkeypatch, TAKER_FEE_BPS=env_file()["TAKER_FEE_BPS"])

    assert from_file == defaults


def test_compose_overrides_default_to_the_env_file() -> None:
    """Compose repeats some detector.env defaults so that the shell can override them."""
    compose = COMPOSE_FILE.read_text(encoding="utf-8")
    defaults = dict(re.findall(r"^\s+(\w+): \$\{\1:-([^}]*)\}", compose, re.MULTILINE))
    from_file = env_file()

    assert sorted(defaults) == ["NOTIONAL", "TAKER_FEE_BPS", "THRESHOLD_BPS"]
    assert defaults == {key: from_file[key] for key in defaults}
