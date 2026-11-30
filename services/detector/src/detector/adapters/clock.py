"""The real `Clock`."""

from datetime import UTC, datetime


class SystemClock:
    """Reads the host's wall clock, in UTC."""

    def now(self) -> datetime:
        return datetime.now(UTC)
