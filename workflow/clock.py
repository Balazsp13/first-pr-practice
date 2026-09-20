"""Óra-absztrakció.

A motor sehol nem hívja közvetlenül a ``datetime.now()``-t: minden időbeli
döntés (backoff, timeout, lease) a beinjektált órán keresztül történik. Ettől
lesz a retry/időzítés logika determinisztikusan tesztelhető.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Protocol


class Clock(Protocol):
    def now(self) -> datetime:  # pragma: no cover - protokoll
        ...


class SystemClock:
    """Valós idő, mindig UTC-ben, timezone-aware értékkel."""

    def now(self) -> datetime:
        return datetime.now(timezone.utc)


class ManualClock:
    """Tesztekhez: az idő csak akkor halad, ha léptetjük."""

    def __init__(self, start: datetime | None = None) -> None:
        self._now = start or datetime(2024, 1, 1, tzinfo=timezone.utc)

    def now(self) -> datetime:
        return self._now

    def advance(self, seconds: float | timedelta) -> datetime:
        delta = seconds if isinstance(seconds, timedelta) else timedelta(seconds=seconds)
        self._now += delta
        return self._now

    def set(self, moment: datetime) -> None:
        self._now = moment
