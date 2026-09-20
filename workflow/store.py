"""Tároló-absztrakció (port) és a memóriabeli referencia-implementáció.

A motor csak ezt a protokollt ismeri, így a perzisztencia cserélhető
(SQLite, Postgres, teszt-dupla). Három dolgot kell tudnia minden tárolónak:

1. *optimista zárolás* -- a ``revision`` mező véd a párhuzamos írástól;
2. *esedékesség szerinti kiosztás* -- ``claim_due`` lízingel, hogy két worker
   ne vegye fel ugyanazt a futást;
3. *append-only történet* -- audithoz és kompenzációhoz.
"""

from __future__ import annotations

import copy
import itertools
from datetime import datetime
from typing import Any, Iterable, Mapping, Protocol

from .errors import ConcurrencyError, RunNotFoundError
from .runtime import HistoryEntry, Run, Status


class Store(Protocol):
    def create(self, run: Run) -> Run: ...

    def get(self, run_id: str) -> Run: ...

    def save(self, run: Run) -> Run:
        """Mentés optimista zárolással; eltérő revision esetén ``ConcurrencyError``."""

    def claim_due(
        self, now: datetime, lease_until: datetime, owner: str, limit: int = 1
    ) -> list[Run]: ...

    def find_by_idempotency_key(self, workflow: str, key: str) -> Run | None: ...

    def append_history(self, entry: HistoryEntry) -> HistoryEntry: ...

    def history(self, run_id: str) -> list[HistoryEntry]: ...

    def next_seq(self, run_id: str) -> int: ...

    def list_runs(self, status: Status | None = None) -> list[Run]: ...


class InMemoryStore:
    """Teljes értékű, de folyamat-lokális tároló -- tesztekhez és demóhoz."""

    def __init__(self) -> None:
        self._runs: dict[str, Run] = {}
        self._history: dict[str, list[HistoryEntry]] = {}
        self._by_key: dict[tuple[str, str], str] = {}

    def create(self, run: Run) -> Run:
        if run.id in self._runs:
            raise ConcurrencyError(f"már létezik futás ezzel az azonosítóval: {run.id}")
        if run.idempotency_key:
            key = (run.workflow, run.idempotency_key)
            if key in self._by_key:
                raise ConcurrencyError(f"idempotencia-kulcs ütközés: {run.idempotency_key}")
            self._by_key[key] = run.id
        stored = run.clone()
        stored.revision = 1
        self._runs[run.id] = stored
        return stored.clone()

    def get(self, run_id: str) -> Run:
        try:
            return self._runs[run_id].clone()
        except KeyError as exc:
            raise RunNotFoundError(run_id) from exc

    def save(self, run: Run) -> Run:
        current = self._runs.get(run.id)
        if current is None:
            raise RunNotFoundError(run.id)
        if current.revision != run.revision:
            raise ConcurrencyError(
                f"{run.id}: várt revision {run.revision}, tárolt {current.revision}"
            )
        stored = run.clone()
        stored.revision = run.revision + 1
        self._runs[run.id] = stored
        return stored.clone()

    def claim_due(
        self, now: datetime, lease_until: datetime, owner: str, limit: int = 1
    ) -> list[Run]:
        due = [
            run
            for run in self._runs.values()
            if not run.status.terminal
            and run.available_at is not None
            and run.available_at <= now
            and (run.leased_until is None or run.leased_until <= now)
        ]
        due.sort(key=lambda r: (r.available_at, r.id))
        claimed: list[Run] = []
        for run in due[:limit]:
            run.leased_until = lease_until
            run.lease_owner = owner
            run.revision += 1
            claimed.append(run.clone())
        return claimed

    def find_by_idempotency_key(self, workflow: str, key: str) -> Run | None:
        run_id = self._by_key.get((workflow, key))
        return self.get(run_id) if run_id else None

    def next_seq(self, run_id: str) -> int:
        return len(self._history.get(run_id, ())) + 1

    def append_history(self, entry: HistoryEntry) -> HistoryEntry:
        self._history.setdefault(entry.run_id, []).append(entry)
        return entry

    def history(self, run_id: str) -> list[HistoryEntry]:
        return list(self._history.get(run_id, ()))

    def list_runs(self, status: Status | None = None) -> list[Run]:
        return [
            run.clone()
            for run in self._runs.values()
            if status is None or run.status == status
        ]
