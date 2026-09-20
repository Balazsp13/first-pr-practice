"""SQLite-alapú tároló -- függőség nélküli, éles használatra is alkalmas minta.

A séma szándékosan minimális, de tartalmazza azt a három oszlopot, ami nélkül
egy workflow-motor nem működik megbízhatóan:

* ``revision``      -- optimista zárolás,
* ``available_at``  -- mikortól esedékes (időzítés + backoff egy mezőben),
* ``leased_until``  -- lízing, ami összeomlás után magától lejár.

Ugyanez a séma egy az egyben átültethető Postgresre (ott a ``claim_due``
``SELECT ... FOR UPDATE SKIP LOCKED``-kal lesz igazán hatékony).
"""

from __future__ import annotations

import json
import sqlite3
from datetime import datetime
from pathlib import Path
from typing import Any, Iterable

from .errors import ConcurrencyError, RunNotFoundError
from .runtime import HistoryEntry, Run, Status

SCHEMA = """
CREATE TABLE IF NOT EXISTS runs (
    id                    TEXT PRIMARY KEY,
    workflow              TEXT    NOT NULL,
    version               INTEGER NOT NULL,
    state                 TEXT    NOT NULL,
    status                TEXT    NOT NULL,
    context               TEXT    NOT NULL,
    attempt               INTEGER NOT NULL DEFAULT 0,
    available_at          TEXT,
    leased_until          TEXT,
    lease_owner           TEXT,
    revision              INTEGER NOT NULL DEFAULT 1,
    created_at            TEXT,
    updated_at            TEXT,
    last_error            TEXT,
    completed_steps       TEXT    NOT NULL DEFAULT '[]',
    pending_compensations TEXT    NOT NULL DEFAULT '[]',
    idempotency_key       TEXT
);

CREATE INDEX IF NOT EXISTS runs_due_idx
    ON runs (status, available_at);

CREATE UNIQUE INDEX IF NOT EXISTS runs_idempotency_idx
    ON runs (workflow, idempotency_key)
    WHERE idempotency_key IS NOT NULL;

CREATE TABLE IF NOT EXISTS history (
    run_id  TEXT    NOT NULL,
    seq     INTEGER NOT NULL,
    at      TEXT    NOT NULL,
    kind    TEXT    NOT NULL,
    state   TEXT    NOT NULL,
    event   TEXT,
    attempt INTEGER NOT NULL DEFAULT 0,
    detail  TEXT    NOT NULL DEFAULT '{}',
    PRIMARY KEY (run_id, seq)
);
"""

_ACTIVE = (Status.RUNNING.value, Status.WAITING.value)


def _dt(value: str | None) -> datetime | None:
    return datetime.fromisoformat(value) if value else None


def _iso(value: datetime | None) -> str | None:
    return value.isoformat() if value else None


class SqliteStore:
    """Fájl- vagy memóriaalapú SQLite tároló."""

    def __init__(self, path: str | Path = ":memory:") -> None:
        self.path = str(path)
        self._conn = sqlite3.connect(self.path, isolation_level=None, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA busy_timeout=5000")
        self._conn.executescript(SCHEMA)

    def close(self) -> None:
        self._conn.close()

    # -- leképezés -------------------------------------------------------

    @staticmethod
    def _to_run(row: sqlite3.Row) -> Run:
        return Run(
            id=row["id"],
            workflow=row["workflow"],
            version=row["version"],
            state=row["state"],
            status=Status(row["status"]),
            context=json.loads(row["context"]),
            attempt=row["attempt"],
            available_at=_dt(row["available_at"]),
            leased_until=_dt(row["leased_until"]),
            lease_owner=row["lease_owner"],
            revision=row["revision"],
            created_at=_dt(row["created_at"]),
            updated_at=_dt(row["updated_at"]),
            last_error=row["last_error"],
            completed_steps=json.loads(row["completed_steps"]),
            pending_compensations=json.loads(row["pending_compensations"]),
            idempotency_key=row["idempotency_key"],
        )

    @staticmethod
    def _values(run: Run) -> dict[str, Any]:
        return {
            "id": run.id,
            "workflow": run.workflow,
            "version": run.version,
            "state": run.state,
            "status": run.status.value,
            "context": json.dumps(run.context, ensure_ascii=False, default=str),
            "attempt": run.attempt,
            "available_at": _iso(run.available_at),
            "leased_until": _iso(run.leased_until),
            "lease_owner": run.lease_owner,
            "created_at": _iso(run.created_at),
            "updated_at": _iso(run.updated_at),
            "last_error": run.last_error,
            "completed_steps": json.dumps(run.completed_steps, ensure_ascii=False),
            "pending_compensations": json.dumps(run.pending_compensations, ensure_ascii=False),
            "idempotency_key": run.idempotency_key,
        }

    # -- Store protokoll -------------------------------------------------

    def create(self, run: Run) -> Run:
        values = self._values(run)
        values["revision"] = 1
        columns = ", ".join(values)
        placeholders = ", ".join(f":{name}" for name in values)
        try:
            self._conn.execute(f"INSERT INTO runs ({columns}) VALUES ({placeholders})", values)
        except sqlite3.IntegrityError as exc:
            raise ConcurrencyError(str(exc)) from exc
        return self.get(run.id)

    def get(self, run_id: str) -> Run:
        row = self._conn.execute("SELECT * FROM runs WHERE id = ?", (run_id,)).fetchone()
        if row is None:
            raise RunNotFoundError(run_id)
        return self._to_run(row)

    def save(self, run: Run) -> Run:
        values = self._values(run)
        values["expected_revision"] = run.revision
        skip = {"id", "expected_revision"}
        assignments = ", ".join(f"{name} = :{name}" for name in values if name not in skip)
        cursor = self._conn.execute(
            f"UPDATE runs SET {assignments}, revision = revision + 1 "
            "WHERE id = :id AND revision = :expected_revision",
            values,
        )
        if cursor.rowcount == 0:
            self.get(run.id)  # RunNotFoundError, ha tényleg nincs ilyen
            raise ConcurrencyError(f"{run.id}: elavult revision ({run.revision})")
        return self.get(run.id)

    def claim_due(
        self, now: datetime, lease_until: datetime, owner: str, limit: int = 1
    ) -> list[Run]:
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            rows = self._conn.execute(
                "SELECT * FROM runs "
                " WHERE status IN (?, ?) "
                "   AND available_at IS NOT NULL AND available_at <= ? "
                "   AND (leased_until IS NULL OR leased_until <= ?) "
                " ORDER BY available_at, id LIMIT ?",
                (*_ACTIVE, _iso(now), _iso(now), limit),
            ).fetchall()
            claimed: list[Run] = []
            for row in rows:
                self._conn.execute(
                    "UPDATE runs SET leased_until = ?, lease_owner = ?, revision = revision + 1 "
                    "WHERE id = ?",
                    (_iso(lease_until), owner, row["id"]),
                )
                run = self._to_run(row)
                run.leased_until = lease_until
                run.lease_owner = owner
                run.revision += 1
                claimed.append(run)
            self._conn.execute("COMMIT")
            return claimed
        except Exception:
            self._conn.execute("ROLLBACK")
            raise

    def find_by_idempotency_key(self, workflow: str, key: str) -> Run | None:
        row = self._conn.execute(
            "SELECT * FROM runs WHERE workflow = ? AND idempotency_key = ?", (workflow, key)
        ).fetchone()
        return self._to_run(row) if row else None

    def next_seq(self, run_id: str) -> int:
        row = self._conn.execute(
            "SELECT COALESCE(MAX(seq), 0) + 1 AS next FROM history WHERE run_id = ?", (run_id,)
        ).fetchone()
        return int(row["next"])

    def append_history(self, entry: HistoryEntry) -> HistoryEntry:
        self._conn.execute(
            "INSERT INTO history (run_id, seq, at, kind, state, event, attempt, detail) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (
                entry.run_id,
                entry.seq,
                _iso(entry.at),
                entry.kind,
                entry.state,
                entry.event,
                entry.attempt,
                json.dumps(dict(entry.detail), ensure_ascii=False, default=str),
            ),
        )
        return entry

    def history(self, run_id: str) -> list[HistoryEntry]:
        rows = self._conn.execute(
            "SELECT * FROM history WHERE run_id = ? ORDER BY seq", (run_id,)
        ).fetchall()
        return [
            HistoryEntry(
                run_id=row["run_id"],
                seq=row["seq"],
                at=_dt(row["at"]),
                kind=row["kind"],
                state=row["state"],
                event=row["event"],
                attempt=row["attempt"],
                detail=json.loads(row["detail"]),
            )
            for row in rows
        ]

    def list_runs(self, status: Status | None = None) -> list[Run]:
        if status is None:
            rows = self._conn.execute("SELECT * FROM runs ORDER BY created_at").fetchall()
        else:
            rows = self._conn.execute(
                "SELECT * FROM runs WHERE status = ? ORDER BY created_at", (status.value,)
            ).fetchall()
        return [self._to_run(row) for row in rows]
