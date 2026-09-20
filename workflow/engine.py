"""A motor: egy futás egy lépésének végrehajtása.

A végrehajtási ciklus szándékosan *egy lépés / egy tranzakció* granularitású:

    claim (lízing)  ->  handler futtatása  ->  eredmény + új állapot mentése

Így egy összeomlás legfeljebb egy lépést ismétel meg (at-least-once), nem
veszít el futást, és a handlerek idempotencia-kulcsot kapnak, amivel a
duplikált mellékhatás kiszűrhető.
"""

from __future__ import annotations

import copy
import logging
import random
import socket
import uuid
from datetime import datetime, timedelta
from types import MappingProxyType
from typing import Any, Iterable, Mapping

from .clock import Clock, SystemClock
from .definition import (
    COMPENSATED_EVENT,
    FAILED_EVENT,
    RESERVED_EVENTS,
    TIMEOUT_EVENT,
    RetryPolicy,
    State,
    StateKind,
    Workflow,
)
from .errors import (
    ConcurrencyError,
    IllegalTransitionError,
    UnknownWorkflowError,
)
from .runtime import (
    HandlerContext,
    HistoryEntry,
    Result,
    Run,
    Status,
    normalize_result,
    resolve_transition,
)
from .store import Store

log = logging.getLogger("workflow.engine")

DEFAULT_LEASE = timedelta(seconds=60)


class Engine:
    """Workflow-definíciók + tároló + óra = futtatható motor."""

    def __init__(
        self,
        workflows: Iterable[Workflow],
        store: Store,
        *,
        clock: Clock | None = None,
        owner: str | None = None,
        lease: timedelta = DEFAULT_LEASE,
        rng: random.Random | None = None,
    ) -> None:
        self.store = store
        self.clock = clock or SystemClock()
        self.lease = lease
        self.owner = owner or f"{socket.gethostname()}:{uuid.uuid4().hex[:8]}"
        self._rng = rng
        self._by_key: dict[tuple[str, int], Workflow] = {}
        self._latest: dict[str, Workflow] = {}
        for wf in workflows:
            self.register(wf)

    # -- regisztráció ----------------------------------------------------

    def register(self, wf: Workflow) -> None:
        self._by_key[wf.key] = wf
        current = self._latest.get(wf.name)
        if current is None or wf.version > current.version:
            self._latest[wf.name] = wf

    def definition(self, name: str, version: int | None = None) -> Workflow:
        try:
            return self._latest[name] if version is None else self._by_key[(name, version)]
        except KeyError as exc:
            raise UnknownWorkflowError(f"{name} (verzió: {version})") from exc

    # -- életciklus ------------------------------------------------------

    def start(
        self,
        name: str,
        context: Mapping[str, Any] | None = None,
        *,
        run_id: str | None = None,
        version: int | None = None,
        idempotency_key: str | None = None,
    ) -> Run:
        """Új futás indítása.

        ``idempotency_key`` megadásakor a művelet ismételhető: ugyanazzal a
        kulccsal a meglévő futás jön vissza, nem indul duplikátum.
        """
        wf = self.definition(name, version)
        if idempotency_key:
            existing = self.store.find_by_idempotency_key(wf.name, idempotency_key)
            if existing is not None:
                return existing

        now = self.clock.now()
        run = Run(
            id=run_id or uuid.uuid4().hex,
            workflow=wf.name,
            version=wf.version,
            state=wf.initial,
            status=Status.RUNNING,
            context=dict(context or {}),
            created_at=now,
            updated_at=now,
            idempotency_key=idempotency_key,
        )
        self._enter(wf, run, wf.initial, now)
        run = self.store.create(run)
        self._log(run, "run_started", detail={"workflow": wf.name, "version": wf.version})
        self._log(run, "entered", state=wf.initial)
        return run

    def send(
        self,
        run_id: str,
        event: str,
        patch: Mapping[str, Any] | None = None,
    ) -> Run:
        """Külső esemény kézbesítése egy futásnak (tipikusan WAIT állapotban)."""
        if event in RESERVED_EVENTS:
            raise IllegalTransitionError("(külső)", "-", event)
        run = self.store.get(run_id)
        wf = self.definition(run.workflow, run.version)
        if run.status.terminal:
            raise IllegalTransitionError(wf.name, run.state, event)
        now = self.clock.now()
        if patch:
            run.context.update(patch)
        self._transition(wf, run, event, now, detail={"source": "external"})
        return self.store.save(run)

    def get(self, run_id: str) -> Run:
        return self.store.get(run_id)

    def history(self, run_id: str) -> list[HistoryEntry]:
        return self.store.history(run_id)

    # -- végrehajtás -----------------------------------------------------

    def tick(self, limit: int = 10) -> int:
        """Esedékes futások felvétele és egy-egy lépés végrehajtása."""
        now = self.clock.now()
        claimed = self.store.claim_due(now, now + self.lease, self.owner, limit)
        processed = 0
        for run in claimed:
            try:
                self._process(run)
                processed += 1
            except ConcurrencyError:
                log.warning("run %s közben módosult, kihagyva", run.id)
            except Exception:  # pragma: no cover - védőháló
                log.exception("váratlan hiba a(z) %s futás feldolgozásakor", run.id)
        return processed

    def drain(self, max_steps: int = 1000, batch: int = 10) -> int:
        """Addig tickel, amíg van azonnal esedékes munka (tesztekhez, CLI-hez)."""
        total = 0
        for _ in range(max_steps):
            done = self.tick(batch)
            if not done:
                break
            total += done
        return total

    def _process(self, run: Run) -> None:
        wf = self.definition(run.workflow, run.version)
        state = wf.state(run.state)
        now = self.clock.now()

        if state.kind is StateKind.ACTION:
            self._execute_action(wf, run, state, now)
        elif state.kind is StateKind.COMPENSATE:
            self._execute_compensation(wf, run, now)
        elif state.kind is StateKind.WAIT:
            self._transition(wf, run, TIMEOUT_EVENT, now, detail={"source": "timer"})
            self.store.save(run)
        else:  # végállapot: nincs teendő, lízing felszabadítása
            run.leased_until = None
            run.lease_owner = None
            self.store.save(run)

    def _execute_action(self, wf: Workflow, run: Run, state: State, now: datetime) -> None:
        attempt = run.attempt + 1
        self._log(run, "step_started", attempt=attempt)
        ctx = self._context_for(run, state.name, attempt)
        try:
            result = normalize_result(state.handler(ctx))  # type: ignore[misc]
        except Exception as exc:
            self._fail_step(wf, run, state.retry, exc, attempt, now)
            return

        if result.event not in state.emits:
            self._fail_step(
                wf,
                run,
                RetryPolicy(max_attempts=1),
                ValueError(
                    f"'{state.name}' nem deklarálta a(z) '{result.event}' kimenetet "
                    f"(emits={sorted(state.emits)})"
                ),
                attempt,
                now,
            )
            return

        run.context.update(result.patch)
        run.completed_steps.append(state.name)
        run.last_error = None
        self._log(
            run,
            "step_succeeded",
            attempt=attempt,
            event=result.event,
            detail={"patch": dict(result.patch)},
        )
        self._transition(wf, run, result.event, now)
        self.store.save(run)

    def _execute_compensation(self, wf: Workflow, run: Run, now: datetime) -> None:
        if not run.pending_compensations:
            self._transition(wf, run, COMPENSATED_EVENT, now)
            self.store.save(run)
            return

        step_name = run.pending_compensations[0]
        step = wf.state(step_name)
        attempt = run.attempt + 1
        ctx = self._context_for(run, step_name, attempt, suffix="compensate")
        self._log(run, "compensation_started", state=step_name, attempt=attempt)
        try:
            step.compensation(ctx)  # type: ignore[misc]
        except Exception as exc:
            self._fail_step(wf, run, step.retry, exc, attempt, now)
            return

        run.pending_compensations.pop(0)
        run.attempt = 0
        run.status = Status.RUNNING
        run.available_at = now
        run.leased_until = None
        run.lease_owner = None
        run.updated_at = now
        self._log(run, "compensation_succeeded", state=step_name, attempt=attempt)
        self.store.save(run)

    def _fail_step(
        self,
        wf: Workflow,
        run: Run,
        retry: RetryPolicy,
        exc: BaseException,
        attempt: int,
        now: datetime,
    ) -> None:
        error = f"{type(exc).__name__}: {exc}"
        run.attempt = attempt
        run.last_error = error

        if retry.should_retry(exc, attempt):
            delay = retry.backoff(attempt, self._rng)
            run.status = Status.RUNNING
            run.available_at = now + timedelta(seconds=delay)
            run.leased_until = None
            run.lease_owner = None
            run.updated_at = now
            self._log(
                run,
                "retry_scheduled",
                attempt=attempt,
                detail={"error": error, "delay_seconds": round(delay, 3)},
            )
            self.store.save(run)
            return

        self._log(run, "step_failed", attempt=attempt, detail={"error": error})
        self._transition(wf, run, FAILED_EVENT, now, detail={"error": error})
        self.store.save(run)

    # -- átmenet ---------------------------------------------------------

    def _transition(
        self,
        wf: Workflow,
        run: Run,
        event: str,
        now: datetime,
        detail: Mapping[str, Any] | None = None,
    ) -> None:
        state = wf.state(run.state)
        target = resolve_transition(wf, state, event, run.context)
        if target is None:
            if event == FAILED_EVENT and wf.failure_state:
                target = wf.failure_state
            else:
                raise IllegalTransitionError(wf.name, run.state, event)

        self._log(
            run,
            "transition",
            event=event,
            detail={"from": run.state, "to": target, **dict(detail or {})},
        )
        self._enter(wf, run, target, now)
        self._log(run, "entered", state=target, event=event)

    def _enter(self, wf: Workflow, run: Run, target: str, now: datetime) -> None:
        state = wf.state(target)
        run.state = target
        run.attempt = 0
        run.leased_until = None
        run.lease_owner = None
        run.pending_compensations = []
        run.updated_at = now

        if state.kind is StateKind.ACTION:
            run.status = Status.RUNNING
            run.available_at = now
        elif state.kind is StateKind.COMPENSATE:
            run.status = Status.RUNNING
            run.available_at = now
            run.pending_compensations = [
                name
                for name in reversed(run.completed_steps)
                if wf.state(name).compensation is not None
            ]
        elif state.kind is StateKind.WAIT:
            run.status = Status.WAITING
            run.available_at = now + state.timeout if state.timeout else None
        elif state.kind is StateKind.FINAL:
            run.status = Status.DONE
            run.available_at = None
        else:
            run.status = Status.FAILED
            run.available_at = None

    # -- segédek ---------------------------------------------------------

    def _context_for(
        self, run: Run, state_name: str, attempt: int, suffix: str | None = None
    ) -> HandlerContext:
        key = f"{run.id}:{state_name}" + (f":{suffix}" if suffix else "")
        return HandlerContext(
            run_id=run.id,
            workflow=run.workflow,
            state=state_name,
            attempt=attempt,
            context=MappingProxyType(copy.deepcopy(run.context)),
            idempotency_key=key,
            clock=self.clock,
        )

    def _log(
        self,
        run: Run,
        kind: str,
        *,
        state: str | None = None,
        event: str | None = None,
        attempt: int = 0,
        detail: Mapping[str, Any] | None = None,
    ) -> HistoryEntry:
        entry = HistoryEntry(
            run_id=run.id,
            seq=self.store.next_seq(run.id),
            at=self.clock.now(),
            kind=kind,
            state=state or run.state,
            event=event,
            attempt=attempt,
            detail=dict(detail or {}),
        )
        return self.store.append_history(entry)
