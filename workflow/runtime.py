"""Futásidejű adatszerkezetek és a *tiszta* átmenet-feloldás.

Itt nincs I/O: a ``Run`` egyszerű rekord, a ``resolve_transition`` pedig
mellékhatásmentes függvény. Ez a szétválasztás adja a keretrendszer
tesztelhetőségét: a döntés (melyik állapotba megyünk) külön van a hatástól
(mi történik a külvilágban).
"""

from __future__ import annotations

import copy
from dataclasses import dataclass, field, replace
from datetime import datetime
from enum import Enum
from typing import TYPE_CHECKING, Any, Mapping

from .clock import Clock

if TYPE_CHECKING:  # pragma: no cover
    from .definition import State, Workflow


class Status(str, Enum):
    RUNNING = "running"   #: van tennivalója, worker felveheti
    WAITING = "waiting"   #: külső eseményre vagy időzítőre vár
    DONE = "done"         #: sikeresen befejeződött
    FAILED = "failed"     #: dead letter

    @property
    def terminal(self) -> bool:
        return self in (Status.DONE, Status.FAILED)


@dataclass
class Run:
    """Egy workflow-példány teljes, perzisztálható állapota."""

    id: str
    workflow: str
    version: int
    state: str
    status: Status
    context: dict[str, Any] = field(default_factory=dict)
    attempt: int = 0
    available_at: datetime | None = None
    leased_until: datetime | None = None
    lease_owner: str | None = None
    revision: int = 0
    created_at: datetime | None = None
    updated_at: datetime | None = None
    last_error: str | None = None
    completed_steps: list[str] = field(default_factory=list)
    pending_compensations: list[str] = field(default_factory=list)
    idempotency_key: str | None = None

    def clone(self) -> "Run":
        return replace(
            self,
            context=copy.deepcopy(self.context),
            completed_steps=list(self.completed_steps),
            pending_compensations=list(self.pending_compensations),
        )


@dataclass(frozen=True)
class HistoryEntry:
    """Append-only audit bejegyzés. Ez a futás hiteles története."""

    run_id: str
    seq: int
    at: datetime
    kind: str
    state: str
    event: str | None = None
    attempt: int = 0
    detail: Mapping[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class Result:
    """Egy lépés kimenete: melyik esemény következik, és mi kerül a kontextusba."""

    event: str = "done"
    patch: Mapping[str, Any] = field(default_factory=dict)


def normalize_result(value: "Result | str | None") -> Result:
    if value is None:
        return Result()
    if isinstance(value, Result):
        return value
    if isinstance(value, str):
        return Result(event=value)
    raise TypeError(
        "a handler Result-ot, eseménynevet vagy None-t adhat vissza, "
        f"nem {type(value).__name__}-t"
    )


@dataclass(frozen=True)
class HandlerContext:
    """A handler mindent ezen keresztül kap meg -- globális állapot nélkül."""

    run_id: str
    workflow: str
    state: str
    attempt: int
    context: Mapping[str, Any]
    idempotency_key: str
    clock: Clock

    def get(self, key: str, default: Any = None) -> Any:
        return self.context.get(key, default)

    @property
    def now(self) -> datetime:
        return self.clock.now()


def resolve_transition(
    wf: "Workflow",
    state: "State",
    event: str,
    context: Mapping[str, Any],
) -> str | None:
    """Az első illeszkedő átmenet célállapota, vagy ``None``.

    Az őrfeltételes átmenetek definíció szerint előrébb állnak, így a
    feltétel nélküli változat természetes fallbackként működik.
    """
    for transition in state.transitions:
        if transition.matches(event, context):
            return transition.target
    return None
