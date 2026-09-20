"""Deklaratív állapotgép-definíció.

Tervezési alapelv: a definíció *tiszta adat* -- nincs benne I/O, nem tud a
tárolóról és az óráról sem. Ettől statikusan validálható, kirajzolható és
unit-tesztelhető anélkül, hogy bármit futtatnánk.

Állapotfajták (a háttér-orchestráció négy alapesete):

``ACTION``
    Munkát végző lépés. A motor belépéskor lefuttatja a handlerét, a handler
    visszaadott eseménye viszi tovább a gépet. A retry ide kötődik.
``WAIT``
    Parkolópálya: külső eseményre vagy időzítőre vár, worker nem dolgozik vele.
``COMPENSATE``
    Saga-visszagörgetés: a már sikeresen lefutott lépések kompenzációit
    futtatja fordított sorrendben.
``FINAL`` / ``FAILED``
    Végállapotok (sikeres, illetve dead letter).
"""

from __future__ import annotations

import random
from dataclasses import dataclass, field
from datetime import timedelta
from enum import Enum
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Callable, Iterable, Mapping, Sequence

from .errors import DefinitionError

if TYPE_CHECKING:  # pragma: no cover - csak típusokhoz
    from .runtime import HandlerContext, Result

# A motor által generált, fenntartott események.
FAILED_EVENT = "__failed__"
TIMEOUT_EVENT = "__timeout__"
COMPENSATED_EVENT = "__compensated__"
RESERVED_EVENTS = frozenset({FAILED_EVENT, TIMEOUT_EVENT, COMPENSATED_EVENT})

Handler = Callable[["HandlerContext"], "Result | str | None"]
Guard = Callable[[Mapping[str, Any]], bool]


class StateKind(Enum):
    ACTION = "action"
    WAIT = "wait"
    COMPENSATE = "compensate"
    FINAL = "final"
    FAILED = "failed"

    @property
    def terminal(self) -> bool:
        return self in (StateKind.FINAL, StateKind.FAILED)


@dataclass(frozen=True)
class RetryPolicy:
    """Exponenciális backoff jitterrel.

    A ``retry_on`` szűkítésével elválasztható az átmeneti hiba (hálózat, 503)
    a véglegestől (validációs hiba) -- utóbbit értelmetlen újrapróbálni.
    """

    max_attempts: int = 3
    initial_backoff: float = 1.0
    multiplier: float = 2.0
    max_backoff: float = 300.0
    jitter: float = 0.2
    retry_on: tuple[type[BaseException], ...] = (Exception,)

    def __post_init__(self) -> None:
        if self.max_attempts < 1:
            raise DefinitionError("max_attempts legalább 1 legyen")
        if self.initial_backoff < 0 or self.max_backoff < 0:
            raise DefinitionError("a backoff nem lehet negatív")
        if not 0 <= self.jitter < 1:
            raise DefinitionError("a jitter 0 és 1 közötti arány legyen")

    def should_retry(self, exc: BaseException, attempt: int) -> bool:
        return attempt < self.max_attempts and isinstance(exc, self.retry_on)

    def backoff(self, attempt: int, rng: random.Random | None = None) -> float:
        """Az ``attempt``-edik sikertelen próba utáni várakozás másodpercben."""
        delay = min(
            self.initial_backoff * (self.multiplier ** max(0, attempt - 1)),
            self.max_backoff,
        )
        if self.jitter:
            source = rng or random
            delay *= 1 + source.uniform(-self.jitter, self.jitter)
        return max(0.0, delay)


DEFAULT_RETRY = RetryPolicy()
NO_RETRY = RetryPolicy(max_attempts=1)


@dataclass(frozen=True)
class Transition:
    event: str
    target: str
    guard: Guard | None = None
    description: str = ""

    def matches(self, event: str, context: Mapping[str, Any]) -> bool:
        return self.event == event and (self.guard is None or bool(self.guard(context)))


@dataclass(frozen=True)
class State:
    name: str
    kind: StateKind
    transitions: tuple[Transition, ...] = ()
    handler: Handler | None = None
    compensation: Handler | None = None
    emits: frozenset[str] = frozenset({"done"})
    retry: RetryPolicy = DEFAULT_RETRY
    timeout: timedelta | None = None
    description: str = ""

    def events(self) -> frozenset[str]:
        return frozenset(t.event for t in self.transitions)


def _transitions(
    on: Mapping[str, str] | None,
    transitions: Sequence[Transition],
) -> tuple[Transition, ...]:
    """Őrfeltételes átmenetek előre, az ``on`` rövidítés utánuk (fallback)."""
    explicit = tuple(transitions)
    shorthand = tuple(Transition(event, target) for event, target in (on or {}).items())
    return explicit + shorthand


def action(
    name: str,
    handler: Handler,
    *,
    emits: Iterable[str] = ("done",),
    on: Mapping[str, str] | None = None,
    transitions: Sequence[Transition] = (),
    retry: RetryPolicy = DEFAULT_RETRY,
    compensation: Handler | None = None,
    description: str = "",
) -> State:
    """Munkát végző lépés.

    Az ``emits`` a lépés *deklarált kimenetei*: a validáció ellenőrzi, hogy
    mindegyikre van-e átmenet, így nem maradhat lekezeletlen ág.
    """
    return State(
        name=name,
        kind=StateKind.ACTION,
        transitions=_transitions(on, transitions),
        handler=handler,
        compensation=compensation,
        emits=frozenset(emits),
        retry=retry,
        description=description,
    )


def wait(
    name: str,
    *,
    on: Mapping[str, str] | None = None,
    transitions: Sequence[Transition] = (),
    timeout: timedelta | None = None,
    description: str = "",
) -> State:
    """Külső eseményre (vagy időzítőre) váró állapot."""
    return State(
        name=name,
        kind=StateKind.WAIT,
        transitions=_transitions(on, transitions),
        timeout=timeout,
        description=description,
    )


def compensate(
    name: str,
    *,
    on: Mapping[str, str] | None = None,
    transitions: Sequence[Transition] = (),
    description: str = "",
) -> State:
    """Saga-visszagörgető állapot."""
    return State(
        name=name,
        kind=StateKind.COMPENSATE,
        transitions=_transitions(on, transitions),
        description=description,
    )


def final(name: str, *, description: str = "") -> State:
    return State(name=name, kind=StateKind.FINAL, emits=frozenset(), description=description)


def failed(name: str, *, description: str = "") -> State:
    return State(name=name, kind=StateKind.FAILED, emits=frozenset(), description=description)


@dataclass(frozen=True)
class Workflow:
    """Egy validált állapotgép-definíció.

    A ``version`` nem kozmetika: futó példányok mindig azzal a verzióval
    fejeződnek be, amellyel indultak, így a definíció szabadon fejleszthető.
    """

    name: str
    version: int
    initial: str
    states: Mapping[str, State]
    failure_state: str | None = None
    description: str = ""

    def __post_init__(self) -> None:
        object.__setattr__(self, "states", MappingProxyType(dict(self.states)))
        problems = _validate(self)
        if problems:
            joined = "\n  - ".join(problems)
            raise DefinitionError(f"Hibás '{self.name}' workflow-definíció:\n  - {joined}")

    @property
    def key(self) -> tuple[str, int]:
        return (self.name, self.version)

    def state(self, name: str) -> State:
        try:
            return self.states[name]
        except KeyError as exc:  # pragma: no cover - definíció validált
            raise DefinitionError(f"ismeretlen állapot: {name}") from exc


def workflow(
    name: str,
    *,
    initial: str,
    states: Sequence[State],
    version: int = 1,
    failure_state: str | None = None,
    description: str = "",
) -> Workflow:
    """Workflow összeállítása állapotlistából (a nevek adják a kulcsokat)."""
    indexed: dict[str, State] = {}
    for st in states:
        if st.name in indexed:
            raise DefinitionError(f"kétszer definiált állapot: {st.name}")
        indexed[st.name] = st
    return Workflow(
        name=name,
        version=version,
        initial=initial,
        states=indexed,
        failure_state=failure_state,
        description=description,
    )


def _validate(wf: Workflow) -> list[str]:
    problems: list[str] = []
    states = wf.states

    if not states:
        return ["a workflow nem tartalmaz állapotot"]

    for key, st in states.items():
        if key != st.name:
            problems.append(f"'{key}' kulcs alatt '{st.name}' nevű állapot áll")

    if wf.initial not in states:
        problems.append(f"a kezdőállapot ('{wf.initial}') nem létezik")
    elif states[wf.initial].kind.terminal:
        problems.append(f"a kezdőállapot ('{wf.initial}') nem lehet végállapot")

    if wf.failure_state is not None and wf.failure_state not in states:
        problems.append(f"a failure_state ('{wf.failure_state}') nem létezik")

    for st in states.values():
        seen_unguarded: set[str] = set()
        for tr in st.transitions:
            if tr.target not in states:
                problems.append(f"'{st.name}' -> ismeretlen célállapot: '{tr.target}'")
            if tr.guard is None:
                if tr.event in seen_unguarded:
                    problems.append(
                        f"'{st.name}' állapotban a(z) '{tr.event}' eseményre több "
                        "őrfeltétel nélküli átmenet van (a második sosem fut le)"
                    )
                seen_unguarded.add(tr.event)

        if st.kind is StateKind.ACTION:
            if st.handler is None:
                problems.append(f"'{st.name}' action állapotnak nincs handlere")
            if not st.emits:
                problems.append(f"'{st.name}' action állapot nem deklarál kimenetet (emits)")
            for reserved in st.emits & RESERVED_EVENTS:
                problems.append(f"'{st.name}' nem emittálhatja a fenntartott '{reserved}' eseményt")
            for event in sorted(st.emits - RESERVED_EVENTS):
                if event not in st.events():
                    problems.append(
                        f"'{st.name}' deklarálja a(z) '{event}' kimenetet, de nincs rá átmenet"
                    )
            if FAILED_EVENT not in st.events() and wf.failure_state is None:
                problems.append(
                    f"'{st.name}' hibaága nincs lekezelve: adj neki "
                    f"'{FAILED_EVENT}' átmenetet, vagy állíts be failure_state-et"
                )
        elif st.kind is StateKind.WAIT:
            if not st.transitions:
                problems.append(f"'{st.name}' wait állapotból nincs kivezető átmenet")
            if st.timeout is not None and TIMEOUT_EVENT not in st.events():
                problems.append(f"'{st.name}' timeoutot állít, de nincs '{TIMEOUT_EVENT}' átmenete")
            if st.timeout is None and TIMEOUT_EVENT in st.events():
                problems.append(f"'{st.name}' '{TIMEOUT_EVENT}' átmenete sosem fut le (nincs timeout)")
        elif st.kind is StateKind.COMPENSATE:
            if COMPENSATED_EVENT not in st.events():
                problems.append(f"'{st.name}' kompenzáló állapotnak kell '{COMPENSATED_EVENT}' átmenet")
            if FAILED_EVENT not in st.events() and wf.failure_state is None:
                problems.append(f"'{st.name}' kompenzációs hibaága nincs lekezelve")
        else:  # FINAL / FAILED
            if st.transitions:
                problems.append(f"'{st.name}' végállapotnak nem lehet átmenete")
            if st.handler is not None:
                problems.append(f"'{st.name}' végállapotnak nem lehet handlere")

    if wf.initial in states:
        reachable = _reachable(wf)
        for name in states:
            if name not in reachable:
                problems.append(f"'{name}' állapot elérhetetlen a kezdőállapotból")
        if not any(states[n].kind is StateKind.FINAL for n in reachable):
            problems.append("nincs elérhető sikeres végállapot (final)")

    return problems


def _reachable(wf: Workflow) -> set[str]:
    seen = {wf.initial}
    stack = [wf.initial]
    if wf.failure_state:
        seen.add(wf.failure_state)
        stack.append(wf.failure_state)
    while stack:
        current = stack.pop()
        for tr in wf.states[current].transitions:
            if tr.target in wf.states and tr.target not in seen:
                seen.add(tr.target)
                stack.append(tr.target)
    return seen
