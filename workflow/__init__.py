"""Minimalista, perzisztált állapotgép/workflow-motor háttérfolyamatokhoz.

Gyors példa::

    from datetime import timedelta
    from workflow import Engine, InMemoryStore, action, final, failed, workflow

    def charge(ctx):
        return {"charged": True}  # -> "done" esemény

    wf = workflow(
        "payment",
        initial="charge",
        states=[
            action("charge", charge, on={"done": "captured", "__failed__": "dead"}),
            final("captured"),
            failed("dead"),
        ],
    )

    engine = Engine([wf], InMemoryStore())
    run = engine.start("payment", {"amount": 1000})
    engine.drain()
"""

from .clock import Clock, ManualClock, SystemClock
from .definition import (
    COMPENSATED_EVENT,
    DEFAULT_RETRY,
    FAILED_EVENT,
    NO_RETRY,
    TIMEOUT_EVENT,
    RetryPolicy,
    State,
    StateKind,
    Transition,
    Workflow,
    action,
    compensate,
    failed,
    final,
    wait,
    workflow,
)
from .engine import Engine
from .errors import (
    ConcurrencyError,
    DefinitionError,
    IllegalTransitionError,
    RunNotFoundError,
    UnknownWorkflowError,
    WorkflowError,
)
from .runtime import HandlerContext, HistoryEntry, Result, Run, Status
from .sqlite_store import SqliteStore
from .store import InMemoryStore, Store
from .worker import Worker

__all__ = [
    "Clock",
    "COMPENSATED_EVENT",
    "ConcurrencyError",
    "DEFAULT_RETRY",
    "DefinitionError",
    "Engine",
    "FAILED_EVENT",
    "HandlerContext",
    "HistoryEntry",
    "IllegalTransitionError",
    "InMemoryStore",
    "ManualClock",
    "NO_RETRY",
    "Result",
    "RetryPolicy",
    "Run",
    "RunNotFoundError",
    "SqliteStore",
    "State",
    "StateKind",
    "Status",
    "Store",
    "SystemClock",
    "TIMEOUT_EVENT",
    "Transition",
    "UnknownWorkflowError",
    "Worker",
    "Workflow",
    "WorkflowError",
    "action",
    "compensate",
    "failed",
    "final",
    "wait",
    "workflow",
]
