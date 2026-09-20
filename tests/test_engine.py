"""A motor viselkedése: átmenetek, kontextus, őrfeltételek, időzítés."""

from __future__ import annotations

from datetime import timedelta

import pytest

from workflow import (
    Engine,
    IllegalTransitionError,
    InMemoryStore,
    ManualClock,
    Result,
    Status,
    Transition,
    action,
    failed,
    final,
    wait,
    workflow,
)


def make_engine(wf, clock=None):
    clock = clock or ManualClock()
    return Engine([wf], InMemoryStore(), clock=clock, owner="test"), clock


def test_happy_path_and_context_patching():
    def step_one(ctx):
        return Result("done", {"seen": ctx.attempt})

    def step_two(ctx):
        return Result("done", {"total": ctx.get("seen", 0) + 1})

    wf = workflow(
        "demo",
        initial="one",
        failure_state="dead",
        states=[
            action("one", step_one, on={"done": "two"}),
            action("two", step_two, on={"done": "ok"}),
            final("ok"),
            failed("dead"),
        ],
    )
    engine, _ = make_engine(wf)
    run = engine.start("demo")
    assert engine.drain() == 2

    run = engine.get(run.id)
    assert run.state == "ok"
    assert run.status is Status.DONE
    assert run.context == {"seen": 1, "total": 2}
    assert run.available_at is None


def test_guarded_transition_picks_first_match():
    def classify(ctx):
        return Result("done", {})

    wf = workflow(
        "demo",
        initial="classify",
        failure_state="dead",
        states=[
            action(
                "classify",
                classify,
                transitions=[Transition("done", "big", guard=lambda c: c["amount"] > 100)],
                on={"done": "small"},
            ),
            final("big"),
            final("small"),
            failed("dead"),
        ],
    )
    engine, _ = make_engine(wf)

    big = engine.start("demo", {"amount": 500})
    small = engine.start("demo", {"amount": 5})
    engine.drain()

    assert engine.get(big.id).state == "big"
    assert engine.get(small.id).state == "small"


def test_wait_state_parks_until_external_event():
    wf = workflow(
        "demo",
        initial="park",
        states=[wait("park", on={"go": "ok"}), final("ok")],
    )
    engine, _ = make_engine(wf)
    run = engine.start("demo")

    assert engine.get(run.id).status is Status.WAITING
    assert engine.drain() == 0  # a worker nem vesz fel váró futást

    engine.send(run.id, "go", {"who": "ügyfél"})
    run = engine.get(run.id)
    assert run.state == "ok"
    assert run.context["who"] == "ügyfél"


def test_unexpected_external_event_raises_and_leaves_run_intact():
    wf = workflow(
        "demo",
        initial="park",
        states=[wait("park", on={"go": "ok"}), final("ok")],
    )
    engine, _ = make_engine(wf)
    run = engine.start("demo")

    with pytest.raises(IllegalTransitionError):
        engine.send(run.id, "valami_mas")

    assert engine.get(run.id).state == "park"


def test_timeout_fires_only_after_the_deadline():
    wf = workflow(
        "demo",
        initial="park",
        states=[
            wait("park", timeout=timedelta(minutes=30), on={"go": "ok", "__timeout__": "late"}),
            final("ok"),
            failed("late"),
        ],
    )
    engine, clock = make_engine(wf)
    run = engine.start("demo")

    clock.advance(timedelta(minutes=29))
    assert engine.drain() == 0
    assert engine.get(run.id).state == "park"

    clock.advance(timedelta(minutes=2))
    engine.drain()
    run = engine.get(run.id)
    assert run.state == "late"
    assert run.status is Status.FAILED


def test_start_is_idempotent_for_the_same_key():
    wf = workflow(
        "demo",
        initial="park",
        states=[wait("park", on={"go": "ok"}), final("ok")],
    )
    engine, _ = make_engine(wf)

    first = engine.start("demo", {"n": 1}, idempotency_key="K-1")
    second = engine.start("demo", {"n": 2}, idempotency_key="K-1")

    assert first.id == second.id
    assert second.context == {"n": 1}


def test_handler_receives_stable_idempotency_key_across_retries():
    keys = []

    def flaky(ctx):
        keys.append(ctx.idempotency_key)
        if ctx.attempt < 3:
            raise ConnectionError("átmeneti")
        return Result()

    from workflow import RetryPolicy

    wf = workflow(
        "demo",
        initial="work",
        failure_state="dead",
        states=[
            action("work", flaky, retry=RetryPolicy(max_attempts=3, initial_backoff=1, jitter=0),
                   on={"done": "ok"}),
            final("ok"),
            failed("dead"),
        ],
    )
    engine, clock = make_engine(wf)
    run = engine.start("demo")

    for _ in range(5):
        engine.drain()
        clock.advance(10)

    assert engine.get(run.id).state == "ok"
    assert len(keys) == 3
    assert len(set(keys)) == 1  # ugyanaz a kulcs -> a külvilág deduplikálhat


def test_handler_returning_undeclared_event_goes_to_dead_letter():
    def rogue(ctx):
        return Result("váratlan")

    wf = workflow(
        "demo",
        initial="work",
        failure_state="dead",
        states=[action("work", rogue, on={"done": "ok"}), final("ok"), failed("dead")],
    )
    engine, _ = make_engine(wf)
    run = engine.start("demo")
    engine.drain()

    run = engine.get(run.id)
    assert run.status is Status.FAILED
    assert "nem deklarálta" in run.last_error


def test_history_is_append_only_and_ordered():
    wf = workflow(
        "demo",
        initial="work",
        failure_state="dead",
        states=[action("work", lambda ctx: None, on={"done": "ok"}), final("ok"), failed("dead")],
    )
    engine, _ = make_engine(wf)
    run = engine.start("demo")
    engine.drain()

    kinds = [entry.kind for entry in engine.history(run.id)]
    assert kinds == [
        "run_started",
        "entered",
        "step_started",
        "step_succeeded",
        "transition",
        "entered",
    ]
    assert [e.seq for e in engine.history(run.id)] == list(range(1, 7))
