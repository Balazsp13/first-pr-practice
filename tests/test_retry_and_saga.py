"""Retry-politika, dead letter és saga-kompenzáció."""

from __future__ import annotations

import pytest

from workflow import (
    Engine,
    InMemoryStore,
    ManualClock,
    Result,
    RetryPolicy,
    Status,
    action,
    compensate,
    failed,
    final,
    workflow,
)


def make_engine(wf, clock=None):
    clock = clock or ManualClock()
    return Engine([wf], InMemoryStore(), clock=clock, owner="test"), clock


def test_backoff_is_exponential_and_capped():
    policy = RetryPolicy(initial_backoff=1, multiplier=3, max_backoff=10, jitter=0)
    assert [policy.backoff(n) for n in range(1, 5)] == [1, 3, 9, 10]


def test_jitter_stays_within_bounds():
    policy = RetryPolicy(initial_backoff=10, jitter=0.2)
    for _ in range(50):
        assert 8 <= policy.backoff(1) <= 12


def test_retry_schedules_into_the_future_then_succeeds():
    attempts = []

    def flaky(ctx):
        attempts.append(ctx.attempt)
        if ctx.attempt < 2:
            raise ConnectionError("hálózat")
        return Result()

    wf = workflow(
        "demo",
        initial="work",
        failure_state="dead",
        states=[
            action("work", flaky, retry=RetryPolicy(max_attempts=3, initial_backoff=60, jitter=0),
                   on={"done": "ok"}),
            final("ok"),
            failed("dead"),
        ],
    )
    engine, clock = make_engine(wf)
    run = engine.start("demo")

    engine.drain()
    parked = engine.get(run.id)
    assert parked.state == "work" and parked.attempt == 1
    assert parked.available_at == clock.now() + __import__("datetime").timedelta(seconds=60)

    clock.advance(59)
    assert engine.drain() == 0  # még nem esedékes

    clock.advance(2)
    engine.drain()
    assert engine.get(run.id).state == "ok"
    assert attempts == [1, 2]


def test_exhausted_retries_land_in_dead_letter():
    def always_fails(ctx):
        raise ConnectionError("tartós hiba")

    wf = workflow(
        "demo",
        initial="work",
        states=[
            action("work", always_fails, retry=RetryPolicy(max_attempts=2, initial_backoff=1, jitter=0),
                   on={"done": "ok", "__failed__": "dead"}),
            final("ok"),
            failed("dead"),
        ],
    )
    engine, clock = make_engine(wf)
    run = engine.start("demo")

    for _ in range(5):
        engine.drain()
        clock.advance(10)

    run = engine.get(run.id)
    assert run.status is Status.FAILED
    assert run.state == "dead"
    assert "tartós hiba" in run.last_error
    kinds = [e.kind for e in engine.history(run.id)]
    assert kinds.count("step_started") == 2
    assert "retry_scheduled" in kinds and "step_failed" in kinds


def test_non_retryable_exception_skips_the_backoff():
    calls = []

    def validate(ctx):
        calls.append(ctx.attempt)
        raise ValueError("érvénytelen adat")

    wf = workflow(
        "demo",
        initial="work",
        states=[
            action(
                "work",
                validate,
                retry=RetryPolicy(max_attempts=5, initial_backoff=1, retry_on=(ConnectionError,)),
                on={"done": "ok", "__failed__": "dead"},
            ),
            final("ok"),
            failed("dead"),
        ],
    )
    engine, _ = make_engine(wf)
    run = engine.start("demo")
    engine.drain()

    assert calls == [1]  # üzleti hibát nem próbálunk újra
    assert engine.get(run.id).state == "dead"


def test_saga_compensates_completed_steps_in_reverse_order():
    order = []

    def ok_step(name):
        def handler(ctx):
            order.append(f"do:{name}")
            return Result()

        return handler

    def comp_step(name):
        def handler(ctx):
            order.append(f"undo:{name}")

        return handler

    def boom(ctx):
        raise RuntimeError("itt elszáll")

    wf = workflow(
        "saga",
        initial="reserve",
        states=[
            action("reserve", ok_step("reserve"), compensation=comp_step("reserve"),
                   on={"done": "charge", "__failed__": "rollback"}),
            action("charge", ok_step("charge"), compensation=comp_step("charge"),
                   on={"done": "ship", "__failed__": "rollback"}),
            action("ship", boom, retry=RetryPolicy(max_attempts=1),
                   on={"done": "ok", "__failed__": "rollback"}),
            compensate("rollback", on={"__compensated__": "cancelled", "__failed__": "stuck"}),
            final("ok"),
            failed("cancelled"),
            failed("stuck"),
        ],
    )
    engine, _ = make_engine(wf)
    run = engine.start("saga")
    engine.drain()

    run = engine.get(run.id)
    assert run.state == "cancelled"
    assert order == ["do:reserve", "do:charge", "undo:charge", "undo:reserve"]
    assert run.pending_compensations == []


def test_failing_compensation_is_retried_then_parks_in_stuck():
    attempts = []

    def ok_step(ctx):
        return Result()

    def bad_compensation(ctx):
        attempts.append(ctx.attempt)
        raise RuntimeError("a visszagörgetés sem megy")

    def boom(ctx):
        raise RuntimeError("elszáll")

    wf = workflow(
        "saga",
        initial="reserve",
        states=[
            action("reserve", ok_step, compensation=bad_compensation,
                   retry=RetryPolicy(max_attempts=2, initial_backoff=5, jitter=0),
                   on={"done": "charge", "__failed__": "rollback"}),
            action("charge", boom, retry=RetryPolicy(max_attempts=1),
                   on={"done": "ok", "__failed__": "rollback"}),
            compensate("rollback", on={"__compensated__": "cancelled", "__failed__": "stuck"}),
            final("ok"),
            failed("cancelled"),
            failed("stuck"),
        ],
    )
    engine, clock = make_engine(wf)
    run = engine.start("saga")

    for _ in range(6):
        engine.drain()
        clock.advance(10)

    run = engine.get(run.id)
    assert attempts == [1, 2]  # a kompenzáció is retry-zik
    assert run.state == "stuck"
    assert run.status is Status.FAILED


def test_compensation_uses_a_distinct_idempotency_key():
    seen = {}

    def step(ctx):
        seen["do"] = ctx.idempotency_key
        return Result()

    def undo(ctx):
        seen["undo"] = ctx.idempotency_key

    def boom(ctx):
        raise RuntimeError("x")

    wf = workflow(
        "saga",
        initial="reserve",
        states=[
            action("reserve", step, compensation=undo, on={"done": "charge", "__failed__": "rollback"}),
            action("charge", boom, retry=RetryPolicy(max_attempts=1),
                   on={"done": "ok", "__failed__": "rollback"}),
            compensate("rollback", on={"__compensated__": "cancelled", "__failed__": "cancelled"}),
            final("ok"),
            failed("cancelled"),
        ],
    )
    engine, _ = make_engine(wf)
    run = engine.start("saga")
    engine.drain()

    assert seen["do"] == f"{run.id}:reserve"
    assert seen["undo"] == f"{run.id}:reserve:compensate"
