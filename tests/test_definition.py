"""A definíciós validáció tesztjei: ami itt elhasal, az sosem jut futásidőig."""

from __future__ import annotations

from datetime import timedelta

import pytest

from workflow import (
    DefinitionError,
    Result,
    Transition,
    action,
    compensate,
    failed,
    final,
    wait,
    workflow,
)


def noop(ctx):
    return Result()


def minimal():
    return workflow(
        "demo",
        initial="work",
        states=[
            action("work", noop, on={"done": "ok", "__failed__": "dead"}),
            final("ok"),
            failed("dead"),
        ],
    )


def test_minimal_workflow_builds():
    wf = minimal()
    assert wf.key == ("demo", 1)
    assert wf.state("work").events() == {"done", "__failed__"}


def test_declared_outcome_without_transition_is_rejected():
    with pytest.raises(DefinitionError, match="nincs rá átmenet"):
        workflow(
            "demo",
            initial="work",
            states=[
                action("work", noop, emits=("done", "skipped"), on={"done": "ok"}),
                final("ok"),
            ],
            failure_state="ok",
        )


def test_unhandled_failure_branch_is_rejected():
    with pytest.raises(DefinitionError, match="hibaága nincs lekezelve"):
        workflow(
            "demo",
            initial="work",
            states=[action("work", noop, on={"done": "ok"}), final("ok")],
        )


def test_failure_state_covers_the_failure_branch():
    wf = workflow(
        "demo",
        initial="work",
        states=[action("work", noop, on={"done": "ok"}), final("ok"), failed("dead")],
        failure_state="dead",
    )
    assert wf.failure_state == "dead"


def test_unknown_target_is_rejected():
    with pytest.raises(DefinitionError, match="ismeretlen célállapot"):
        workflow(
            "demo",
            initial="work",
            states=[
                action("work", noop, on={"done": "nincs_ilyen", "__failed__": "dead"}),
                failed("dead"),
                final("ok"),
            ],
        )


def test_unreachable_state_is_rejected():
    with pytest.raises(DefinitionError, match="elérhetetlen"):
        workflow(
            "demo",
            initial="work",
            states=[
                action("work", noop, on={"done": "ok", "__failed__": "dead"}),
                final("ok"),
                failed("dead"),
                final("sosem"),
            ],
        )


def test_wait_without_exit_is_rejected():
    with pytest.raises(DefinitionError, match="nincs kivezető átmenet"):
        workflow(
            "demo",
            initial="park",
            states=[wait("park"), final("ok")],
        )


def test_timeout_transition_requires_timeout():
    with pytest.raises(DefinitionError, match="sosem fut le"):
        workflow(
            "demo",
            initial="park",
            states=[wait("park", on={"__timeout__": "ok"}), final("ok")],
        )


def test_timeout_without_transition_is_rejected():
    with pytest.raises(DefinitionError, match="nincs '__timeout__' átmenete"):
        workflow(
            "demo",
            initial="park",
            states=[wait("park", timeout=timedelta(minutes=1), on={"go": "ok"}), final("ok")],
        )


def test_duplicate_unguarded_transition_is_rejected():
    with pytest.raises(DefinitionError, match="őrfeltétel nélküli átmenet"):
        workflow(
            "demo",
            initial="work",
            states=[
                action(
                    "work",
                    noop,
                    transitions=[Transition("done", "ok"), Transition("done", "dead")],
                    on={"__failed__": "dead"},
                ),
                final("ok"),
                failed("dead"),
            ],
        )


def test_reserved_event_cannot_be_emitted():
    with pytest.raises(DefinitionError, match="fenntartott"):
        workflow(
            "demo",
            initial="work",
            states=[
                action("work", noop, emits=("__failed__",), on={"__failed__": "dead"}),
                failed("dead"),
                final("ok"),
            ],
            failure_state="dead",
        )


def test_final_state_must_exist():
    with pytest.raises(DefinitionError, match="nincs elérhető sikeres végállapot"):
        workflow(
            "demo",
            initial="work",
            states=[action("work", noop, on={"done": "dead", "__failed__": "dead"}), failed("dead")],
        )


def test_compensate_needs_compensated_transition():
    with pytest.raises(DefinitionError, match="__compensated__"):
        workflow(
            "demo",
            initial="work",
            states=[
                action("work", noop, on={"done": "ok", "__failed__": "rollback"}),
                compensate("rollback", on={"__failed__": "dead"}),
                final("ok"),
                failed("dead"),
            ],
        )


def test_terminal_initial_state_is_rejected():
    with pytest.raises(DefinitionError, match="kezdőállapot"):
        workflow("demo", initial="ok", states=[final("ok")])


def test_duplicate_state_name_is_rejected():
    with pytest.raises(DefinitionError, match="kétszer definiált"):
        workflow("demo", initial="ok", states=[final("ok"), final("ok")])
