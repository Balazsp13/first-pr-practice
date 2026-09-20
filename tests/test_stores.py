"""Tároló-szerződés: mindkét implementációnak ugyanúgy kell viselkednie."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from workflow import (
    ConcurrencyError,
    Engine,
    HistoryEntry,
    InMemoryStore,
    ManualClock,
    Result,
    Run,
    RunNotFoundError,
    SqliteStore,
    Status,
    Worker,
    action,
    failed,
    final,
    wait,
    workflow,
)

NOW = datetime(2024, 5, 1, 12, 0, tzinfo=timezone.utc)


@pytest.fixture(params=["memory", "sqlite"])
def store(request, tmp_path):
    if request.param == "memory":
        yield InMemoryStore()
    else:
        s = SqliteStore(tmp_path / "wf.db")
        yield s
        s.close()


def make_run(run_id="r1", **overrides):
    defaults = dict(
        id=run_id,
        workflow="demo",
        version=1,
        state="work",
        status=Status.RUNNING,
        context={"a": 1},
        available_at=NOW,
        created_at=NOW,
        updated_at=NOW,
    )
    defaults.update(overrides)
    return Run(**defaults)


def test_create_and_get_round_trip(store):
    created = store.create(make_run())
    assert created.revision == 1

    loaded = store.get("r1")
    assert loaded.context == {"a": 1}
    assert loaded.available_at == NOW
    assert loaded.status is Status.RUNNING


def test_get_missing_run_raises(store):
    with pytest.raises(RunNotFoundError):
        store.get("nincs-ilyen")


def test_save_bumps_revision_and_rejects_stale_writes(store):
    run = store.create(make_run())
    stale = store.get(run.id)

    run.context["a"] = 2
    saved = store.save(run)
    assert saved.revision == 2
    assert saved.context == {"a": 2}

    stale.context["a"] = 99
    with pytest.raises(ConcurrencyError):
        store.save(stale)


def test_duplicate_idempotency_key_is_rejected(store):
    store.create(make_run("r1", idempotency_key="K"))
    with pytest.raises(ConcurrencyError):
        store.create(make_run("r2", idempotency_key="K"))

    assert store.find_by_idempotency_key("demo", "K").id == "r1"
    assert store.find_by_idempotency_key("demo", "nincs") is None


def test_claim_leases_the_run_so_a_second_worker_skips_it(store):
    store.create(make_run())
    lease_until = NOW + timedelta(seconds=60)

    first = store.claim_due(NOW, lease_until, "worker-a", limit=5)
    assert [r.id for r in first] == ["r1"]
    assert first[0].lease_owner == "worker-a"

    second = store.claim_due(NOW, lease_until, "worker-b", limit=5)
    assert second == []


def test_expired_lease_becomes_claimable_again(store):
    store.create(make_run())
    store.claim_due(NOW, NOW + timedelta(seconds=30), "worker-a")

    later = NOW + timedelta(seconds=31)
    again = store.claim_due(later, later + timedelta(seconds=30), "worker-b")
    assert [r.id for r in again] == ["r1"]
    assert again[0].lease_owner == "worker-b"


def test_claim_skips_future_and_terminal_runs(store):
    store.create(make_run("future", available_at=NOW + timedelta(hours=1)))
    store.create(make_run("waiting", status=Status.WAITING, available_at=None))
    store.create(make_run("done", status=Status.DONE, available_at=None))
    store.create(make_run("due"))

    claimed = store.claim_due(NOW, NOW + timedelta(seconds=60), "w", limit=10)
    assert [r.id for r in claimed] == ["due"]


def test_claim_respects_the_limit_and_orders_by_due_time(store):
    store.create(make_run("late", available_at=NOW - timedelta(seconds=1)))
    store.create(make_run("early", available_at=NOW - timedelta(seconds=10)))

    claimed = store.claim_due(NOW, NOW + timedelta(seconds=60), "w", limit=1)
    assert [r.id for r in claimed] == ["early"]


def test_history_is_ordered_and_sequenced(store):
    store.create(make_run())
    for kind in ("run_started", "step_started", "step_succeeded"):
        store.append_history(
            HistoryEntry(run_id="r1", seq=store.next_seq("r1"), at=NOW, kind=kind, state="work")
        )

    entries = store.history("r1")
    assert [e.seq for e in entries] == [1, 2, 3]
    assert [e.kind for e in entries] == ["run_started", "step_started", "step_succeeded"]
    assert store.next_seq("r1") == 4


def test_list_runs_filters_by_status(store):
    store.create(make_run("a"))
    store.create(make_run("b", status=Status.DONE, available_at=None))

    assert {r.id for r in store.list_runs()} == {"a", "b"}
    assert [r.id for r in store.list_runs(Status.DONE)] == ["b"]


def demo_workflow():
    return workflow(
        "persisted",
        initial="work",
        failure_state="dead",
        states=[
            action("work", lambda ctx: Result("done", {"done_at": ctx.now.isoformat()}),
                   on={"done": "park"}),
            wait("park", on={"go": "ok"}),
            final("ok"),
            failed("dead"),
        ],
    )


def test_engine_survives_a_restart_on_sqlite(tmp_path):
    path = tmp_path / "runs.db"
    clock = ManualClock(NOW)

    store = SqliteStore(path)
    engine = Engine([demo_workflow()], store, clock=clock, owner="w1")
    run_id = engine.start("persisted", {"order": 7}).id
    Worker(engine, batch_size=5).run_once()
    store.close()

    # Új processz, ugyanaz az adatbázis:
    store2 = SqliteStore(path)
    engine2 = Engine([demo_workflow()], store2, clock=clock, owner="w2")
    resumed = engine2.get(run_id)
    assert resumed.state == "park"
    assert resumed.status is Status.WAITING
    assert resumed.context["order"] == 7
    assert resumed.context["done_at"] == NOW.isoformat()

    engine2.send(run_id, "go")
    assert engine2.get(run_id).state == "ok"
    assert [e.kind for e in engine2.history(run_id)][:2] == ["run_started", "entered"]
    store2.close()
