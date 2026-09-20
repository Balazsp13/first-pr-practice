# first-pr-practice

A tiny practice repo for learning the GitHub pull request workflow: fork/branch, commit, push, and open a PR.

## Usage

Clone the repo and run the greeting script:

```bash
python greet.py
```

---

# `workflow` — állapotgép-keretrendszer háttérfolyamatokhoz

Perzisztált, retry-képes workflow-motor Pythonban, külső függőség nélkül.
Az állapotgépeket kódban, deklaratív adatstruktúraként írod le; a motor
gondoskodik az újrapróbálásról, az időzítésről, a párhuzamos workerekről és
az audit-naplóról.

A tervezési döntések indoklása: [`docs/workflow-design.md`](docs/workflow-design.md).

## Gyors példa

```python
from datetime import timedelta
from workflow import Engine, SqliteStore, Result, RetryPolicy, action, wait, final, failed, workflow

def charge(ctx):
    # ctx.idempotency_key retry esetén is ugyanaz -> a szolgáltató deduplikálhat
    tx = gateway.charge(ctx.idempotency_key, ctx.get("amount"))
    return Result("done", {"transaction_id": tx})

order = workflow(
    "order",
    initial="charge",
    failure_state="stuck",
    states=[
        action(
            "charge",
            charge,
            retry=RetryPolicy(max_attempts=4, initial_backoff=2, retry_on=(ConnectionError,)),
            on={"done": "awaiting_delivery"},
        ),
        wait(
            "awaiting_delivery",
            timeout=timedelta(days=3),
            on={"delivered": "completed", "__timeout__": "stuck"},
        ),
        final("completed"),
        failed("stuck"),
    ],
)

engine = Engine([order], SqliteStore("runs.db"))
run = engine.start("order", {"amount": 4990}, idempotency_key="ORDER-1001")

# háttérben:  Worker(engine).run_forever()
# külső esemény:  engine.send(run.id, "delivered")
```

Futtatható, bővebb példa (retry + timeout + saga-visszagörgetés):

```bash
python -m examples.order_pipeline
```

## Fő fogalmak

| Elem | Szerep |
|---|---|
| `action(...)` | munkát végző lépés; a retry ehhez kötődik, lehet `compensation`-je |
| `wait(...)` | külső eseményre vagy timeoutra váró állapot |
| `compensate(...)` | a sikeres lépéseket fordított sorrendben görgeti vissza (saga) |
| `final` / `failed` | sikeres végállapot, illetve dead letter |
| `RetryPolicy` | próbálkozásszám, exponenciális backoff jitterrel, `retry_on` szűrés |
| `Engine` | indítás (`start`), külső esemény (`send`), végrehajtás (`tick`/`drain`) |
| `Worker` | több példányban futtatható ciklus a motor körül |
| `Store` | csereszabatos perzisztencia (`InMemoryStore`, `SqliteStore`) |
| `ManualClock` | determinisztikus idő a tesztekhez |

A definíciók **összeállításkor validálódnak**: lekezeletlen hibaág,
elérhetetlen állapot, kivezetés nélküli várakozás vagy deklarált, de kezeletlen
kimenet esetén `DefinitionError` keletkezik — még mielőtt bármi elindulna.

## Tesztek

```bash
python -m pytest -q
```
