"""Példa: rendelésfeldolgozó pipeline retry-jal, timeouttal és sagával.

Futtatás::

    python -m examples.order_pipeline
"""

from __future__ import annotations

from datetime import timedelta

from workflow import (
    Engine,
    InMemoryStore,
    ManualClock,
    Result,
    RetryPolicy,
    action,
    compensate,
    failed,
    final,
    wait,
    workflow,
)


class PaymentGateway:
    """Külső szolgáltatás-dublőr, ami idempotencia-kulcs alapján deduplikál."""

    def __init__(self, fail_times: int = 0) -> None:
        self.fail_times = fail_times
        self.calls = 0
        self.charges: dict[str, int] = {}
        self.refunds: list[str] = []

    def charge(self, key: str, amount: int) -> str:
        self.calls += 1
        if self.calls <= self.fail_times:
            raise ConnectionError("a fizetési szolgáltató nem elérhető")
        # Ugyanaz a kulcs -> ugyanaz a tranzakció, nincs dupla terhelés.
        self.charges.setdefault(key, amount)
        return key

    def refund(self, key: str) -> None:
        if key in self.charges:
            self.refunds.append(key)


class Inventory:
    def __init__(self, stock: int = 10) -> None:
        self.stock = stock
        self.reserved: dict[str, int] = {}

    def reserve(self, key: str, qty: int) -> bool:
        if key in self.reserved:
            return True
        if qty > self.stock:
            return False
        self.stock -= qty
        self.reserved[key] = qty
        return True

    def release(self, key: str) -> None:
        qty = self.reserved.pop(key, 0)
        self.stock += qty


def build_workflow(inventory: Inventory, payments: PaymentGateway):
    def reserve_stock(ctx):
        ok = inventory.reserve(ctx.idempotency_key, ctx.get("quantity", 1))
        return Result("reserved" if ok else "out_of_stock")

    def release_stock(ctx):
        inventory.release(ctx.idempotency_key)

    def charge_payment(ctx):
        tx = payments.charge(ctx.idempotency_key, ctx.get("amount", 0))
        return Result("done", {"transaction_id": tx})

    def refund_payment(ctx):
        payments.refund(ctx.idempotency_key)

    def ship(ctx):
        return Result("done", {"tracking": f"TRK-{ctx.run_id[:8]}"})

    return workflow(
        "order",
        version=1,
        initial="reserve_stock",
        failure_state="stuck",
        states=[
            action(
                "reserve_stock",
                reserve_stock,
                compensation=release_stock,
                emits=("reserved", "out_of_stock"),
                on={"reserved": "charge_payment", "out_of_stock": "rejected"},
            ),
            action(
                "charge_payment",
                charge_payment,
                compensation=refund_payment,
                # Hálózati hibára érdemes újrapróbálni, üzleti hibára nem.
                retry=RetryPolicy(max_attempts=4, initial_backoff=2, retry_on=(ConnectionError,)),
                on={"done": "ship", "__failed__": "rollback"},
            ),
            action("ship", ship, on={"done": "awaiting_delivery", "__failed__": "rollback"}),
            wait(
                "awaiting_delivery",
                timeout=timedelta(days=3),
                on={"delivered": "completed", "__timeout__": "rollback"},
            ),
            compensate("rollback", on={"__compensated__": "cancelled"}),
            final("completed"),
            final("rejected"),
            failed("cancelled"),
            failed("stuck"),
        ],
    )


def main() -> None:
    inventory = Inventory(stock=5)
    payments = PaymentGateway(fail_times=2)  # az első két hívás elszáll
    clock = ManualClock()
    engine = Engine([build_workflow(inventory, payments)], InMemoryStore(), clock=clock)

    run = engine.start("order", {"quantity": 2, "amount": 4990}, idempotency_key="ORDER-1001")
    print(f"indítva: {run.id}  állapot={run.state}")

    for _ in range(6):  # a backoff miatt léptetni kell az órát
        engine.drain()
        clock.advance(30)

    run = engine.get(run.id)
    print(f"fizetési próbálkozások: {payments.calls}, állapot: {run.state} ({run.status.value})")

    engine.send(run.id, "delivered", {"delivered_at": clock.now().isoformat()})
    run = engine.get(run.id)
    print(f"kézbesítés után: {run.state} ({run.status.value}), context={run.context}")

    print("\nTörténet:")
    for entry in engine.history(run.id):
        print(f"  {entry.seq:>2}. {entry.kind:<22} {entry.state:<18} {entry.detail or ''}")


if __name__ == "__main__":
    main()
