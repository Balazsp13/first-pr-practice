"""Worker-ciklus: esedékes futások feldolgozása, leállítható módon.

Szándékosan buta: minden érdemi logika a motorban van, a worker csak ütemez.
Több worker párhuzamosan futhat ugyanazon a tárolón -- a lízing és az
optimista zárolás gondoskodik arról, hogy egy lépést egyszerre csak egy
worker hajtson végre.
"""

from __future__ import annotations

import logging
import threading

from .engine import Engine

log = logging.getLogger("workflow.worker")


class Worker:
    def __init__(
        self,
        engine: Engine,
        *,
        poll_interval: float = 1.0,
        batch_size: int = 10,
        idle_backoff: float = 5.0,
    ) -> None:
        self.engine = engine
        self.poll_interval = poll_interval
        self.batch_size = batch_size
        self.idle_backoff = idle_backoff
        self._stop = threading.Event()

    def run_once(self) -> int:
        return self.engine.tick(self.batch_size)

    def run_forever(self) -> None:
        log.info("worker indul (owner=%s)", self.engine.owner)
        while not self._stop.is_set():
            try:
                processed = self.run_once()
            except Exception:  # pragma: no cover - védőháló
                log.exception("worker-ciklus hibája")
                processed = 0
            # Üres kör esetén hosszabb alvás: nem pörgeti feleslegesen a tárolót.
            wait = self.poll_interval if processed else self.idle_backoff
            self._stop.wait(wait)
        log.info("worker leállt")

    def stop(self) -> None:
        self._stop.set()
