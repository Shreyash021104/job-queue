"""Heartbeat monitor: the self-healing piece. If a worker crashes mid-job it
stops heartbeating; this loop notices jobs whose heartbeat has gone stale and
requeues them so another worker picks them up. Without this, a crash would leave
a job stuck in 'running' forever."""
from __future__ import annotations

import signal
import time

from .config import cfg
from .db import Store, backoff_delay


def run() -> None:
    store = Store(cfg.database_url)
    store.migrate()
    running = True

    def stop(*_):
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)

    print(f"monitor up: requeue jobs with heartbeat older than {cfg.stale_seconds}s", flush=True)
    while running:
        try:
            n = store.requeue_stale(cfg.stale_seconds, backoff_delay(0, cfg.backoff_base_seconds, cfg.backoff_cap_seconds))
            if n:
                print(f"monitor: requeued {n} stale job(s) from crashed workers", flush=True)
        except Exception as e:  # noqa: BLE001
            print(f"monitor error: {e}", flush=True)
        for _ in range(3):
            if not running:
                break
            time.sleep(1)
    store.close()


if __name__ == "__main__":
    run()
