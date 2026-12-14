"""Heartbeat monitor: the self-healing piece. If a worker crashes mid-job it
stops heartbeating; this loop notices jobs whose heartbeat has gone stale and
requeues them so another worker picks them up. Without this, a crash would leave
a job stuck in 'running' forever.

It also runs the cron scheduler: once a second it turns due schedules into jobs.
Running two monitors is safe; see Store.tick_schedules."""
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

    print(f"monitor up: requeue jobs with heartbeat older than {cfg.stale_seconds}s; "
          f"cron scheduler on", flush=True)
    tick = 0
    while running:
        if tick % 3 == 0:
            try:
                n = store.requeue_stale(cfg.stale_seconds, backoff_delay(0, cfg.backoff_base_seconds, cfg.backoff_cap_seconds))
                if n:
                    print(f"monitor: requeued {n} stale job(s) from crashed workers", flush=True)
            except Exception as e:  # noqa: BLE001
                print(f"monitor error: {e}", flush=True)
        try:
            for r in store.tick_schedules(cfg.schedule_max_lateness_seconds):
                if r["job_id"]:
                    print(f"scheduler: {r['name']} -> job {r['job_id']}", flush=True)
                else:
                    print(f"scheduler: {r['name']} skipped: {r['skipped']}", flush=True)
        except Exception as e:  # noqa: BLE001
            print(f"scheduler error: {e}", flush=True)
        tick += 1
        time.sleep(1)
    store.close()


if __name__ == "__main__":
    run()
