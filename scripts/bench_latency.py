"""Measure pickup latency: how long a job waits between being enqueued and a worker
starting it, when workers are idle. Runs once with LISTEN/NOTIFY and once with
polling only, both at the default POLL_SECONDS.

    python scripts/bench_latency.py [--jobs 40]

Latency is read from the database (started_at - created_at), so it is measured by
Postgres' own clock, not this script's."""
from __future__ import annotations

import argparse
import os
import random
import statistics
import sys
import threading
import time
import uuid

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from app.config import cfg  # noqa: E402
from app.db import Store  # noqa: E402
from app.worker import WorkerPool  # noqa: E402


def run(store: Store, listen: bool, n: int) -> list[float]:
    queue = "bench-" + uuid.uuid4().hex[:6]
    pool = WorkerPool(store, 2, [queue], listen=listen)
    t = threading.Thread(target=pool.run, daemon=True)
    t.start()
    if listen:
        pool.listening.wait(5)
    time.sleep(0.5)
    ids = []
    for _ in range(n):
        ids.append(store.enqueue("echo", {}, queue=queue)["id"])
        time.sleep(random.uniform(0.15, 0.35))     # workers go idle between jobs
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        with store.pool.connection() as conn:
            left = conn.execute("SELECT count(*) AS n FROM jobs WHERE queue=%s AND status<>'succeeded'",
                                (queue,)).fetchone()["n"]
        if not left:
            break
        time.sleep(0.1)
    pool.stop()
    t.join(5)
    with store.pool.connection() as conn:
        rows = conn.execute(
            "SELECT extract(epoch FROM started_at - created_at) * 1000 AS ms FROM jobs WHERE id = ANY(%s)",
            (ids,)).fetchall()
        conn.execute("DELETE FROM jobs WHERE queue=%s", (queue,))
    return sorted(float(r["ms"]) for r in rows)


def summary(label: str, ms: list[float]) -> str:
    p95 = ms[int(len(ms) * 0.95) - 1]
    return (f"{label:<22} n={len(ms)}  p50={statistics.median(ms):7.1f} ms  "
            f"p95={p95:7.1f} ms  max={ms[-1]:7.1f} ms")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--jobs", type=int, default=40)
    args = ap.parse_args()
    store = Store(cfg.database_url)
    store.migrate()
    print(f"pickup latency, idle workers, POLL_SECONDS={cfg.poll_seconds}")
    print(summary("LISTEN/NOTIFY + poll", run(store, True, args.jobs)))
    print(summary("poll only", run(store, False, args.jobs)))
    store.close()


if __name__ == "__main__":
    main()
