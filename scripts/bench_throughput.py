"""Measure drain throughput with and without the job history trigger.

Bulk-inserts N `echo` jobs on a fresh queue, then one 4-thread worker pool drains
them; the wall time until every job has succeeded gives jobs/s. Runs alternate
history ON and OFF (OFF = `ALTER TABLE jobs DISABLE TRIGGER jobs_history`, which is
table-wide, so only run this against a development database).

    python scripts/bench_throughput.py [--jobs 2000] [--rounds 3]
"""
from __future__ import annotations

import argparse
import contextlib
import io
import os
import statistics
import sys
import threading
import time
import uuid

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from app.config import cfg  # noqa: E402
from app.db import Store  # noqa: E402
from app.worker import WorkerPool  # noqa: E402


def drain(store: Store, n: int, history: bool) -> float:
    queue = "tput-" + uuid.uuid4().hex[:6]
    with store.pool.connection() as conn:
        conn.execute(f"ALTER TABLE jobs {'ENABLE' if history else 'DISABLE'} TRIGGER jobs_history")
        conn.execute("""INSERT INTO jobs (task, queue) SELECT 'echo', %s FROM generate_series(1, %s)""",
                     (queue, n))
    pool = WorkerPool(store, 4, [queue], listen=False, poll_seconds=0.05)
    t0 = time.perf_counter()
    with contextlib.redirect_stdout(io.StringIO()):    # silence per-job log lines
        th = threading.Thread(target=pool.run, daemon=True)
        th.start()
        while True:
            with store.pool.connection() as conn:
                left = conn.execute("SELECT count(*) AS n FROM jobs WHERE queue=%s AND status<>'succeeded'",
                                    (queue,)).fetchone()["n"]
            if left == 0:
                break
            time.sleep(0.02)
        elapsed = time.perf_counter() - t0
        pool.stop()
        th.join(5)
    with store.pool.connection() as conn:
        conn.execute("DELETE FROM jobs WHERE queue=%s", (queue,))
    return n / elapsed


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--jobs", type=int, default=2000)
    ap.add_argument("--rounds", type=int, default=3)
    a = ap.parse_args()
    store = Store(cfg.database_url)
    store.migrate()
    res: dict[bool, list[float]] = {True: [], False: []}
    try:
        for _ in range(a.rounds):
            for history in (True, False):
                res[history].append(drain(store, a.jobs, history))
    finally:
        with store.pool.connection() as conn:
            conn.execute("ALTER TABLE jobs ENABLE TRIGGER jobs_history")
        store.close()
    for history in (True, False):
        r = res[history]
        print(f"history {'on ' if history else 'off'}: median {statistics.median(r):.0f} jobs/s "
              f"(runs: {', '.join(f'{x:.0f}' for x in r)})")


if __name__ == "__main__":
    main()
