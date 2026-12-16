"""Measure how fast retention deletes old finished jobs (and their history).

Creates N succeeded jobs in their own queue, each with the usual 3 history rows
(enqueued, started, succeeded), ages them past the policy, then runs
Store.purge in batches and reports rows/s and the table sizes before and after.

Usage: DATABASE_URL=... python scripts/bench_retention.py [N] [batch_size]
Use a scratch database: the purge deletes ANY succeeded job older than 1 hour.
"""
from __future__ import annotations

import os
import sys
import time
import uuid

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.config import cfg  # noqa: E402
from app.db import Store  # noqa: E402


def sizes(store: Store) -> dict:
    return store.retention_preview()["storage"]


def main() -> None:
    n = int(sys.argv[1]) if len(sys.argv) > 1 else 100_000
    batch = int(sys.argv[2]) if len(sys.argv) > 2 else cfg.retention_batch_size
    store = Store(cfg.database_url)
    store.migrate()
    q = "bench-ret-" + uuid.uuid4().hex[:6]
    t = time.perf_counter()
    with store.pool.connection() as conn:
        conn.execute("""INSERT INTO jobs (task, payload, queue)
                        SELECT 'echo', jsonb_build_object('i', g), %s
                        FROM generate_series(1, %s) g""", (q, n))
        # Two status changes per job -> the history trigger writes started + succeeded.
        conn.execute("""UPDATE jobs SET status='running', started_at=now(), attempts=1,
                               locked_by='bench' WHERE queue=%s""", (q,))
        conn.execute("""UPDATE jobs SET status='succeeded', result='{"ok":true}',
                               finished_at=now() - interval '2 hours',
                               updated_at=now() - interval '2 hours' WHERE queue=%s""", (q,))
    print(f"setup: {n:,} succeeded jobs with history in {time.perf_counter() - t:.1f}s")
    with store.pool.connection() as conn:
        conn.execute("ANALYZE jobs; ANALYZE job_events")
    before = sizes(store)
    policy = {"succeeded_hours": 1, "dead_hours": 0, "cancelled_hours": 0}
    t = time.perf_counter()
    deleted = 0
    while True:
        out = store.purge(policy, batch_size=batch, max_batches=1_000_000, record=False)
        deleted += out["succeeded"]
        if out["succeeded"] == 0:
            break
    dt = time.perf_counter() - t
    after = sizes(store)
    mb = lambda b: f"{b / 1048576:.1f} MB"  # noqa: E731
    print(f"purge: deleted {deleted:,} jobs (+ {deleted * 3:,} history rows) in {dt:.2f}s "
          f"= {deleted / dt:,.0f} jobs/s, batch_size {batch}")
    print(f"jobs table {mb(before['jobs_bytes'])} -> {mb(after['jobs_bytes'])}, "
          f"history {mb(before['history_bytes'])} -> {mb(after['history_bytes'])} "
          "(Postgres reuses freed space for new rows; VACUUM FULL returns it to the OS)")
    store.close()


if __name__ == "__main__":
    main()
