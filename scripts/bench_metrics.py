"""Measure what metrics cost: one aggregation pass over a burst of new history,
a /metrics render, and the Task health query, plus the BRIN index sizes.

Creates N succeeded jobs (3 history rows each) across 10 tasks in their own
queue, then times Store.aggregate_metrics (folding all 3N rows into the counters),
an idle pass, Store.render_metrics and Store.task_health(60).

Usage: DATABASE_URL=... python scripts/bench_metrics.py [N]    (use a scratch database)
"""
from __future__ import annotations

import os
import sys
import time
import uuid

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.config import cfg  # noqa: E402
from app.db import Store  # noqa: E402


def timed(fn):
    t = time.perf_counter()
    out = fn()
    return out, (time.perf_counter() - t) * 1000


def main() -> None:
    n = int(sys.argv[1]) if len(sys.argv) > 1 else 100_000
    store = Store(cfg.database_url)
    store.migrate()
    store.aggregate_metrics()             # start from a caught-up watermark
    q = "bench-met-" + uuid.uuid4().hex[:6]
    with store.pool.connection() as conn:
        conn.execute("""INSERT INTO jobs (task, payload, queue)
                        SELECT 'task_' || (g %% 10), jsonb_build_object('i', g), %s
                        FROM generate_series(1, %s) g""", (q, n))
        conn.execute("""UPDATE jobs SET status='running', started_at=now() - random() * interval '2 seconds',
                               attempts=1, locked_by='bench' WHERE queue=%s""", (q,))
        conn.execute("""UPDATE jobs SET status='succeeded', finished_at=now() WHERE queue=%s""", (q,))
        conn.execute("ANALYZE jobs; ANALYZE job_events")
    counted, ms = timed(store.aggregate_metrics)
    print(f"aggregate: folded {counted:,} new history rows ({n:,} jobs) in {ms:.0f} ms")
    counted, ms = timed(store.aggregate_metrics)
    print(f"aggregate, nothing new: {counted} rows in {ms:.1f} ms")
    text, ms = timed(store.render_metrics)
    print(f"render /metrics: {len(text.splitlines()):,} lines, {len(text):,} bytes in {ms:.0f} ms")
    h, ms = timed(lambda: store.task_health(60))
    print(f"task health (60 min window, {len(h['tasks'])} task rows): {ms:.0f} ms")
    with store.pool.connection() as conn:
        r = conn.execute("""SELECT pg_relation_size('job_events_txid_brin') AS a,
                                   pg_relation_size('job_events_at_brin') AS b,
                                   (SELECT count(*) FROM job_events) AS rows""").fetchone()
    print(f"BRIN indexes: txid {r['a'] / 1024:.0f} KB, at {r['b'] / 1024:.0f} KB "
          f"for {r['rows']:,} history rows")
    store.close()


if __name__ == "__main__":
    main()
