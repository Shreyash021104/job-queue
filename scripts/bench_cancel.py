"""How long does bulk cancel take? Inserts N pending jobs on a private queue, then
times POST /jobs/cancel's store call (dry run first, then the real cancel).

    python scripts/bench_cancel.py 100000
"""
from __future__ import annotations

import os
import sys
import time
import uuid

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.config import cfg  # noqa: E402
from app.db import Store  # noqa: E402


def main(n: int) -> None:
    store = Store(cfg.database_url)
    store.migrate()
    q = "bench-cancel-" + uuid.uuid4().hex[:6]
    with store.pool.connection() as conn:
        conn.execute("""INSERT INTO jobs (task, queue, scheduled_at)
                        SELECT 'echo', %s, now() + interval '1 hour'
                        FROM generate_series(1, %s)""", (q, n))
    t0 = time.perf_counter()
    matched = store.cancel_matching(queue=q, dry_run=True)["matched"]
    t1 = time.perf_counter()
    out = store.cancel_matching(queue=q)
    t2 = time.perf_counter()
    print(f"{n} pending jobs: dry run counted {matched} in {(t1 - t0) * 1000:.0f} ms; "
          f"cancelled {out['cancelled']} in {t2 - t1:.2f} s "
          f"({out['cancelled'] / (t2 - t1):,.0f} jobs/s, batches of 1000)")
    with store.pool.connection() as conn:     # clean up
        conn.execute("DELETE FROM jobs WHERE queue = %s", (q,))
    store.close()


if __name__ == "__main__":
    main(int(sys.argv[1]) if len(sys.argv) > 1 else 100_000)
