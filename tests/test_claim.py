"""The core guarantee: SELECT ... FOR UPDATE SKIP LOCKED means no two workers
ever claim the same job, even hammering the table concurrently. Also verifies
priority and scheduled_at ordering."""
import threading

from app.db import backoff_delay  # noqa: F401 (imported to ensure module loads)


def test_concurrent_claim_never_double_processes(store, q):
    N = 60
    for i in range(N):
        store.enqueue("echo", {"i": i}, queue=q)

    claimed: list[int] = []
    lock = threading.Lock()

    def worker(wid):
        local = []
        while True:
            job = store.claim(f"w{wid}", [q])
            if job is None:
                break
            local.append(job["id"])
        with lock:
            claimed.extend(local)

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(10)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    # Every job claimed exactly once: no losses, no duplicates.
    assert len(claimed) == N
    assert len(set(claimed)) == N

    for jid in claimed:
        store.complete(jid, {"ok": True})


def test_priority_and_schedule_order(store, q):
    low = store.enqueue("echo", {}, queue=q, priority=0)["id"]
    high = store.enqueue("echo", {}, queue=q, priority=10)["id"]
    # Higher priority is claimed first.
    first = store.claim("w", [q])
    assert first["id"] == high
    second = store.claim("w", [q])
    assert second["id"] == low
    for jid in (low, high):
        store.complete(jid, {})


def test_delayed_job_not_claimable_yet(store, q):
    store.enqueue("echo", {}, queue=q, delay_seconds=60)
    # Scheduled 60s out → nothing claimable now.
    assert store.claim("w", [q]) is None
