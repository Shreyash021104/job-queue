"""Crash recovery: a running job whose worker stopped heartbeating is requeued."""
import time


def test_stale_running_job_is_requeued(store, q):
    job = store.enqueue("slow", {}, queue=q, max_retries=3)
    claimed = store.claim("w-doomed", [q])
    assert claimed["status"] == "running"

    # Simulate a crashed worker: it hasn't heartbeat. With stale_seconds=0 every
    # running job is considered stale immediately.
    time.sleep(0.05)
    n = store.requeue_stale(stale_seconds=0, backoff_seconds=0)
    assert n >= 1

    after = store.get_job(claimed["id"])
    assert after["status"] == "pending"          # back in the queue
    assert after["locked_by"] is None
    assert "heartbeat timeout" in after["last_error"]
    assert after["retry_count"] == 1             # counted as a failed attempt

    # It can now be claimed by another worker.
    reclaimed = store.claim("w-healthy", [q])
    assert reclaimed["id"] == claimed["id"]
    store.complete(reclaimed["id"], {"ok": True})


def test_healthy_running_job_is_not_requeued(store, q):
    job = store.enqueue("slow", {}, queue=q)
    claimed = store.claim("w", [q])
    store.heartbeat(claimed["id"], "w")           # fresh heartbeat
    # Large stale window → nothing requeued.
    assert store.requeue_stale(stale_seconds=3600, backoff_seconds=0) == 0
    assert store.get_job(claimed["id"])["status"] == "running"
    store.complete(claimed["id"], {})
