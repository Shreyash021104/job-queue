"""Lease fencing: once the monitor requeues a job from a worker that missed its
heartbeats, that worker's late complete/fail must not touch the job, because a
different worker now owns it. Without this a slow-but-alive worker could steal
the job back and a third worker could run it at the same time."""
import time


def _requeue_from(store, q, owner):
    job = store.enqueue("slow", {}, queue=q, max_retries=3)
    first = store.claim(owner, [q])
    assert first["id"] == job["id"]
    time.sleep(0.05)
    store.requeue_stale(stale_seconds=0, backoff_seconds=0)
    second = store.claim("w-new", [q])
    assert second["id"] == job["id"] and second["locked_by"] == "w-new"
    return job["id"]


def test_late_fail_from_stale_worker_is_ignored(store, q):
    jid = _requeue_from(store, q, "w-zombie")
    assert store.fail(jid, "late error", 0, worker_id="w-zombie") is None
    row = store.get_job(jid)
    assert row["status"] == "running" and row["locked_by"] == "w-new"
    # Nobody else can grab it while the real owner is running it.
    assert store.claim("w-third", [q]) is None
    assert store.complete(jid, {"ok": True}, worker_id="w-new")["status"] == "succeeded"


def test_late_complete_from_stale_worker_is_ignored(store, q):
    jid = _requeue_from(store, q, "w-zombie")
    assert store.complete(jid, {"by": "zombie"}, worker_id="w-zombie") is None
    assert store.get_job(jid)["status"] == "running"
    done = store.complete(jid, {"by": "w-new"}, worker_id="w-new")
    assert done["result"] == {"by": "w-new"}


def test_heartbeat_reports_lost_lease(store, q):
    jid = _requeue_from(store, q, "w-zombie")
    assert store.heartbeat(jid, "w-zombie") is False
    assert store.heartbeat(jid, "w-new") is True
    store.complete(jid, {}, worker_id="w-new")


def test_owner_fail_still_retries(store, q):
    store.enqueue("flaky", {}, queue=q, max_retries=1)
    job = store.claim("w", [q])
    row = store.fail(job["id"], "boom", 0, worker_id="w")
    assert row["status"] == "pending" and row["retry_count"] == 1
