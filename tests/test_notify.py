"""LISTEN/NOTIFY wakeups: an idle worker picks up a new job right away instead of
waiting for its next poll. Polling is set to 30s here, so only a NOTIFY can make
these jobs run within the time limits below."""
import threading
import time

import psycopg
import pytest

from app.client import enqueue
from app.config import cfg
from app.worker import WorkerPool


@pytest.fixture
def pool_factory(store):
    pools = []

    def make(queues, listen=True):
        p = WorkerPool(store, 1, queues, listen=listen, poll_seconds=30)
        t = threading.Thread(target=p.run, daemon=True)
        t.start()
        pools.append((p, t))
        if listen:
            assert p.listening.wait(5), "listener never connected"
        time.sleep(0.3)               # let the worker run its first (empty) claim
        return p

    yield make
    for p, t in pools:
        p.stop()
        t.join(timeout=5)


def wait_status(store, job_id, status, timeout):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if store.get_job(job_id)["status"] == status:
            return True
        time.sleep(0.02)
    return False


def test_notify_wakes_idle_worker(store, q, pool_factory):
    pool_factory([q])
    job = store.enqueue("echo", {"n": 1}, queue=q)
    assert wait_status(store, job["id"], "succeeded", timeout=3)
    j = store.get_job(job["id"])
    assert (j["started_at"] - j["created_at"]).total_seconds() < 1


def test_without_notify_worker_waits_for_poll(store, q, pool_factory):
    pool_factory([q], listen=False)
    job = store.enqueue("echo", {}, queue=q)
    assert not wait_status(store, job["id"], "succeeded", timeout=1.5)
    with store.pool.connection() as conn:      # tidy up: don't leave it for others
        conn.execute("UPDATE jobs SET status='cancelled' WHERE id=%s", (job["id"],))


def test_notify_is_sent_on_commit_only(store, q, pool_factory):
    pool_factory([q])
    conninfo = cfg.database_url.replace("postgres://", "postgresql://", 1)
    with psycopg.connect(conninfo) as conn:
        job = enqueue(conn, "echo", {}, queue=q)
        time.sleep(0.5)
        assert store.get_job(job["id"]) is None       # invisible before commit
    # committed on leaving the block -> NOTIFY delivered -> runs promptly
    assert wait_status(store, job["id"], "succeeded", timeout=3)


def test_notify_for_other_queue_does_not_matter(store, q, pool_factory):
    pool_factory([q])
    other = store.enqueue("echo", {}, queue=q + "-other")
    mine = store.enqueue("echo", {}, queue=q)
    assert wait_status(store, mine["id"], "succeeded", timeout=3)
    assert store.get_job(other["id"])["status"] == "pending"   # not our queue
    with store.pool.connection() as conn:
        conn.execute("UPDATE jobs SET status='cancelled' WHERE id=%s", (other["id"],))
