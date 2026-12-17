"""Cancellation: waiting jobs are cancelled at once and never run; running jobs are
asked to stop and their handler finds out through the heartbeat; workflows and bulk
filters cancel many jobs at once; and nothing cancelled is ever retried by itself."""
import threading
import time
import uuid

import psycopg
import pytest
from fastapi.testclient import TestClient

from app import api
from app.auth import Auth
from app.client import Client, cancel, enqueue
from app.config import cfg
from app.tasks import TASKS, cancel_requested, raise_if_cancelled, task
from app.worker import WorkerPool

ADMIN = "admin-" + "c" * 20
READ = "read-" + "c" * 20
H_ADMIN = {"Authorization": f"Bearer {ADMIN}"}
H_READ = {"Authorization": f"Bearer {READ}"}


def kinds(store, job_id):
    return [e["kind"] for e in store.job_events(job_id)]


def wait_for(fn, timeout=8.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        v = fn()
        if v:
            return v
        time.sleep(0.03)
    return fn()


# ── waiting jobs ──────────────────────────────────────────────────────────
def test_cancel_pending_job_never_runs(store, q):
    job = store.enqueue("echo", {"x": 1}, queue=q)
    outcome, row = store.cancel(job["id"], "wrong payload")
    assert outcome == "cancelled"
    assert row["status"] == "cancelled" and row["finished_at"] is not None
    assert row["cancel_reason"] == "wrong payload"
    assert row["last_error"] == "cancelled: wrong payload"
    assert store.claim("w", [q]) is None                     # nothing left to claim
    assert kinds(store, job["id"]) == ["enqueued", "cancelled"]
    ev = store.job_events(job["id"])[-1]
    assert ev["error"] == "cancelled: wrong payload"


def test_cancel_delayed_and_retry_waiting_jobs(store, q):
    later = store.enqueue("echo", {}, queue=q, delay_seconds=3600)
    assert store.cancel(later["id"])[0] == "cancelled"
    # A job waiting for its next retry (failed once, scheduled later) is cancellable too.
    j = store.enqueue("echo", {}, queue=q, max_retries=3)
    store.claim("w", [q])
    store.fail(j["id"], "boom", 3600, worker_id="w")
    assert store.get_job(j["id"])["status"] == "pending"
    assert store.cancel(j["id"])[0] == "cancelled"
    assert store.get_job(j["id"])["status"] == "cancelled"


def test_cancel_finished_or_missing_job_changes_nothing(store, q):
    j = store.enqueue("echo", {}, queue=q)
    store.claim("w", [q])
    store.complete(j["id"], {"ok": 1}, worker_id="w")
    outcome, row = store.cancel(j["id"])
    assert outcome == "finished" and row["status"] == "succeeded"
    assert store.get_job(j["id"])["status"] == "succeeded"
    assert store.cancel(10**12)[0] == "not_found"


def test_retry_brings_a_cancelled_job_back(store, q):
    j = store.enqueue("echo", {}, queue=q)
    store.cancel(j["id"], "oops")
    row = store.retry(j["id"])
    assert row["status"] == "pending" and row["cancel_requested_at"] is None
    assert row["cancel_reason"] is None
    assert store.claim("w", [q])["id"] == j["id"]


# ── running jobs (store level) ────────────────────────────────────────────
def test_running_job_gets_cancel_request_then_ends_cancelled_without_retry(store, q):
    j = store.enqueue("slow", {}, queue=q, max_retries=5)
    store.claim("w", [q])
    assert store.beat(j["id"], "w") == "ok"
    outcome, row = store.cancel(j["id"], "user clicked stop")
    assert outcome == "cancel_requested" and row["status"] == "running"
    assert store.cancel(j["id"])[0] == "cancel_requested"        # idempotent
    assert store.beat(j["id"], "w") == "cancel"
    assert store.heartbeat(j["id"], "w") is True                  # still owns the lease
    row = store.fail(j["id"], "JobCancelled: stop", 0, worker_id="w")
    assert row["status"] == "cancelled"                           # not 'pending': no retry
    assert "user clicked stop" in row["last_error"]
    assert kinds(store, j["id"]) == ["enqueued", "started", "cancel_requested", "cancelled"]
    cancelled = store.job_events(j["id"])[-1]
    assert cancelled["duration_ms"] is not None                   # the run's time is kept


def test_running_job_that_finishes_anyway_is_succeeded(store, q):
    j = store.enqueue("echo", {}, queue=q)
    store.claim("w", [q])
    store.cancel(j["id"])
    row = store.complete(j["id"], {"done": True}, worker_id="w")
    assert row["status"] == "succeeded"                           # the work was done
    assert row["cancel_requested_at"] is not None                 # but we remember the ask


def test_crashed_worker_with_cancel_request_is_cancelled_not_requeued(store, q):
    j = store.enqueue("slow", {}, queue=q, max_retries=5)
    store.claim("w-dead", [q])
    store.cancel(j["id"])
    time.sleep(0.05)
    store.requeue_stale(stale_seconds=0, backoff_seconds=0)
    row = store.get_job(j["id"])
    assert row["status"] == "cancelled"
    assert "heartbeat" in row["last_error"]


# ── running jobs (real worker pool) ───────────────────────────────────────
@task("test_cancel_loop")
def _cancel_loop(payload, job):
    for _ in range(400):                       # up to 20 s
        raise_if_cancelled()
        time.sleep(0.05)
    return {"finished": True}


@task("test_cancel_ignores")
def _cancel_ignores(payload, job):
    deadline = time.monotonic() + 8
    while not cancel_requested() and time.monotonic() < deadline:
        time.sleep(0.02)
    return {"saw_cancel": cancel_requested()}


@pytest.fixture
def pool(store, q, monkeypatch):
    monkeypatch.setitem(cfg.__dict__, "heartbeat_seconds", 0.1)   # frozen dataclass
    p = WorkerPool(store, 2, [q], listen=False, poll_seconds=0.05)
    t = threading.Thread(target=p.run, daemon=True)
    t.start()
    yield p
    p.stop()
    t.join(timeout=5)


def test_worker_stops_a_cancelled_task_quickly(store, q, pool):
    j = store.enqueue("test_cancel_loop", {}, queue=q, max_retries=3)
    assert wait_for(lambda: store.get_job(j["id"])["status"] == "running")
    t0 = time.monotonic()
    assert store.cancel(j["id"], "too slow")[0] == "cancel_requested"
    assert wait_for(lambda: store.get_job(j["id"])["status"] == "cancelled")
    assert time.monotonic() - t0 < 3
    row = store.get_job(j["id"])
    assert row["attempts"] == 1                                    # never retried
    assert "too slow" in row["last_error"]


def test_task_that_returns_after_cancel_is_succeeded(store, q, pool):
    j = store.enqueue("test_cancel_ignores", {}, queue=q)
    assert wait_for(lambda: store.get_job(j["id"])["status"] == "running")
    store.cancel(j["id"])
    assert wait_for(lambda: store.get_job(j["id"])["status"] == "succeeded")
    assert store.get_job(j["id"])["result"] == {"saw_cancel": True}


def test_cancel_helpers_are_false_outside_a_worker():
    assert cancel_requested() is False
    raise_if_cancelled()                     # no-op
    assert "test_cancel_loop" in TASKS


# ── workflows ─────────────────────────────────────────────────────────────
def _steps(store, wf_id):
    return {s["step_name"]: s for s in store.get_workflow(wf_id)["steps"]}


def test_cancel_workflow(store, q):
    wf = store.submit_workflow("wf-cancel", [
        {"step": "a", "task": "echo", "queue": q},
        {"step": "b", "task": "echo", "queue": q},
        {"step": "c", "task": "echo", "queue": q, "depends_on": ["a", "b"]},
    ])
    running = store.claim("w", [q])                  # one of a/b is running
    outcome, out = store.cancel_workflow(wf["id"], "abandoned")
    assert outcome == "cancelled" and out["status"] == "cancelled"
    assert out["cancel"] == {"cancelled": 2, "cancel_requested": 1}
    s = _steps(store, wf["id"])
    other = "b" if running["step_name"] == "a" else "a"
    assert s[other]["status"] == "cancelled" and s["c"]["status"] == "cancelled"
    assert s[running["step_name"]]["status"] == "running"
    # The running step finishing afterwards does not revive or "succeed" the workflow.
    store.complete(running["id"], {}, worker_id="w")
    assert store.get_workflow(wf["id"])["status"] == "cancelled"
    assert store.cancel_workflow(wf["id"])[0] == "finished"
    assert store.cancel_workflow(uuid.uuid4())[0] == "not_found"


def test_cancelled_workflow_stays_cancelled_when_a_step_dies(store, q):
    wf = store.submit_workflow("wf-cancel-dead", [{"step": "a", "task": "echo", "queue": q}])
    job = store.claim("w", [q])
    store.cancel_workflow(wf["id"])
    store.fail(job["id"], "boom", 0, worker_id="w")
    assert store.get_job(job["id"])["status"] == "cancelled"
    assert store.get_workflow(wf["id"])["status"] == "cancelled"


def test_single_workflow_step_cannot_be_cancelled_alone(store, q):
    wf = store.submit_workflow("wf-step", [{"step": "a", "task": "echo", "queue": q}])
    step = _steps(store, wf["id"])["a"]
    assert store.cancel(step["id"])[0] == "workflow_step"
    assert store.get_job(step["id"])["status"] == "pending"


def test_retention_deletes_old_cancelled_workflows(store, q):
    wf = store.submit_workflow("wf-old", [{"step": "a", "task": "echo", "queue": q}])
    store.cancel_workflow(wf["id"])
    with store.pool.connection() as conn:
        conn.execute("UPDATE jobs SET finished_at = now() - interval '9 days', "
                     "updated_at = now() - interval '9 days' WHERE workflow_id = %s", (wf["id"],))
    store.purge({"succeeded_hours": 0, "dead_hours": 0, "cancelled_hours": 24}, record=False)
    assert store.get_workflow(wf["id"]) is None


# ── bulk ──────────────────────────────────────────────────────────────────
def test_bulk_cancel_by_task_and_queue(store, q):
    other_q = q + "-other"
    keep_running = store.enqueue("send_email", {}, queue=q)
    store.claim("w", [q])
    for _ in range(5):
        store.enqueue("send_email", {}, queue=q)
    store.enqueue("send_email", {}, queue=other_q)       # other queue: untouched
    store.enqueue("resize", {}, queue=q)                 # other task: untouched
    assert store.cancel_matching(task="send_email", queue=q, dry_run=True) == {"matched": 5}
    out = store.cancel_matching(task="send_email", queue=q, reason="bad template")
    assert out == {"cancelled": 5, "more": False}
    assert store.get_job(keep_running["id"])["status"] == "running"
    left = {(j["task"], j["queue"], j["status"]) for j in store.list_jobs(100, queue=q)}
    assert ("resize", q, "pending") in left
    assert len(store.list_jobs(100, status="pending", queue=other_q)) == 1
    assert all(j["last_error"] == "cancelled: bad template"
               for j in store.list_jobs(100, status="cancelled", queue=q))


def test_bulk_cancel_limit_reports_more(store, q):
    for _ in range(4):
        store.enqueue("echo", {}, queue=q)
    assert store.cancel_matching(queue=q, limit=3) == {"cancelled": 3, "more": True}
    assert store.cancel_matching(queue=q) == {"cancelled": 1, "more": False}


def test_bulk_cancel_skips_workflow_steps(store, q):
    wf = store.submit_workflow("wf-bulk", [{"step": "a", "task": "echo", "queue": q}])
    assert store.cancel_matching(queue=q)["cancelled"] == 0
    assert _steps(store, wf["id"])["a"]["status"] == "pending"


# ── transactional cancel from user code ───────────────────────────────────
def test_cancel_rolls_back_with_the_callers_transaction(store, q):
    conninfo = cfg.database_url.replace("postgres://", "postgresql://", 1)
    j = store.enqueue("echo", {}, queue=q)
    with pytest.raises(RuntimeError):
        with psycopg.connect(conninfo) as conn:
            assert cancel(conn, j["id"], reason="account deleted") == "cancelled"
            raise RuntimeError("the rest of the request failed")
    assert store.get_job(j["id"])["status"] == "pending"          # rolled back together
    with psycopg.connect(conninfo) as conn:
        cancel(conn, j["id"])
    assert store.get_job(j["id"])["status"] == "cancelled"
    assert Client(cfg.database_url).cancel(j["id"]) == "finished"


def test_client_cancel_refuses_workflow_steps(store, q):
    wf = store.submit_workflow("wf-client", [{"step": "a", "task": "echo", "queue": q}])
    step = _steps(store, wf["id"])["a"]
    with pytest.raises(ValueError, match="workflow"):
        Client(cfg.database_url).cancel(step["id"])
    with psycopg.connect(cfg.database_url.replace("postgres://", "postgresql://", 1)) as conn:
        assert enqueue(conn, "echo", {}, queue=q)["status"] == "pending"


# ── HTTP API ──────────────────────────────────────────────────────────────
@pytest.fixture(scope="module")
def raw_client():
    with TestClient(api.app) as c:
        yield c


@pytest.fixture
def client(raw_client, monkeypatch):
    monkeypatch.setattr(api, "AUTH", Auth((ADMIN,), (READ,)))
    return raw_client


def test_api_cancel_job(client, store, q):
    j = store.enqueue("echo", {}, queue=q)
    assert client.post(f"/jobs/{j['id']}/cancel", headers=H_READ).status_code == 403
    assert client.post(f"/jobs/{j['id']}/cancel").status_code == 401
    r = client.post(f"/jobs/{j['id']}/cancel", json={"reason": "dup"}, headers=H_ADMIN)
    assert r.status_code == 200
    assert r.json()["outcome"] == "cancelled" and r.json()["job"]["cancel_reason"] == "dup"
    r = client.post(f"/jobs/{j['id']}/cancel", headers=H_ADMIN)      # no body is fine
    assert r.status_code == 409 and "finished" in r.json()["detail"]
    assert client.post("/jobs/999999999999/cancel", headers=H_ADMIN).status_code == 404


def test_api_cancel_running_job_is_202(client, store, q):
    j = store.enqueue("slow", {}, queue=q)
    store.claim("w", [q])
    r = client.post(f"/jobs/{j['id']}/cancel", headers=H_ADMIN)
    assert r.status_code == 202 and r.json()["outcome"] == "cancel_requested"
    store.fail(j["id"], "JobCancelled", 0, worker_id="w")


def test_api_cancel_workflow_and_step(client, store, q):
    wf = store.submit_workflow("wf-api", [{"step": "a", "task": "echo", "queue": q}])
    step = _steps(store, wf["id"])["a"]
    r = client.post(f"/jobs/{step['id']}/cancel", headers=H_ADMIN)
    assert r.status_code == 409 and f"/workflows/{wf['id']}/cancel" in r.json()["detail"]
    r = client.post(f"/workflows/{wf['id']}/cancel", json={"reason": "x"}, headers=H_ADMIN)
    assert r.status_code == 200 and r.json()["status"] == "cancelled"
    assert client.post(f"/workflows/{wf['id']}/cancel", headers=H_ADMIN).status_code == 409
    assert client.post(f"/workflows/{uuid.uuid4()}/cancel", headers=H_ADMIN).status_code == 404
    assert client.post("/workflows/not-a-uuid/cancel", headers=H_ADMIN).status_code == 422


def test_api_bulk_cancel(client, store, q):
    for _ in range(3):
        store.enqueue("echo", {}, queue=q)
    assert client.post("/jobs/cancel", json={}, headers=H_ADMIN).status_code == 400
    assert client.post("/jobs/cancel", json={"queue": q}, headers=H_READ).status_code == 403
    r = client.post("/jobs/cancel", json={"queue": q, "dry_run": True}, headers=H_ADMIN)
    assert r.json() == {"matched": 3}
    r = client.post("/jobs/cancel", json={"queue": q, "reason": "drain"}, headers=H_ADMIN)
    assert r.status_code == 200 and r.json() == {"cancelled": 3, "more": False}
    assert client.post("/jobs/cancel", json={"queue": q, "limit": 0},
                       headers=H_ADMIN).status_code == 422


def test_bulk_cancel_racing_workers_never_runs_a_cancelled_job(store, q, pool):
    """Workers drain the queue while a bulk cancel runs. Every job must end either
    cancelled without ever starting, or started and succeeded: never both."""
    ids = [store.enqueue("echo", {"i": i}, queue=q)["id"] for i in range(300)]
    out = store.cancel_matching(queue=q)
    assert wait_for(lambda: not store.list_jobs(1, status="pending", queue=q)
                    and not store.list_jobs(1, status="running", queue=q))
    cancelled = ran = 0
    for i in ids:
        k = kinds(store, i)
        if store.get_job(i)["status"] == "cancelled":
            assert "started" not in k, k
            cancelled += 1
        else:
            assert k == ["enqueued", "started", "succeeded"], k
            ran += 1
    print(f"race: {cancelled} cancelled, {ran} ran")
    assert cancelled == out["cancelled"] and cancelled + ran == 300
