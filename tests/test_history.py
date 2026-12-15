"""Job history (job_events): every status change is recorded by a trigger, so
each attempt's worker, error, retry time and duration can be inspected later."""
import time

import psycopg
import pytest
from fastapi.testclient import TestClient

from app.api import app
from app.client import enqueue
from app.config import cfg


@pytest.fixture(scope="module")
def client():
    with TestClient(app) as c:
        yield c


def kinds(store, job_id):
    return [e["kind"] for e in store.job_events(job_id)]


def test_success_path_records_enqueue_start_and_success(store, q):
    job = store.enqueue("echo", {"x": 1}, queue=q)
    store.claim("w1", [q])
    time.sleep(0.02)
    store.complete(job["id"], {"ok": True}, worker_id="w1")
    ev = store.job_events(job["id"])
    assert [e["kind"] for e in ev] == ["enqueued", "started", "succeeded"]
    assert ev[0]["to_status"] == "pending" and ev[0]["from_status"] is None
    assert ev[1]["worker"] == "w1" and ev[1]["attempt"] == 1
    done = ev[2]
    assert done["worker"] == "w1" and done["duration_ms"] >= 15
    assert ev[0]["at"] <= ev[1]["at"] <= ev[2]["at"]


def test_every_failed_attempt_keeps_its_own_error(store, q):
    """The jobs row only holds the LAST error; history keeps all of them."""
    job = store.enqueue("flaky", {}, queue=q, max_retries=2)
    for n, err in enumerate(["timeout talking to smtp", "connection reset"], start=1):
        store.claim(f"w{n}", [q])
        row = store.fail(job["id"], err, 30, worker_id=f"w{n}")
        assert row["status"] == "pending"
        with store.pool.connection() as conn:   # make it claimable again now
            conn.execute("UPDATE jobs SET scheduled_at=now() WHERE id=%s", (job["id"],))
    store.claim("w3", [q])
    store.fail(job["id"], "still broken", 0, worker_id="w3")

    ev = store.job_events(job["id"])
    failed = [e for e in ev if e["kind"] == "failed"]
    assert [e["error"] for e in failed] == ["timeout talking to smtp", "connection reset"]
    assert [e["attempt"] for e in failed] == [1, 2]
    assert [e["worker"] for e in failed] == ["w1", "w2"]
    assert all(e["retry_at"] is not None for e in failed)
    assert ev[-1]["kind"] == "dead" and ev[-1]["error"] == "still broken"
    assert ev[-1]["worker"] == "w3" and ev[-1]["attempt"] == 3 and ev[-1]["retry_at"] is None


def test_manual_retry_and_crash_requeue_are_recorded(store, q):
    job = store.enqueue("fail_always", {}, queue=q, max_retries=1)
    store.claim("w1", [q])
    store.fail(job["id"], "boom", 0, worker_id="w1")
    store.claim("w1", [q])
    store.fail(job["id"], "boom", 0, worker_id="w1")
    assert store.retry(job["id"])["status"] == "pending"

    # Simulate a crash: claim, then let the heartbeat go stale.
    store.claim("w-crashed", [q])
    with store.pool.connection() as conn:
        conn.execute("UPDATE jobs SET heartbeat_at = now() - interval '1 hour' WHERE id=%s",
                     (job["id"],))
    assert store.requeue_stale(60, 0) >= 1
    ev = store.job_events(job["id"])
    assert [e["kind"] for e in ev] == ["enqueued", "started", "failed", "started", "dead",
                                       "retried", "started", "failed"]
    assert ev[-1]["worker"] == "w-crashed"
    assert "heartbeat timeout" in ev[-1]["error"]
    store.claim("w", [q])
    store.complete(job["id"], {}, worker_id="w")


def test_heartbeats_do_not_create_events(store, q):
    job = store.enqueue("echo", {}, queue=q)
    store.claim("w1", [q])
    for _ in range(5):
        assert store.heartbeat(job["id"], "w1")
    assert kinds(store, job["id"]) == ["enqueued", "started"]
    store.complete(job["id"], {}, worker_id="w1")


def test_workflow_steps_record_blocked_unblocked_and_cancelled(store, q):
    wf = store.submit_workflow("wf-hist", [
        {"step": "a", "task": "echo", "queue": q},
        {"step": "b", "task": "echo", "queue": q, "depends_on": ["a"], "max_retries": 0},
        {"step": "c", "task": "echo", "queue": q, "depends_on": ["b"]},
    ])
    steps = {s["step_name"]: s["id"] for s in store.get_workflow(wf["id"])["steps"]}
    store.claim("w", [q])
    store.complete(steps["a"], {}, worker_id="w")
    store.claim("w", [q])
    store.fail(steps["b"], "bad input", 0, worker_id="w")

    assert kinds(store, steps["a"]) == ["enqueued", "started", "succeeded"]
    assert kinds(store, steps["b"]) == ["enqueued", "unblocked", "started", "dead"]
    assert store.job_events(steps["b"])[0]["to_status"] == "blocked"
    assert kinds(store, steps["c"]) == ["enqueued", "cancelled"]


def test_transactional_enqueue_rollback_leaves_no_history(store, q):
    with pytest.raises(RuntimeError):
        with psycopg.connect(cfg.database_url.replace("postgres://", "postgresql://", 1)) as conn:
            job = enqueue(conn, "echo", {}, queue=q)
            raise RuntimeError("app failed after enqueue")
    with store.pool.connection() as conn:
        n = conn.execute("SELECT count(*) AS n FROM job_events WHERE job_id=%s",
                         (job["id"],)).fetchone()["n"]
    assert n == 0


def test_cron_jobs_have_history(store, q):
    name = "hist-" + q
    store.upsert_schedule(name, "@daily", "echo", queue=q)
    job = store.run_schedule_now(name)
    assert kinds(store, job["id"]) == ["enqueued"]
    store.delete_schedule(name)
    store.claim("w", [q])
    store.complete(job["id"], {}, worker_id="w")


def test_events_endpoint(client, store, q):
    job = store.enqueue("echo", {}, queue=q)
    store.claim("w9", [q])
    store.complete(job["id"], {"n": 1}, worker_id="w9")
    r = client.get(f"/jobs/{job['id']}/events")
    assert r.status_code == 200
    body = r.json()
    assert [e["kind"] for e in body] == ["enqueued", "started", "succeeded"]
    assert body[2]["worker"] == "w9" and isinstance(body[2]["duration_ms"], float)
    assert client.get(f"/jobs/{job['id']}/events", params={"limit": 1}).json()[0]["kind"] == "succeeded"
    assert client.get("/jobs/999999999/events").status_code == 404
    assert client.get(f"/jobs/{job['id']}/events", params={"limit": 0}).status_code == 422


def test_list_jobs_filters_by_task_and_queue(client, store, q):
    a = store.enqueue("echo", {}, queue=q)
    b = store.enqueue("add", {"a": 1, "b": 2}, queue=q)
    ids = {j["id"] for j in client.get("/api/jobs", params={"queue": q, "limit": 1000}).json()}
    assert ids == {a["id"], b["id"]}
    only = client.get("/api/jobs", params={"queue": q, "task": "add"}).json()
    assert [j["id"] for j in only] == [b["id"]]
    assert client.get("/api/jobs", params={"queue": q, "task": "add", "status": "dead"}).json() == []
    for j in (a, b):
        store.complete(j["id"], {})


def test_bad_workflow_id_is_422_not_500(client):
    assert client.get("/workflows/not-a-uuid").status_code == 422
    assert client.get("/workflows/00000000-0000-0000-0000-000000000000").status_code == 404


def test_dashboard_has_job_detail_drawer(client):
    html = client.get("/").text
    assert 'id="detail"' in html and "/events" in html and "#job/" in html
    assert 'id="f-task"' in html and 'id="f-open"' in html


def test_history_can_be_turned_off_per_session(store, q):
    """`qforge.history = 'off'` (per database, role or session) skips recording."""
    with psycopg.connect(cfg.database_url.replace("postgres://", "postgresql://", 1)) as conn:
        conn.execute("SET qforge.history = 'off'")
        job = enqueue(conn, "echo", {}, queue=q)
    assert kinds(store, job["id"]) == []
    store.claim("w", [q])                      # a pool connection: history is on
    store.complete(job["id"], {}, worker_id="w")
    assert kinds(store, job["id"]) == ["started", "succeeded"]
