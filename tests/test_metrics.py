"""Metrics: Prometheus counters that count every history row exactly once (even
when transactions commit out of order), never go down when retention deletes
jobs, a valid text exposition, and the dashboard's task health summary."""
import re
import threading

import psycopg
import pytest
from fastapi.testclient import TestClient

from app import api
from app.auth import Auth
from app.client import enqueue
from app.config import cfg

CONNINFO = cfg.database_url.replace("postgres://", "postgresql://", 1)
READ = "read-" + "m" * 20
ADMIN = "admin-" + "m" * 20


@pytest.fixture(scope="module")
def raw_client():
    with TestClient(api.app) as c:
        yield c


@pytest.fixture
def client(raw_client, monkeypatch):
    monkeypatch.setattr(api, "AUTH", Auth((ADMIN,), (READ,)))
    return raw_client


@pytest.fixture
def task(q):
    """A task name unique to this test, so the shared counters stay readable."""
    return "m_" + q.replace("-", "_")


def counters(store, task):
    with store.pool.connection() as conn:
        return {r["kind"]: r["n"] for r in conn.execute(
            "SELECT kind, n FROM job_counters WHERE task = %s", (task,)).fetchall()}


def run(store, q, task, ok=True, max_retries=0):
    job = store.enqueue(task, {}, queue=q, max_retries=max_retries)
    store.claim("w", [q])
    if ok:
        store.complete(job["id"], {}, worker_id="w")
    else:
        store.fail(job["id"], "boom", 0, worker_id="w")
    return job["id"]


def sample(text, name, **labels):
    """The value of one sample line in a Prometheus exposition."""
    want = ",".join(f'{k}="{v}"' for k, v in labels.items())
    for line in text.splitlines():
        if line.startswith(name + "{" + want + "}") or (not labels and line.startswith(name + " ")):
            return float(line.rsplit(" ", 1)[1])
    return None


def test_counters_count_each_run_once(store, q, task):
    run(store, q, task)
    run(store, q, task, ok=False)
    store.aggregate_metrics()
    c = counters(store, task)
    assert c == {"enqueued": 2, "started": 2, "succeeded": 1, "dead": 1}
    store.aggregate_metrics()
    assert counters(store, task) == c          # a second pass adds nothing


def test_out_of_order_commit_is_counted_exactly_once(store, q, task):
    """The reason for the transaction watermark: a slow transaction that enqueues
    before a fast one but commits after it must still be counted, once."""
    slow = psycopg.connect(CONNINFO)
    try:
        enqueue(slow, task, {}, queue=q)             # history row written, not committed
        store.enqueue(task, {}, queue=q)             # a later job, committed at once
        store.aggregate_metrics()
        # The slow transaction is still open, so nothing at or above it is final yet.
        assert counters(store, task).get("enqueued", 0) == 0
        slow.commit()
    finally:
        slow.close()
    store.aggregate_metrics()
    assert counters(store, task)["enqueued"] == 2
    store.aggregate_metrics()
    assert counters(store, task)["enqueued"] == 2


def test_rolled_back_jobs_are_not_counted(store, q, task):
    with pytest.raises(RuntimeError):
        with psycopg.connect(CONNINFO) as conn:
            enqueue(conn, task, {}, queue=q)
            raise RuntimeError("app error")
    store.enqueue(task, {}, queue=q)
    store.aggregate_metrics()
    assert counters(store, task)["enqueued"] == 1


def test_counters_survive_retention(store, q, task):
    jid = run(store, q, task)
    store.aggregate_metrics()
    with store.pool.connection() as conn:
        conn.execute("UPDATE jobs SET finished_at = now() - interval '400 days' WHERE id = %s", (jid,))
    store.purge({"succeeded_hours": 1, "dead_hours": 0, "cancelled_hours": 0}, record=False)
    assert store.get_job(jid) is None
    store.aggregate_metrics()
    assert counters(store, task)["succeeded"] == 1   # did not drop to 0


def test_a_second_aggregator_skips_instead_of_double_counting(store, q, task):
    store.enqueue(task, {}, queue=q)
    with psycopg.connect(CONNINFO) as other:
        other.execute("SELECT 1 FROM metrics_state WHERE id = 1 FOR UPDATE")
        assert store.aggregate_metrics() is None     # busy: skip this pass
    store.aggregate_metrics()
    assert counters(store, task)["enqueued"] == 1


def test_concurrent_aggregators_count_once(store, q, task):
    for _ in range(20):
        store.enqueue(task, {}, queue=q)
    threads = [threading.Thread(target=store.aggregate_metrics) for _ in range(6)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    store.aggregate_metrics()
    assert counters(store, task)["enqueued"] == 20


def test_histogram_is_cumulative(store, q, task):
    ids = [run(store, q, task) for _ in range(3)]
    with store.pool.connection() as conn:   # give the three runs known durations
        for jid, ms in zip(ids, (3, 200, 7000)):
            conn.execute("UPDATE job_events SET duration_ms = %s WHERE job_id = %s "
                         "AND kind = 'succeeded'", (ms, jid))
    text = store.render_metrics()
    h = "qforge_job_run_duration_seconds"
    assert sample(text, h + "_bucket", task=task, queue=q, le="0.005") == 1
    assert sample(text, h + "_bucket", task=task, queue=q, le="0.25") == 2
    assert sample(text, h + "_bucket", task=task, queue=q, le="5") == 2
    assert sample(text, h + "_bucket", task=task, queue=q, le="10") == 3
    assert sample(text, h + "_bucket", task=task, queue=q, le="+Inf") == 3
    assert sample(text, h + "_count", task=task, queue=q) == 3
    assert sample(text, h + "_sum", task=task, queue=q) == pytest.approx(7.203)


def test_gauges_show_backlog_and_wait(store, q, task):
    store.enqueue(task, {}, queue=q)
    store.enqueue(task, {}, queue=q, delay_seconds=3600)   # not due: not in the depth
    with store.pool.connection() as conn:
        conn.execute("UPDATE jobs SET scheduled_at = now() - interval '90 seconds' "
                     "WHERE queue = %s AND scheduled_at <= now()", (q,))
    text = store.render_metrics()
    assert sample(text, "qforge_queue_depth", queue=q) == 1
    assert 89 < sample(text, "qforge_oldest_pending_age_seconds", queue=q) < 200
    assert sample(text, "qforge_jobs", queue=q, status="pending") == 2


SAMPLE_LINE = re.compile(
    r'^[a-zA-Z_:][a-zA-Z0-9_:]*(\{([a-zA-Z_][a-zA-Z0-9_]*="([^"\\\n]|\\.)*",?)*\})? '
    r'(-?[0-9.e+-]+|\+Inf|NaN)$')


def test_exposition_format_is_valid(store, q):
    weird = 'odd "name"\\with\nnewline'
    store.enqueue(weird, {}, queue=q)
    text = store.render_metrics()
    assert text.endswith("\n")
    typed = set()
    for line in text.splitlines():
        if line.startswith("# TYPE "):
            typed.add(line.split()[2])
        elif not line.startswith("# HELP "):
            assert SAMPLE_LINE.match(line), line
            base = re.sub(r"(_bucket|_sum|_count)$", "", line.split("{")[0].split(" ")[0])
            assert base in typed or line.split("{")[0].split(" ")[0] in typed, line
    assert 'task="odd \\"name\\"\\\\with\\nnewline"' in text


def test_metrics_endpoint_needs_a_token(client, store, q, task):
    run(store, q, task)
    assert client.get("/metrics").status_code == 401
    r = client.get("/metrics", headers={"Authorization": f"Bearer {READ}"})
    assert r.status_code == 200
    assert r.headers["content-type"].startswith("text/plain; version=0.0.4")
    assert sample(r.text, "qforge_job_events_total", task=task, queue=q, event="succeeded") == 1


def test_task_health(client, store, q, task):
    run(store, q, task)
    run(store, q, task)
    run(store, q, task, ok=False, max_retries=1)   # one failed attempt, will retry
    store.enqueue(task, {}, queue=q)
    r = client.get("/api/metrics/tasks?minutes=15", headers={"Authorization": f"Bearer {READ}"})
    assert r.status_code == 200
    body = r.json()
    t = next(t for t in body["tasks"] if t["task"] == task)
    assert (t["enqueued"], t["started"], t["succeeded"], t["failed"], t["dead"]) == (4, 3, 2, 1, 0)
    assert t["failure_rate"] == pytest.approx(1 / 3, abs=1e-3)
    assert t["p50_ms"] is not None and t["p95_ms"] >= t["p50_ms"]
    assert t["last_failure_at"] is not None
    qrow = next(x for x in body["queues"] if x["queue"] == q)
    assert qrow["due"] >= 1
    for bad in ("0", "1441", "abc"):
        assert client.get(f"/api/metrics/tasks?minutes={bad}",
                          headers={"Authorization": f"Bearer {READ}"}).status_code == 422
    with pytest.raises(ValueError):
        store.task_health(0)
