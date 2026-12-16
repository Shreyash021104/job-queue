"""Retention: finished jobs (and their history) are deleted after a per-status
age, in bounded batches, without ever touching active jobs or breaking a
workflow that is still running."""
import pytest
from fastapi.testclient import TestClient

from app import api, monitor
from app.auth import Auth

ADMIN = "admin-" + "a" * 20
READ = "read-" + "r" * 20
H_ADMIN = {"Authorization": f"Bearer {ADMIN}"}
H_READ = {"Authorization": f"Bearer {READ}"}

# Explicit policies keep these tests from depending on (or changing) the stored one.
DAY = {"succeeded_hours": 24, "dead_hours": 24 * 30, "cancelled_hours": 24}


def age(store, job_ids, hours):
    """Pretend these jobs finished `hours` ago."""
    with store.pool.connection() as conn:
        conn.execute(
            """UPDATE jobs SET finished_at = now() - make_interval(hours => %s),
                              updated_at  = now() - make_interval(hours => %s)
               WHERE id = ANY(%s)""", (hours, hours, list(job_ids)))


def exists(store, job_id):
    return store.get_job(job_id) is not None


def finished(store, q, status="succeeded", task="echo"):
    job = store.enqueue(task, {}, queue=q, max_retries=0)
    store.claim("w", [q])
    if status == "succeeded":
        store.complete(job["id"], {"ok": 1}, worker_id="w")
    else:
        store.fail(job["id"], "boom", 0, worker_id="w")   # max_retries=0 -> dead
    return job["id"]


def test_old_succeeded_jobs_and_their_history_are_deleted(store, q):
    old, new = finished(store, q), finished(store, q)
    age(store, [old], 25)
    age(store, [new], 23)
    assert len(store.job_events(old)) == 3

    out = store.purge(DAY, record=False)

    assert out["succeeded"] >= 1
    assert not exists(store, old) and store.job_events(old) == []   # history cascades
    assert exists(store, new)


def test_each_status_has_its_own_window(store, q):
    ok, dead = finished(store, q), finished(store, q, status="dead")
    assert store.get_job(dead)["status"] == "dead"
    age(store, [ok, dead], 48)   # older than 1 day, younger than 30 days
    store.purge(DAY, record=False)
    assert not exists(store, ok)
    assert exists(store, dead)    # dead jobs are kept longer for debugging
    age(store, [dead], 24 * 31)
    store.purge(DAY, record=False)
    assert not exists(store, dead)


def test_zero_hours_keeps_forever(store, q):
    jid = finished(store, q)
    age(store, [jid], 24 * 365)
    store.purge({"succeeded_hours": 0, "dead_hours": 0, "cancelled_hours": 0}, record=False)
    assert exists(store, jid)


def test_active_jobs_are_never_deleted(store, q):
    pending = store.enqueue("echo", {}, queue=q)["id"]
    running = store.enqueue("echo", {}, queue=q)["id"]
    store.claim("w", [q])   # claims one of them
    age(store, [pending, running], 24 * 365)
    store.purge({"succeeded_hours": 1, "dead_hours": 1, "cancelled_hours": 1}, record=False)
    assert exists(store, pending) and exists(store, running)


def test_batches_are_bounded(store, q):
    ids = [finished(store, q) for _ in range(5)]
    age(store, ids, 24 * 400)   # older than anything else in the test database
    out = store.purge(DAY, batch_size=2, max_batches=1, record=False)
    assert out["succeeded"] == 2                # one batch of two, then stop
    assert sum(exists(store, i) for i in ids) == 3
    store.purge(DAY, batch_size=2, max_batches=10, record=False)
    assert not any(exists(store, i) for i in ids)


def test_running_workflow_keeps_its_finished_steps(store, q):
    """Correctness: a blocked step is unblocked by looking at which steps are
    'succeeded'. Deleting a succeeded step of a running workflow would strand it."""
    wf = store.submit_workflow("etl", [
        {"step": "extract", "task": "echo", "queue": q},
        {"step": "load", "task": "echo", "queue": q, "depends_on": ["extract"]},
    ])
    steps = {s["step_name"]: s["id"] for s in store.get_workflow(wf["id"])["steps"]}
    store.claim("w", [q])
    store.complete(steps["extract"], {}, worker_id="w")
    # Make "extract" look ancient while "load" is still pending.
    age(store, [steps["extract"]], 24 * 400)
    store.purge({"succeeded_hours": 1, "dead_hours": 1, "cancelled_hours": 1}, record=False)
    assert exists(store, steps["extract"])
    assert store.get_workflow(wf["id"])["status"] == "running"


def test_finished_workflow_is_deleted_as_a_whole(store, q):
    wf = store.submit_workflow("etl", [
        {"step": "a", "task": "echo", "queue": q},
        {"step": "b", "task": "echo", "queue": q, "depends_on": ["a"]},
    ])
    for _ in range(2):
        job = store.claim("w", [q])
        store.complete(job["id"], {}, worker_id="w")
    assert store.get_workflow(wf["id"])["status"] == "succeeded"
    ids = [s["id"] for s in store.get_workflow(wf["id"])["steps"]]

    store.purge(DAY, record=False)
    assert store.get_workflow(wf["id"]) is not None     # too young

    age(store, ids, 25)
    preview = store.retention_preview(DAY)["eligible"]
    assert preview["workflows"] >= 1 and preview["workflow_jobs"] >= 2
    out = store.purge(DAY, record=False)
    assert out["workflows"] >= 1 and out["workflow_jobs"] >= 2
    assert store.get_workflow(wf["id"]) is None
    assert not any(exists(store, i) for i in ids)


def test_failed_workflow_with_a_step_still_running_is_kept(store, q):
    wf = store.submit_workflow("fanout", [
        {"step": "a", "task": "echo", "queue": q, "max_retries": 0},
        {"step": "b", "task": "echo", "queue": q, "max_retries": 0},
    ])
    a = store.claim("w1", [q])
    b = store.claim("w2", [q])
    store.fail(a["id"], "boom", 0, worker_id="w1")   # workflow fails, b still running
    assert store.get_workflow(wf["id"])["status"] == "failed"
    age(store, [a["id"], b["id"]], 24 * 400)
    store.purge({"succeeded_hours": 1, "dead_hours": 1, "cancelled_hours": 1}, record=False)
    assert store.get_workflow(wf["id"]) is not None
    assert exists(store, b["id"])


def test_preview_counts_without_deleting(store, q):
    jid = finished(store, q)
    age(store, [jid], 24 * 400)
    p = store.retention_preview(DAY)
    assert p["eligible"]["succeeded"] >= 1
    assert p["storage"]["jobs_bytes"] > 0 and p["storage"]["history_bytes"] > 0
    assert "succeeded" in p["oldest_finished"]
    assert exists(store, jid)
    store.purge(DAY, record=False)


def test_policy_validation(store):
    with pytest.raises(ValueError):
        store.set_retention(succeeded_hours=-1)
    with pytest.raises(ValueError):
        store.set_retention(dead_hours=10**9)
    with pytest.raises(ValueError):
        store.set_retention(bogus_hours=1)
    with pytest.raises(ValueError):
        store.purge(DAY, batch_size=0)


@pytest.fixture
def restore_policy(store):
    before = store.get_retention()
    yield
    store.set_retention(enabled=before["enabled"], succeeded_hours=before["succeeded_hours"],
                        dead_hours=before["dead_hours"], cancelled_hours=before["cancelled_hours"])


def test_monitor_pass_respects_enabled_flag(store, q, restore_policy):
    jid = finished(store, q)
    age(store, [jid], 24 * 400)
    store.set_retention(enabled=False, succeeded_hours=24)
    assert monitor.purge_once(store) is None and exists(store, jid)
    store.set_retention(enabled=True)
    out = monitor.purge_once(store)
    assert out["succeeded"] >= 1 and not exists(store, jid)
    pol = store.get_retention()
    assert pol["last_run_at"] is not None and pol["last_deleted"]["succeeded"] >= 1
    assert pol["total_deleted"] >= 1


# ── HTTP API ──────────────────────────────────────────────────────────────
@pytest.fixture(scope="module")
def raw_client():
    with TestClient(api.app) as c:
        yield c


@pytest.fixture
def client(raw_client, monkeypatch, restore_policy):
    monkeypatch.setattr(api, "AUTH", Auth((ADMIN,), (READ,)))
    return raw_client


def test_api_read_and_change_policy(client, store, q):
    r = client.get("/api/retention", headers=H_READ)
    assert r.status_code == 200
    body = r.json()
    assert set(body) >= {"policy", "eligible", "storage", "oldest_finished"}

    new = {"enabled": True, "succeeded_hours": 12, "dead_hours": 48, "cancelled_hours": 0}
    assert client.put("/retention", json=new, headers=H_READ).status_code == 403
    r = client.put("/retention", json=new, headers=H_ADMIN)
    assert r.status_code == 200
    assert {k: r.json()["policy"][k] for k in new} == new

    bad = dict(new, dead_hours=-5)
    assert client.put("/retention", json=bad, headers=H_ADMIN).status_code == 422


def test_api_purge_now(client, store, q):
    jid = finished(store, q)
    age(store, [jid], 13)
    client.put("/retention", json={"enabled": False, "succeeded_hours": 12, "dead_hours": 48,
                                   "cancelled_hours": 12}, headers=H_ADMIN)
    assert client.post("/retention/run", headers=H_READ).status_code == 403
    r = client.post("/retention/run", headers=H_ADMIN)
    assert r.status_code == 200
    # "Purge now" works even when automatic cleanup is off.
    assert r.json()["deleted"]["succeeded"] >= 1
    assert client.get(f"/jobs/{jid}", headers=H_READ).status_code == 404
