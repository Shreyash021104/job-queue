"""Recurring (cron) schedules: firing, no duplicates across schedulers, missed-run
and overlap rules, pause/resume, code-declared schedules and the HTTP API."""
import threading
import uuid

import pytest
from fastapi.testclient import TestClient

from app.api import app
from app.tasks import PERIODIC, TASKS, task


@pytest.fixture
def name():
    return "sched-" + uuid.uuid4().hex[:8]


@pytest.fixture(autouse=True)
def _cleanup(store):
    yield
    with store.pool.connection() as conn:
        conn.execute("DELETE FROM schedules WHERE name LIKE 'sched-%%'")


def make_due(store, name, seconds_ago=1):
    with store.pool.connection() as conn:
        conn.execute("UPDATE schedules SET next_run_at = now() - make_interval(secs => %s) "
                     "WHERE name=%s", (seconds_ago, name))


def mine(results, name):
    return [r for r in results if r["name"] == name]


def test_due_schedule_enqueues_a_job_and_advances(store, name, q):
    s = store.upsert_schedule(name, "*/5 * * * *", "echo", {"x": 1}, queue=q)
    assert s["next_run_at"].minute % 5 == 0 and s["enabled"]
    assert mine(store.tick_schedules(), name) == []          # not due yet

    make_due(store, name)
    [r] = mine(store.tick_schedules(), name)
    job = store.get_job(r["job_id"])
    assert job["task"] == "echo" and job["payload"] == {"x": 1}
    assert job["queue"] == q and job["schedule_name"] == name

    after = store.get_schedule(name)
    assert after["last_job_id"] == job["id"] and after["last_job_status"] == "pending"
    assert after["next_run_at"] > after["last_run_at"]        # moved to the future
    assert mine(store.tick_schedules(), name) == []           # fires once per slot


def test_two_schedulers_never_double_enqueue(store, name, q):
    store.upsert_schedule(name, "* * * * *", "echo", queue=q, allow_overlap=True)
    make_due(store, name)
    results, barrier = [], threading.Barrier(8)

    def run():
        barrier.wait()
        results.extend(mine(store.tick_schedules(), name))

    threads = [threading.Thread(target=run) for _ in range(8)]
    [t.start() for t in threads]
    [t.join() for t in threads]
    assert len(results) == 1
    with store.pool.connection() as conn:
        n = conn.execute("SELECT count(*) AS n FROM jobs WHERE schedule_name=%s",
                         (name,)).fetchone()["n"]
    assert n == 1


def test_missed_run_beyond_lateness_is_skipped_not_fired(store, name, q):
    store.upsert_schedule(name, "* * * * *", "echo", queue=q)
    make_due(store, name, seconds_ago=3600)                   # monitor was down an hour
    [r] = mine(store.tick_schedules(max_lateness_seconds=600), name)
    assert r["job_id"] is None and "missed run" in r["skipped"]
    s = store.get_schedule(name)
    assert s["skipped_runs"] == 1 and s["last_job_id"] is None
    assert "late" in s["last_skip_reason"]


def test_late_within_limit_fires_exactly_once(store, name, q):
    store.upsert_schedule(name, "* * * * *", "echo", queue=q)
    make_due(store, name, seconds_ago=300)                    # 5 missed minutes
    assert len([r for r in mine(store.tick_schedules(), name) if r["job_id"]]) == 1
    assert mine(store.tick_schedules(), name) == []           # no backfill flood


def test_no_overlap_skips_while_previous_run_is_active(store, name, q):
    store.upsert_schedule(name, "* * * * *", "echo", queue=q)  # allow_overlap=False
    make_due(store, name)
    [first] = mine(store.tick_schedules(), name)
    store.claim("w", [q])                                      # previous run is running

    make_due(store, name)
    [second] = mine(store.tick_schedules(), name)
    assert second["job_id"] is None and "still running" in second["skipped"]

    store.complete(first["job_id"], {}, worker_id="w")
    make_due(store, name)
    [third] = mine(store.tick_schedules(), name)
    assert third["job_id"] is not None


def test_allow_overlap_fires_even_if_previous_is_pending(store, name, q):
    store.upsert_schedule(name, "* * * * *", "echo", queue=q, allow_overlap=True)
    make_due(store, name)
    store.tick_schedules()
    make_due(store, name)
    [r] = mine(store.tick_schedules(), name)
    assert r["job_id"] is not None


def test_pause_resume_and_paused_schedule_does_not_fire(store, name, q):
    store.upsert_schedule(name, "* * * * *", "echo", queue=q)
    assert store.set_schedule_enabled(name, False)["enabled"] is False
    make_due(store, name, seconds_ago=5)
    assert mine(store.tick_schedules(), name) == []
    resumed = store.set_schedule_enabled(name, True)
    # Resuming starts from the next slot, it doesn't replay what was missed.
    with store.pool.connection() as conn:
        now = conn.execute("SELECT now() AS n").fetchone()["n"]
    assert resumed["enabled"] and resumed["next_run_at"] > now
    assert store.set_schedule_enabled("sched-missing", True) is None


def test_upsert_keeps_timetable_unless_cron_changes(store, name, q):
    a = store.upsert_schedule(name, "0 3 * * *", "echo", queue=q)
    b = store.upsert_schedule(name, "0 3 * * *", "add", {"a": 1}, queue=q)
    assert b["next_run_at"] == a["next_run_at"] and b["task"] == "add"
    c = store.upsert_schedule(name, "30 4 * * *", "add", queue=q)
    assert c["next_run_at"].hour == 4 and c["next_run_at"].minute == 30


def test_run_now_does_not_touch_the_timetable(store, name, q):
    s = store.upsert_schedule(name, "0 3 * * *", "echo", queue=q)
    job = store.run_schedule_now(name)
    assert job["schedule_name"] == name and job["status"] == "pending"
    after = store.get_schedule(name)
    assert after["next_run_at"] == s["next_run_at"] and after["last_job_id"] == job["id"]
    assert store.run_schedule_now("sched-missing") is None


@pytest.mark.parametrize("kwargs,msg", [
    ({"cron": "nope"}, "invalid cron"),
    ({"cron": "* * * * *", "task": ""}, "task"),
    ({"cron": "* * * * *", "max_retries": -1}, "max_retries"),
])
def test_upsert_validation(store, name, kwargs, msg):
    args = {"cron": "* * * * *", "task": "echo", **kwargs}
    with pytest.raises(ValueError, match=msg):
        store.upsert_schedule(name, args.pop("cron"), args.pop("task"), **args)


def test_code_declared_schedule_syncs_and_keeps_pause(store, name, q):
    @task(name, cron="@hourly", queue=q, payload={"k": 1})
    def _h(payload, job):
        return payload

    try:
        store.sync_code_schedules({name: PERIODIC[name]})
        s = store.get_schedule(name)
        assert s["source"] == "code" and s["cron"] == "@hourly" and s["payload"] == {"k": 1}
        store.set_schedule_enabled(name, False)
        store.sync_code_schedules({name: PERIODIC[name]})      # a worker restarts
        assert store.get_schedule(name)["enabled"] is False     # pause survives
    finally:
        TASKS.pop(name, None)
        PERIODIC.pop(name, None)


def test_bad_cron_in_decorator_fails_at_import():
    with pytest.raises(ValueError, match="invalid cron"):
        task("sched-bad", cron="every day")


# ── HTTP API ──────────────────────────────────────────────────────────────
@pytest.fixture(scope="module")
def client():
    with TestClient(app) as c:
        yield c


def test_schedule_api_lifecycle(client, name, q):
    body = {"name": name, "cron": "*/10 * * * *", "task": "echo", "queue": q,
            "payload": {"hello": "world"}}
    r = client.post("/schedules", json=body)
    assert r.status_code == 201 and r.json()["next_run_at"]
    assert client.post("/schedules", json=body).status_code == 200      # upsert

    assert name in {s["name"] for s in client.get("/api/schedules").json()}
    assert client.get(f"/schedules/{name}").json()["cron"] == "*/10 * * * *"

    r = client.patch(f"/schedules/{name}", json={"enabled": False})
    assert r.status_code == 200 and r.json()["enabled"] is False

    r = client.post(f"/schedules/{name}/run")
    assert r.status_code == 201 and r.json()["schedule_name"] == name

    assert client.delete(f"/schedules/{name}").status_code == 204
    assert client.get(f"/schedules/{name}").status_code == 404
    assert client.delete(f"/schedules/{name}").status_code == 404
    assert client.post(f"/schedules/{name}/run").status_code == 404
    assert client.patch(f"/schedules/{name}", json={"enabled": True}).status_code == 404


def test_schedule_api_validation(client, name):
    r = client.post("/schedules", json={"name": name, "cron": "61 * * * *", "task": "echo"})
    assert r.status_code == 400 and "out of range" in r.json()["detail"]
    assert client.post("/schedules", json={"name": "", "cron": "* * * * *",
                                           "task": "echo"}).status_code == 422
    assert client.post("/schedules", json={"name": name, "cron": "* * * * *", "task": "echo",
                                           "max_retries": -1}).status_code == 422


def test_dashboard_has_schedules_panel(client):
    html = client.get("/").text
    assert 'id="schedules"' in html and "/api/schedules" in html and "Run now" in html
