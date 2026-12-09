"""HTTP API: dead-letter retry, status filter and input validation."""
import pytest
from fastapi.testclient import TestClient

from app.api import app


@pytest.fixture(scope="module")
def client():
    with TestClient(app) as c:
        yield c


def test_retry_dead_job_via_api(client, store, q):
    job = store.enqueue("fail_always", {}, queue=q, max_retries=0)
    store.claim("w", [q])
    assert store.fail(job["id"], "boom", 0, worker_id="w")["status"] == "dead"

    dead = client.get("/api/jobs", params={"status": "dead", "limit": 1000}).json()
    assert job["id"] in {j["id"] for j in dead}
    assert all(j["status"] == "dead" for j in dead)

    r = client.post(f"/jobs/{job['id']}/retry")
    assert r.status_code == 200
    body = r.json()
    assert body["status"] == "pending" and body["retry_count"] == 0
    assert body["last_error"] == "boom"          # kept for context
    # Now claimable again.
    assert store.claim("w2", [q])["id"] == job["id"]
    store.complete(job["id"], {}, worker_id="w2")


def test_retry_rejects_non_dead_and_missing(client, store, q):
    job = store.enqueue("echo", {}, queue=q)
    assert client.post(f"/jobs/{job['id']}/retry").status_code == 409
    assert client.post("/jobs/999999999/retry").status_code == 404
    store.complete(job["id"], {})


def test_retry_rejects_workflow_step(client, store):
    wf = store.submit_workflow("wf-retry", [{"step": "a", "task": "fail_always", "max_retries": 0}])
    step = store.get_workflow(wf["id"])["steps"][0]
    store.fail(step["id"], "boom", 0)
    r = client.post(f"/jobs/{step['id']}/retry")
    assert r.status_code == 409 and "workflow" in r.json()["detail"]


def test_enqueue_validation(client):
    assert client.post("/jobs", json={"task": ""}).status_code == 422
    assert client.post("/jobs", json={"task": "echo", "max_retries": -1}).status_code == 422
    assert client.post("/jobs", json={"task": "echo", "delay_seconds": -5}).status_code == 422
    assert client.get("/api/jobs", params={"status": "bogus"}).status_code == 422


def test_dashboard_has_retry_and_filter(client):
    html = client.get("/").text
    assert 'id="f-status"' in html and "/retry" in html
