"""DAG workflows: dependent steps stay blocked until their upstreams succeed,
then unblock; a dead-lettered step cancels the rest and fails the workflow."""


def _steps(store, wf_id):
    return {s["step_name"]: s for s in store.get_workflow(wf_id)["steps"]}


def test_dag_unblocks_in_order_and_completes(store):
    wf = store.submit_workflow("wf-ok", [
        {"step": "build", "task": "echo"},
        {"step": "test", "task": "echo", "depends_on": ["build"]},
        {"step": "lint", "task": "echo", "depends_on": ["build"]},
        {"step": "deploy", "task": "echo", "depends_on": ["test", "lint"]},
    ])
    wid = wf["id"]

    s = _steps(store, wid)
    assert s["build"]["status"] == "pending"       # no deps → ready
    assert s["test"]["status"] == "blocked"        # waits on build
    assert s["deploy"]["status"] == "blocked"

    # Only 'build' should be claimable right now.
    job = store.claim("w", ["default"])
    while job and job["workflow_id"] != wid:       # skip unrelated jobs
        job = store.claim("w", ["default"])
    assert job["step_name"] == "build"
    store.complete(job["id"], {"ok": True})

    s = _steps(store, wid)
    assert s["test"]["status"] == "pending"        # unblocked
    assert s["lint"]["status"] == "pending"
    assert s["deploy"]["status"] == "blocked"      # still waiting on test+lint

    # Complete test + lint → deploy unblocks
    for name in ("test", "lint"):
        store.complete(s[name]["id"], {"ok": True})
    s = _steps(store, wid)
    assert s["deploy"]["status"] == "pending"

    store.complete(s["deploy"]["id"], {"ok": True})
    assert store.get_workflow(wid)["status"] == "succeeded"


def test_dead_step_cancels_dependents_and_fails_workflow(store):
    wf = store.submit_workflow("wf-fail", [
        {"step": "build", "task": "fail_always", "max_retries": 0},
        {"step": "deploy", "task": "echo", "depends_on": ["build"]},
    ])
    wid = wf["id"]
    s = _steps(store, wid)

    # build fails past its (zero) retries → dead-letter
    store.fail(s["build"]["id"], "boom", backoff_seconds=0)

    s = _steps(store, wid)
    assert s["build"]["status"] == "dead"
    assert s["deploy"]["status"] == "cancelled"
    assert store.get_workflow(wid)["status"] == "failed"
