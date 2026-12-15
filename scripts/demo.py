"""Populate the queue with a spread of jobs + a DAG workflow, so the dashboard
shows every state: success, retry-then-succeed, dead-letter, and a multi-step
workflow. Run after `python scripts/devrun.py` is up.

    python scripts/demo.py
"""
from __future__ import annotations

import os
import sys

import httpx

BASE = os.getenv("BASE", "http://127.0.0.1:8090")


def main() -> None:
    token = os.getenv("API_TOKEN", "").split(",")[0].strip()
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    c = httpx.Client(base_url=BASE, timeout=10, headers=headers)

    # Plain jobs
    for a, b in [(1, 2), (10, 5), (7, 7)]:
        c.post("/jobs", json={"task": "add", "payload": {"a": a, "b": b}})
    c.post("/jobs", json={"task": "sleep", "payload": {"seconds": 2}, "priority": 5})

    # Retry-then-succeed (fails twice, succeeds on the 3rd attempt)
    c.post("/jobs", json={"task": "flaky", "payload": {"fail_times": 2}, "max_retries": 5})

    # Permanent failure → dead-letter after 2 retries
    c.post("/jobs", json={"task": "fail_always", "payload": {"reason": "demo dead-letter"},
                          "max_retries": 2})

    # A DAG: build → (test, lint) → deploy
    wf = c.post("/workflows", json={
        "name": "ci-pipeline",
        "steps": [
            {"step": "build", "task": "echo", "payload": {"stage": "build"}},
            {"step": "test", "task": "echo", "payload": {"stage": "test"}, "depends_on": ["build"]},
            {"step": "lint", "task": "echo", "payload": {"stage": "lint"}, "depends_on": ["build"]},
            {"step": "deploy", "task": "echo", "payload": {"stage": "deploy"},
             "depends_on": ["test", "lint"]},
        ],
    }).json()

    print("enqueued demo jobs + workflow", wf.get("id"))
    print("watch http://localhost:8090")


if __name__ == "__main__":
    main()
