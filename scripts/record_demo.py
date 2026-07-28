"""Record a captioned dashboard walkthrough — including the money shot: kill a
worker mid-job and watch the monitor requeue it to another worker.

The script owns all processes (so it can kill a specific worker). Prereqs:
API-free — it starts everything itself. Needs Postgres up and:
  pip install playwright && playwright install chromium
Usage: python scripts/record_demo.py [out_dir]
"""
from __future__ import annotations

import os
import signal
import subprocess
import sys
import time

import httpx
from playwright.sync_api import sync_playwright

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PY = sys.executable
OUT = sys.argv[1] if len(sys.argv) > 1 else "/tmp/jq-demo"
BASE = "http://127.0.0.1:8090"
os.makedirs(OUT, exist_ok=True)

# Fast timings so crash-recovery is quick on camera.
ENV = {**os.environ, "STALE_SECONDS": "4", "HEARTBEAT_SECONDS": "1", "WORKER_CONCURRENCY": "2"}


def start(*args):
    return subprocess.Popen([PY, "-m", "app", *args], cwd=ROOT, env=ENV)


def wait_up():
    for _ in range(50):
        try:
            if httpx.get(BASE + "/api/stats", timeout=1).status_code == 200:
                return
        except Exception:
            pass
        time.sleep(0.2)


def job_status(jid):
    for j in httpx.get(BASE + f"/api/jobs?limit=100", timeout=5).json():
        if j["id"] == jid:
            return j["status"]
    return None


def main():
    procs = {}
    procs["api"] = start("api")
    procs["monitor"] = start("monitor")
    wait_up()
    procs["workerA"] = start("worker")   # the one we'll kill
    time.sleep(1.0)

    c = httpx.Client(base_url=BASE, timeout=10)

    with sync_playwright() as p:
        b = p.chromium.launch()
        ctx = b.new_context(viewport={"width": 1280, "height": 820}, device_scale_factor=2,
                            record_video_dir=OUT, record_video_size={"width": 1280, "height": 820})
        pg = ctx.new_page()

        def cap(text, hold=0.0):
            pg.evaluate("""(t)=>{let e=document.getElementById('__c');if(!e){e=document.createElement('div');e.id='__c';e.style.cssText='position:fixed;left:50%;bottom:26px;transform:translateX(-50%);z-index:99999;background:rgba(10,12,18,.94);color:#fff;padding:12px 24px;border-radius:999px;font:600 17px/1.25 -apple-system,BlinkMacSystemFont,Segoe UI,Roboto,sans-serif;box-shadow:0 10px 34px rgba(0,0,0,.5);border:1px solid #2a3446;';document.body.appendChild(e);}e.textContent=t;}""", text)
            if hold:
                time.sleep(hold)

        pg.goto(BASE)
        time.sleep(1.0)
        cap("QForge — a from-scratch distributed job queue", 3.0)

        cap("Enqueue jobs — a worker pool claims & runs them", 1.0)
        for a, b_ in [(1, 2), (10, 5), (7, 7)]:
            c.post("/jobs", json={"task": "add", "payload": {"a": a, "b": b_}})
        c.post("/jobs", json={"task": "sleep", "payload": {"seconds": 1}, "priority": 5})
        time.sleep(3.0)

        cap("Retries with exponential backoff (fails twice, then succeeds)", 1.0)
        c.post("/jobs", json={"task": "flaky", "payload": {"fail_times": 2}, "max_retries": 5})
        time.sleep(1.0)
        cap("Permanent failure → dead-letter after max retries", 1.0)
        c.post("/jobs", json={"task": "fail_always", "payload": {"reason": "demo dead-letter"}, "max_retries": 2})
        time.sleep(4.0)

        cap("DAG workflow: deploy waits for test AND lint", 1.0)
        c.post("/workflows", json={"name": "ci-pipeline", "steps": [
            {"step": "build", "task": "echo"},
            {"step": "test", "task": "echo", "depends_on": ["build"]},
            {"step": "lint", "task": "echo", "depends_on": ["build"]},
            {"step": "deploy", "task": "echo", "depends_on": ["test", "lint"]}]})
        time.sleep(3.5)

        # ── Crash recovery ────────────────────────────────────────────────
        cap("Now the hard part: crash a worker mid-job", 1.5)
        slow = c.post("/jobs", json={"task": "slow", "payload": {"seconds": 7}}).json()["id"]
        for _ in range(30):
            if job_status(slow) == "running":
                break
            time.sleep(0.2)
        time.sleep(1.2)
        cap("Job is running on worker A — starting worker B, then kill A", 1.5)
        procs["workerB"] = start("worker")
        time.sleep(1.0)
        procs["workerA"].kill()            # SIGKILL — no clean shutdown, like a real crash
        cap("Worker A killed ✗ — its job is now orphaned", 3.5)
        cap("Monitor detects the stale heartbeat → requeues the job", 4.0)
        # wait for the slow job to be picked up and finish on B
        for _ in range(40):
            if job_status(slow) == "succeeded":
                break
            time.sleep(0.3)
        cap("Worker B finished it ✓ — nothing lost", 3.5)

        ctx.close()
        b.close()

    for name, pr in procs.items():
        try:
            pr.terminate()
        except Exception:
            pass
    for pr in procs.values():
        try:
            pr.wait(timeout=5)
        except Exception:
            pr.kill()

    video = next((f for f in os.listdir(OUT) if f.endswith(".webm")), None)
    print(os.path.join(OUT, video) if video else "no video")


if __name__ == "__main__":
    main()
