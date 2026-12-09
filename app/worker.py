"""Worker pool: N threads that each claim a job, run its handler, and report
success/failure. A single background thread sends heartbeats for every in-flight
job, so the crash-monitor can tell a live-but-slow worker from a dead one."""
from __future__ import annotations

import argparse
import os
import signal
import socket
import sys
import threading
import time

from .config import cfg
from .db import Store, backoff_delay
from .tasks import TASKS, TaskLoadError, load_task_modules, parse_module_list


class WorkerPool:
    def __init__(self, store: Store, concurrency: int, queues: list[str] | None = None):
        self.store = store
        self.concurrency = concurrency
        self.queues = queues or ["default"]
        self.base_id = f"{socket.gethostname()}-{os.getpid()}"
        self._stop = threading.Event()
        self._inflight: dict[int, str] = {}   # job_id -> worker_id
        self._lock = threading.Lock()

    def stop(self) -> None:
        self._stop.set()

    # ── heartbeat: keep every in-flight job marked alive ───────────────────
    def _heartbeat_loop(self) -> None:
        while not self._stop.is_set():
            with self._lock:
                inflight = list(self._inflight.items())
            for job_id, wid in inflight:
                try:
                    if not self.store.heartbeat(job_id, wid):
                        print(f"[{wid}] lost lease on job {job_id} (requeued by monitor); "
                              f"its result will be discarded", flush=True)
                except Exception:  # noqa: BLE001
                    pass
            self._stop.wait(cfg.heartbeat_seconds)

    def _run_job(self, worker_id: str, job: dict) -> None:
        job_id = job["id"]
        with self._lock:
            self._inflight[job_id] = worker_id
        try:
            handler = TASKS.get(job["task"])
            if handler is None:
                self.store.fail(job_id, f"unknown task {job['task']!r} (is its module passed "
                                        f"to this worker with --tasks?)",
                                backoff_delay(job["retry_count"], cfg.backoff_base_seconds, cfg.backoff_cap_seconds),
                                worker_id=worker_id)
                return
            result = handler(job["payload"], job)
            if self.store.complete(job_id, result, worker_id=worker_id) is None:
                print(f"[{worker_id}] ! job {job_id} finished after losing its lease; "
                      f"result discarded (another worker owns it now)", flush=True)
            else:
                print(f"[{worker_id}] ✓ job {job_id} ({job['task']}) succeeded", flush=True)
        except Exception as e:  # noqa: BLE001 - task failures are expected & handled
            delay = backoff_delay(job["retry_count"], cfg.backoff_base_seconds, cfg.backoff_cap_seconds)
            row = self.store.fail(job_id, f"{type(e).__name__}: {e}", delay, worker_id=worker_id)
            if row is None:
                print(f"[{worker_id}] ! job {job_id} failed after losing its lease; "
                      f"ignored (another worker owns it now)", flush=True)
                return
            state = "dead-lettered" if row["status"] == "dead" else f"retry in {delay:.0f}s"
            print(f"[{worker_id}] ✗ job {job_id} ({job['task']}) failed → {state}", flush=True)
        finally:
            with self._lock:
                self._inflight.pop(job_id, None)

    def _worker_loop(self, n: int) -> None:
        worker_id = f"{self.base_id}-w{n}"
        while not self._stop.is_set():
            try:
                job = self.store.claim(worker_id, self.queues)
            except Exception as e:  # noqa: BLE001
                print(f"[{worker_id}] claim error: {e}", flush=True)
                self._stop.wait(1)
                continue
            if job is None:
                self._stop.wait(cfg.poll_seconds)
                continue
            self._run_job(worker_id, job)

    def run(self) -> None:
        threads = [threading.Thread(target=self._heartbeat_loop, daemon=True)]
        for n in range(self.concurrency):
            threads.append(threading.Thread(target=self._worker_loop, args=(n,), daemon=True))
        for t in threads:
            t.start()
        print(f"worker pool up: {self.concurrency} workers on {self.queues}; "
              f"tasks: {', '.join(sorted(TASKS))}", flush=True)
        while not self._stop.is_set():
            time.sleep(0.3)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(
        prog="python -m app worker",
        description="Run a worker pool that executes jobs from Postgres.")
    p.add_argument("--tasks", "-t", action="append", default=None, metavar="MODULE[,MODULE]",
                   help="your task module(s) to import, e.g. myapp.jobs "
                        "(repeatable; default: $TASK_MODULES)")
    p.add_argument("--queues", "-q", default=None, metavar="Q[,Q]",
                   help="queues to claim from (default: $WORKER_QUEUES or 'default')")
    p.add_argument("--concurrency", "-c", type=int, default=None,
                   help="worker threads (default: $WORKER_CONCURRENCY or 4)")
    args = p.parse_args(argv)
    if args.concurrency is not None and args.concurrency < 1:
        p.error("--concurrency must be >= 1")
    return args


def run(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    modules = parse_module_list(args.tasks) if args.tasks else parse_module_list(cfg.task_modules)
    if os.getcwd() not in sys.path and "" not in sys.path:
        sys.path.insert(0, os.getcwd())   # so `--tasks myapp.jobs` works from a project root
    try:
        added = load_task_modules(modules)
    except TaskLoadError as e:
        print(f"worker: {e}", file=sys.stderr, flush=True)
        sys.exit(2)
    if added:
        print(f"loaded {len(added)} task(s) from {', '.join(modules)}: {', '.join(added)}", flush=True)
    queues = parse_module_list(args.queues or cfg.worker_queues) or ["default"]
    concurrency = args.concurrency or cfg.worker_concurrency

    store = Store(cfg.database_url)
    store.migrate()
    pool = WorkerPool(store, concurrency, queues)

    def stop(*_):
        pool.stop()

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)
    pool.run()
    store.close()


if __name__ == "__main__":
    run()
