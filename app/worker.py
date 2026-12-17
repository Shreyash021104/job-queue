"""Worker pool: N threads that each claim a job, run its handler, and report
success/failure. A single background thread sends heartbeats for every in-flight
job, so the crash-monitor can tell a live-but-slow worker from a dead one.

Idle workers don't just poll: a listener thread holds one Postgres connection
with LISTEN qforge_jobs and wakes them the moment a job becomes pending on one
of their queues. Polling stays as the fallback (lost connection, delayed jobs)."""
from __future__ import annotations

import argparse
import os
import signal
import socket
import sys
import threading
import time

import psycopg

from .config import cfg
from .db import NOTIFY_CHANNEL, Store, backoff_delay
from .tasks import (PERIODIC, TASKS, JobCancelled, TaskLoadError, _set_cancel_event,
                    load_task_modules, parse_module_list)


class WorkerPool:
    def __init__(self, store: Store, concurrency: int, queues: list[str] | None = None, *,
                 database_url: str | None = None, listen: bool | None = None,
                 poll_seconds: float | None = None):
        self.store = store
        self.concurrency = concurrency
        self.queues = queues or ["default"]
        self.base_id = f"{socket.gethostname()}-{os.getpid()}"
        self.poll_seconds = cfg.poll_seconds if poll_seconds is None else poll_seconds
        self.listen = cfg.listen_notify if listen is None else listen
        self._conninfo = (database_url or cfg.database_url).replace("postgres://", "postgresql://", 1)
        self._stop = threading.Event()
        self._inflight: dict[int, str] = {}   # job_id -> worker_id
        self._cancel: dict[int, threading.Event] = {}   # job_id -> set when cancel asked
        self._lock = threading.Lock()
        # Wake-ups: a generation counter guarded by a condition. A worker notes the
        # generation BEFORE it tries to claim and only sleeps if nothing new has
        # been announced since, so a NOTIFY that lands between "claim found
        # nothing" and "go to sleep" is never lost.
        self._wake = threading.Condition()
        self._gen = 0
        self.listening = threading.Event()    # set while LISTEN is active

    def stop(self) -> None:
        self._stop.set()
        self.wake()

    def wake(self) -> None:
        with self._wake:
            self._gen += 1
            self._wake.notify_all()

    def _idle_wait(self, seen_gen: int) -> None:
        with self._wake:
            if self._gen == seen_gen and not self._stop.is_set():
                self._wake.wait(self.poll_seconds)

    # ── LISTEN/NOTIFY: wake idle workers when a job lands on our queues ────
    def _listen_loop(self) -> None:
        queues = set(self.queues)
        while not self._stop.is_set():
            try:
                with psycopg.connect(self._conninfo, autocommit=True) as conn:
                    conn.execute(f"LISTEN {NOTIFY_CHANNEL}")
                    self.listening.set()
                    self.wake()          # catch anything enqueued while we were away
                    while not self._stop.is_set():
                        for n in conn.notifies(timeout=1.0):
                            if n.payload in queues:
                                self.wake()
            except Exception as e:  # noqa: BLE001 - fall back to polling, retry later
                self.listening.clear()
                print(f"[{self.base_id}] LISTEN connection lost ({e}); polling every "
                      f"{self.poll_seconds}s until it reconnects", flush=True)
                self._stop.wait(2)
        self.listening.clear()

    # ── heartbeat: keep every in-flight job marked alive ───────────────────
    def _heartbeat_loop(self) -> None:
        while not self._stop.is_set():
            with self._lock:
                inflight = list(self._inflight.items())
            for job_id, wid in inflight:
                try:
                    state = self.store.beat(job_id, wid)
                    if state == "lost" and self._still_inflight(job_id, wid):
                        # (a job that simply finished between our snapshot and the
                        # UPDATE is not a lost lease, so we re-check before warning)
                        print(f"[{wid}] lost lease on job {job_id} (requeued by monitor); "
                              f"its result will be discarded", flush=True)
                    elif state == "cancel":
                        with self._lock:
                            ev = self._cancel.get(job_id)
                        if ev is not None and not ev.is_set():
                            print(f"[{wid}] cancel requested for job {job_id}", flush=True)
                            ev.set()
                except Exception:  # noqa: BLE001
                    pass
            self._stop.wait(cfg.heartbeat_seconds)

    def _still_inflight(self, job_id: int, worker_id: str) -> bool:
        with self._lock:
            return self._inflight.get(job_id) == worker_id

    def _run_job(self, worker_id: str, job: dict) -> None:
        job_id = job["id"]
        cancel = threading.Event()
        if job.get("cancel_requested_at") is not None:
            cancel.set()
        with self._lock:
            self._inflight[job_id] = worker_id
            self._cancel[job_id] = cancel
        _set_cancel_event(cancel)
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
        except JobCancelled as e:
            # store.fail sees cancel_requested_at and ends the job 'cancelled', no retry.
            # If a handler raises JobCancelled on its own (nobody asked), that is an
            # ordinary failed attempt.
            row = self.store.fail(job_id, f"JobCancelled: {e}", backoff_delay(
                job["retry_count"], cfg.backoff_base_seconds, cfg.backoff_cap_seconds),
                worker_id=worker_id)
            if row is not None:
                print(f"[{worker_id}] ⊘ job {job_id} ({job['task']}) {row['status']}", flush=True)
        except Exception as e:  # noqa: BLE001 - task failures are expected & handled
            delay = backoff_delay(job["retry_count"], cfg.backoff_base_seconds, cfg.backoff_cap_seconds)
            row = self.store.fail(job_id, f"{type(e).__name__}: {e}", delay, worker_id=worker_id)
            if row is None:
                print(f"[{worker_id}] ! job {job_id} failed after losing its lease; "
                      f"ignored (another worker owns it now)", flush=True)
                return
            state = ("dead-lettered" if row["status"] == "dead" else
                     "cancelled" if row["status"] == "cancelled" else f"retry in {delay:.0f}s")
            print(f"[{worker_id}] ✗ job {job_id} ({job['task']}) failed → {state}", flush=True)
        finally:
            _set_cancel_event(None)
            with self._lock:
                self._inflight.pop(job_id, None)
                self._cancel.pop(job_id, None)

    def _worker_loop(self, n: int) -> None:
        worker_id = f"{self.base_id}-w{n}"
        while not self._stop.is_set():
            seen_gen = self._gen
            try:
                job = self.store.claim(worker_id, self.queues)
            except Exception as e:  # noqa: BLE001
                print(f"[{worker_id}] claim error: {e}", flush=True)
                self._stop.wait(1)
                continue
            if job is None:
                self._idle_wait(seen_gen)
                continue
            self._run_job(worker_id, job)

    def run(self) -> None:
        threads = [threading.Thread(target=self._heartbeat_loop, daemon=True)]
        if self.listen:
            threads.append(threading.Thread(target=self._listen_loop, daemon=True))
        for n in range(self.concurrency):
            threads.append(threading.Thread(target=self._worker_loop, args=(n,), daemon=True))
        for t in threads:
            t.start()
        print(f"worker pool up: {self.concurrency} workers on {self.queues}; "
              f"wakeups: {'LISTEN/NOTIFY + ' if self.listen else ''}poll {self.poll_seconds}s; "
              f"tasks: {', '.join(sorted(TASKS))}", flush=True)
        while not self._stop.is_set():
            time.sleep(0.3)
        for t in threads:
            t.join(timeout=2)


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
    if PERIODIC:
        names = store.sync_code_schedules(PERIODIC)
        print(f"registered {len(names)} schedule(s) from code: {', '.join(names)}", flush=True)
    pool = WorkerPool(store, concurrency, queues)

    def stop(*_):
        pool.stop()

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)
    pool.run()
    store.close()


if __name__ == "__main__":
    run()
