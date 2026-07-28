"""Task registry. A task is a plain function `handler(payload, job) -> result`.
Raising an exception marks the attempt failed (which triggers retry/backoff).

The demo tasks below exist to exercise every path: success, retry-then-succeed,
permanent failure (dead-letter), and long-running (to demo crash requeue)."""
from __future__ import annotations

import time
from typing import Any, Callable

Handler = Callable[[dict, dict], Any]
TASKS: dict[str, Handler] = {}


def task(name: str) -> Callable[[Handler], Handler]:
    def deco(fn: Handler) -> Handler:
        TASKS[name] = fn
        return fn
    return deco


@task("add")
def _add(payload: dict, job: dict) -> Any:
    return {"sum": payload.get("a", 0) + payload.get("b", 0)}


@task("echo")
def _echo(payload: dict, job: dict) -> Any:
    return payload


@task("sleep")
def _sleep(payload: dict, job: dict) -> Any:
    time.sleep(float(payload.get("seconds", 1)))
    return {"slept": payload.get("seconds", 1)}


@task("flaky")
def _flaky(payload: dict, job: dict) -> Any:
    """Fails until it has been attempted `fail_times` times, then succeeds — so
    you can watch retry/backoff work and then recover."""
    fail_times = int(payload.get("fail_times", 2))
    if job["attempts"] <= fail_times:
        raise RuntimeError(f"flaky failure on attempt {job['attempts']} (need > {fail_times})")
    return {"ok": True, "succeeded_on_attempt": job["attempts"]}


@task("fail_always")
def _fail_always(payload: dict, job: dict) -> Any:
    """Always raises — ends up in the dead-letter state after max_retries."""
    raise RuntimeError(payload.get("reason", "permanent failure"))


@task("slow")
def _slow(payload: dict, job: dict) -> Any:
    """Long-running — kill the worker mid-run to demo heartbeat-based requeue."""
    time.sleep(float(payload.get("seconds", 30)))
    return {"done": True}
