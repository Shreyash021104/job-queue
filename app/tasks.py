"""Task registry. A task is a plain function `handler(payload, job) -> result`.
Raising an exception marks the attempt failed (which triggers retry/backoff).

The demo tasks below exist to exercise every path: success, retry-then-succeed,
permanent failure (dead-letter), and long-running (to demo crash requeue)."""
from __future__ import annotations

import importlib
import threading
import time
from typing import Any, Callable, Iterable

from .cron import CronError, parse as parse_cron

Handler = Callable[[dict, dict], Any]
TASKS: dict[str, Handler] = {}
# Recurring schedules declared in code: {schedule name: upsert_schedule kwargs}.
# Workers write these to the schedules table at startup.
PERIODIC: dict[str, dict] = {}


class TaskLoadError(RuntimeError):
    """A user task module could not be imported or registered nothing usable."""


# ── Cooperative cancellation ──────────────────────────────────────────────
# Python cannot safely kill a thread, so a running job is cancelled cooperatively:
# the worker's heartbeat thread notices the request (within HEARTBEAT_SECONDS) and
# sets an Event that the handler can check between units of work.
class JobCancelled(Exception):
    """Raise this (or call raise_if_cancelled()) to stop a job that was asked to
    cancel. The job ends 'cancelled' and is not retried."""


_current = threading.local()


def _set_cancel_event(ev: threading.Event | None) -> None:
    """Called by the worker around each handler call (one job per thread)."""
    _current.cancel = ev


def cancel_requested() -> bool:
    """True once someone has asked to cancel the job this thread is running.
    Always False outside a worker (for example in a unit test calling the handler)."""
    ev = getattr(_current, "cancel", None)
    return ev is not None and ev.is_set()


def raise_if_cancelled() -> None:
    """Raise JobCancelled if the current job was asked to cancel. Call it between
    steps of a long task:

        @task("export_report")
        def export_report(payload, job):
            for page in pages(payload):
                raise_if_cancelled()
                write(page)
    """
    if cancel_requested():
        raise JobCancelled("cancel requested")


def wait_or_cancel(seconds: float) -> bool:
    """Sleep up to `seconds`, waking early if the job is cancelled. Returns True
    if it was cancelled. Use instead of time.sleep in a task that waits."""
    ev = getattr(_current, "cancel", None)
    if ev is None:
        time.sleep(seconds)
        return False
    return ev.wait(seconds)


def task(name: str, *, cron: str | None = None, payload: dict | None = None,
         queue: str = "default", priority: int = 0, max_retries: int = 3,
         allow_overlap: bool = False) -> Callable[[Handler], Handler]:
    """Register `fn` as the handler for jobs whose `task` field equals `name`.

    Use it from your own module, then start a worker with `--tasks your.module`:

        from app.tasks import task

        @task("send_welcome_email")
        def send_welcome_email(payload, job):
            ...

    Pass `cron=` to also run it on a schedule (UTC). The schedule is named after
    the task and is created/updated when a worker loading this module starts:

        @task("nightly_report", cron="0 3 * * *", queue="reports")
        def nightly_report(payload, job):
            ...
    """
    if not name or not isinstance(name, str):
        raise ValueError("task name must be a non-empty string")
    if cron is not None:
        try:
            parse_cron(cron)          # fail at import time, not at 3am
        except CronError as e:
            raise ValueError(f"task {name!r}: invalid cron expression: {e}") from e
        PERIODIC[name] = {"cron": cron, "task": name, "payload": payload or {},
                          "queue": queue, "priority": priority,
                          "max_retries": max_retries, "allow_overlap": allow_overlap}

    def deco(fn: Handler) -> Handler:
        existing = TASKS.get(name)
        if existing is not None and existing is not fn and (
                getattr(existing, "__module__", None), getattr(existing, "__qualname__", None)) != (
                getattr(fn, "__module__", None), getattr(fn, "__qualname__", None)):
            raise ValueError(
                f"task {name!r} is already registered by "
                f"{existing.__module__}.{existing.__qualname__}")
        TASKS[name] = fn
        return fn
    return deco


def parse_module_list(spec: str | Iterable[str] | None) -> list[str]:
    """'a.b, c' -> ['a.b', 'c'] (also accepts an iterable of such strings)."""
    if not spec:
        return []
    parts = [spec] if isinstance(spec, str) else list(spec)
    out: list[str] = []
    for p in parts:
        out.extend(m.strip() for m in p.split(",") if m.strip())
    return out


def load_task_modules(modules: Iterable[str]) -> list[str]:
    """Import each module so its @task decorators register handlers.

    Returns the task names each import added. Raises TaskLoadError with a clear
    message when a module is missing or fails to import, so a misconfigured
    worker stops at startup instead of dead-lettering every job later."""
    added: list[str] = []
    for mod in modules:
        before = set(TASKS)
        try:
            importlib.import_module(mod)
        except ModuleNotFoundError as e:
            raise TaskLoadError(
                f"could not import task module {mod!r}: {e}. Is it on PYTHONPATH "
                f"(run the worker from your project root or set PYTHONPATH)?") from e
        except Exception as e:  # noqa: BLE001 - surface any import-time error clearly
            raise TaskLoadError(f"task module {mod!r} failed to import: "
                                f"{type(e).__name__}: {e}") from e
        added.extend(sorted(set(TASKS) - before))
    return added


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
    """Long-running — kill the worker mid-run to demo heartbeat-based requeue, or
    cancel it from the dashboard to demo cooperative cancellation."""
    if wait_or_cancel(float(payload.get("seconds", 30))):
        raise JobCancelled("stopped early")
    return {"done": True}
