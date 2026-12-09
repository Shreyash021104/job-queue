"""Task registry. A task is a plain function `handler(payload, job) -> result`.
Raising an exception marks the attempt failed (which triggers retry/backoff).

The demo tasks below exist to exercise every path: success, retry-then-succeed,
permanent failure (dead-letter), and long-running (to demo crash requeue)."""
from __future__ import annotations

import importlib
import time
from typing import Any, Callable, Iterable

Handler = Callable[[dict, dict], Any]
TASKS: dict[str, Handler] = {}


class TaskLoadError(RuntimeError):
    """A user task module could not be imported or registered nothing usable."""


def task(name: str) -> Callable[[Handler], Handler]:
    """Register `fn` as the handler for jobs whose `task` field equals `name`.

    Use it from your own module, then start a worker with `--tasks your.module`:

        from app.tasks import task

        @task("send_welcome_email")
        def send_welcome_email(payload, job):
            ...
    """
    if not name or not isinstance(name, str):
        raise ValueError("task name must be a non-empty string")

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
    """Long-running — kill the worker mid-run to demo heartbeat-based requeue."""
    time.sleep(float(payload.get("seconds", 30)))
    return {"done": True}
