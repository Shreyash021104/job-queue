"""Bring-your-own tasks: a worker imports user modules given by --tasks /
TASK_MODULES, and fails fast with a clear message when a module is wrong."""
import sys
import textwrap

import pytest

from app import tasks as t
from app.worker import WorkerPool, parse_args


def test_parse_module_list():
    assert t.parse_module_list("a.b, c ,,") == ["a.b", "c"]
    assert t.parse_module_list(["a", "b,c"]) == ["a", "b", "c"]
    assert t.parse_module_list(None) == []


def test_load_user_module_registers_tasks(tmp_path, monkeypatch):
    pkg = tmp_path / "userpkg_ok"
    pkg.mkdir()
    (pkg / "__init__.py").write_text("")
    (pkg / "jobs.py").write_text(textwrap.dedent("""
        from app.tasks import task

        @task("user_double")
        def double(payload, job):
            return {"n": payload["n"] * 2}
    """))
    monkeypatch.syspath_prepend(str(tmp_path))
    added = t.load_task_modules(["userpkg_ok.jobs"])
    assert added == ["user_double"]
    assert t.TASKS["user_double"]({"n": 21}, {}) == {"n": 42}
    # Importing again is a no-op, not a duplicate-name error.
    assert t.load_task_modules(["userpkg_ok.jobs"]) == []
    t.TASKS.pop("user_double")
    sys.modules.pop("userpkg_ok.jobs", None)


def test_missing_module_fails_fast():
    with pytest.raises(t.TaskLoadError, match="could not import task module 'nope_not_here'"):
        t.load_task_modules(["nope_not_here"])


def test_module_with_import_error_fails_fast(tmp_path, monkeypatch):
    (tmp_path / "userbroken.py").write_text("raise RuntimeError('bad config')\n")
    monkeypatch.syspath_prepend(str(tmp_path))
    with pytest.raises(t.TaskLoadError, match="RuntimeError: bad config"):
        t.load_task_modules(["userbroken"])


def test_duplicate_task_name_from_other_function_is_rejected():
    with pytest.raises(ValueError, match="already registered"):
        @t.task("echo")
        def other_echo(payload, job):
            return None


def test_worker_cli_flags():
    a = parse_args(["--tasks", "a.b", "-t", "c", "--queues", "emails,default", "-c", "8"])
    assert t.parse_module_list(a.tasks) == ["a.b", "c"]
    assert a.queues == "emails,default" and a.concurrency == 8
    with pytest.raises(SystemExit):
        parse_args(["--concurrency", "0"])


def test_worker_runs_user_task_end_to_end(store, q, tmp_path, monkeypatch):
    (tmp_path / "userpkg_e2e.py").write_text(textwrap.dedent("""
        from app.tasks import task

        @task("user_shout")
        def shout(payload, job):
            return {"text": payload["text"].upper()}
    """))
    monkeypatch.syspath_prepend(str(tmp_path))
    t.load_task_modules(["userpkg_e2e"])
    job = store.enqueue("user_shout", {"text": "hi"}, queue=q)
    pool = WorkerPool(store, concurrency=1, queues=[q])
    claimed = store.claim("w-e2e", [q])
    pool._run_job("w-e2e", claimed)
    done = store.get_job(job["id"])
    assert done["status"] == "succeeded" and done["result"] == {"text": "HI"}
    t.TASKS.pop("user_shout")
