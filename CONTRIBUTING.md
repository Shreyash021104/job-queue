# Contributing

Thanks for your interest in improving QForge!

## Getting set up

1. Install Python 3.11+ and PostgreSQL.
2. `python -m venv .venv && source .venv/bin/activate`
3. `pip install -r requirements.txt pytest`
4. `python scripts/migrate.py`
5. `python scripts/devrun.py` and open http://localhost:8090

## Before opening a pull request

Run the full test suite — this is exactly what CI runs (it needs a real Postgres):

```bash
python -m pytest -q
```

If you touch the claim path (`app/db.py`), keep or extend the concurrency test — the
"no two workers claim the same job" guarantee is the point of this project, and it can only
be verified against a real database.

## Guidelines

- The queue is **transactional on Postgres**. Prefer a single atomic SQL statement over
  read-then-write logic anywhere jobs change state.
- Built-in demo task handlers live in `app/tasks.py`. Users register their own with the
  same `@task("name")` decorator in their own module and run
  `python -m app worker --tasks their.module` (see `examples/`).
- Any state change a worker makes must stay fenced on `locked_by` (see `tests/test_fencing.py`).
- The cron scheduler must keep "insert the job" and "move next_run_at" in one transaction
  under `FOR UPDATE SKIP LOCKED`, so several monitors never double-fire
  (see `tests/test_schedules.py`).
- Quick start for contributors: `docker compose up --build`.
- Keep the worker/monitor/API split — each is launchable via `python -m app <name>` and
  orchestrated by `scripts/devrun.py`.

By contributing, you agree that your contributions will be licensed under the MIT License.
