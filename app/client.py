"""Enqueue jobs from your own application code.

Two ways to add a job:

1. **Inside your own transaction** (recommended when the job depends on data you
   are writing). Pass the psycopg connection you already have. The job row is
   inserted in *your* transaction, so it exists only if you commit, and no worker
   can see it before then:

       import psycopg
       from app.client import enqueue

       with psycopg.connect(DATABASE_URL) as conn:      # one transaction
           conn.execute("INSERT INTO users (email) VALUES (%s)", (email,))
           enqueue(conn, "send_welcome_email", {"email": email})
       # commit -> user row AND job exist; exception/rollback -> neither does

   This removes the classic dual-write bug of "saved the user, crashed before
   publishing to the broker" (or the reverse: the worker runs before the user
   row is committed and can't find it).

2. **Standalone**, when you don't hold a connection:

       from app.client import Client
       with Client(DATABASE_URL) as qc:
           job = qc.enqueue("resize_image", {"path": "/uploads/a.png"}, queue="media")

Both return the inserted job row as a dict (id, status, scheduled_at, ...).

3. **On a schedule**: `Client(DATABASE_URL).schedule("nightly_report", "0 3 * * *",
   "build_report", {"kind": "daily"})` creates or updates a recurring job (UTC).
   The monitor process fires it; you can also declare it in code with
   `@task("build_report", cron="0 3 * * *")`.

4. **Cancel** a job, also inside your own transaction (e.g. the user deleted their
   account, so their pending reminder emails should never go out):

       with psycopg.connect(DATABASE_URL) as conn:
           conn.execute("DELETE FROM users WHERE id = %s", (user_id,))
           cancel(conn, reminder_job_id, reason="account deleted")

   A waiting job is cancelled at once. A running job is asked to stop; its task
   sees `app.tasks.cancel_requested()` turn True within HEARTBEAT_SECONDS.
"""
from __future__ import annotations

from typing import Any, Optional

import psycopg

from .db import Store, cancel_in, enqueue_in

__all__ = ["enqueue", "cancel", "Client"]


def enqueue(conn: psycopg.Connection, task: str, payload: Optional[dict] = None, *,
            queue: str = "default", priority: int = 0, max_retries: int = 3,
            delay_seconds: float = 0.0) -> dict[str, Any]:
    """Insert a job using the caller's connection and transaction. Does not commit."""
    return enqueue_in(conn, task, payload, queue=queue, priority=priority,
                      max_retries=max_retries, delay_seconds=delay_seconds)


def cancel(conn: psycopg.Connection, job_id: int, *, reason: Optional[str] = None) -> str:
    """Cancel a stand-alone job in the caller's transaction. Does not commit.

    Returns 'cancelled' (it will never run), 'cancel_requested' (it is running
    and has been asked to stop), 'finished' (already done; nothing changed) or
    'not_found'. Raises ValueError for a workflow step (cancel the workflow)."""
    outcome, _ = cancel_in(conn, job_id, reason)
    if outcome == "workflow_step":
        raise ValueError(f"job {job_id} is a workflow step; cancel its workflow instead")
    return outcome


class Client:
    """A tiny standalone producer: one autocommitting connection per enqueue."""

    def __init__(self, database_url: str):
        self._conninfo = database_url.replace("postgres://", "postgresql://", 1)

    def enqueue(self, task: str, payload: Optional[dict] = None, **opts: Any) -> dict[str, Any]:
        with psycopg.connect(self._conninfo) as conn:
            return enqueue_in(conn, task, payload, **opts)

    def cancel(self, job_id: int, *, reason: Optional[str] = None) -> str:
        """Cancel a stand-alone job (see the module-level `cancel`)."""
        with psycopg.connect(self._conninfo) as conn:
            return cancel(conn, job_id, reason=reason)

    def schedule(self, name: str, cron: str, task: str, payload: Optional[dict] = None,
                 **opts: Any) -> dict[str, Any]:
        """Create or update the recurring schedule `name` (cron in UTC). Options:
        queue, priority, max_retries, allow_overlap, enabled."""
        store = Store(self._conninfo)
        try:
            return store.upsert_schedule(name, cron, task, payload, **opts)
        finally:
            store.close()

    def __enter__(self) -> "Client":
        return self

    def __exit__(self, *exc: Any) -> None:
        return None
