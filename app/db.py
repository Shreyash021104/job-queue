"""The Postgres-backed job store — the heart of the queue.

The single most important line in this whole project is the claim query's
`FOR UPDATE SKIP LOCKED`: it lets many workers hit the same table concurrently
and guarantees no two of them ever claim the same job. Each worker's SELECT locks
the row it's about to take; SKIP LOCKED makes other workers step over locked rows
to the next available job instead of blocking or double-claiming.
"""
from __future__ import annotations

import json
import math
from typing import Any, Optional

from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

# Job lifecycle:
#   pending   → claimable now (scheduled_at <= now)
#   blocked   → a DAG step waiting on upstream steps (not claimable)
#   running   → claimed by a worker, heartbeating
#   succeeded → done
#   failed    → attempt failed, will retry (transient state between attempts)
#   dead      → exhausted retries → dead-letter
#   cancelled → a DAG step whose upstream failed

SCHEMA = """
CREATE EXTENSION IF NOT EXISTS pgcrypto;

CREATE TABLE IF NOT EXISTS workflows (
  id         uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  name       text NOT NULL,
  status     text NOT NULL DEFAULT 'running',   -- running | succeeded | failed
  created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS jobs (
  id           bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  task         text NOT NULL,
  payload      jsonb NOT NULL DEFAULT '{}',
  queue        text NOT NULL DEFAULT 'default',
  priority     int  NOT NULL DEFAULT 0,          -- higher runs first
  status       text NOT NULL DEFAULT 'pending',
  scheduled_at timestamptz NOT NULL DEFAULT now(),
  max_retries  int  NOT NULL DEFAULT 3,
  retry_count  int  NOT NULL DEFAULT 0,
  attempts     int  NOT NULL DEFAULT 0,
  last_error   text,
  result       jsonb,
  locked_by    text,
  heartbeat_at timestamptz,
  workflow_id  uuid REFERENCES workflows(id) ON DELETE CASCADE,
  step_name    text,
  depends_on   text[] NOT NULL DEFAULT '{}',
  created_at   timestamptz NOT NULL DEFAULT now(),
  updated_at   timestamptz NOT NULL DEFAULT now(),
  started_at   timestamptz,
  finished_at  timestamptz
);

-- Partial index tuned for the claim query's WHERE + ORDER BY.
CREATE INDEX IF NOT EXISTS jobs_claim_idx
  ON jobs (queue, priority DESC, scheduled_at)
  WHERE status = 'pending';
CREATE INDEX IF NOT EXISTS jobs_hb_idx
  ON jobs (heartbeat_at) WHERE status = 'running';
CREATE INDEX IF NOT EXISTS jobs_wf_idx ON jobs (workflow_id);
"""


ENQUEUE_SQL = """INSERT INTO jobs (task, payload, queue, priority, max_retries, scheduled_at)
   VALUES (%s, %s::jsonb, %s, %s, %s, now() + make_interval(secs => %s))
   RETURNING *"""


def enqueue_in(conn, task: str, payload: dict | None = None, *, queue: str = "default",
               priority: int = 0, max_retries: int = 3, delay_seconds: float = 0.0) -> dict:
    """Insert a job using a connection (and transaction) the caller already owns.

    This is the transactional-enqueue primitive: the job row is written in the
    caller's transaction, so it exists only if that transaction commits and is
    invisible to workers until then. Used by both `Store.enqueue` and the public
    `app.client.enqueue` helper."""
    if not task or not isinstance(task, str):
        raise ValueError("task must be a non-empty string")
    if max_retries < 0:
        raise ValueError("max_retries must be >= 0")
    if delay_seconds < 0:
        raise ValueError("delay_seconds must be >= 0")
    cur = conn.cursor(row_factory=dict_row)
    return cur.execute(
        ENQUEUE_SQL,
        (task, json.dumps(payload or {}), queue, priority, max_retries, delay_seconds),
    ).fetchone()


class Store:
    def __init__(self, database_url: str):
        conninfo = database_url.replace("postgres://", "postgresql://", 1)
        self.pool = ConnectionPool(conninfo, min_size=1, max_size=12, open=True,
                                   kwargs={"row_factory": dict_row})

    def close(self) -> None:
        self.pool.close()

    def migrate(self) -> None:
        with self.pool.connection() as conn:
            conn.execute(SCHEMA)

    # ── Enqueue ────────────────────────────────────────────────────────────
    def enqueue(self, task: str, payload: dict | None = None, *, queue: str = "default",
                priority: int = 0, max_retries: int = 3, delay_seconds: float = 0.0) -> dict:
        with self.pool.connection() as conn:
            return enqueue_in(conn, task, payload, queue=queue, priority=priority,
                              max_retries=max_retries, delay_seconds=delay_seconds)

    # ── Claim (the crux) ───────────────────────────────────────────────────
    def claim(self, worker_id: str, queues: list[str]) -> Optional[dict]:
        """Atomically claim the highest-priority due job. SKIP LOCKED guarantees
        two workers never take the same row."""
        with self.pool.connection() as conn:
            return conn.execute(
                """
                UPDATE jobs SET
                    status = 'running',
                    locked_by = %s,
                    started_at = now(),
                    heartbeat_at = now(),
                    attempts = attempts + 1,
                    updated_at = now()
                WHERE id = (
                    SELECT id FROM jobs
                    WHERE status = 'pending'
                      AND scheduled_at <= now()
                      AND queue = ANY(%s)
                    ORDER BY priority DESC, scheduled_at ASC
                    FOR UPDATE SKIP LOCKED
                    LIMIT 1
                )
                RETURNING *
                """,
                (worker_id, queues),
            ).fetchone()

    def heartbeat(self, job_id: int, worker_id: str) -> bool:
        """Refresh the lease. Returns False if this worker no longer owns the job
        (the monitor requeued it), so the caller knows its result will be ignored."""
        with self.pool.connection() as conn:
            row = conn.execute(
                """UPDATE jobs SET heartbeat_at = now()
                   WHERE id = %s AND locked_by = %s AND status = 'running'
                   RETURNING id""",
                (job_id, worker_id),
            ).fetchone()
            return row is not None

    @staticmethod
    def _owner_clause(worker_id: Optional[str]) -> tuple[str, tuple]:
        """Fencing: when a worker_id is given, a state change only applies if that
        worker still holds the job. A worker whose job was requeued after a missed
        heartbeat (a "zombie") can then no longer overwrite the new owner's work."""
        if worker_id is None:
            return "", ()
        return " AND status='running' AND locked_by=%s", (worker_id,)

    # ── Complete / fail ────────────────────────────────────────────────────
    def complete(self, job_id: int, result: Any, *, worker_id: Optional[str] = None) -> Optional[dict]:
        """Mark a job succeeded. With worker_id, only if that worker still owns it;
        returns None when the lease was lost (the result is discarded)."""
        fence, fargs = self._owner_clause(worker_id)
        with self.pool.connection() as conn:
            row = conn.execute(
                f"""UPDATE jobs SET status='succeeded', result=%s::jsonb, finished_at=now(),
                          updated_at=now(), last_error=NULL
                   WHERE id=%s{fence} RETURNING *""",
                (json.dumps(result), job_id, *fargs),
            ).fetchone()
            if row and row["workflow_id"]:
                self._advance_workflow(conn, row["workflow_id"])
            return row

    def fail(self, job_id: int, error: str, backoff_seconds: float, *,
             worker_id: Optional[str] = None) -> Optional[dict]:
        """Record a failed attempt. Retry with backoff if attempts remain, else
        move to the dead-letter state and fail the workflow if it's part of one.
        With worker_id, only applies if that worker still owns the job; returns
        None when the lease was lost."""
        fence, fargs = self._owner_clause(worker_id)
        with self.pool.connection() as conn:
            job = conn.execute(f"SELECT * FROM jobs WHERE id=%s{fence} FOR UPDATE",
                               (job_id, *fargs)).fetchone()
            if job is None:
                return None
            new_retry = job["retry_count"] + 1
            if new_retry <= job["max_retries"]:
                row = conn.execute(
                    """UPDATE jobs SET status='pending', retry_count=%s, last_error=%s,
                              locked_by=NULL, heartbeat_at=NULL,
                              scheduled_at = now() + make_interval(secs => %s), updated_at=now()
                       WHERE id=%s RETURNING *""",
                    (new_retry, error, backoff_seconds, job_id),
                ).fetchone()
            else:
                row = conn.execute(
                    """UPDATE jobs SET status='dead', retry_count=%s, last_error=%s,
                              finished_at=now(), locked_by=NULL, updated_at=now()
                       WHERE id=%s RETURNING *""",
                    (new_retry, error, job_id),
                ).fetchone()
                if row["workflow_id"]:
                    self._fail_workflow(conn, row["workflow_id"])
            return row

    # ── Heartbeat monitor: requeue crashed workers' jobs ───────────────────
    def requeue_stale(self, stale_seconds: int, backoff_seconds: float) -> int:
        """Any running job whose heartbeat is older than stale_seconds is assumed
        to belong to a crashed worker and is requeued (counting as a failed
        attempt, so a job that keeps killing workers eventually dead-letters)."""
        with self.pool.connection() as conn:
            rows = conn.execute(
                """SELECT id, retry_count, max_retries, workflow_id FROM jobs
                   WHERE status='running' AND heartbeat_at < now() - make_interval(secs => %s)
                   FOR UPDATE SKIP LOCKED""",
                (stale_seconds,),
            ).fetchall()
            n = 0
            for job in rows:
                new_retry = job["retry_count"] + 1
                if new_retry <= job["max_retries"]:
                    conn.execute(
                        """UPDATE jobs SET status='pending', retry_count=%s,
                                  last_error='worker heartbeat timeout (requeued)',
                                  locked_by=NULL, heartbeat_at=NULL,
                                  scheduled_at=now() + make_interval(secs => %s), updated_at=now()
                           WHERE id=%s""",
                        (new_retry, backoff_seconds, job["id"]),
                    )
                else:
                    conn.execute(
                        """UPDATE jobs SET status='dead', retry_count=%s,
                                  last_error='worker heartbeat timeout (max retries)',
                                  finished_at=now(), locked_by=NULL, updated_at=now()
                           WHERE id=%s""",
                        (new_retry, job["id"]),
                    )
                    if job["workflow_id"]:
                        self._fail_workflow(conn, job["workflow_id"])
                n += 1
            return n

    # ── Dead-letter: manual retry ──────────────────────────────────────────
    def retry(self, job_id: int) -> Optional[dict]:
        """Send a dead (or cancelled stand-alone) job back to the queue with a
        fresh retry budget. Returns None if the job is not in a retryable state.
        Workflow steps are not retryable individually (their DAG already failed)."""
        with self.pool.connection() as conn:
            return conn.execute(
                """UPDATE jobs SET status='pending', retry_count=0, scheduled_at=now(),
                          locked_by=NULL, heartbeat_at=NULL, finished_at=NULL, updated_at=now()
                   WHERE id=%s AND status IN ('dead','cancelled') AND workflow_id IS NULL
                   RETURNING *""",
                (job_id,),
            ).fetchone()

    # ── DAG workflows ──────────────────────────────────────────────────────
    def submit_workflow(self, name: str, steps: list[dict]) -> dict:
        """steps: [{step, task, payload?, depends_on?, priority?, max_retries?}].
        Steps with no dependencies start 'pending'; the rest start 'blocked'."""
        names = {s["step"] for s in steps}
        for s in steps:
            for dep in s.get("depends_on", []):
                if dep not in names:
                    raise ValueError(f"step {s['step']!r} depends on unknown step {dep!r}")
        with self.pool.connection() as conn:
            wf = conn.execute(
                "INSERT INTO workflows (name) VALUES (%s) RETURNING *", (name,)
            ).fetchone()
            for s in steps:
                deps = s.get("depends_on", [])
                status = "pending" if not deps else "blocked"
                conn.execute(
                    """INSERT INTO jobs (task, payload, queue, priority, max_retries,
                                         status, workflow_id, step_name, depends_on)
                       VALUES (%s,%s::jsonb,%s,%s,%s,%s,%s,%s,%s)""",
                    (s["task"], json.dumps(s.get("payload", {})), s.get("queue", "default"),
                     s.get("priority", 0), s.get("max_retries", 3), status,
                     wf["id"], s["step"], deps),
                )
            return wf

    def _advance_workflow(self, conn, workflow_id) -> None:
        """After a step succeeds: unblock steps whose deps are all satisfied, and
        mark the workflow succeeded when every step is done."""
        done = {r["step_name"] for r in conn.execute(
            "SELECT step_name FROM jobs WHERE workflow_id=%s AND status='succeeded'",
            (workflow_id,)).fetchall()}
        blocked = conn.execute(
            "SELECT id, depends_on FROM jobs WHERE workflow_id=%s AND status='blocked'",
            (workflow_id,)).fetchall()
        for job in blocked:
            if all(dep in done for dep in job["depends_on"]):
                conn.execute("UPDATE jobs SET status='pending', updated_at=now() WHERE id=%s",
                             (job["id"],))
        remaining = conn.execute(
            "SELECT count(*) AS n FROM jobs WHERE workflow_id=%s AND status <> 'succeeded'",
            (workflow_id,)).fetchone()["n"]
        if remaining == 0:
            conn.execute("UPDATE workflows SET status='succeeded' WHERE id=%s", (workflow_id,))

    def _fail_workflow(self, conn, workflow_id) -> None:
        """A step dead-lettered: cancel remaining blocked/pending steps and mark
        the workflow failed."""
        conn.execute(
            """UPDATE jobs SET status='cancelled', updated_at=now()
               WHERE workflow_id=%s AND status IN ('blocked','pending')""",
            (workflow_id,))
        conn.execute("UPDATE workflows SET status='failed' WHERE id=%s", (workflow_id,))

    # ── Reads for the API / dashboard ──────────────────────────────────────
    def get_job(self, job_id: int) -> Optional[dict]:
        with self.pool.connection() as conn:
            return conn.execute("SELECT * FROM jobs WHERE id=%s", (job_id,)).fetchone()

    def list_jobs(self, limit: int = 100, status: Optional[str] = None) -> list[dict]:
        with self.pool.connection() as conn:
            if status:
                return conn.execute(
                    "SELECT * FROM jobs WHERE status=%s ORDER BY id DESC LIMIT %s",
                    (status, limit)).fetchall()
            return conn.execute(
                "SELECT * FROM jobs ORDER BY id DESC LIMIT %s", (limit,)).fetchall()

    def stats(self) -> dict:
        with self.pool.connection() as conn:
            by_status = {r["status"]: r["n"] for r in conn.execute(
                "SELECT status, count(*) AS n FROM jobs GROUP BY status").fetchall()}
            depth = conn.execute(
                "SELECT count(*) AS n FROM jobs WHERE status='pending' AND scheduled_at<=now()"
            ).fetchone()["n"]
            return {"by_status": by_status, "queue_depth": depth}

    def get_workflow(self, workflow_id) -> Optional[dict]:
        with self.pool.connection() as conn:
            wf = conn.execute("SELECT * FROM workflows WHERE id=%s", (workflow_id,)).fetchone()
            if not wf:
                return None
            steps = conn.execute(
                """SELECT id, step_name, task, status, depends_on, retry_count, last_error
                   FROM jobs WHERE workflow_id=%s ORDER BY id""", (workflow_id,)).fetchall()
            wf["steps"] = steps
            return wf


def backoff_delay(retry_count: int, base: float, cap: float) -> float:
    """Exponential backoff: base * 2**retry_count, capped."""
    return min(base * math.pow(2, retry_count), cap)
