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
from datetime import datetime
from typing import Any, Optional

from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

from .cron import CronError, parse as parse_cron
from .metrics import METRICS_SCHEMA, MetricsMixin

# Job lifecycle:
#   pending   → claimable now (scheduled_at <= now)
#   blocked   → a DAG step waiting on upstream steps (not claimable)
#   running   → claimed by a worker, heartbeating
#   succeeded → done
#   failed    → attempt failed, will retry (transient state between attempts)
#   dead      → exhausted retries → dead-letter
#   cancelled → a DAG step whose upstream failed

NOTIFY_CHANNEL = "qforge_jobs"

SCHEMA = """
-- Several processes (api, monitor, workers) migrate on startup; serialise them.
SELECT pg_advisory_xact_lock(727274);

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

-- Recurring (cron) jobs. One row per schedule; the monitor's scheduler tick turns
-- due rows into ordinary jobs. See Store.tick_schedules for the no-duplicates rule.
ALTER TABLE jobs ADD COLUMN IF NOT EXISTS schedule_name text;

CREATE TABLE IF NOT EXISTS schedules (
  name             text PRIMARY KEY,
  cron             text NOT NULL,
  task             text NOT NULL,
  payload          jsonb NOT NULL DEFAULT '{}',
  queue            text NOT NULL DEFAULT 'default',
  priority         int  NOT NULL DEFAULT 0,
  max_retries      int  NOT NULL DEFAULT 3,
  allow_overlap    boolean NOT NULL DEFAULT false,
  enabled          boolean NOT NULL DEFAULT true,
  source           text NOT NULL DEFAULT 'api',     -- api | code
  next_run_at      timestamptz NOT NULL,
  last_run_at      timestamptz,
  last_job_id      bigint,
  skipped_runs     int  NOT NULL DEFAULT 0,
  last_skip_reason text,
  created_at       timestamptz NOT NULL DEFAULT now(),
  updated_at       timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS schedules_due_idx ON schedules (next_run_at) WHERE enabled;

-- Instant pickup: whenever a job becomes 'pending' (new, retried, requeued, DAG
-- step unblocked, cron fired) tell listening workers which queue has work.
-- NOTIFY is transactional: it is delivered only when the enqueuing transaction
-- commits, so a worker is never woken for a job it can't see yet.
CREATE OR REPLACE FUNCTION qforge_notify_job() RETURNS trigger AS $$
BEGIN
  PERFORM pg_notify('qforge_jobs', NEW.queue);
  RETURN NULL;
END $$ LANGUAGE plpgsql;
DROP TRIGGER IF EXISTS jobs_notify ON jobs;
CREATE TRIGGER jobs_notify AFTER INSERT OR UPDATE OF status ON jobs
  FOR EACH ROW WHEN (NEW.status = 'pending') EXECUTE FUNCTION qforge_notify_job();

-- Job history: one row per status change, written by a trigger so that EVERY code
-- path (API, transactional enqueue from user code, retries, crash requeue, DAG
-- unblocking, cron) is recorded the same way and none can forget to log. The jobs
-- row keeps only the latest error; job_events keeps every attempt's error, worker,
-- duration and retry time. ON DELETE CASCADE: deleting a job deletes its history.
CREATE TABLE IF NOT EXISTS job_events (
  id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  job_id      bigint NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
  at          timestamptz NOT NULL DEFAULT clock_timestamp(),
  kind        text NOT NULL,        -- see qforge_job_event() below
  from_status text,
  to_status   text NOT NULL,
  attempt     int  NOT NULL DEFAULT 0,
  worker      text,
  error       text,
  retry_at    timestamptz,
  duration_ms double precision
);
CREATE INDEX IF NOT EXISTS job_events_job_idx ON job_events (job_id, id);

CREATE OR REPLACE FUNCTION qforge_job_event() RETURNS trigger AS $$
DECLARE
  k text;
  dur double precision;
BEGIN
  -- Opt out per database or role: ALTER DATABASE mydb SET qforge.history = 'off';
  IF current_setting('qforge.history', true) = 'off' THEN
    RETURN NULL;
  END IF;
  IF TG_OP = 'INSERT' THEN
    INSERT INTO job_events (job_id, kind, to_status, attempt)
    VALUES (NEW.id, 'enqueued', NEW.status, NEW.attempts);
    RETURN NULL;
  END IF;
  IF NEW.status IS NOT DISTINCT FROM OLD.status THEN
    RETURN NULL;
  END IF;
  k := CASE
    WHEN OLD.status = 'pending'  AND NEW.status = 'running'   THEN 'started'
    WHEN OLD.status = 'running'  AND NEW.status = 'succeeded' THEN 'succeeded'
    WHEN OLD.status = 'running'  AND NEW.status = 'pending'   THEN 'failed'      -- will retry
    WHEN OLD.status = 'running'  AND NEW.status = 'dead'      THEN 'dead'
    WHEN OLD.status = 'blocked'  AND NEW.status = 'pending'   THEN 'unblocked'
    WHEN OLD.status IN ('dead', 'cancelled') AND NEW.status = 'pending' THEN 'retried'
    WHEN NEW.status = 'cancelled' THEN 'cancelled'
    WHEN NEW.status = 'dead'      THEN 'dead'
    ELSE 'status_changed'
  END;
  IF OLD.status = 'running' AND OLD.started_at IS NOT NULL THEN
    dur := extract(epoch FROM clock_timestamp() - OLD.started_at) * 1000;
  END IF;
  INSERT INTO job_events (job_id, kind, from_status, to_status, attempt, worker,
                          error, retry_at, duration_ms)
  VALUES (NEW.id, k, OLD.status, NEW.status, NEW.attempts,
          COALESCE(NEW.locked_by, OLD.locked_by),
          CASE WHEN k IN ('failed', 'dead') THEN NEW.last_error END,
          CASE WHEN k = 'failed' THEN NEW.scheduled_at END,
          dur);
  RETURN NULL;
END $$ LANGUAGE plpgsql;
DROP TRIGGER IF EXISTS jobs_history ON jobs;
CREATE TRIGGER jobs_history AFTER INSERT OR UPDATE OF status ON jobs
  FOR EACH ROW EXECUTE FUNCTION qforge_job_event();

-- Retention: finished jobs (and, through ON DELETE CASCADE, their history) are
-- deleted after a per-status age. One row holds the policy so the API, the
-- dashboard and every monitor share it without a restart. 0 hours = keep forever.
CREATE TABLE IF NOT EXISTS retention_policy (
  id              smallint PRIMARY KEY DEFAULT 1 CHECK (id = 1),
  enabled         boolean NOT NULL DEFAULT true,
  succeeded_hours int NOT NULL DEFAULT 168 CHECK (succeeded_hours >= 0),  -- 7 days
  dead_hours      int NOT NULL DEFAULT 720 CHECK (dead_hours >= 0),       -- 30 days
  cancelled_hours int NOT NULL DEFAULT 168 CHECK (cancelled_hours >= 0),  -- 7 days
  last_run_at     timestamptz,
  last_deleted    jsonb NOT NULL DEFAULT '{}',
  total_deleted   bigint NOT NULL DEFAULT 0,
  updated_at      timestamptz NOT NULL DEFAULT now()
);
INSERT INTO retention_policy (id) VALUES (1) ON CONFLICT (id) DO NOTHING;

-- Lets the purge find the oldest finished stand-alone jobs without a full scan.
-- (Cancelled DAG steps have no finished_at, hence the COALESCE.)
CREATE INDEX IF NOT EXISTS jobs_finished_idx
  ON jobs (status, (COALESCE(finished_at, updated_at)))
  WHERE status IN ('succeeded', 'dead', 'cancelled') AND workflow_id IS NULL;
"""

# Every value job_events.kind can take (the dashboard colours each one).
EVENT_KINDS = ("enqueued", "started", "succeeded", "failed", "dead", "unblocked",
               "retried", "cancelled", "status_changed")

# Job statuses that mean "a previous run of this schedule hasn't finished yet".
ACTIVE_STATUSES = ("pending", "running", "failed", "blocked")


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


# ── Retention ─────────────────────────────────────────────────────────────
# Finished stand-alone job statuses the purge deletes, and the policy column that
# holds each one's maximum age in hours.
RETENTION_FIELDS = {"succeeded": "succeeded_hours", "dead": "dead_hours",
                    "cancelled": "cancelled_hours"}
MAX_RETENTION_HOURS = 87_600   # 10 years

_JOB_AGE = "COALESCE(finished_at, updated_at)"

# A finished workflow is deleted as a whole (its steps go with it through ON
# DELETE CASCADE), never step by step: _advance_workflow decides what to unblock
# from the steps that are 'succeeded', so deleting one step of a workflow that is
# still running would strand the steps that depend on it. A workflow qualifies
# once it is succeeded/failed, none of its steps is still active (a parallel step
# of a failed workflow may still be running) and its newest step is old enough.
_WF_DOOMED = """
  SELECT w.id,
         (SELECT count(*) FROM jobs j WHERE j.workflow_id = w.id) AS njobs
  FROM workflows w
  WHERE ((w.status = 'succeeded' AND %(s)s > 0) OR (w.status = 'failed' AND %(d)s > 0))
    AND NOT EXISTS (SELECT 1 FROM jobs j WHERE j.workflow_id = w.id
                    AND j.status IN ('pending', 'running', 'failed', 'blocked'))
    AND COALESCE((SELECT max(COALESCE(j.finished_at, j.updated_at)) FROM jobs j
                  WHERE j.workflow_id = w.id), w.created_at)
        < now() - make_interval(hours => CASE w.status WHEN 'succeeded' THEN %(s)s ELSE %(d)s END)
"""


def _check_hours(name: str, v: Any) -> int:
    if isinstance(v, bool) or not isinstance(v, int) or not 0 <= v <= MAX_RETENTION_HOURS:
        raise ValueError(f"{name} must be a whole number of hours from 0 to {MAX_RETENTION_HOURS}")
    return v


class RetentionMixin:
    """Retention for Store: read/change the policy, preview it, and purge.

    Deletes happen in small batches, each in its own short transaction, with
    FOR UPDATE SKIP LOCKED so that two monitors purging at once never wait on (or
    double-count) each other, and a big backlog never holds a long lock on `jobs`.
    """
    pool: ConnectionPool

    def get_retention(self) -> dict:
        with self.pool.connection() as conn:
            return conn.execute("SELECT * FROM retention_policy WHERE id = 1").fetchone()

    def set_retention(self, *, enabled: Optional[bool] = None, **hours: int) -> dict:
        """Change any of enabled / succeeded_hours / dead_hours / cancelled_hours."""
        sets, args = [], []
        if enabled is not None:
            sets.append("enabled = %s"); args.append(bool(enabled))
        for col, v in hours.items():
            if col not in RETENTION_FIELDS.values():
                raise ValueError(f"unknown retention field {col!r}")
            if v is not None:
                sets.append(f"{col} = %s"); args.append(_check_hours(col, v))
        with self.pool.connection() as conn:
            if not sets:
                return conn.execute("SELECT * FROM retention_policy WHERE id = 1").fetchone()
            return conn.execute(
                f"UPDATE retention_policy SET {', '.join(sets)}, updated_at = now() "
                "WHERE id = 1 RETURNING *", args).fetchone()

    @staticmethod
    def _policy_hours(policy: dict) -> dict[str, int]:
        return {status: _check_hours(col, policy.get(col, 0) or 0)
                for status, col in RETENTION_FIELDS.items()}

    def retention_preview(self, policy: Optional[dict] = None) -> dict:
        """What a purge would delete right now, without deleting anything, plus
        table sizes and the age of the oldest finished job of each status."""
        hours = self._policy_hours(policy or self.get_retention())
        with self.pool.connection() as conn:
            eligible = {}
            for status, h in hours.items():
                eligible[status] = 0 if h == 0 else conn.execute(
                    f"""SELECT count(*) AS n FROM jobs
                        WHERE status = %s AND workflow_id IS NULL
                          AND {_JOB_AGE} < now() - make_interval(hours => %s)""",
                    (status, h)).fetchone()["n"]
            wf = conn.execute(
                f"SELECT count(*) AS n, COALESCE(sum(njobs), 0) AS jobs FROM ({_WF_DOOMED}) x",
                {"s": hours["succeeded"], "d": hours["dead"]}).fetchone()
            eligible["workflows"] = wf["n"]
            eligible["workflow_jobs"] = int(wf["jobs"])
            oldest = {r["status"]: r["at"] for r in conn.execute(
                f"""SELECT status, min({_JOB_AGE}) AS at FROM jobs
                    WHERE status IN ('succeeded', 'dead', 'cancelled')
                    GROUP BY status""").fetchall()}
            storage = conn.execute(
                """SELECT pg_total_relation_size('jobs') AS jobs_bytes,
                          pg_total_relation_size('job_events') AS history_bytes,
                          pg_total_relation_size('workflows') AS workflows_bytes""").fetchone()
        return {"eligible": eligible, "oldest_finished": oldest, "storage": storage}

    def purge(self, policy: Optional[dict] = None, *, batch_size: int = 1000,
              max_batches: int = 20, record: bool = True) -> dict:
        """Delete finished jobs older than the policy allows; return counts.

        policy defaults to the stored one (its `enabled` flag is not checked here:
        it only switches the monitor's automatic runs, so "purge now" still works).
        At most max_batches batches of batch_size rows per status are deleted per
        call, so one call is bounded; the monitor simply calls again next tick.
        With record, the result is saved as the policy's last run."""
        if batch_size < 1 or max_batches < 1:
            raise ValueError("batch_size and max_batches must be >= 1")
        hours = self._policy_hours(policy or self.get_retention())
        out = {"succeeded": 0, "dead": 0, "cancelled": 0, "workflows": 0, "workflow_jobs": 0}
        for status, h in hours.items():
            if h == 0:
                continue
            for _ in range(max_batches):
                with self.pool.connection() as conn:
                    n = len(conn.execute(
                        f"""WITH doomed AS (
                              SELECT id FROM jobs
                              WHERE status = %s AND workflow_id IS NULL
                                AND {_JOB_AGE} < now() - make_interval(hours => %s)
                              ORDER BY {_JOB_AGE}
                              LIMIT %s
                              FOR UPDATE SKIP LOCKED)
                            DELETE FROM jobs j USING doomed d WHERE j.id = d.id
                            RETURNING j.id""", (status, h, batch_size)).fetchall())
                out[status] += n
                if n < batch_size:
                    break
        if hours["succeeded"] or hours["dead"]:
            for _ in range(max_batches):
                with self.pool.connection() as conn:
                    rows = conn.execute(
                        f"""WITH doomed AS ({_WF_DOOMED} LIMIT %(lim)s FOR UPDATE OF w SKIP LOCKED)
                            DELETE FROM workflows w USING doomed d WHERE w.id = d.id
                            RETURNING d.njobs""",
                        {"s": hours["succeeded"], "d": hours["dead"],
                         "lim": batch_size}).fetchall()
                out["workflows"] += len(rows)
                out["workflow_jobs"] += sum(r["njobs"] for r in rows)
                if len(rows) < batch_size:
                    break
        out["jobs"] = out["succeeded"] + out["dead"] + out["cancelled"] + out["workflow_jobs"]
        if record:
            with self.pool.connection() as conn:
                conn.execute(
                    """UPDATE retention_policy SET last_run_at = now(), last_deleted = %s::jsonb,
                              total_deleted = total_deleted + %s WHERE id = 1""",
                    (json.dumps(out), out["jobs"]))
        return out


class Store(RetentionMixin, MetricsMixin):
    def __init__(self, database_url: str):
        conninfo = database_url.replace("postgres://", "postgresql://", 1)
        self.pool = ConnectionPool(conninfo, min_size=1, max_size=12, open=True,
                                   kwargs={"row_factory": dict_row})

    def close(self) -> None:
        self.pool.close()

    def migrate(self) -> None:
        with self.pool.connection() as conn:
            conn.execute(SCHEMA + METRICS_SCHEMA)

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

    # ── Recurring (cron) schedules ─────────────────────────────────────────
    SCHEDULE_FIELDS = ("cron", "task", "payload", "queue", "priority", "max_retries",
                       "allow_overlap")

    @staticmethod
    def _validate_schedule(name: str, cron: str, task: str, max_retries: int) -> None:
        if not name or not isinstance(name, str) or len(name) > 200:
            raise ValueError("schedule name must be 1-200 characters")
        if not task or not isinstance(task, str):
            raise ValueError("task must be a non-empty string")
        if max_retries < 0:
            raise ValueError("max_retries must be >= 0")
        try:
            parse_cron(cron)
        except CronError as e:
            raise ValueError(f"invalid cron expression: {e}") from e

    def upsert_schedule(self, name: str, cron: str, task: str, payload: dict | None = None, *,
                        queue: str = "default", priority: int = 0, max_retries: int = 3,
                        allow_overlap: bool = False, enabled: bool = True,
                        source: str = "api", keep_enabled: bool = False) -> dict:
        """Create or update a schedule by name. Changing the cron expression
        recomputes the next run; other edits keep it. With keep_enabled (used when
        workers sync schedules declared in code) an existing schedule keeps its
        paused/enabled state, so a pause from the dashboard survives restarts."""
        self._validate_schedule(name, cron, task, max_retries)
        with self.pool.connection() as conn:
            now = conn.execute("SELECT now() AS now").fetchone()["now"]
            nxt = parse_cron(cron).next_after(now)
            enabled_sql = "schedules.enabled" if keep_enabled else "EXCLUDED.enabled"
            return conn.execute(
                f"""INSERT INTO schedules (name, cron, task, payload, queue, priority,
                                           max_retries, allow_overlap, enabled, source, next_run_at)
                    VALUES (%s,%s,%s,%s::jsonb,%s,%s,%s,%s,%s,%s,%s)
                    ON CONFLICT (name) DO UPDATE SET
                      next_run_at = CASE WHEN schedules.cron IS DISTINCT FROM EXCLUDED.cron
                                         THEN EXCLUDED.next_run_at ELSE schedules.next_run_at END,
                      cron = EXCLUDED.cron, task = EXCLUDED.task, payload = EXCLUDED.payload,
                      queue = EXCLUDED.queue, priority = EXCLUDED.priority,
                      max_retries = EXCLUDED.max_retries, allow_overlap = EXCLUDED.allow_overlap,
                      enabled = {enabled_sql}, source = EXCLUDED.source, updated_at = now()
                    RETURNING *""",
                (name, cron, task, json.dumps(payload or {}), queue, priority, max_retries,
                 allow_overlap, enabled, source, nxt),
            ).fetchone()

    def sync_code_schedules(self, specs: dict[str, dict]) -> list[str]:
        """Upsert schedules declared in code with @task(..., cron=...)."""
        for name, spec in specs.items():
            self.upsert_schedule(name, source="code", keep_enabled=True, **spec)
        return sorted(specs)

    def list_schedules(self) -> list[dict]:
        with self.pool.connection() as conn:
            return conn.execute(
                """SELECT s.*, j.status AS last_job_status
                   FROM schedules s LEFT JOIN jobs j ON j.id = s.last_job_id
                   ORDER BY s.name""").fetchall()

    def get_schedule(self, name: str) -> Optional[dict]:
        with self.pool.connection() as conn:
            return conn.execute(
                """SELECT s.*, j.status AS last_job_status
                   FROM schedules s LEFT JOIN jobs j ON j.id = s.last_job_id
                   WHERE s.name = %s""", (name,)).fetchone()

    def set_schedule_enabled(self, name: str, enabled: bool) -> Optional[dict]:
        """Pause or resume. Resuming starts from the next fire time after now, so
        runs missed while paused are not replayed."""
        with self.pool.connection() as conn:
            s = conn.execute("SELECT * FROM schedules WHERE name=%s FOR UPDATE",
                             (name,)).fetchone()
            if s is None:
                return None
            now = conn.execute("SELECT now() AS now").fetchone()["now"]
            nxt = parse_cron(s["cron"]).next_after(now) if enabled and not s["enabled"] \
                else s["next_run_at"]
            return conn.execute(
                """UPDATE schedules SET enabled=%s, next_run_at=%s, updated_at=now()
                   WHERE name=%s RETURNING *""", (enabled, nxt, name)).fetchone()

    def delete_schedule(self, name: str) -> bool:
        """Remove a schedule. Jobs it already enqueued are left alone."""
        with self.pool.connection() as conn:
            return conn.execute("DELETE FROM schedules WHERE name=%s RETURNING name",
                                (name,)).fetchone() is not None

    @staticmethod
    def _enqueue_for_schedule(conn, s: dict) -> dict:
        return conn.execute(
            """INSERT INTO jobs (task, payload, queue, priority, max_retries, schedule_name)
               VALUES (%s, %s::jsonb, %s, %s, %s, %s) RETURNING *""",
            (s["task"], json.dumps(s["payload"]), s["queue"], s["priority"],
             s["max_retries"], s["name"]),
        ).fetchone()

    def run_schedule_now(self, name: str) -> Optional[dict]:
        """Enqueue one run immediately (e.g. to test it). The regular timetable
        is unchanged. Returns the new job, or None if no such schedule."""
        with self.pool.connection() as conn:
            s = conn.execute("SELECT * FROM schedules WHERE name=%s FOR UPDATE",
                             (name,)).fetchone()
            if s is None:
                return None
            job = self._enqueue_for_schedule(conn, s)
            conn.execute("""UPDATE schedules SET last_run_at=now(), last_job_id=%s,
                                   updated_at=now() WHERE name=%s""", (job["id"], name))
            return job

    def tick_schedules(self, max_lateness_seconds: float = 600, limit: int = 100) -> list[dict]:
        """Turn every due schedule into a job, then move it to its next fire time.

        No duplicates, even with several monitors running: each due row is locked
        with FOR UPDATE SKIP LOCKED (the same trick as claiming a job), and the job
        INSERT plus the next_run_at UPDATE commit in ONE transaction. A second
        scheduler either skips the locked row or, once it is committed, no longer
        sees it as due.

        Missed runs (scheduler down) are coalesced: at most one catch-up run, and
        none at all if it is more than max_lateness_seconds late. A schedule with
        allow_overlap=false skips a run while its previous job is still pending or
        running. Returns one dict per due schedule: {name, job_id | None, skipped}."""
        out: list[dict] = []
        with self.pool.connection() as conn:
            due = conn.execute(
                """SELECT * FROM schedules
                   WHERE enabled AND next_run_at <= now()
                   ORDER BY next_run_at
                   FOR UPDATE SKIP LOCKED
                   LIMIT %s""", (limit,)).fetchall()
            if not due:
                return out
            now: datetime = conn.execute("SELECT now() AS now").fetchone()["now"]
            for s in due:
                try:
                    nxt = parse_cron(s["cron"]).next_after(now)
                except CronError as e:   # edited by hand into something invalid
                    conn.execute("""UPDATE schedules SET enabled=false, last_skip_reason=%s,
                                           updated_at=now() WHERE name=%s""",
                                 (f"disabled: invalid cron ({e})", s["name"]))
                    out.append({"name": s["name"], "job_id": None, "skipped": "invalid cron"})
                    continue
                late = (now - s["next_run_at"]).total_seconds()
                skip = None
                if late > max_lateness_seconds:
                    skip = (f"missed run at {s['next_run_at']:%Y-%m-%d %H:%M} UTC "
                            f"({int(late)}s late, limit {int(max_lateness_seconds)}s)")
                elif not s["allow_overlap"] and s["last_job_id"] is not None:
                    prev = conn.execute("SELECT status FROM jobs WHERE id=%s",
                                        (s["last_job_id"],)).fetchone()
                    if prev and prev["status"] in ACTIVE_STATUSES:
                        skip = f"previous run (job {s['last_job_id']}) still {prev['status']}"
                if skip:
                    conn.execute(
                        """UPDATE schedules SET next_run_at=%s, skipped_runs=skipped_runs+1,
                                  last_skip_reason=%s, updated_at=now() WHERE name=%s""",
                        (nxt, skip, s["name"]))
                    out.append({"name": s["name"], "job_id": None, "skipped": skip})
                    continue
                job = self._enqueue_for_schedule(conn, s)
                conn.execute(
                    """UPDATE schedules SET next_run_at=%s, last_run_at=now(), last_job_id=%s,
                              updated_at=now() WHERE name=%s""",
                    (nxt, job["id"], s["name"]))
                out.append({"name": s["name"], "job_id": job["id"], "skipped": None})
        return out

    # ── Reads for the API / dashboard ──────────────────────────────────────
    def get_job(self, job_id: int) -> Optional[dict]:
        with self.pool.connection() as conn:
            return conn.execute("SELECT * FROM jobs WHERE id=%s", (job_id,)).fetchone()

    def job_events(self, job_id: int, limit: int = 500) -> list[dict]:
        """A job's history, oldest first: every status change with the attempt
        number, the worker, the error and retry time of failed attempts, and how
        long each run took. Capped at `limit` rows (the newest are kept)."""
        with self.pool.connection() as conn:
            return conn.execute(
                """SELECT * FROM (
                     SELECT * FROM job_events WHERE job_id=%s ORDER BY id DESC LIMIT %s
                   ) e ORDER BY id""", (job_id, limit)).fetchall()

    def list_jobs(self, limit: int = 100, status: Optional[str] = None, *,
                  task: Optional[str] = None, queue: Optional[str] = None,
                  schedule: Optional[str] = None) -> list[dict]:
        """Newest first, optionally filtered by exact status, task, queue and schedule name."""
        where, args = [], []
        for col, val in (("status", status), ("task", task), ("queue", queue),
                         ("schedule_name", schedule)):
            if val:
                where.append(f"{col}=%s")
                args.append(val)
        sql = "SELECT * FROM jobs" + (" WHERE " + " AND ".join(where) if where else "")
        with self.pool.connection() as conn:
            return conn.execute(sql + " ORDER BY id DESC LIMIT %s", (*args, limit)).fetchall()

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
