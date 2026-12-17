"""Metrics: a Prometheus `/metrics` endpoint and the dashboard's Task health panel.

Two kinds of numbers come out of here.

1. Gauges, computed fresh on every scrape straight from the `jobs` table: how many
   jobs are in each status per queue, how many are due right now, and how long the
   oldest due job has been waiting. Any API instance gives the same answer, because
   the database is the source of truth, not one process's memory.

2. Counters and a run-time histogram (`qforge_job_events_total`,
   `qforge_job_run_duration_seconds`). Prometheus needs these to only ever go up.
   Counting `job_events` rows directly would not work: retention deletes old rows, so
   the count would drop and Prometheus would see a counter "reset". Instead, the
   monitor (and every scrape) folds NEW history rows into small running-total tables
   (`job_counters`, `job_runtime`) that are never purged.

   "New" is the tricky part. Ids are handed out when a row is inserted, not when its
   transaction commits, so a slow transaction can commit id 10 after id 11 is already
   visible. A plain "id > last seen id" watermark would skip it forever. So every
   history row records the id of the transaction that wrote it (`txid`), and each pass
   counts the transactions in [last watermark, oldest still-running transaction). Every
   transaction below that upper bound has finished, so its rows are all visible (or it
   rolled back and has none): nothing is counted twice and nothing is missed.
"""
from __future__ import annotations

import math
from typing import Any, Optional

from psycopg_pool import ConnectionPool

METRICS_SCHEMA = """
-- Metrics (see app/metrics.py). The transaction that wrote each history row, so the
-- aggregator can count rows exactly once even when transactions commit out of order.
-- Added without a default first, so upgrading does not rewrite the table; rows written
-- before the upgrade keep NULL and are simply not counted.
ALTER TABLE job_events ADD COLUMN IF NOT EXISTS txid bigint;
ALTER TABLE job_events ALTER COLUMN txid SET DEFAULT (pg_current_xact_id()::text)::bigint;
-- BRIN: a few KB that lets range scans on these append-only columns skip old blocks.
-- autosummarize: autovacuum summarizes each new block range once it fills up.
CREATE INDEX IF NOT EXISTS job_events_txid_brin ON job_events USING brin (txid)
  WITH (autosummarize = on);
CREATE INDEX IF NOT EXISTS job_events_at_brin ON job_events USING brin (at)
  WITH (autosummarize = on);

-- Running totals. Never touched by retention, so Prometheus counters never go down.
CREATE TABLE IF NOT EXISTS job_counters (
  task  text NOT NULL,
  queue text NOT NULL,
  kind  text NOT NULL,           -- a job_events.kind: enqueued, started, succeeded, failed, dead...
  n     bigint NOT NULL DEFAULT 0,
  PRIMARY KEY (task, queue, kind)
);
CREATE TABLE IF NOT EXISTS job_runtime (
  task        text NOT NULL,
  queue       text NOT NULL,
  le          double precision NOT NULL,   -- histogram bucket upper bound in seconds ('Infinity' = +Inf)
  n           bigint NOT NULL DEFAULT 0,   -- runs that landed in this bucket (not cumulative)
  sum_seconds double precision NOT NULL DEFAULT 0,
  PRIMARY KEY (task, queue, le)
);
CREATE TABLE IF NOT EXISTS metrics_state (
  id             smallint PRIMARY KEY DEFAULT 1 CHECK (id = 1),
  done_below     bigint NOT NULL DEFAULT 0,   -- every transaction id below this is counted
  last_run_at    timestamptz,
  events_counted bigint NOT NULL DEFAULT 0
);
INSERT INTO metrics_state (id) VALUES (1) ON CONFLICT (id) DO NOTHING;
"""

# Run-time histogram buckets in seconds (Prometheus' defaults, plus 30 s, 1 min and 5 min
# because background jobs run longer than web requests).
BUCKETS = (0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 300)

# The task-health window the dashboard and API accept, in minutes (1 minute to 1 day).
MAX_WINDOW_MINUTES = 1440

# One run of a job ends with one of these history events, which carry its duration.
RUN_END_KINDS = ("succeeded", "failed", "dead")


def _escape(v: Any) -> str:
    """Escape a Prometheus label value: backslash, double quote and newline."""
    return str(v).replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")


def _labels(**kv: Any) -> str:
    return "{" + ",".join(f'{k}="{_escape(v)}"' for k, v in kv.items()) + "}" if kv else ""


def _num(v: float) -> str:
    if v == math.inf:
        return "+Inf"
    if isinstance(v, float) and v.is_integer() and abs(v) < 1e15:
        return str(int(v))
    return repr(float(v)) if isinstance(v, float) else str(v)


class _Family:
    """One metric family in the Prometheus text format: HELP, TYPE, then samples."""

    def __init__(self, name: str, kind: str, help_: str):
        self.name, self.kind, self.help = name, kind, help_
        self.samples: list[tuple[str, dict, float]] = []

    def add(self, value: float, suffix: str = "", **labels: Any) -> None:
        self.samples.append((suffix, labels, value))

    def render(self) -> str:
        out = [f"# HELP {self.name} {self.help}", f"# TYPE {self.name} {self.kind}"]
        out += [f"{self.name}{s}{_labels(**l)} {_num(v)}" for s, l, v in self.samples]
        return "\n".join(out)


class MetricsMixin:
    """Metrics for Store: aggregate history into counters, render /metrics, and
    summarise recent task health for the dashboard."""
    pool: ConnectionPool

    def aggregate_metrics(self) -> Optional[int]:
        """Fold history rows from newly finished transactions into the running
        totals. Returns how many rows were counted, or None if another process is
        aggregating right now (it holds the state row; we simply skip this pass)."""
        with self.pool.connection() as conn:
            state = conn.execute(
                "SELECT done_below FROM metrics_state WHERE id = 1 FOR UPDATE SKIP LOCKED"
            ).fetchone()
            if state is None:
                return None
            # The oldest transaction still running anywhere. Everything below it has
            # committed or rolled back, so its history rows are final.
            hi = conn.execute(
                "SELECT (pg_snapshot_xmin(pg_current_snapshot())::text)::bigint AS x"
            ).fetchone()["x"]
            lo = state["done_below"]
            # A BRIN index can only skip block ranges it has summarized; new ones are
            # always scanned. Summarize what filled up since the last pass (cheap: only
            # new ranges), so an idle pass reads at most the last partial range.
            conn.execute("SELECT brin_summarize_new_values('job_events_txid_brin')")
            if hi <= lo:
                conn.execute("UPDATE metrics_state SET last_run_at = now() WHERE id = 1")
                return 0
            window = {"lo": lo, "hi": hi, "buckets": [float(b) for b in (*BUCKETS, math.inf)],
                      "ends": list(RUN_END_KINDS)}
            n = conn.execute(
                """SELECT count(*) AS n FROM job_events e JOIN jobs j ON j.id = e.job_id
                   WHERE e.txid >= %(lo)s AND e.txid < %(hi)s""", window).fetchone()["n"]
            conn.execute(
                """INSERT INTO job_counters (task, queue, kind, n)
                   SELECT j.task, j.queue, e.kind, count(*)
                   FROM job_events e JOIN jobs j ON j.id = e.job_id
                   WHERE e.txid >= %(lo)s AND e.txid < %(hi)s
                   GROUP BY 1, 2, 3
                   ON CONFLICT (task, queue, kind) DO UPDATE SET n = job_counters.n + EXCLUDED.n""",
                window)
            conn.execute(
                """INSERT INTO job_runtime (task, queue, le, n, sum_seconds)
                   SELECT task, queue, le, count(*), sum(secs)
                   FROM (SELECT j.task, j.queue, e.duration_ms / 1000.0 AS secs,
                                (SELECT min(b) FROM unnest(%(buckets)s::float8[]) b
                                 WHERE b >= e.duration_ms / 1000.0) AS le
                         FROM job_events e JOIN jobs j ON j.id = e.job_id
                         WHERE e.txid >= %(lo)s AND e.txid < %(hi)s
                           AND e.kind = ANY(%(ends)s) AND e.duration_ms IS NOT NULL) r
                   GROUP BY 1, 2, 3
                   ON CONFLICT (task, queue, le) DO UPDATE
                     SET n = job_runtime.n + EXCLUDED.n,
                         sum_seconds = job_runtime.sum_seconds + EXCLUDED.sum_seconds""", window)
            conn.execute(
                """UPDATE metrics_state SET done_below = %s, last_run_at = now(),
                          events_counted = events_counted + %s WHERE id = 1""", (hi, n))
            return int(n)

    def render_metrics(self, *, aggregate: bool = True) -> str:
        """The Prometheus text exposition (format 0.0.4) for one scrape."""
        if aggregate:
            self.aggregate_metrics()
        fams: list[_Family] = []

        def fam(name: str, kind: str, help_: str) -> _Family:
            f = _Family(name, kind, help_)
            fams.append(f)
            return f

        with self.pool.connection() as conn:
            jobs = fam("qforge_jobs", "gauge", "Jobs currently in each status, per queue.")
            for r in conn.execute("SELECT queue, status, count(*) AS n FROM jobs "
                                  "GROUP BY 1, 2 ORDER BY 1, 2").fetchall():
                jobs.add(r["n"], queue=r["queue"], status=r["status"])

            due = conn.execute(
                """SELECT queue, count(*) AS n,
                          COALESCE(extract(epoch FROM now() - min(scheduled_at)), 0) AS age
                   FROM jobs WHERE status = 'pending' AND scheduled_at <= now()
                   GROUP BY 1 ORDER BY 1""").fetchall()
            depth = fam("qforge_queue_depth", "gauge",
                        "Pending jobs that are due now and waiting for a worker, per queue.")
            oldest = fam("qforge_oldest_pending_age_seconds", "gauge",
                         "How long the oldest due job has been waiting, per queue. "
                         "Alert on this: it grows when workers are down or too few.")
            for r in due:
                depth.add(r["n"], queue=r["queue"])
                oldest.add(float(r["age"]), queue=r["queue"])

            busy = fam("qforge_busy_workers", "gauge",
                       "Worker threads currently running a job (distinct lease holders).")
            busy.add(conn.execute("SELECT count(DISTINCT locked_by) AS n FROM jobs "
                                  "WHERE status = 'running'").fetchone()["n"])

            ev = fam("qforge_job_events_total", "counter",
                     "Job lifecycle events since metrics began: enqueued, started, "
                     "succeeded, failed (an attempt that will retry), dead, retried, "
                     "unblocked, cancelled, cancel_requested (a running job was asked to stop).")
            for r in conn.execute("SELECT task, queue, kind, n FROM job_counters "
                                  "ORDER BY 1, 2, 3").fetchall():
                ev.add(r["n"], "", task=r["task"], queue=r["queue"], event=r["kind"])

            hist = fam("qforge_job_run_duration_seconds", "histogram",
                       "How long each run of a job took, whatever its outcome.")
            rows = conn.execute("SELECT task, queue, le, n, sum_seconds FROM job_runtime "
                                "ORDER BY 1, 2, 3").fetchall()
            series: dict[tuple[str, str], dict[float, tuple[int, float]]] = {}
            for r in rows:
                series.setdefault((r["task"], r["queue"]), {})[r["le"]] = (r["n"], r["sum_seconds"])
            for (task, queue), by_le in series.items():
                running, total = 0, 0.0
                for le in (*BUCKETS, math.inf):
                    n, s = by_le.get(le, (0, 0.0))
                    running += n
                    total += s
                    hist.add(running, "_bucket", task=task, queue=queue, le=_num(float(le)))
                hist.add(total, "_sum", task=task, queue=queue)
                hist.add(running, "_count", task=task, queue=queue)

            sched = conn.execute("SELECT name, enabled, skipped_runs, last_run_at, next_run_at "
                                 "FROM schedules ORDER BY name").fetchall()
            skipped = fam("qforge_schedule_skipped_runs_total", "counter",
                          "Cron runs skipped (previous run still active, or too late).")
            last = fam("qforge_schedule_last_run_timestamp_seconds", "gauge",
                       "Unix time a schedule last enqueued a job (0 = never).")
            enabled = fam("qforge_schedule_enabled", "gauge", "1 if the schedule is active, 0 if paused.")
            for s in sched:
                skipped.add(s["skipped_runs"], schedule=s["name"])
                last.add(s["last_run_at"].timestamp() if s["last_run_at"] else 0, schedule=s["name"])
                enabled.add(1 if s["enabled"] else 0, schedule=s["name"])

            ret = conn.execute("SELECT total_deleted FROM retention_policy WHERE id = 1").fetchone()
            deleted = fam("qforge_retention_deleted_jobs_total", "counter",
                          "Finished jobs deleted by retention.")
            deleted.add(ret["total_deleted"] if ret else 0)

            size = fam("qforge_table_size_bytes", "gauge", "Disk used by each queue table, with indexes.")
            for r in conn.execute(
                    """SELECT t AS tbl, pg_total_relation_size(t::regclass) AS b
                       FROM unnest(ARRAY['jobs', 'job_events', 'workflows']) t""").fetchall():
                size.add(r["b"], table=r["tbl"])

            st = conn.execute("SELECT last_run_at, events_counted FROM metrics_state "
                              "WHERE id = 1").fetchone()
            agg = fam("qforge_metrics_last_aggregation_timestamp_seconds", "gauge",
                      "Unix time history was last folded into the counters.")
            agg.add(st["last_run_at"].timestamp() if st and st["last_run_at"] else 0)
        return "\n".join(f.render() for f in fams) + "\n"

    def task_health(self, minutes: int = 60) -> dict:
        """Per task and queue over the last `minutes`: runs, outcomes and run-time
        percentiles, read from job history. Plus each queue's backlog right now."""
        if isinstance(minutes, bool) or not isinstance(minutes, int) \
                or not 1 <= minutes <= MAX_WINDOW_MINUTES:
            raise ValueError(f"minutes must be a whole number from 1 to {MAX_WINDOW_MINUTES}")
        with self.pool.connection() as conn:
            tasks = conn.execute(
                """SELECT j.task, j.queue,
                          count(*) FILTER (WHERE e.kind = 'enqueued')  AS enqueued,
                          count(*) FILTER (WHERE e.kind = 'started')   AS started,
                          count(*) FILTER (WHERE e.kind = 'succeeded') AS succeeded,
                          count(*) FILTER (WHERE e.kind = 'failed')    AS failed,
                          count(*) FILTER (WHERE e.kind = 'dead')      AS dead,
                          percentile_cont(0.5)  WITHIN GROUP (ORDER BY e.duration_ms)
                            FILTER (WHERE e.kind = 'succeeded') AS p50_ms,
                          percentile_cont(0.95) WITHIN GROUP (ORDER BY e.duration_ms)
                            FILTER (WHERE e.kind = 'succeeded') AS p95_ms,
                          max(e.duration_ms) FILTER (WHERE e.kind = 'succeeded') AS max_ms,
                          max(e.at) FILTER (WHERE e.kind IN ('failed', 'dead')) AS last_failure_at
                   FROM job_events e JOIN jobs j ON j.id = e.job_id
                   WHERE e.at >= now() - make_interval(mins => %s)
                   GROUP BY 1, 2
                   ORDER BY count(*) FILTER (WHERE e.kind = 'dead') DESC,
                            count(*) FILTER (WHERE e.kind = 'failed') DESC, 1, 2""",
                (minutes,)).fetchall()
            for t in tasks:
                ends = t["succeeded"] + t["failed"] + t["dead"]
                # Share of finished runs that did not succeed (a retried failure counts).
                t["failure_rate"] = round((t["failed"] + t["dead"]) / ends, 4) if ends else None
            queues = conn.execute(
                """SELECT queue,
                          count(*) FILTER (WHERE status = 'pending' AND scheduled_at <= now()) AS due,
                          count(*) FILTER (WHERE status = 'pending' AND scheduled_at > now()) AS later,
                          count(*) FILTER (WHERE status = 'running') AS running,
                          COALESCE(extract(epoch FROM now() - min(scheduled_at)
                            FILTER (WHERE status = 'pending' AND scheduled_at <= now())), 0)
                            AS oldest_due_seconds
                   FROM jobs WHERE status IN ('pending', 'running')
                   GROUP BY 1 ORDER BY 1""").fetchall()
            for q in queues:
                q["oldest_due_seconds"] = round(float(q["oldest_due_seconds"]), 3)
        return {"minutes": minutes, "tasks": tasks, "queues": queues}
