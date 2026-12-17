# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project will use
[Semantic Versioning](https://semver.org/) from its first tagged release.

## [Unreleased]

### Changed
- **Finished jobs are now deleted automatically** after 7 days (succeeded, cancelled) or
  30 days (dead), together with their history. To keep everything as before, set every
  age to 0 in the dashboard's Storage & retention panel or with `PUT /retention`.

### Added
- **Cancel jobs and workflows.** `POST /jobs/{id}/cancel` cancels a waiting job at once
  (200) or asks a running one to stop (202); `POST /workflows/{id}/cancel` cancels a whole
  workflow; `POST /jobs/cancel` cancels every waiting stand-alone job matching a task, queue
  or schedule, with `dry_run` to count first. Dashboard: Cancel buttons, Cancel workflow,
  Cancel waiting… (uses the task and queue filters) and a `stopping` tag.
- Cooperative stop for running tasks: workers learn about a cancel on their next heartbeat;
  tasks use `app.tasks.cancel_requested()`, `raise_if_cancelled()` or `wait_or_cancel()`.
  A job that stops after a cancel ends `cancelled` and is never retried, including when its
  worker dies. `app.client.cancel(conn, job_id)` cancels inside your own transaction.
- Schema: `jobs.cancel_requested_at`, `jobs.cancel_reason`; history kind `cancel_requested`;
  workflow status `cancelled` (deleted by retention after the cancelled age).
- Metrics. `GET /metrics` (read token) serves Prometheus gauges (`qforge_queue_depth`,
  `qforge_oldest_pending_age_seconds`, `qforge_jobs`, `qforge_busy_workers`, schedule and
  storage gauges), counters (`qforge_job_events_total{task,queue,event}`) and a run-time
  histogram (`qforge_job_run_duration_seconds`). Counters live in `job_counters` and
  `job_runtime`, filled from job history by the monitor (`METRICS_INTERVAL_SECONDS`, default
  5) and by each scrape, and counted exactly once using a transaction-id watermark, so
  they never go down when retention deletes jobs.
- Dashboard **Task health** panel and `GET /api/metrics/tasks?minutes=60`: per task and
  queue, runs, failed attempts, dead, failure rate, p50/p95/max run time, last failure, and
  each queue's backlog with the oldest wait.
- `examples/prometheus/`: a scrape config and five alert rules.
- Schema: `job_events.txid` (no table rewrite on upgrade) and two BRIN indexes.
- Retention: a `retention_policy` row (ages per status in hours, on/off switch, last run
  and total deleted), a batched purge in the monitor (`RETENTION_INTERVAL_SECONDS`,
  `RETENTION_BATCH_SIZE`), `GET /api/retention`, `PUT /retention`, `POST /retention/run`,
  and a dashboard Storage & retention panel with table sizes, jobs ready to delete and a
  Clean up now button. Finished workflows are deleted as a whole, never step by step.
- `scripts/bench_retention.py` measures purge speed (100,000 jobs in 1.1 s on a 2-vCPU sandbox).
- Job detail page on the dashboard: payload, result, last error, worker, timings, and the
  full attempt history. Deep link with `#job/<id>`. Workflow steps show the whole workflow
  as columns of clickable steps with their status. Retry from the page.
- Job history: a `job_events` table filled by a trigger on every status change
  (`enqueued`, `started`, `failed`, `dead`, `retried`, `unblocked`, `cancelled`,
  `succeeded`) with attempt number, worker, error, retry time and run duration.
  `GET /jobs/{id}/events`. Turn off with `qforge.history = 'off'`.
- `GET /api/jobs` accepts `task` and `queue` filters; the dashboard has a task filter and
  an "open job #" box.
- `scripts/bench_throughput.py` measures drain throughput with history on and off.
- CODE_OF_CONDUCT.md.
- API tokens with two roles. `API_TOKEN` (admin) can do everything; `API_READ_TOKEN`
  (read-only) can view jobs, workflows and schedules but gets `403` on any change.
  Comma-separated lists allow rotation. `python -m app token` generates a token.
- Dashboard sign-in screen and read-only mode: the token is kept in `sessionStorage`
  and sent as a Bearer header; write buttons are hidden for read-only tokens.
- `GET /api/whoami` (role of the current token) and unauthenticated `GET /healthz`.
- The API refuses to start in open mode on a non-loopback address unless
  `ALLOW_NO_AUTH=1`, and rejects tokens shorter than 16 characters.
- Dashboard served with a strict Content-Security-Policy (inline script pinned by hash),
  `nosniff`, `no-referrer` and `no-store` headers.
- LAUNCH.md with draft posts (Shreyash rewrites and posts them himself).
- Recurring cron jobs: `@task("name", cron="0 8 * * *")` in code, or create, pause,
  resume, run-now and delete schedules from the dashboard's Schedules panel, the HTTP API
  (`/schedules`, `/api/schedules`) or `Client.schedule(...)`. Standard 5-field cron in UTC
  with names and `@daily`-style aliases. Safe with several monitors (no duplicate runs),
  no overlap by default, missed runs coalesced and capped by `SCHEDULE_MAX_LATENESS_SECONDS`.
- Jobs enqueued by a schedule carry `schedule_name`, shown on the dashboard.
- Instant pickup with Postgres `LISTEN/NOTIFY`: idle workers wake when a job becomes
  pending on their queues (p50 pickup 1.9 ms vs 269 ms polling, `scripts/bench_latency.py`).
  `LISTEN_NOTIFY=0` turns it off; polling stays as the fallback.
- `pip-audit` job in CI; issue and pull request templates; this changelog.

### Fixed
- `GET /workflows/{id}` with a malformed id returned 500 (database error); it now
  returns 422.
- The worker no longer logs a false "lost lease" warning for a job that simply finished
  between two heartbeats.
- Dashboard HTML escaping now covers quotes (values are also placed in attributes).

### Security
- `certifi` 2026.7.22 -> 2026.11.20 (PYSEC-2026-4320, found by `pip-audit`).

## 2026-12-10
### Added
- Bring your own task modules and queues, transactional `enqueue`, dead-letter retry from
  the API and dashboard, one-command `docker compose up`, lease fencing on worker updates.
