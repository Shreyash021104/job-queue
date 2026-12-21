# QForge — Job Queue & Workflow Orchestration Engine

A from-scratch background job system — a mini Celery/Sidekiq — built on Postgres:
concurrent-safe job claiming, retries with exponential backoff, dead-letter handling,
**heartbeat-based recovery of crashed workers**, **recurring cron jobs**, instant pickup
via `LISTEN/NOTIFY`, multi-step **DAG workflows** and **Prometheus metrics** — all visible on a live dashboard.

<p align="center">
  <img src="docs/demo.gif" alt="Jobs being claimed and processed by a worker pool, retries and dead-lettering, a DAG workflow completing, and a killed worker's job auto-requeued" width="100%" />
  <br>
  <em>A worker pool draining the queue, retry/backoff and dead-lettering, a DAG workflow, and a killed worker's job auto-recovered. (<a href="docs/demo.mp4">full-quality video</a>)</em>
</p>

## Quick start (one command)

Needs only Docker. No API keys, no accounts.

```bash
git clone https://github.com/Shreyash021104/job-queue && cd job-queue
docker compose up --build        # Postgres + API/dashboard + monitor + 2 workers
open http://localhost:8090       # dashboard
```

Then enqueue a job that runs **your own code** (the example task lives in
[`examples/email_tasks.py`](examples/email_tasks.py)):

```bash
curl -s localhost:8090/jobs -H 'content-type: application/json' \
  -d '{"task":"send_welcome_email","payload":{"email":"you@example.com"},"queue":"emails"}'
```

## Use it in your own app

**1. Write tasks in your own module.** A task is a plain function that gets the JSON
payload and the job row, returns a JSON-serialisable result, and raises to fail
(which triggers retry with backoff, then dead-letter):

```python
# myapp/jobs.py
from app.tasks import task

@task("send_welcome_email")
def send_welcome_email(payload, job):
    mailer.send(payload["email"], "Welcome!")
    return {"sent_to": payload["email"]}
```

**2. Point a worker at it.** No edits to this repo:

```bash
python -m app worker --tasks myapp.jobs --queues default,emails --concurrency 8
# or with env vars: TASK_MODULES=myapp.jobs WORKER_QUEUES=default,emails
```

A typo in `--tasks` stops the worker at startup with a clear message (exit code 2)
instead of silently dead-lettering every job later.

**3. Enqueue inside your own transaction.** Because the queue is a Postgres table,
the job can be written in the *same* transaction as your data. It exists only if you
commit, and no worker can see it before then:

```python
import psycopg
from app.client import enqueue

with psycopg.connect(DATABASE_URL) as conn:          # one transaction
    conn.execute("INSERT INTO users (email) VALUES (%s)", (email,))
    enqueue(conn, "send_welcome_email", {"email": email}, queue="emails")
# committed -> user AND job exist.  exception -> rolled back, neither exists.
```

That removes the classic dual-write bug of Redis/RabbitMQ-backed queues: "saved the
user, crashed before publishing the job" (or the worker running before the user row is
committed). Try it: `python examples/signup_app.py alice@example.com` and
`python examples/signup_app.py --fail bob@example.com`. No connection handy? Use
`app.client.Client(DATABASE_URL).enqueue(...)`.

For Django projects, see the [Django transactional enqueue example](examples/django_transactional_enqueue.py). It passes Django's underlying Psycopg 3 connection to `enqueue()` inside `transaction.atomic()`, leaving commit and rollback to Django.

**4. Recover dead-lettered jobs.** Fixed the bug or the outage that killed a job? Filter
the dashboard to **dead** and click **Retry**, or call the API. The job goes back to the
queue with a fresh retry budget; its last error is kept for context.

<p align="center">
  <img src="docs/dashboard-dead-letter.png" alt="Dashboard filtered to dead-lettered jobs, each with a Retry button" width="100%" />
</p>

```bash
curl -s -X POST localhost:8090/jobs/42/retry          # 409 if the job isn't dead/cancelled
curl -s 'localhost:8090/api/jobs?status=dead'         # list the dead-letter queue
```

**5. Run jobs on a schedule (cron).** Add `cron=` to a task and the worker registers the
schedule when it starts. The monitor turns each due schedule into an ordinary job (with
the same retries, dead-letter and dashboard), so there is no separate beat process to run:

```python
@task("send_daily_digest", cron="0 8 * * *", queue="emails")   # every day 08:00 UTC
def send_daily_digest(payload, job):
    ...
```

Or create, pause and delete schedules at runtime from the dashboard's **Schedules** panel,
the API, or Python:

```bash
curl -s localhost:8090/schedules -H 'content-type: application/json' \
  -d '{"name":"cleanup","cron":"*/15 * * * *","task":"purge_tmp","queue":"default"}'
curl -s -X POST  localhost:8090/schedules/cleanup/run                 # one run now
curl -s -X PATCH localhost:8090/schedules/cleanup -d '{"enabled":false}' \
  -H 'content-type: application/json'                                 # pause
curl -s -X DELETE localhost:8090/schedules/cleanup
```

```python
from app.client import Client
Client(DATABASE_URL).schedule("cleanup", "*/15 * * * *", "purge_tmp")
```

<p align="center">
  <img src="docs/dashboard-schedules.png" alt="Dashboard Schedules panel: an every-minute schedule and a code-declared daily schedule, each with next run, last run status, Run now, Pause and Delete" width="100%" />
</p>

How schedules behave, so there are no surprises:

- **Standard 5-field cron, in UTC.** `*`, lists, ranges, steps, `mon-fri`/`jan` names
  and `@hourly`/`@daily`/`@weekly`/`@monthly`/`@yearly`. Invalid expressions are rejected
  when you save them (or at import time for `@task(cron=...)`).
- **Never twice, even with several monitors.** The scheduler locks each due schedule with
  `FOR UPDATE SKIP LOCKED` and inserts the job and the next fire time in one transaction.
  Celery's docs ask you to make sure only one beat runs; here a second monitor is safe.
- **No overlap by default.** If the previous run is still pending or running, the new run
  is skipped and counted (`allow_overlap=true` to change that).
- **Missed runs are not replayed in a flood.** If the monitor was down, a schedule fires
  once to catch up, or not at all if it is more than `SCHEDULE_MAX_LATENESS_SECONDS`
  (default 600) late. Pausing and resuming starts from the next slot.
- Schedules declared in code are not auto-deleted when you remove the decorator; delete
  them from the dashboard or API. A pause from the dashboard survives worker restarts.

**Instant pickup.** Idle workers `LISTEN` on a Postgres channel and a trigger `NOTIFY`s
them whenever a job becomes pending, so new jobs start in milliseconds instead of waiting
for the next poll. Polling (`POLL_SECONDS`, default 0.5s) stays on as the fallback and
for delayed jobs and retries. Measured with `python scripts/bench_latency.py` (40 jobs,
idle workers, local Postgres 16, 2-vCPU sandbox): **p50 1.9 ms with NOTIFY vs 269 ms
polling only** (p95 2.8 ms vs 474 ms). Set `LISTEN_NOTIFY=0` to turn it off, e.g. behind
a transaction-mode PgBouncer, which does not support `LISTEN`.

**6. Debug any job from its detail page.** Click a job id on the dashboard (or open
`http://localhost:8090/#job/42`, a link you can paste into a chat or an incident ticket)
to see its payload, result, last error, and a **history of every attempt**: when it
started, which worker ran it, how long it took, the exact error of each failed attempt and
when the retry was due. For a workflow step it also draws the workflow as columns of
steps with their status, each one clickable. The Jobs panel can be filtered by task name,
and the **Open job #** box jumps straight to an id.

<p align="center">
  <img src="docs/job-detail-crash-recovery.png" alt="Job detail drawer: a slow job whose first worker was killed with kill -9; the history shows started on worker w0, failed with 'worker heartbeat timeout (requeued)' after 12.67 s, then started and succeeded on another worker" width="100%" />
  <br>
  <em>Real run: the first worker was killed with <code>kill -9</code> mid-job; history shows the heartbeat timeout and the second worker finishing it.</em>
</p>

```bash
curl -s localhost:8090/jobs/42/events     # every status change, oldest first
curl -s 'localhost:8090/api/jobs?task=send_welcome_email&status=dead'
```

How history is recorded: a Postgres trigger on `jobs` writes one row to `job_events` on
every status change (`enqueued`, `started`, `failed`, `dead`, `retried`, `unblocked`,
`cancelled`, `succeeded`), plus a `cancel_requested` row when a running job is asked to stop. Because it lives in the database, every path is covered the
same way, including jobs you enqueue inside your own transaction (rolled back means no
history either), crash requeues by the monitor and cron runs. Heartbeats are not
recorded. Deleting a job deletes its history.

What it costs, measured on a 2-vCPU sandbox with local Postgres 16
(`python scripts/bench_throughput.py`, 2,000 `echo` jobs, 4 worker threads, 3 rounds):
**676 jobs/s with history vs 796 jobs/s without** (about 15% fewer), and about **500 bytes
of disk per successful job** (3 events plus index). If you run near that limit or keep
millions of jobs, turn it off without a code change:
`ALTER DATABASE yourdb SET qforge.history = 'off';` (or per role, or per session).
Jobs created before you upgrade have no history.

## Cancel jobs and workflows

Enqueued 50,000 emails with the wrong template? A job stuck on a slow API? Cancel it.

| What you cancel | What happens |
|---|---|
| A waiting job (pending, delayed, or waiting for its next retry) | Cancelled at once. No worker will ever run it. |
| A running job | Asked to stop. Its worker sees the request on the next heartbeat (every `HEARTBEAT_SECONDS`, default 2 s) and your task can check for it. |
| A workflow | Waiting steps are cancelled, running steps are asked to stop, the workflow is marked `cancelled`. |
| Everything matching a filter | Every waiting stand-alone job with that task and/or queue, in batches that never block workers. |

From the dashboard: a **Cancel** button on each unfinished job (list and detail), **Cancel
workflow** in the workflow view, and **Cancel waiting…** next to the task and queue filters,
which shows how many jobs match before it does anything. A running job shows `stopping`
until its task exits.

![Jobs list with Cancel buttons and a cancelled running job](docs/dashboard-cancel.png)

From the API (admin token):

```bash
curl -s -X POST localhost:8090/jobs/42/cancel -H 'content-type: application/json' \
     -d '{"reason":"wrong template"}'        # 200 cancelled, 202 cancel_requested, 409 finished
curl -s -X POST localhost:8090/workflows/$WF_ID/cancel
curl -s localhost:8090/jobs/cancel -H 'content-type: application/json' \
     -d '{"task":"send_newsletter","queue":"emails","dry_run":true}'   # {"matched": 50000}
curl -s localhost:8090/jobs/cancel -H 'content-type: application/json' \
     -d '{"task":"send_newsletter","queue":"emails","reason":"wrong template"}'
```

From your code, also inside your own transaction, so the cancel commits or rolls back
with your data:

```python
from app.client import cancel

with psycopg.connect(DATABASE_URL) as conn:
    conn.execute("DELETE FROM users WHERE id = %s", (user_id,))
    cancel(conn, reminder_job_id, reason="account deleted")
```

**Stopping a running task is cooperative.** Python cannot safely kill a thread, so the task
checks between units of work:

```python
from app.tasks import task, raise_if_cancelled, cancel_requested, wait_or_cancel

@task("export_report")
def export_report(payload, job):
    for page in pages(payload):
        raise_if_cancelled()          # raises JobCancelled once someone hits Cancel
        write(page)
```

The rules, so there are no surprises:
- If the task raises (`JobCancelled` or any other error) after a cancel was requested, the
  job ends `cancelled` and is **not retried**.
- If its worker dies after a cancel was requested, the monitor marks it `cancelled` instead
  of running it again.
- If the task ignores the request and returns normally, the work was done, so the job ends
  `succeeded` (it still shows when the cancel was asked). Oban and River use the same rule.
- A task that never checks keeps running until it ends on its own.
- A single workflow step cannot be cancelled alone (the steps after it would wait forever):
  cancel the workflow. Bulk cancel skips workflow steps and running jobs.
- A cancelled stand-alone job can be brought back with **Retry**.

In a quick local run (`slow` task, default 2 s heartbeat) a running job went from the
cancel request to `cancelled` in about 0.7 s.

## Retention: the database stops growing

Finished jobs and their history are deleted automatically after an age you choose per
status. Defaults: **succeeded 7 days, dead 30 days** (kept longer so you can debug and
retry them), **cancelled 7 days**. `0` keeps that status forever. Pending, running,
blocked and retrying jobs are never touched. A workflow is deleted as a whole, only once
it has finished and none of its steps is still running, because a running workflow
needs its finished steps to decide what runs next.

Change it from the **Storage & retention** panel on the dashboard (admin token), which
also shows how big the `jobs` and history tables are, how many jobs are ready to delete
right now, and what the last cleanup removed. **Clean up now** runs it immediately.

<p align="center">
  <img src="docs/dashboard-retention.png" alt="Storage and retention panel: retention of 7, 30 and 7 days, jobs table 280 KB, history table 224 KB, 200 jobs ready to delete" width="100%" />
  <br>
  <em>Real run: 300 jobs, 200 of them made 9 days old with SQL, before pressing Clean up now.</em>
</p>

```bash
curl -s localhost:8090/api/retention          # policy, eligible counts, table sizes, last run
curl -s -X PUT localhost:8090/retention -H 'content-type: application/json' \
  -d '{"enabled":true,"succeeded_hours":24,"dead_hours":720,"cancelled_hours":24}'
curl -s -X POST localhost:8090/retention/run  # purge now (works even with automatic cleanup off)
```

How it works: the monitor runs a pass every `RETENTION_INTERVAL_SECONDS` (default 60; `0`
turns it off for that monitor). Each pass deletes in batches of `RETENTION_BATCH_SIZE`
(default 1,000) rows, each batch its own short transaction using `FOR UPDATE SKIP LOCKED`,
so two monitors never block each other and a big backlog never holds a long lock. History
rows go with their job (`ON DELETE CASCADE`). The policy lives in one database row, so a
change applies to every monitor on its next pass without a restart.

Measured with `python scripts/bench_retention.py 100000` (2-vCPU sandbox, local Postgres 16,
2 runs): **100,000 old jobs plus their 300,000 history rows deleted in 1.10 s** (about
91,000 jobs/s) in batches of 1,000. Postgres does not shrink the table files on delete; it
reuses the freed space for new jobs after autovacuum. Run `VACUUM FULL jobs, job_events`
in a quiet window if you need the disk back.

## Metrics: Prometheus and the Task health panel

The dashboard's **Task health** panel answers "is anything wrong right now?" without
leaving the page: for each task and queue over the last 15 minutes to 24 hours it shows
runs, successes, failed attempts, dead jobs, the failure rate, p50/p95/max run time and
the last failure, plus each queue's backlog and **how long the oldest due job has been
waiting**. Click a task to filter the jobs list to it.

<p align="center">
  <img src="docs/dashboard-task-health.png" alt="Task health panel: the reports queue has 12 due jobs, oldest waiting 55s; send_welcome_email 18% failure rate with 4 dead; fail_always 100%; flaky 67%; sleep p50 401 ms p95 1.20 s" width="100%" />
  <br>
  <em>Real run: 160 jobs through one worker. No worker listens on <code>reports</code>, so its backlog ages.</em>
</p>

For alerting, `GET /metrics` serves the Prometheus text format. It needs a token like
every other endpoint, so give Prometheus a **read-only** one:

```yaml
scrape_configs:
  - job_name: qforge
    authorization: {type: Bearer, credentials_file: /etc/prometheus/qforge_read_token}
    static_configs: [{targets: ["qforge-api:8090"]}]
```

| Metric | Type | Labels | Use it for |
|---|---|---|---|
| `qforge_oldest_pending_age_seconds` | gauge | queue | the alert that matters most: workers down or too few |
| `qforge_queue_depth` | gauge | queue | due jobs waiting for a worker |
| `qforge_jobs` | gauge | queue, status | jobs in each status |
| `qforge_busy_workers` | gauge | | worker threads running a job |
| `qforge_job_events_total` | counter | task, queue, event | throughput, retries, dead letters (`event="dead"`) |
| `qforge_job_run_duration_seconds` | histogram | task, queue | p50/p95 run time with `histogram_quantile` |
| `qforge_schedule_skipped_runs_total`, `qforge_schedule_last_run_timestamp_seconds`, `qforge_schedule_enabled` | counter, gauge | schedule | cron runs that did not happen |
| `qforge_retention_deleted_jobs_total`, `qforge_table_size_bytes` | counter, gauge | table | disk use |
| `qforge_metrics_last_aggregation_timestamp_seconds` | gauge | | the counters themselves are fresh |

Ready-made [scrape config](examples/prometheus/prometheus.yml) and
[alert rules](examples/prometheus/qforge-alerts.yml) (jobs waiting over 5 minutes, any
dead letter, failure rate over 20%, slow p95, stale counters).

How it works, and why it is not just `count(*)`:

- **Gauges are read live from Postgres** on each scrape, so every API instance gives the
  same answer and there is no per-process state to lose on restart.
- **Counters must never go down**, or Prometheus treats the drop as a restart and
  `rate()` lies. Counting history rows would break the day retention deletes them. So the
  monitor (every `METRICS_INTERVAL_SECONDS`, default 5) and every scrape fold *new* history
  rows into running-total tables (`job_counters`, `job_runtime`) that retention never touches.
- **"New" is decided by transaction, not by row id.** Ids are assigned at insert, not at
  commit, so a slow transaction can make row 10 visible after row 11 and an "id greater
  than last seen" watermark would skip it forever. Each history row stores the id of the
  transaction that wrote it, and a pass counts only transactions older than the oldest one
  still running (`pg_snapshot_xmin`). Those have all finished, so every row is counted
  exactly once. Two aggregators never double count: the watermark row is taken with
  `FOR UPDATE SKIP LOCKED`, and the loser skips its pass.
- Limits: counters need job history on (the default). A transaction left open anywhere in
  the Postgres cluster holds the counters back until it ends (gauges stay live); alert on
  `qforge_metrics_last_aggregation_timestamp_seconds`. History written before this
  version is not counted. Labels are task and queue names, so keep those to a bounded set.

## Securing the API (tokens, read-only dashboard)

Out of the box the API runs in **open mode** on `127.0.0.1`, so the quick start needs no
setup. Before you put it on a server, give it tokens:

```bash
python -m app token                     # prints a random 256-bit token; run twice
export API_TOKEN=<admin token>          # can do everything
export API_READ_TOKEN=<read token>      # can only look (optional)
API_HOST=0.0.0.0 python -m app api      # auth: on (1 admin, 1 read-only token(s))
```

```bash
curl -s localhost:8090/api/stats                                        # 401
curl -s localhost:8090/api/stats -H "Authorization: Bearer $API_READ_TOKEN"   # 200
curl -s localhost:8090/jobs -H "Authorization: Bearer $API_READ_TOKEN" \
     -H 'content-type: application/json' -d '{"task":"echo"}'           # 403, read-only
curl -s localhost:8090/jobs -H "Authorization: Bearer $API_TOKEN" \
     -H 'content-type: application/json' -d '{"task":"echo"}'           # 201
```

The dashboard asks for a token on first load ([screenshot](docs/dashboard-sign-in.png)). With a **read-only token** you see every
job, workflow and schedule, but the Retry, Run now, Pause, Delete and Save buttons are
gone, and the server refuses those calls anyway. Hand that token to on-call or support.

<p align="center">
  <img src="docs/dashboard-read-only.png" alt="Dashboard signed in with a read-only token: a READ-ONLY badge in the header, the Schedules and Jobs tables with no action buttons and no add-schedule form" width="100%" />
</p>

What to know:

- **Safe by default.** With no token set, the API refuses to start on a non-loopback
  address (`API_HOST=0.0.0.0`) unless you set `ALLOW_NO_AUTH=1` on purpose. Tokens shorter
  than 16 characters are rejected at startup.
- **Rotation without downtime.** Both variables take a comma-separated list. Add the new
  token, move clients over, remove the old one, restart.
- **How it is checked.** Tokens are compared as SHA-256 digests with
  `hmac.compare_digest` against every configured token, so timing leaks nothing. Missing or
  wrong token: `401` with `WWW-Authenticate: Bearer`. Valid read token on a write: `403`.
- **The dashboard** keeps the token in `sessionStorage` (this tab only, gone when you close
  it) and sends it as a header, never a cookie, so other sites cannot ride on it (no CSRF).
  The page is served with a strict Content-Security-Policy that only allows its own
  script, pinned by hash. `/healthz` stays open for load balancers.
- **Use HTTPS** (a reverse proxy or your platform's TLS) whenever tokens cross a network.
- Docker: `docker compose run --rm api token`, then set `API_TOKEN` and remove
  `ALLOW_NO_AUTH` on the `api` service.

## How it compares

| | QForge (this repo) | [Procrastinate](https://procrastinate.readthedocs.io/) | [PgQueuer](https://github.com/janbjorge/PgQueuer) | [River](https://pkg.go.dev/github.com/riverqueue/river) |
|---|---|---|---|---|
| Language | Python | Python | Python | Go |
| Storage | Postgres only | Postgres only | Postgres only | Postgres only |
| Enqueue in your transaction | yes (`app.client.enqueue(conn, ...)`) | yes ([external connection](https://procrastinate.readthedocs.io/en/stable/howto/production/external_connection.html)) | yes (listed in its README) | yes (`InsertTx`) |
| Crashed-worker recovery | automatic: heartbeat + monitor, with lease fencing | heartbeats detect stalled jobs; you add a periodic task to retry them ([docs](https://procrastinate.readthedocs.io/en/main/howto/production/retry_stalled_jobs.html)) | automatic with `heartbeat_timeout` ([docs](https://janbjorge.github.io/pgqueuer/guides/heartbeat/)) | yes |
| Recurring cron jobs | yes; safe with several schedulers; editable from the dashboard | yes, `@app.periodic` ([docs](https://procrastinate.readthedocs.io/en/stable/howto/advanced/cron.html)) | yes, `@pgq.schedule` ([docs](https://janbjorge.github.io/pgqueuer/guides/scheduling/)) | not verified |
| DAG workflows built in | yes | not in the docs we read | not in the docs we read | not verified |
| Per-attempt history | yes: `job_events`, every attempt's worker, error, duration | yes: `procrastinate_events` table ([docs](https://procrastinate.readthedocs.io/en/main/howto/advanced/events.html)) | not verified | not verified |
| Deleting old jobs | automatic, per-status ages, editable from the dashboard | a builtin `remove_old_jobs` task you schedule yourself ([docs](https://procrastinate.readthedocs.io/en/main/howto/production/delete_finished_jobs.html)) | not verified | automatic, with `CompletedJobRetentionPeriod`, `CancelledJobRetentionPeriod` and `DiscardedJobRetentionPeriod` settings |
| Prometheus metrics | built in: `/metrics`, exact counters, run-time histogram, example alerts | not verified | yes: `collect_metrics`, a FastAPI router or a standalone service ([docs](https://janbjorge.github.io/pgqueuer/integrations/prometheus)) | not verified |
| Cancel a running job | cooperative: the task checks `cancel_requested()`; waiting jobs, whole workflows and filtered bulk cancel too | cooperative: `cancel_job_by_id(..., abort=True)` and `context.should_abort()` ([docs](https://procrastinate.readthedocs.io/en/main/howto/advanced/cancellation.html)) | not verified | cooperative: `JobCancel`; the job's context is cancelled ([docs](https://pkg.go.dev/github.com/riverqueue/river)) |
| Dashboard | built in, with job detail and history, dead-letter retry, admin and read-only tokens | not verified | yes (listed in its README) | not verified |
| Maturity | young, single maintainer | mature | mature | mature |

The honest pitch: pick QForge if you want a small, readable Postgres queue with DAG
workflows built in and want to understand every line of it. Pick Procrastinate or
PgQueuer if you need a mature library today.

## The problem this is built around

Every backend eventually needs to run work *outside* the request path — send the email,
process the upload, run the nightly report. Reaching for Celery/Sidekiq hides the two
questions that make this a genuine distributed-systems problem, and that this project
answers directly:

1. **How do two workers avoid grabbing the same job?** The classic "double processing" bug.
   Naive `SELECT a pending job; UPDATE it to running` has a race: two workers read the same
   row before either writes. The fix is **`SELECT ... FOR UPDATE SKIP LOCKED`** — each worker
   locks the row it's claiming, and other workers *skip* locked rows to the next available
   job. No double-claims, no blocking, no external lock service.
2. **How does a job survive a worker crashing mid-execution?** A claimed job would otherwise
   be stuck in `running` forever. Each worker **heartbeats** while it works; a **monitor**
   requeues any job whose heartbeat goes stale, so another worker finishes it.

On top of that: retries with exponential backoff, a dead-letter state after max retries, job
priorities and delayed scheduling, and **DAG workflows** where a step runs only once its
dependencies succeed.

## Architecture

```
  enqueue job / submit DAG ──►  jobs table (Postgres)
                                 status, priority, scheduled_at, retry_count,
                                 max_retries, payload (jsonb), heartbeat_at,
                                 workflow_id, step_name, depends_on[]
                                          │
       ┌──────────────────────────────────┼──────────────────────────────────┐
       ▼                                   ▼                                   ▼
  Worker pool 1                       Worker pool 2                       Monitor
  claim via SELECT ... FOR            claims a DIFFERENT job —            requeues jobs
  UPDATE SKIP LOCKED,                 SKIP LOCKED guarantees no           whose heartbeat
  run handler, heartbeat              two workers share a row             went stale
       │                                                                  (crashed worker)
   ┌───┴────┐
   ▼        ▼
 success   failure
 mark      retry_count++, exponential backoff, requeue —
 done,     or dead-letter after max_retries.
 advance   On success, unblock DAG steps whose deps are met.
 DAG
```

## The hardest decisions

### 1. `FOR UPDATE SKIP LOCKED` — the whole ballgame
The claim is a single atomic statement:
```sql
UPDATE jobs SET status='running', locked_by=$w, heartbeat_at=now(), attempts=attempts+1
WHERE id = (
  SELECT id FROM jobs
  WHERE status='pending' AND scheduled_at <= now() AND queue = ANY($queues)
  ORDER BY priority DESC, scheduled_at
  FOR UPDATE SKIP LOCKED           -- ← the line that makes concurrency correct
  LIMIT 1
) RETURNING *;
```
The inner `SELECT` locks exactly one claimable row and skips any already locked by another
worker. The test suite proves it: 10 threads hammer a queue of 60 jobs and every job is
claimed **exactly once** — no losses, no duplicates. Using Postgres for this (instead of a
separate broker) means the queue is transactional with your data and needs no extra
infrastructure.

### 2. Heartbeats vs. "is the worker alive?"
You can't reliably ask "is that worker still running?" across a network. So instead of asking,
workers **assert** liveness: while a job runs, its worker updates `heartbeat_at` every couple
of seconds. The monitor treats any `running` job with a stale heartbeat as orphaned and
requeues it. A crash requeue counts as a failed attempt, so a job that repeatedly kills
workers eventually dead-letters instead of looping forever.

### 2b. Lease fencing: a slow worker can't clobber the new owner
Heartbeats have a failure mode: a worker that is alive but stalled (long GC pause,
network blip) misses its heartbeats, the monitor requeues its job, and a second worker
claims it. When the first worker wakes up it reports its result. Without a guard that
late report would overwrite the job: a late *failure* put the job back to `pending`
while the second worker was still running it, so a **third** worker could claim it too.
So every state change a worker makes is fenced on ownership:

```sql
UPDATE jobs SET status='succeeded', ... WHERE id=$1 AND status='running' AND locked_by=$worker
```

If the worker no longer holds the lease the update matches zero rows, the result is
discarded and the worker logs it. Heartbeats use the same check, so a worker learns it
lost the lease. Tests: `tests/test_fencing.py`.

### 3. Retries, backoff, and dead-letter
A failed attempt increments `retry_count` and reschedules with `delay = min(base·2^n, cap)`
— exponential backoff so a flapping dependency isn't hammered. Past `max_retries` the job
moves to the **`dead`** state (dead-letter) for inspection instead of retrying forever, and
can be sent back with `POST /jobs/{id}/retry` (or the dashboard's Retry button).

### 4. DAG workflows without a workflow engine
A workflow is just jobs that carry `workflow_id`, `step_name`, and `depends_on[]`. Steps with
no dependencies start `pending`; the rest start `blocked`. When a step **succeeds**, the store
unblocks any step whose dependencies are now all satisfied; when the last step finishes, the
workflow is marked `succeeded`. If a step dead-letters, the remaining steps are `cancelled`
and the workflow fails. Simple state on rows, no separate orchestrator.

## Verifying it yourself

Tests run against a **real** Postgres (the guarantees are all about concurrency and SQL, so
mocks would prove nothing):

```bash
python scripts/migrate.py
python -m pytest -q
```

They cover: **concurrent claiming** (10 threads, 60 jobs, each claimed exactly once), priority
and delayed-schedule ordering, **retry→backoff→dead-letter**, **DAG** unblocking in dependency
order and the failure-cancel cascade, **crash recovery** (a stale-heartbeat job is
requeued and completed by another worker), **lease fencing** (a stale worker's late result is
ignored), **transactional enqueue** (commit/rollback/invisible-before-commit), **user task
modules** (loading, fail-fast errors, end-to-end run), the **retry API**, the **cron parser**
and **schedules** (8 concurrent schedulers enqueue a due schedule exactly once, missed-run and
overlap rules, pause/resume, API), and **LISTEN/NOTIFY** wakeups (with polling set to 30s, a
new job still starts in under a second). CI also boots the
full `docker compose` stack and runs a user task through it.

## Running locally without Docker

Requires Python 3.11+ and PostgreSQL 12+ (`brew install postgresql@16 && brew services start
postgresql@16`).

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
python scripts/migrate.py
python scripts/devrun.py        # API + monitor + 2 worker pools
open http://localhost:8090      # dashboard
python scripts/demo.py          # enqueue a spread of jobs + a DAG workflow
```

**See crash-recovery live:** enqueue a long job (`curl -s localhost:8090/jobs -H
'content-type: application/json' -d '{"task":"slow","payload":{"seconds":30}}'`), find the
worker that claimed it, `kill -9` it, and watch the monitor requeue the job to the other
worker within `STALE_SECONDS`.

### API

```bash
# enqueue a job (add -H "Authorization: Bearer $API_TOKEN" when auth is on)
curl -s localhost:8090/jobs -H 'content-type: application/json' \
  -d '{"task":"add","payload":{"a":2,"b":3},"priority":5,"max_retries":3}'

# submit a DAG workflow (deploy runs only after test AND lint, which run after build)
curl -s localhost:8090/workflows -H 'content-type: application/json' -d '{
  "name":"ci","steps":[
    {"step":"build","task":"echo"},
    {"step":"test","task":"echo","depends_on":["build"]},
    {"step":"lint","task":"echo","depends_on":["build"]},
    {"step":"deploy","task":"echo","depends_on":["test","lint"]}]}'

# cancel a job, a workflow, or every waiting job of one task
curl -s -X POST localhost:8090/jobs/42/cancel
curl -s -X POST localhost:8090/workflows/$WF_ID/cancel
curl -s localhost:8090/jobs/cancel -H 'content-type: application/json' -d '{"task":"add"}'
```

## What I'd change at 10× scale

- ~~`LISTEN/NOTIFY` instead of polling~~ (done: workers wake on NOTIFY, polling is the
  fallback).
- **Partition or archive** the `jobs` table by day so dropping a whole day replaces row
  deletes (retention by age is done: finished jobs are purged in batches).
- ~~A scheduler for cron-style recurring jobs~~ (done: `schedules` table, fired by the
  monitor). Next: per-schedule time zones.
- ~~**Prometheus metrics** and alerting on dead-letter growth~~ (done: `/metrics` with
  exact counters, a run-time histogram and example alert rules). Next: claim latency.
- **Priority-fairness** guards so a flood of high-priority jobs can't starve a queue.

## Security

The API supports admin and read-only tokens (see [Securing the API](#securing-the-api-tokens-read-only-dashboard))
and refuses to run without them on a public interface. See [SECURITY.md](SECURITY.md).

## Code of conduct

See [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md).

## License

MIT
