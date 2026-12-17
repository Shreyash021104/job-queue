# QForge: company operating document

**Product:** QForge (repo `job-queue`). A small, readable Postgres-only job queue for
Python with retries, crash recovery, cron schedules and DAG workflows built in.

**One-line pitch:** Background jobs and multi-step workflows for your Python app, using
the Postgres you already run. No Redis, no RabbitMQ, and jobs commit or roll back with
your data.

## Problem
Python apps that need background work usually add a broker (Redis/RabbitMQ) next to
Postgres. That's one more service to run, and it brings the dual-write bug: the app
commits a row but crashes before publishing the job, or the worker runs before the row
is committed. Multi-step pipelines need yet another tool.

## Target user
A Python developer or small team already on Postgres (FastAPI/Django/Flask), running
tens to a few hundred jobs per second, who wants a queue they can read end to end.

## Competitors (sources below)
| Competitor | What it is | How QForge differs |
|---|---|---|
| Procrastinate [1][2][8] | Mature Python Postgres task queue: periodic tasks (`@app.periodic`), retries, Django integration, enqueue on your own connection | QForge has DAG workflows and automatic crash requeue built in (Procrastinate's stalled-job retry is a periodic task you write [6]), and schedules editable from a dashboard. QForge is far younger. |
| PgQueuer [3][7][9] | Python Postgres job processor: SKIP LOCKED, LISTEN/NOTIFY, cron (`@pgq.schedule`), transactional enqueue, dashboard, automatic heartbeat re-pick | QForge has built-in DAG workflows. Since 2026-12-14 both have cron and LISTEN/NOTIFY. |
| River [4] | Go Postgres queue with `InsertTx` transactional enqueue | A different language. It shows the transactional-enqueue pattern users expect. |

## Business model
Open source (MIT) portfolio product. No paid tier planned. The cost to a user is one
Postgres. Measured on 2026-12-10: one worker process with 4 threads ran 2,000 `echo`
jobs in 4.8s (about 418 jobs/s, 43 MB RSS) on a 2-vCPU sandbox with local Postgres 16.
Measured on 2026-12-14 with a different method (2,000 rows bulk-inserted first, then
one 4-thread pool drains them): 917 jobs/s with LISTEN/NOTIFY on, 897 jobs/s with it
off, so the NOTIFY trigger has no measurable throughput cost. Pickup latency for idle
workers: p50 1.9 ms with NOTIFY vs 269 ms polling (`scripts/bench_latency.py`).
The cron scheduler adds one query per second from the monitor. No paid APIs.
Measured on 2026-12-16 (`scripts/bench_throughput.py`, 2,000 jobs, 4 threads, 3 rounds,
same sandbox): job history costs about 15% throughput (676 jobs/s on vs 796 off) and about
500 bytes of disk per successful job (3 events plus index). Example: 100,000 jobs a day
adds roughly 50 MB a day of history. Since 2026-12-16 retention bounds this: finished jobs
and their history are deleted after 7 days (succeeded, cancelled) or 30 days (dead).
Measured on 2026-12-16 (`scripts/bench_retention.py 100000`, same sandbox, 2 runs): a jobs
row plus indexes takes about 650 bytes and its 3 history rows about 490 bytes, and the purge
deleted 100,000 jobs plus 300,000 history rows in 1.10 s. So at 100,000 jobs a day with
7-day retention, the two tables level off around 0.8 GB (about 700,000 jobs) instead of
growing about 110 MB a day forever. Not yet priced against a managed Postgres plan.
Measured on 2026-12-17 (`scripts/bench_metrics.py 100000`, same sandbox, 3 runs): folding
300,000 new history rows into the Prometheus counters took 364 to 566 ms, an idle pass 3.2 to
3.8 ms (the monitor runs one every 5 s), rendering `/metrics` 29 to 53 ms, and the Task health
query 249 to 666 ms with 100,000 to 300,000 jobs inside its window. The two BRIN indexes are
24 KB each at 900,000 history rows. Drain throughput A/B against main (3 rounds each, 2 runs
per round): medians 971 jobs/s on main vs 991 on this branch, no measurable cost (the run to
run noise on this sandbox is larger than the gap). Metrics need no extra service or paid API.
Measured on 2026-12-18 (`scripts/bench_cancel.py 100000`, same sandbox, 3 runs): a bulk cancel of
100,000 waiting jobs took 4.38 to 4.72 s (about 21,000 to 23,000 jobs/s, batches of 1,000 with SKIP
LOCKED, so workers are never blocked); the dry-run count took 17 to 44 ms. Cancel adds two nullable
columns to `jobs` and no extra write per job.

## Executive status (updated 2026-12-18 00:10 IST)
| Seat | Status | Top risk |
|---|---|---|
| CEO | Users can now stop mistakes: cancel a job, a workflow or a backlog | Name decision pending (trademark) |
| CPO | Cancel from dashboard, API and user code; queue filter on the jobs list | No search by payload ("the job for user 123") |
| CTO | 156 tests; workflow status writes guarded; bulk cancel race-tested against live workers | A task that never checks `cancel_requested()` cannot be stopped |
| CISO | Cancel needs admin; empty bulk filter refused without `all: true` | No rate limit on failed tokens; no audit log of who cancelled |
| COO | compose-smoke now cancels a running job and a parked backlog on the real stack | No tagged release or publish workflow |
| CMO | Cancel screenshot; comparison row credits Procrastinate and River | Nothing posted yet (name first) |
| CFO | Bulk cancel measured: 100,000 jobs in about 4.5 s | No priced monthly cost example yet |
| GC | No new dependency. Cancel reason is visible to read-only users (documented) | "QFORGE" pending US trademark application 99717065 [5] |

## Roadmap (prioritized)
1. [x] Bring your own task modules, plus queue selection for workers [CEO] (2026-12-10)
2. [x] Transactional enqueue API (`app.client.enqueue`) [CPO] (2026-12-10)
3. [x] Lease fencing on complete/fail/heartbeat [CTO] (2026-12-10)
4. [x] Dead-letter retry via API and dashboard [CPO] (2026-12-10)
5. [x] LISTEN/NOTIFY wakeups with a polling fallback [CTO/CFO] (2026-12-14)
6. [x] Recurring (cron) jobs, duplicate-safe with several schedulers, dashboard panel [CPO] (2026-12-14)
7. [ ] Pip-installable package with a `qforge`-style CLI (after the naming decision) [COO]
8. [x] API auth (admin and read-only tokens) and a read-only dashboard mode [CISO] (2026-12-15)
9. [x] Job detail page: payload, result, attempt history; workflow DAG view [CPO] (2026-12-16)
10. [x] Prometheus metrics endpoint and dashboard Task health panel, with alert rules [CTO] (2026-12-17)
11. [x] Retention: delete finished jobs (and their history) after N days, dashboard panel [CFO/CTO] (2026-12-16)
12. [ ] Async (`async def`) task support [CTO]
13. [ ] Semver release, CHANGELOG, container publish workflow [COO]
14. [x] LAUNCH.md (drafted 2026-12-15) and good first issues (opened 2026-12-16) [CMO]
15. [ ] Per-schedule time zones (cron is UTC today) [CPO]
16. [ ] Per-user tokens with names, last-used time and an audit log of dashboard actions [CISO]
17. [x] Cancel jobs (waiting and running, cooperative), workflows and filtered backlogs, from dashboard, API and user code [CPO] (2026-12-18)
18. [ ] Claim latency (time from due to started) as a histogram, and a Grafana dashboard JSON [CTO]
19. [ ] Search jobs by payload (JSON path or text) in the API and dashboard. Next up [CMO/CPO]
20. [ ] Async (`async def`) tasks get real cancellation via `asyncio.CancelledError` [CTO]

## Launch readiness checklist (7 of 13 done)
- [x] LICENSE present (MIT) [GC]
- [x] Repo public [CEO]
- [x] CI green on every PR [CTO/COO]
- [x] One-command quick start with a free no-key path (`docker compose up`, CI-verified) [CPO/COO]
- [ ] README as landing page: pitch, real demo, usage, sourced comparison. Mostly done (real crash-recovery screenshot added 2026-12-16); needs a terminal recording of BYO tasks [CPO/CMO]
- [x] SECURITY.md, Dependabot, least-privilege CI, no secrets, known vulns fixed. `pip-audit` runs in CI; certifi PYSEC-2026-4320 fixed 2026-12-14 [CISO]
- [ ] Branch protection on main requiring CI status checks only. `test` is required; `compose-smoke` should be added by Shreyash [CISO/COO]
- [x] CONTRIBUTING.md, CODE_OF_CONDUCT.md (2026-12-16), issue/PR templates (2026-12-14), 3 good first issues opened 2026-12-16 [COO/CMO]
- [ ] Semver tagged release with CHANGELOG.md. CHANGELOG.md exists; no tag yet [COO]
- [ ] Package or container publishing workflow, with steps for Shreyash [COO]
- [ ] Cost and business model section with measured numbers. Throughput, history, retention and metrics cost measured above (metrics added 2026-12-17); needs a priced monthly example [CFO]
- [ ] Repo description, homepage and topics via the REST API. Description and topics set; no homepage [CMO]
- [x] LAUNCH.md drafted per the social post rules (2026-12-15; drafts only, Shreyash posts) [CMO]

## Open decisions for Shreyash
0. **Issue #16 volunteer.** 8Ashwinee asked to take the Django recipe and you said yes on
   2026-12-16. A pointer to `examples/signup_app.py` and `app/client.py` would help them start.
1. **Name.** "QFORGE" is a pending US trademark application (serial 99717065, filed
   2026-03-22 by an individual, classes 009/035/041/042, quantum computing and LLM
   software) [5]. Keep QForge or rename? Until you decide, no `qforge` package
   name will be published.
2. **Required checks.** Consider adding `compose-smoke` and `pip-audit` to the required status checks.
3. **Publishing.** PyPI and/or GHCR. This needs your accounts and secrets.
4. **First outside contributor.** gaurav-d03 opened PR #17 (good first issue #14), which you merged. A thank-you from you, and pointing them at #15 or #16, would help keep them.
5. **Dependabot PRs #3 to #10 and #19** are open (#19 moves the Docker image to python 3.15-slim). fastapi 0.140 to 0.167 and websockets 16 to 17 are big jumps; they are not ours to merge.
6. **Launch posts.** LAUNCH.md has drafts. Rewrite and post them yourself, after the name decision.

## Sources
1. Procrastinate docs: https://procrastinate.readthedocs.io/
2. Procrastinate, external connection: https://procrastinate.readthedocs.io/en/stable/howto/production/external_connection.html
3. PgQueuer README: https://github.com/janbjorge/PgQueuer
4. River (Go) package docs: https://pkg.go.dev/github.com/riverqueue/river
5. QFORGE trademark record: https://trademarks.justia.com/997/17/qforge-99717065.html
6. Procrastinate, retry stalled jobs: https://procrastinate.readthedocs.io/en/main/howto/production/retry_stalled_jobs.html
7. PgQueuer heartbeat guide: https://janbjorge.github.io/pgqueuer/guides/heartbeat/
8. Procrastinate, launch a task periodically: https://procrastinate.readthedocs.io/en/stable/howto/advanced/cron.html
9. PgQueuer scheduling guide: https://janbjorge.github.io/pgqueuer/guides/scheduling/
10. Celery periodic tasks (single-scheduler warning): https://docs.celeryq.dev/en/main/userguide/periodic-tasks.html
11. Oban periodic jobs (leader node inserts cron jobs): https://oban.hexdocs.pm/periodic_jobs.html
12. Graphile Worker cron (backfill is opt-in): https://worker.graphile.org/docs/cron
13. PgBouncer features (LISTEN "Never" in transaction pooling): https://pgbouncer.org/features
14. Flower authentication (basic auth, OAuth): https://flower.readthedocs.io/en/1.0/auth.html
15. JobRunr dashboard basic auth and read-only rules: https://www.jobrunr.io/en/guides/authentication/basic-authentication
16. OWASP REST Security Cheat Sheet: https://cheatsheetseries.owasp.org/cheatsheets/REST_Security_Cheat_Sheet.html
17. Show HN guidelines: https://news.ycombinator.com/showhn.html
18. r/Python flair wiki (mirror): https://axebps-redlib.hf.space/r/Python/wiki/flair
19. Procrastinate, statistics on job executions (`procrastinate_events`): https://procrastinate.readthedocs.io/en/main/howto/advanced/events.html
20. Oban error handling (errors stored per attempt with `at`, `attempt`, `error`): https://oban.hexdocs.pm/error_handling.html
21. Oban Pruner (deletes completed, cancelled, discarded jobs by age; `max_age` default 60s, `limit` 10,000): https://oban.hexdocs.pm/Oban.Pruner.html
22. Procrastinate, delete finished jobs (`remove_old_jobs`, `delete_jobs`): https://procrastinate.readthedocs.io/en/main/howto/production/delete_finished_jobs.html
23. River `Config` retention periods: https://pkg.go.dev/github.com/riverqueue/river
24. PgQueuer Prometheus integration: https://janbjorge.github.io/pgqueuer/integrations/prometheus
25. PromEx Oban plugin (queue sizes polled, default every 5 s): https://prom-ex.hexdocs.pm/PromEx.Plugins.Oban.html
26. Netdata Celery collector (scrapes a separate Celery exporter): https://learn.netdata.cloud/docs/data-collection/task-queues/celery
27. Procrastinate, cancel a job (`cancel_job_by_id`, `abort=True`, `should_abort()`): https://procrastinate.readthedocs.io/en/main/howto/advanced/cancellation.html
28. Oban `cancel_job` / `cancel_all_jobs` (completed-anyway stays `completed`): https://oban.hexdocs.pm/Oban.html
29. BullMQ, cancelling jobs (`AbortSignal`): https://docs.bullmq.io/guide/workers/cancelling-jobs
30. River `JobCancel`, `Client.JobCancel`, `JobCancelTx`: https://pkg.go.dev/github.com/riverqueue/river@v0.14.0

Not verified (2026-12-18): River's running-job cancel behaviour (read from a summary of its
package page, not line by line); whether PgQueuer can cancel jobs (its docs were not read).
Not verified (2026-12-17): the exact metric names PgQueuer and PromEx expose (not listed on
the pages read).
Not verified (2026-12-16): River's default retention values (read only from a summary of
its package page); PgQueuer's cleanup options.
Not verified: whether Procrastinate or River ship a built-in dashboard or DAG workflows
(not found in the pages read), and River's periodic-job support (its docs were not read).
PgQueuer's scheduling page does not describe missed-run catch-up.
Not verified (2026-12-15): whether pg-boss's or PgQueuer's dashboards have built-in auth
(pages not read), and r/PostgreSQL's self-promotion rule.

## Decision Log
- **2026-12-09 (recorded 2026-12-10)**: Shreyash approved running this repo without
  required PR approvals (approving review count 0), keeping required CI status checks.
- **2026-12-10 00:10 IST**: First leadership meeting. Shipped "bring your own tasks" and
  transactional enqueue, bundled with lease fencing (a correctness blocker), dead-letter
  retry, docker compose quick start and security hygiene. CFO's LISTEN/NOTIFY is next.
  Minutes: [meetings/2026-12-10-0010.md](meetings/2026-12-10-0010.md)
- **2026-12-14 16:10 IST**: Second meeting. Shipped recurring cron jobs (schedules table,
  duplicate-safe scheduler in the monitor, API, dashboard panel, `@task(cron=...)`), bundled
  with LISTEN/NOTIFY wakeups (CFO, p50 pickup 269 ms to 1.9 ms), a certifi vuln fix,
  pip-audit in CI, attribute escaping fix, CHANGELOG and templates. API auth is next.
  Minutes: [meetings/2026-12-14-1610.md](meetings/2026-12-14-1610.md)
- **2026-12-15 08:10 IST**: Third meeting. Shipped API tokens with admin and read-only
  roles, a dashboard sign-in and read-only mode, safe-by-default startup and a dashboard CSP
  (CISO), bundled with a route-coverage test, a compose-smoke auth step and LAUNCH.md drafts.
  CPO's job detail page and CTO's metrics are next. Minutes: [meetings/2026-12-15-0810.md](meetings/2026-12-15-0810.md)
- **2026-12-16 00:10 IST**: Fourth meeting. Shipped job history (`job_events`, written by a
  trigger on every status change) and a job detail page with per-attempt errors, workers,
  durations, a workflow view and deep links (CPO), bundled with a workflow-id 500 fix, a
  measured cost and off switch (CFO), CODE_OF_CONDUCT.md and good first issues. Retention
  is next. Minutes: [meetings/2026-12-16-0010.md](meetings/2026-12-16-0010.md)
- **2026-12-16 16:10 IST**: Fifth meeting. Shipped retention (CFO): finished jobs and their
  history deleted after 7/30/7 days by status, batched in the monitor, workflows deleted only
  whole and finished, API and a dashboard Storage & retention panel. CTO switched from metrics
  after confirming a hand-written delete breaks running workflows. Metrics are next.
  Minutes: [meetings/2026-12-16-1610.md](meetings/2026-12-16-1610.md)
- **2026-12-17 08:10 IST**: Sixth meeting. Shipped metrics (CTO): `GET /metrics` for
  Prometheus with counters that stay exact under retention and out-of-order commits, a
  run-time histogram, example alert rules, and a dashboard Task health panel (CPO joined).
  Cancel a pending job is next. Minutes: [meetings/2026-12-17-0810.md](meetings/2026-12-17-0810.md)
- **2026-12-18 00:10 IST**: Seventh meeting. Shipped cancellation (CPO): waiting jobs cancelled
  at once, running jobs stopped cooperatively and never retried, workflow cancel, batched bulk
  cancel by task/queue with a dry-run count, transactional `cancel(conn, id)`, dashboard buttons;
  bundled a workflow-status guard (CTO). Payload search is next. Minutes: [meetings/2026-12-18-0010.md](meetings/2026-12-18-0010.md)
