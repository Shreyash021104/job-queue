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

## Executive status (updated 2026-12-14 16:10 IST)
| Seat | Status | Top risk |
|---|---|---|
| CEO | Cron schedules close the biggest gap vs Procrastinate and PgQueuer | Name decision pending (trademark) |
| CPO | Schedules editable from the dashboard, with Run now and Pause | No job detail page yet (payload, result, history) |
| CTO | Duplicate-safe scheduler and NOTIFY wakeups. 80 tests. | Cron is UTC only; no per-schedule time zone |
| CISO | certifi vuln fixed, pip-audit in CI, attribute escaping fixed | API has no authentication |
| COO | CHANGELOG, issue/PR templates, schedules in compose-smoke | No tagged release or publish workflow |
| CMO | README covers schedules with a real screenshot | No LAUNCH.md or good first issues |
| CFO | NOTIFY measured: p50 pickup 1.9 ms, no throughput cost | None material |
| GC | No new dependency (own cron parser). MIT, permissive deps | "QFORGE" pending US trademark application 99717065 [5] |

## Roadmap (prioritized)
1. [x] Bring your own task modules, plus queue selection for workers [CEO] (2026-12-10)
2. [x] Transactional enqueue API (`app.client.enqueue`) [CPO] (2026-12-10)
3. [x] Lease fencing on complete/fail/heartbeat [CTO] (2026-12-10)
4. [x] Dead-letter retry via API and dashboard [CPO] (2026-12-10)
5. [x] LISTEN/NOTIFY wakeups with a polling fallback [CTO/CFO] (2026-12-14)
6. [x] Recurring (cron) jobs, duplicate-safe with several schedulers, dashboard panel [CPO] (2026-12-14)
7. [ ] Pip-installable package with a `qforge`-style CLI (after the naming decision) [COO]
8. [ ] API auth (token) and a read-only dashboard mode [CISO]
9. [ ] Job detail page: payload, result, attempt history; workflow DAG view [CPO]
10. [ ] Prometheus metrics endpoint (queue depth, claim latency, dead-letter rate) [CTO]
11. [ ] Retention: archive or delete finished jobs after N days [CTO]
12. [ ] Async (`async def`) task support [CTO]
13. [ ] Semver release, CHANGELOG, container publish workflow [COO]
14. [ ] LAUNCH.md and good first issues [CMO]
15. [ ] Per-schedule time zones (cron is UTC today) [CPO]

## Launch readiness checklist (5 of 13 done)
- [x] LICENSE present (MIT) [GC]
- [x] Repo public [CEO]
- [x] CI green on every PR [CTO/COO]
- [x] One-command quick start with a free no-key path (`docker compose up`, CI-verified) [CPO/COO]
- [ ] README as landing page: pitch, real demo, usage, sourced comparison. Mostly done; needs the measured-benchmark line and a terminal recording of BYO tasks [CPO/CMO]
- [x] SECURITY.md, Dependabot, least-privilege CI, no secrets, known vulns fixed. `pip-audit` runs in CI; certifi PYSEC-2026-4320 fixed 2026-12-14 [CISO]
- [ ] Branch protection on main requiring CI status checks only. `test` is required; `compose-smoke` should be added by Shreyash [CISO/COO]
- [ ] CONTRIBUTING.md (present), CODE_OF_CONDUCT.md, issue/PR templates (done 2026-12-14), 3-5 good first issues [COO/CMO]
- [ ] Semver tagged release with CHANGELOG.md. CHANGELOG.md exists; no tag yet [COO]
- [ ] Package or container publishing workflow, with steps for Shreyash [COO]
- [ ] Cost and business model section with measured numbers. Measured above; needs a cost-per-month example [CFO]
- [ ] Repo description, homepage and topics via the REST API. Description and topics set; no homepage [CMO]
- [ ] LAUNCH.md drafted per the social post rules [CMO]

## Open decisions for Shreyash
1. **Name.** "QFORGE" is a pending US trademark application (serial 99717065, filed
   2026-03-22 by an individual, classes 009/035/041/042, quantum computing and LLM
   software) [5]. Keep QForge or rename? Until you decide, no `qforge` package
   name will be published.
2. **Required checks.** Consider adding `compose-smoke` and `pip-audit` to the required status checks.
4. **Dependabot PRs #2 to #10** are open. fastapi 0.140 to 0.165 and websockets 16 to 17 are big jumps; they are not ours to merge.
3. **Publishing.** PyPI and/or GHCR. This needs your accounts and secrets.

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

Not verified: whether Procrastinate or River ship a built-in dashboard or DAG workflows
(not found in the pages read), and River's periodic-job support (its docs were not read).
PgQueuer's scheduling page does not describe missed-run catch-up.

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
