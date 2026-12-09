# QForge: company operating document

**Product:** QForge (repo `job-queue`). A small, readable Postgres-only job queue for
Python with retries, crash recovery and DAG workflows built in.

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
| Procrastinate [1][2] | Mature Python Postgres task queue: periodic tasks, retries, Django integration, enqueue on your own connection | QForge has DAG workflows and automatic crash requeue built in (Procrastinate's stalled-job retry is a periodic task you write [6]). QForge is far younger. |
| PgQueuer [3][7] | Python Postgres job processor: SKIP LOCKED, LISTEN/NOTIFY, cron, transactional enqueue, dashboard, automatic heartbeat re-pick | QForge has built-in DAG workflows. PgQueuer has LISTEN/NOTIFY and cron, which QForge still lacks. |
| River [4] | Go Postgres queue with `InsertTx` transactional enqueue | A different language. It shows the transactional-enqueue pattern users expect. |

## Business model
Open source (MIT) portfolio product. No paid tier planned. The cost to a user is one
Postgres. Measured on 2026-12-10: one worker process with 4 threads ran 2,000 `echo`
jobs in 4.8s (about 418 jobs/s, 43 MB RSS) on a 2-vCPU sandbox with local Postgres 16.
No paid APIs.

## Executive status (updated 2026-12-10 00:10 IST)
| Seat | Status | Top risk |
|---|---|---|
| CEO | First users can now run their own tasks | Name decision pending (trademark) |
| CPO | BYO tasks, transactional enqueue and dead-letter retry shipped | No cron/recurring jobs yet |
| CTO | Lease fencing fixed double execution. 29 tests. | Polling latency (500 ms) and no LISTEN/NOTIFY |
| CISO | CI token read-only, SECURITY.md, Dependabot, non-root image | API has no authentication |
| COO | `docker compose up` quick start with a CI smoke job | No release, CHANGELOG or publish workflow |
| CMO | README is now a landing page with a sourced comparison | No LAUNCH.md or good first issues |
| CFO | Throughput and memory measured | None material |
| GC | MIT, permissive deps (psycopg is LGPL, used as a library) | "QFORGE" pending US trademark application 99717065 [5] |

## Roadmap (prioritized)
1. [x] Bring your own task modules, plus queue selection for workers [CEO] (2026-12-10)
2. [x] Transactional enqueue API (`app.client.enqueue`) [CPO] (2026-12-10)
3. [x] Lease fencing on complete/fail/heartbeat [CTO] (2026-12-10)
4. [x] Dead-letter retry via API and dashboard [CPO] (2026-12-10)
5. [ ] LISTEN/NOTIFY wakeups with a polling fallback [CTO/CFO]
6. [ ] Recurring (cron) jobs with a single-scheduler guarantee [CPO]
7. [ ] Pip-installable package with a `qforge`-style CLI (after the naming decision) [COO]
8. [ ] API auth (token) and a read-only dashboard mode [CISO]
9. [ ] Job detail page: payload, result, attempt history; workflow DAG view [CPO]
10. [ ] Prometheus metrics endpoint (queue depth, claim latency, dead-letter rate) [CTO]
11. [ ] Retention: archive or delete finished jobs after N days [CTO]
12. [ ] Async (`async def`) task support [CTO]
13. [ ] Semver release, CHANGELOG, container publish workflow [COO]
14. [ ] LAUNCH.md and good first issues [CMO]

## Launch readiness checklist (4 of 13 done)
- [x] LICENSE present (MIT) [GC]
- [x] Repo public [CEO]
- [x] CI green on every PR [CTO/COO]
- [x] One-command quick start with a free no-key path (`docker compose up`, CI-verified) [CPO/COO]
- [ ] README as landing page: pitch, real demo, usage, sourced comparison. Mostly done; needs the measured-benchmark line and a terminal recording of BYO tasks [CPO/CMO]
- [ ] SECURITY.md, Dependabot, least-privilege CI, no secrets, known vulns fixed. First three done; needs a `pip-audit` pass in CI [CISO]
- [ ] Branch protection on main requiring CI status checks only. `test` is required; `compose-smoke` should be added by Shreyash [CISO/COO]
- [ ] CONTRIBUTING.md (present), CODE_OF_CONDUCT.md, issue/PR templates, 3-5 good first issues [COO/CMO]
- [ ] Semver tagged release with CHANGELOG.md [COO]
- [ ] Package or container publishing workflow, with steps for Shreyash [COO]
- [ ] Cost and business model section with measured numbers. Measured above; needs a cost-per-month example [CFO]
- [ ] Repo description, homepage and topics via the REST API. Description and topics set; no homepage [CMO]
- [ ] LAUNCH.md drafted per the social post rules [CMO]

## Open decisions for Shreyash
1. **Name.** "QFORGE" is a pending US trademark application (serial 99717065, filed
   2026-03-22 by an individual, classes 009/035/041/042, quantum computing and LLM
   software) [5]. Keep QForge or rename? Until you decide, no `qforge` package
   name will be published.
2. **Required checks.** Consider adding `compose-smoke` to the required status checks.
3. **Publishing.** PyPI and/or GHCR. This needs your accounts and secrets.

## Sources
1. Procrastinate docs: https://procrastinate.readthedocs.io/
2. Procrastinate, external connection: https://procrastinate.readthedocs.io/en/stable/howto/production/external_connection.html
3. PgQueuer README: https://github.com/janbjorge/PgQueuer
4. River (Go) package docs: https://pkg.go.dev/github.com/riverqueue/river
5. QFORGE trademark record: https://trademarks.justia.com/997/17/qforge-99717065.html
6. Procrastinate, retry stalled jobs: https://procrastinate.readthedocs.io/en/main/howto/production/retry_stalled_jobs.html
7. PgQueuer heartbeat guide: https://janbjorge.github.io/pgqueuer/guides/heartbeat/

Not verified: whether Procrastinate or River ship a built-in dashboard or DAG workflows
(not found in the pages read).

## Decision Log
- **2026-12-09 (recorded 2026-12-10)**: Shreyash approved running this repo without
  required PR approvals (approving review count 0), keeping required CI status checks.
- **2026-12-10 00:10 IST**: First leadership meeting. Shipped "bring your own tasks" and
  transactional enqueue, bundled with lease fencing (a correctness blocker), dead-letter
  retry, docker compose quick start and security hygiene. CFO's LISTEN/NOTIFY is next.
  Minutes: [meetings/2026-12-10-0010.md](meetings/2026-12-10-0010.md)
