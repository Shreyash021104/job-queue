# QForge launch kit (DRAFTS ONLY)

Everything below is a **draft** written by Claude for Shreyash. Rewrite every post in your
own words before publishing. Nothing here has been posted anywhere.

**AI label:** follow any platform rule that asks for an AI-assisted label (for example X's
"Made with AI" label) if you keep any AI-written wording or media.

**Name check first:** "QFORGE" is a pending US trademark application (serial 99717065, see
COMPANY.md). Decide the name before a public launch.

## Raw facts (all verified by running the code; dates in COMPANY.md)

- Postgres is the only dependency. Claiming uses `SELECT ... FOR UPDATE SKIP LOCKED`.
- 156 automated tests run against a real Postgres 16 in CI on every PR (2026-12-18).
- One worker process, 4 threads: 2,000 trivial jobs drained at about 900 jobs/s on a
  2-vCPU sandbox with local Postgres 16 (2026-12-14). Pickup latency for idle workers:
  p50 1.9 ms with LISTEN/NOTIFY, 269 ms with polling only (`scripts/bench_latency.py`).
- Crash recovery: heartbeats plus a monitor; lease fencing stops a slow "zombie" worker
  from overwriting the job's new owner.
- DAG workflows (`depends_on`), cron schedules that never fire twice with several
  schedulers, dead-letter retry from the dashboard.
- Cancel a waiting job, a running job (cooperative: the task checks `cancel_requested()`,
  and a cancelled job is never retried), a whole workflow, or every waiting job of one task.
  Bulk cancel of 100,000 waiting jobs took about 4.5 s on the 2-vCPU sandbox (2026-12-18).
- Admin and read-only API tokens; the API refuses to run without a token on a public
  interface.
- Limitations to admit: young, single maintainer, not on PyPI yet, cron is UTC only,
  sync (not `async def`) tasks only, no per-user audit log.

**Angle (one line):** a Postgres job queue small enough to read in an evening, with
crash recovery, cron and DAG workflows already in it.

## Show HN

Rules quoted from https://news.ycombinator.com/showhn.html (read 2026-12-15):
"Show HN is for something you've made that other people can play with." "Please make it
easy for users to try your thing out, ideally without barriers such as signups or emails."
"Please don't ask friends to upvote or comment. That's not ok on HN."
`docker compose up --build` with no keys satisfies the "try it" rule.

Title draft: `Show HN: QForge, a readable Postgres job queue with DAG workflows and cron`

Draft:
> I kept adding Redis to apps that already had Postgres just to run background jobs.
> So I wrote a queue on Postgres alone. Workers claim jobs with SKIP LOCKED, a monitor
> requeues jobs from crashed workers, and steps can depend on other steps.
> Idle workers pick up a new job in about 2 ms thanks to LISTEN/NOTIFY.
> It is young and I'm the only maintainer, so use Procrastinate or PgQueuer if you need
> something proven today. `docker compose up` and open localhost:8090 to try it.

Add one thing only you know: why you built this / what broke / what you learned.

## Reddit

**r/Python.** Its flair wiki (mirror read 2026-12-15, https://axebps-redlib.hf.space/r/Python/wiki/flair)
says Showcase posts "require a written description of the project for others to read, and a
link to the source code on a code host such as github or gitlab", and "Submissions with non
descriptive titles will be removed." Check the live sidebar for any newer Showcase template
before posting.

> Showcase: QForge, a Postgres-only job queue with retries, cron and DAG workflows.
> What it does: background jobs for Python apps using the Postgres you already have.
> Who it's for: small teams on FastAPI/Django/Flask doing up to a few hundred jobs a second.
> Comparison: Procrastinate and PgQueuer are more mature. QForge adds DAG workflows and a
> dashboard with read-only tokens, and it's small enough to read in an evening.
> Limitation: not on PyPI yet, cron is UTC only. Source: github.com/Shreyash021104/job-queue

**r/PostgreSQL.** Its self-promotion rule could **not** be verified (the mirror we read did not
show the sidebar). Read the live rules before posting. The angle that fits there is the SQL:

> I wrote a job queue on plain Postgres and the part I learned most from was the claim
> query: `FOR UPDATE SKIP LOCKED` plus a partial index on pending rows. A trigger NOTIFYs
> workers when a job becomes pending, which took pickup from 269 ms to 1.9 ms at p50.
> Behind a transaction-mode PgBouncer LISTEN doesn't work, so polling stays as a fallback.
> Happy to hear where the schema is wrong.

Add one thing only you know: why you built this / what broke / what you learned.

## X (under 280 characters)

> Built a job queue on plain Postgres. SKIP LOCKED for claiming, heartbeats for crashed
> workers, cron, DAG steps. New jobs start in ~2 ms via LISTEN/NOTIFY. Still young, UTC-only
> cron. github.com/Shreyash021104/job-queue

Add one thing only you know: why you built this / what broke / what you learned.

## LinkedIn

> I built QForge, a background job queue that runs on Postgres alone.
> The hard part was not running jobs. It was making sure a worker that froze and came back
> could not overwrite the result of the worker that took over its job. I fixed that with a
> lease check on every update, and there's a test that proves it.
> It's open source (MIT) and still young. Feedback welcome.
> #postgresql

Add one thing only you know: why you built this / what broke / what you learned.

## Awesome lists (check each list's CONTRIBUTING rules first)

- vinta/awesome-python, section "Task Queues". Most lists want some adoption first; wait for
  real users.
- dhamaniasad/awesome-postgres: a queue-related section was **not verified**; check the
  current headings before opening a PR.

## Timing

Not before: the name decision, a tagged release, and the pip package. A weekday morning US
time is the common advice for HN, but this was not verified from a primary source.
