# Security Policy

## Supported versions

Only the latest commit on `main` is supported while the project is pre-1.0 in
practice. Fixes are not backported.

## Reporting a vulnerability

Please **do not open a public issue** for security problems. Use GitHub's
private vulnerability reporting instead:
**Security tab -> "Report a vulnerability"** on this repository.

Include what you found, how to reproduce it, and the impact you expect. You
should get an acknowledgement within 7 days.

## Known limitations (by design, today)

- **API auth is static bearer tokens** (`API_TOKEN` admin, `API_READ_TOKEN`
  read-only). With no token set the API runs in open mode, which it refuses on a
  non-loopback address unless `ALLOW_NO_AUTH=1`. Tokens are not encrypted in
  transit by QForge itself: serve it behind HTTPS whenever it leaves localhost.
  There is no built-in rate limit on failed attempts; tokens from
  `python -m app token` are 256-bit random, so guessing is not practical, but
  do not use short hand-made tokens.
- Tokens have no per-user identity or audit log yet. Anyone holding the admin
  token is "admin".
- **Job payloads are stored as plain JSON in Postgres.** Do not put secrets in
  payloads; pass a reference (an id) and look the secret up inside the task.
- **Error messages are kept.** Each failed attempt's error text is stored in
  `job_events` and shown to anyone with a read-only token, so avoid raising
  exceptions whose message contains secrets or personal data. Deleting a job
  deletes its history.
- **Retention limits how long that data lives.** By default finished jobs, their
  payloads, results, errors and history are deleted after 7 days (succeeded,
  cancelled) or 30 days (dead). Shorten these in the dashboard or with
  `PUT /retention` if payloads hold personal data. Deleted rows can remain in
  Postgres files until autovacuum reuses the space, and in your backups.
- **`/metrics` needs a token** like every other endpoint; give Prometheus a
  read-only one. Metrics carry task, queue and schedule names and counts, never
  payloads, results or error text. The `job_counters` and `job_runtime` totals
  are not deleted by retention, but they hold only those names and numbers.
- **Cancelling needs the admin token** (single job, workflow and bulk). Bulk
  cancel with no task, queue or schedule filter is refused unless the request
  says `all: true`, so an empty body cannot cancel every waiting job by
  accident. The optional cancel reason (up to 500 characters) is stored in
  `last_error` and `job_events` and shown to read-only users; do not put
  secrets in it. A running job is never killed: it stops only when its task
  checks, so cancelling cannot interrupt a task halfway through a write.
- **Task modules are imported code.** `--tasks` / `TASK_MODULES` runs whatever
  module you name, with the worker's privileges. Only point it at your own code.
- The Postgres password in `docker-compose.yml` is for local demos only.
