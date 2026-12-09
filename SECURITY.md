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

- **The HTTP API and dashboard have no authentication.** Anyone who can reach
  port 8090 can enqueue jobs and retry dead ones. The default config binds to
  `127.0.0.1`, and `docker-compose.yml` publishes ports on `127.0.0.1` only.
  Do not expose the API on a public interface without putting an authenticating
  reverse proxy in front of it.
- **Job payloads are stored as plain JSON in Postgres.** Do not put secrets in
  payloads; pass a reference (an id) and look the secret up inside the task.
- **Task modules are imported code.** `--tasks` / `TASK_MODULES` runs whatever
  module you name, with the worker's privileges. Only point it at your own code.
- The Postgres password in `docker-compose.yml` is for local demos only.
