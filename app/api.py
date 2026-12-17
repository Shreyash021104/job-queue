"""HTTP API + dashboard. Enqueue jobs, submit DAG workflows, and inspect queue
state. The dashboard polls the /api/* endpoints.

Every endpoint except `/` (the static dashboard shell) and `/healthz` needs a
token when auth is on: `require_read` for GET endpoints, `require_admin` for
anything that changes state. See app/auth.py."""
from __future__ import annotations

import base64
import hashlib
import logging
import re
import uuid
from contextlib import asynccontextmanager
from pathlib import Path

from typing import Literal, Optional

from fastapi import Depends, FastAPI, HTTPException, Path as PathParam, Query
from fastapi.encoders import jsonable_encoder
from fastapi.responses import HTMLResponse, JSONResponse, PlainTextResponse
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from pydantic import BaseModel, Field

from .auth import Auth, Role
from .config import cfg
from .db import MAX_BULK_CANCEL, MAX_RETENTION_HOURS, Store
from .metrics import MAX_WINDOW_MINUTES

log = logging.getLogger("qforge.api")

PAGE = (Path(__file__).parent / "page.html").read_text()
_store: Store | None = None

# Swap in tests with monkeypatch.setattr(api, "AUTH", Auth(...)).
AUTH = Auth.from_strings(cfg.api_token, cfg.api_read_token)

# The dashboard keeps its token in sessionStorage, so we lock the page down with
# a strict Content-Security-Policy: only this page's own inline script (pinned by
# hash) may run, and it may only talk to this origin.
_script = re.search(r"<script>(.*?)</script>", PAGE, re.S).group(1)
_script_hash = base64.b64encode(hashlib.sha256(_script.encode()).digest()).decode()
PAGE_HEADERS = {
    "Content-Security-Policy": (
        f"default-src 'none'; script-src 'sha256-{_script_hash}'; "
        "style-src 'unsafe-inline'; connect-src 'self'; img-src 'self' data:; "
        "base-uri 'none'; form-action 'none'; frame-ancestors 'none'"),
    "X-Content-Type-Options": "nosniff",
    "Referrer-Policy": "no-referrer",
    "Cache-Control": "no-store",
}

_bearer = HTTPBearer(auto_error=False, description="An API_TOKEN (admin) or API_READ_TOKEN (read-only).")


def _role(creds: Optional[HTTPAuthorizationCredentials]) -> Role:
    role = AUTH.role_for(creds.credentials if creds else None)
    if role is None:
        # 401 = we don't know who you are. Tell the client which scheme to use.
        raise HTTPException(401, "missing or invalid API token",
                            headers={"WWW-Authenticate": "Bearer"})
    return role


def require_read(creds: Optional[HTTPAuthorizationCredentials] = Depends(_bearer)) -> Role:
    """Any valid token (admin or read-only)."""
    return _role(creds)


def require_admin(creds: Optional[HTTPAuthorizationCredentials] = Depends(_bearer)) -> Role:
    """Only an admin token. A read-only token gets 403: we know who you are, but no."""
    role = _role(creds)
    if role != "admin":
        raise HTTPException(403, "this token is read-only")
    return role


Read = Depends(require_read)
Admin = Depends(require_admin)


@asynccontextmanager
async def lifespan(app: FastAPI):
    global _store
    _store = Store(cfg.database_url)
    _store.migrate()
    if not AUTH.enabled:
        log.warning("API auth is OFF (no API_TOKEN). Anyone who can reach this port is admin.")
    yield
    _store.close()


app = FastAPI(title="jobqueue", lifespan=lifespan)


class EnqueueBody(BaseModel):
    task: str = Field(min_length=1, max_length=200)
    payload: dict = {}
    queue: str = Field("default", min_length=1, max_length=100)
    priority: int = 0
    max_retries: int = Field(3, ge=0, le=100)
    delay_seconds: float = Field(0.0, ge=0)


JobStatus = Literal["pending", "blocked", "running", "succeeded", "failed", "dead", "cancelled"]


class CancelBody(BaseModel):
    reason: Optional[str] = Field(None, max_length=500,
                                  description="Why; shown in the job's history and last_error.")


class BulkCancelBody(BaseModel):
    task: Optional[str] = Field(None, min_length=1, max_length=200)
    queue: Optional[str] = Field(None, min_length=1, max_length=100)
    schedule: Optional[str] = Field(None, min_length=1, max_length=200)
    all: bool = Field(False, description="Required to cancel with no filter at all.")
    dry_run: bool = Field(False, description="Only count what would be cancelled.")
    reason: Optional[str] = Field(None, max_length=500)
    limit: int = Field(MAX_BULK_CANCEL, ge=1, le=MAX_BULK_CANCEL)


class StepBody(BaseModel):
    step: str
    task: str
    payload: dict = {}
    depends_on: list[str] = []
    priority: int = 0
    max_retries: int = 3


class WorkflowBody(BaseModel):
    name: str
    steps: list[StepBody]


class ScheduleBody(BaseModel):
    name: str = Field(min_length=1, max_length=200)
    cron: str = Field(min_length=1, max_length=200, examples=["*/5 * * * *", "@daily"])
    task: str = Field(min_length=1, max_length=200)
    payload: dict = {}
    queue: str = Field("default", min_length=1, max_length=100)
    priority: int = 0
    max_retries: int = Field(3, ge=0, le=100)
    allow_overlap: bool = False
    enabled: bool = True


class ScheduleState(BaseModel):
    enabled: bool


ScheduleName = PathParam(min_length=1, max_length=200)

RetentionHours = Field(ge=0, le=MAX_RETENTION_HOURS,
                       description="Delete after this many hours; 0 keeps them forever.")


class RetentionBody(BaseModel):
    enabled: bool = Field(description="Let the monitor purge automatically.")
    succeeded_hours: int = RetentionHours
    dead_hours: int = RetentionHours
    cancelled_hours: int = RetentionHours


@app.get("/", response_class=HTMLResponse)
async def index():
    # The shell holds no data; it asks for a token and then calls the API with it.
    return HTMLResponse(PAGE, headers=PAGE_HEADERS)


@app.get("/healthz")
def healthz():
    """Unauthenticated liveness + database check for load balancers and compose."""
    try:
        with _store.pool.connection(timeout=5) as conn:
            conn.execute("SELECT 1")
    except Exception:
        return JSONResponse({"ok": False, "db": "unreachable"}, status_code=503)
    return {"ok": True}


@app.get("/api/whoami")
async def whoami(role: Role = Read):
    """Which role the presented token has. The dashboard uses it to hide buttons
    a read-only token can't use (the server enforces it regardless)."""
    return {"role": role, "auth_enabled": AUTH.enabled}


@app.post("/jobs")
async def enqueue(body: EnqueueBody, _: Role = Admin):
    job = _store.enqueue(body.task, body.payload, queue=body.queue, priority=body.priority,
                         max_retries=body.max_retries, delay_seconds=body.delay_seconds)
    return JSONResponse(jsonable_encoder(job), status_code=201)


@app.get("/jobs/{job_id}")
async def get_job(job_id: int, _: Role = Read):
    job = _store.get_job(job_id)
    if not job:
        raise HTTPException(404, "job not found")
    return jsonable_encoder(job)


@app.get("/jobs/{job_id}/events")
async def job_events(job_id: int, limit: int = Query(500, ge=1, le=5000), _: Role = Read):
    """The job's history, oldest first: enqueued, started, failed (with the error
    and when it will retry), dead, retried, succeeded... one row per status change,
    each with the attempt number, worker and run duration. Jobs created before
    history existed (or before upgrading) return only the changes since then."""
    if not _store.get_job(job_id):
        raise HTTPException(404, "job not found")
    return jsonable_encoder(_store.job_events(job_id, limit))


@app.post("/jobs/{job_id}/retry")
async def retry_job(job_id: int, _: Role = Admin):
    """Send a dead-lettered (or cancelled) stand-alone job back to the queue with
    a fresh retry budget, e.g. after fixing the bug or outage that killed it."""
    job = _store.retry(job_id)
    if job:
        return jsonable_encoder(job)
    existing = _store.get_job(job_id)
    if not existing:
        raise HTTPException(404, "job not found")
    if existing["workflow_id"]:
        raise HTTPException(409, "workflow steps cannot be retried individually; "
                                 "resubmit the workflow")
    raise HTTPException(409, f"only dead or cancelled jobs can be retried "
                             f"(job is {existing['status']})")


# ── Cancel ────────────────────────────────────────────────────────────────
@app.post("/jobs/cancel")
def cancel_matching(body: BulkCancelBody, _: Role = Admin):
    """Cancel every waiting (pending or retry-scheduled) stand-alone job matching
    all the given filters. Running jobs and workflow steps are left alone. Use
    `dry_run` to see the count first. With no filter you must pass `all: true`."""
    if not (body.task or body.queue or body.schedule or body.all):
        raise HTTPException(400, "give task, queue or schedule, or all=true to cancel "
                                 "every waiting job")
    return _store.cancel_matching(task=body.task, queue=body.queue, schedule=body.schedule,
                                  reason=body.reason, dry_run=body.dry_run, limit=body.limit)


@app.post("/jobs/{job_id}/cancel")
def cancel_job(job_id: int, body: Optional[CancelBody] = None, _: Role = Admin):
    """Cancel a job. A waiting job is cancelled at once and never runs (200,
    `outcome: cancelled`). A running job is asked to stop (202, `outcome:
    cancel_requested`): its worker sees the request within HEARTBEAT_SECONDS and
    the handler can check `cancel_requested()`. Cancelling twice is harmless."""
    outcome, job = _store.cancel(job_id, body.reason if body else None)
    if outcome == "not_found":
        raise HTTPException(404, "job not found")
    if outcome == "workflow_step":
        raise HTTPException(409, "this job is a workflow step; cancel the workflow "
                                 f"(POST /workflows/{job['workflow_id']}/cancel)")
    if outcome == "finished":
        raise HTTPException(409, f"job already finished (status {job['status']})")
    return JSONResponse({"outcome": outcome, "job": jsonable_encoder(job)},
                        status_code=200 if outcome == "cancelled" else 202)


@app.post("/workflows/{workflow_id}/cancel")
def cancel_workflow(workflow_id: uuid.UUID, body: Optional[CancelBody] = None,
                    _: Role = Admin):
    """Cancel a running workflow: waiting steps are cancelled, running steps are
    asked to stop, and the workflow is marked cancelled."""
    outcome, wf = _store.cancel_workflow(workflow_id, body.reason if body else None)
    if outcome == "not_found":
        raise HTTPException(404, "workflow not found")
    if outcome == "finished":
        raise HTTPException(409, f"workflow already finished (status {wf['status']})")
    return jsonable_encoder(wf)


@app.post("/workflows")
async def submit_workflow(body: WorkflowBody, _: Role = Admin):
    try:
        wf = _store.submit_workflow(body.name, [s.model_dump() for s in body.steps])
    except ValueError as e:
        raise HTTPException(400, str(e))
    return JSONResponse(jsonable_encoder(wf), status_code=201)


@app.get("/workflows/{workflow_id}")
async def get_workflow(workflow_id: uuid.UUID, _: Role = Read):
    # Typed as UUID so a malformed id is a clean 422, not a database error (500).
    wf = _store.get_workflow(workflow_id)
    if not wf:
        raise HTTPException(404, "workflow not found")
    return jsonable_encoder(wf)


@app.get("/api/stats")
async def stats(_: Role = Read):
    return _store.stats()


@app.get("/api/jobs")
async def list_jobs(limit: int = Query(100, ge=1, le=1000), status: Optional[JobStatus] = None,
                    task: Optional[str] = Query(None, max_length=200),
                    queue: Optional[str] = Query(None, max_length=100),
                    schedule: Optional[str] = Query(None, max_length=200),
                    _: Role = Read):
    return jsonable_encoder(_store.list_jobs(limit, status, task=task, queue=queue,
                                             schedule=schedule))


# ── Recurring (cron) schedules ────────────────────────────────────────────
@app.get("/api/schedules")
async def list_schedules(_: Role = Read):
    return jsonable_encoder(_store.list_schedules())


@app.post("/schedules")
async def upsert_schedule(body: ScheduleBody, _: Role = Admin):
    """Create a schedule, or replace the one with the same name. Cron is UTC."""
    existed = _store.get_schedule(body.name) is not None
    try:
        s = _store.upsert_schedule(body.name, body.cron, body.task, body.payload,
                                   queue=body.queue, priority=body.priority,
                                   max_retries=body.max_retries,
                                   allow_overlap=body.allow_overlap, enabled=body.enabled)
    except ValueError as e:
        raise HTTPException(400, str(e))
    return JSONResponse(jsonable_encoder(s), status_code=200 if existed else 201)


@app.get("/schedules/{name}")
async def get_schedule(name: str = ScheduleName, _: Role = Read):
    s = _store.get_schedule(name)
    if not s:
        raise HTTPException(404, "schedule not found")
    return jsonable_encoder(s)


@app.patch("/schedules/{name}")
async def pause_or_resume_schedule(body: ScheduleState, name: str = ScheduleName,
                                   _: Role = Admin):
    s = _store.set_schedule_enabled(name, body.enabled)
    if not s:
        raise HTTPException(404, "schedule not found")
    return jsonable_encoder(s)


@app.post("/schedules/{name}/run")
async def run_schedule_now(name: str = ScheduleName, _: Role = Admin):
    """Enqueue one run right now without changing the timetable."""
    job = _store.run_schedule_now(name)
    if not job:
        raise HTTPException(404, "schedule not found")
    return JSONResponse(jsonable_encoder(job), status_code=201)


@app.delete("/schedules/{name}", status_code=204)
async def delete_schedule(name: str = ScheduleName, _: Role = Admin):
    if not _store.delete_schedule(name):
        raise HTTPException(404, "schedule not found")


# ── Retention ─────────────────────────────────────────────────────────────
def _retention_view() -> dict:
    return {"policy": _store.get_retention(), **_store.retention_preview()}


@app.get("/api/retention")
async def get_retention(_: Role = Read):
    """The retention policy, what it would delete right now (`eligible`), how much
    disk the queue tables use, the oldest finished job of each status, and the
    last automatic or manual purge."""
    return jsonable_encoder(_retention_view())


@app.put("/retention")
async def set_retention(body: RetentionBody, _: Role = Admin):
    """Change how long finished jobs (and their history) are kept. Takes effect on
    the monitor's next pass; no restart needed."""
    _store.set_retention(**body.model_dump())
    return jsonable_encoder(_retention_view())


@app.post("/retention/run")
async def run_retention(_: Role = Admin):
    """Purge now with the current policy (even when automatic cleanup is off).
    Bounded per call; call again if `jobs` equals a full batch."""
    return {"deleted": _store.purge(), **jsonable_encoder(_retention_view())}


# ── Metrics ───────────────────────────────────────────────────────────────
@app.get("/metrics", response_class=PlainTextResponse)
def prometheus_metrics(_: Role = Read):
    """Prometheus text format. Point Prometheus at this with a read-only token
    (`authorization: {credentials: ...}` in the scrape config). Gauges are read live
    from the jobs table; counters and the run-time histogram come from job history
    and never go down, even when retention deletes old jobs. See app/metrics.py."""
    return PlainTextResponse(_store.render_metrics(),
                             media_type="text/plain; version=0.0.4; charset=utf-8")


@app.get("/api/metrics/tasks")
def task_health(minutes: int = Query(60, ge=1, le=MAX_WINDOW_MINUTES), _: Role = Read):
    """Per task and queue over the last `minutes`: enqueued, started, succeeded,
    failed attempts, dead, failure rate, p50/p95/max run time, last failure; plus
    each queue's backlog right now (due, scheduled later, running, oldest wait)."""
    return jsonable_encoder(_store.task_health(minutes))
