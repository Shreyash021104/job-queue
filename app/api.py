"""HTTP API + dashboard. Enqueue jobs, submit DAG workflows, and inspect queue
state. The dashboard polls the /api/* endpoints."""
from __future__ import annotations

from contextlib import asynccontextmanager
from pathlib import Path

from typing import Literal, Optional

from fastapi import FastAPI, HTTPException, Path as PathParam, Query
from fastapi.encoders import jsonable_encoder
from fastapi.responses import HTMLResponse, JSONResponse
from pydantic import BaseModel, Field

from .config import cfg
from .db import Store

PAGE = (Path(__file__).parent / "page.html").read_text()
_store: Store | None = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global _store
    _store = Store(cfg.database_url)
    _store.migrate()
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


@app.get("/", response_class=HTMLResponse)
async def index():
    return PAGE


@app.post("/jobs")
async def enqueue(body: EnqueueBody):
    job = _store.enqueue(body.task, body.payload, queue=body.queue, priority=body.priority,
                         max_retries=body.max_retries, delay_seconds=body.delay_seconds)
    return JSONResponse(jsonable_encoder(job), status_code=201)


@app.get("/jobs/{job_id}")
async def get_job(job_id: int):
    job = _store.get_job(job_id)
    if not job:
        raise HTTPException(404, "job not found")
    return jsonable_encoder(job)


@app.post("/jobs/{job_id}/retry")
async def retry_job(job_id: int):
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


@app.post("/workflows")
async def submit_workflow(body: WorkflowBody):
    try:
        wf = _store.submit_workflow(body.name, [s.model_dump() for s in body.steps])
    except ValueError as e:
        raise HTTPException(400, str(e))
    return JSONResponse(jsonable_encoder(wf), status_code=201)


@app.get("/workflows/{workflow_id}")
async def get_workflow(workflow_id: str):
    wf = _store.get_workflow(workflow_id)
    if not wf:
        raise HTTPException(404, "workflow not found")
    return jsonable_encoder(wf)


@app.get("/api/stats")
async def stats():
    return _store.stats()


@app.get("/api/jobs")
async def list_jobs(limit: int = Query(100, ge=1, le=1000), status: Optional[JobStatus] = None):
    return jsonable_encoder(_store.list_jobs(limit, status))


# ── Recurring (cron) schedules ────────────────────────────────────────────
@app.get("/api/schedules")
async def list_schedules():
    return jsonable_encoder(_store.list_schedules())


@app.post("/schedules")
async def upsert_schedule(body: ScheduleBody):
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
async def get_schedule(name: str = ScheduleName):
    s = _store.get_schedule(name)
    if not s:
        raise HTTPException(404, "schedule not found")
    return jsonable_encoder(s)


@app.patch("/schedules/{name}")
async def pause_or_resume_schedule(body: ScheduleState, name: str = ScheduleName):
    s = _store.set_schedule_enabled(name, body.enabled)
    if not s:
        raise HTTPException(404, "schedule not found")
    return jsonable_encoder(s)


@app.post("/schedules/{name}/run")
async def run_schedule_now(name: str = ScheduleName):
    """Enqueue one run right now without changing the timetable."""
    job = _store.run_schedule_now(name)
    if not job:
        raise HTTPException(404, "schedule not found")
    return JSONResponse(jsonable_encoder(job), status_code=201)


@app.delete("/schedules/{name}", status_code=204)
async def delete_schedule(name: str = ScheduleName):
    if not _store.delete_schedule(name):
        raise HTTPException(404, "schedule not found")
