"""HTTP API + dashboard. Enqueue jobs, submit DAG workflows, and inspect queue
state. The dashboard polls the /api/* endpoints."""
from __future__ import annotations

from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, HTTPException
from fastapi.encoders import jsonable_encoder
from fastapi.responses import HTMLResponse, JSONResponse
from pydantic import BaseModel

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
    task: str
    payload: dict = {}
    queue: str = "default"
    priority: int = 0
    max_retries: int = 3
    delay_seconds: float = 0.0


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
async def list_jobs(limit: int = 100):
    return jsonable_encoder(_store.list_jobs(limit))
