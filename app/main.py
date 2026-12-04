"""FastAPI service that supervises the artifact verifier subprocess."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Optional

from fastapi import FastAPI, HTTPException, Request
from pydantic import BaseModel, Field

from .artifacts import ensure_artifacts, sha256_file
from .manager import (
    Manager,
    TakeoverConflict,
    TakeoverHalt,
    WorkerGone,
)
from .settings import Settings


class TaskRequest(BaseModel):
    artifact: str = Field(..., description="Artifact name from manifest.json")
    expected_sha256: Optional[str] = Field(
        None,
        description="Override expected digest; defaults to the manifest value",
        pattern=r"^[0-9a-fA-F]{64}$",
    )
    timeout_s: Optional[float] = Field(
        None, ge=0, description="0 or omitted means 'no per-task deadline'"
    )

class TakeoverRequest(BaseModel):
    capture_timeout_s: Optional[float] = Field(
        None, gt=0, le=120, description="Stack-capture deadline in seconds"
    )
    terminate_grace_s: Optional[float] = Field(
        None, ge=0, le=30, description="SIGTERM grace before SIGKILL"
    )
    note: Optional[str] = Field(None, max_length=2000)

class StallRequest(BaseModel):
    mode: str = Field("fifo", pattern=r"^(fifo|deaf|slow_stack)$")
    stack_delay_ms: int = Field(6000, ge=0, le=60000, description="slow_stack only")
    artifact: str = Field("stall.fifo", description="Artifact to stall on")


def create_app(settings: Optional[Settings] = None) -> FastAPI:
    active_settings = settings or Settings.from_env()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        active_settings.prepare_dirs()
        manifest = ensure_artifacts(active_settings.artifact_dir)
        manager = Manager(active_settings, manifest)
        app.state.manager = manager
        await manager.start()
        try:
            yield
        finally:
            await manager.shutdown()

    app = FastAPI(
        title="Artifact Verifier Supervisor",
        version="0.1.0",
        description=(
            "Supervises a long-lived Python verifier subprocess. Supports stall "
            "fixtures, time-limited thread-stack capture, staged takeover and a "
            "pre-initialized standby worker."
        ),
        lifespan=lifespan,
    )

    def mgr(request: Request) -> Manager:
        manager = getattr(request.app.state, "manager", None)
        if manager is None:
            raise HTTPException(status_code=503, detail="manager not started")
        return manager

    @app.get("/healthz")
    async def healthz(request: Request):
        manager = mgr(request)
        worker = manager.current
        return {
            "ok": manager.mode in ("running", "takeover"),
            "mode": manager.mode,
            "worker_alive": bool(worker and worker.alive),
            "worker_pid": worker.pid if worker else None,
        }

    @app.get("/status")
    async def status(request: Request):
        return mgr(request).status()

    @app.get("/artifacts")
    async def artifacts(request: Request):
        manager = mgr(request)
        return {
            "artifact_dir": str(active_settings.artifact_dir),
            "artifacts": [
                {
                    "name": entry["name"],
                    "kind": entry["kind"],
                    "sha256": entry["sha256"],
                    "path": entry["path"],
                }
                for entry in manager.manifest["artifacts"]
            ],
        }

    @app.post("/artifacts/{name}/rehash")
    async def rehash(name: str, request: Request):
        """Recompute a digest on the API side for an independent cross-check."""
        try:
            entry = mgr(request).resolve_artifact(name)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        if entry["kind"] != "file":
            raise HTTPException(
                status_code=400, detail="only regular file artifacts can be rehashed"
            )
        start = asyncio.get_running_loop().time()
        digest = await asyncio.to_thread(sha256_file, Path(entry["path"]))
        elapsed_ms = round((asyncio.get_running_loop().time() - start) * 1000)
        return {
            "name": name,
            "sha256": digest,
            "manifest_sha256": entry["sha256"],
            "match": digest == entry["sha256"],
            "elapsed_ms": elapsed_ms,
        }

    @app.post("/tasks")
    async def create_task(body: TaskRequest, request: Request):
        manager = mgr(request)
        try:
            task = manager.submit_task(
                artifact=body.artifact,
                expected_sha256=body.expected_sha256,
                timeout_s=body.timeout_s,
            )
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except TakeoverConflict as exc:
            raise HTTPException(
                status_code=409,
                detail={"error": "dispatch_halted", "message": str(exc)},
            ) from exc
        return task.public()

    @app.get("/tasks/{task_id}")
    async def get_task(task_id: str, request: Request):
        manager = mgr(request)
        task = manager.tasks.get(task_id)
        if task is None:
            raise HTTPException(status_code=404, detail=f"task {task_id} not found")
        return task.public()

    @app.get("/tasks")
    async def list_tasks(request: Request, limit: int = 20):
        manager = mgr(request)
        items = list(manager.tasks.values())
        return {"count": len(items), "tasks": [t.public() for t in items[-limit:]]}

    @app.post("/admin/stall")
    async def arm_stall(body: StallRequest, request: Request):
        manager = mgr(request)
        try:
            return await manager.arm_stall(
                mode=body.mode,
                stack_delay_ms=body.stack_delay_ms,
                artifact=body.artifact,
            )
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except TakeoverConflict as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        except (WorkerGone, TakeoverHalt) as exc:
            raise HTTPException(status_code=503, detail=str(exc)) from exc

    @app.post("/takeover")
    async def takeover(body: TakeoverRequest, request: Request):
        manager = mgr(request)
        try:
            return await manager.takeover(
                capture_timeout_s=body.capture_timeout_s,
                terminate_grace_s=body.terminate_grace_s,
                note=body.note,
            )
        except TakeoverConflict as exc:
            raise HTTPException(
                status_code=409,
                detail={"error": "takeover_unavailable", "message": str(exc)},
            ) from exc
        except (WorkerGone, TakeoverHalt) as exc:
            raise HTTPException(status_code=503, detail=str(exc)) from exc

    @app.post("/admin/standby")
    async def prepare_standby(request: Request):
        manager = mgr(request)
        try:
            worker = await manager.prepare_standby()
        except WorkerGone as exc:
            raise HTTPException(status_code=503, detail=str(exc)) from exc
        return {"pid": worker.pid, "ready_at": worker.ready_at, "alive": worker.alive}

    @app.get("/reports")
    async def list_reports(request: Request):
        return {"reports": mgr(request).list_reports()}

    @app.get("/report-writes")
    async def list_report_writes(request: Request):
        """Status of every takeover report write, including failures."""
        return {"report_writes": mgr(request).list_report_writes()}

    @app.get("/report-writes/{report_id}")
    async def get_report_write(report_id: str, request: Request):
        manager = mgr(request)
        try:
            write = manager.get_report_write(report_id)
        except KeyError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        if write is None:
            raise HTTPException(
                status_code=404,
                detail=f"report write {report_id} not found in this process",
            )
        return write.public()

    @app.get("/reports/{report_id}")
    async def get_report(report_id: str, request: Request):
        manager = mgr(request)
        try:
            return manager.get_report(report_id)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @app.get("/reports/{report_id}/markdown")
    async def get_report_markdown(report_id: str, request: Request):
        manager = mgr(request)
        try:
            report = manager.get_report(report_id)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        path = active_settings.report_dir / report["report_markdown_file"]
        if not path.is_file():
            raise HTTPException(status_code=404, detail="markdown file missing")
        return {"report_id": report_id, "markdown": path.read_text(encoding="utf-8")}

    return app


app = create_app()
