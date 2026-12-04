"""End-to-end tests: real subprocess, real SIGUSR1, real FIFO stall."""

from __future__ import annotations

import asyncio
import json
import sys
import time
from pathlib import Path

import httpx
import pytest
import pytest_asyncio

from app.artifacts import build_artifacts
from app.main import create_app
from app.settings import Settings

WORKER_PATH = Path(__file__).resolve().parents[1] / "worker" / "verifier_worker.py"


def make_settings(tmp_path: Path, **overrides) -> Settings:
    base = dict(
        artifact_dir=tmp_path / "artifacts",
        stack_dir=tmp_path / "stacks",
        report_dir=tmp_path / "reports",
        worker_path=WORKER_PATH,
        python_executable=sys.executable,
        ready_timeout_s=10.0,
        preinit_timeout_s=10.0,
        capture_timeout_s=5.0,
        terminate_grace_s=3.0,
        kill_wait_s=5.0,
        default_task_timeout_s=15.0,
        max_pending_tasks=200,
    )
    base.update(overrides)
    return Settings(**base)


@pytest.fixture
def artifacts(tmp_path: Path) -> dict:
    return build_artifacts(tmp_path / "artifacts")


@pytest_asyncio.fixture
async def client(tmp_path: Path, artifacts):
    settings = make_settings(tmp_path)
    app = create_app(settings)
    transport = httpx.ASGITransport(app=app)
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(
            transport=transport, base_url="http://test", timeout=60
        ) as http:
            yield http



@pytest.mark.asyncio
async def test_real_sha256_verification_matches_manifest(client):
    listing = (await client.get("/artifacts")).json()
    names = [a["name"] for a in listing["artifacts"] if a["kind"] == "file"]
    assert "sample-alpha.bin" in names
    for name in names:
        created = await client.post("/tasks", json={"artifact": name})
        created = created.json()
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            task = (await client.get(f"/tasks/{created['task_id']}")).json()
            if task["status"] not in ("queued", "running"):
                break
            await asyncio.sleep(0.05)
        assert task["status"] == "succeeded", task
        assert task["result"]["match"] is True
        assert task["result"]["sha256"] == created["expected_sha256"]
        assert task["worker_pid"] is not None

    rehash = (await client.post("/artifacts/sample-alpha.bin/rehash")).json()
    expected = next(a["sha256"] for a in listing["artifacts"] if a["name"] == "sample-alpha.bin")
    assert rehash["sha256"] == expected and rehash["match"] is True


@pytest.mark.asyncio
async def test_wrong_digest_is_reported_as_mismatch(client):
    wrong = "0" * 64
    created = await client.post(
        "/tasks", json={"artifact": "sample-beta.bin", "expected_sha256": wrong}
    )
    created = created.json()
    for _ in range(200):
        task = (await client.get(f"/tasks/{created['task_id']}")).json()
        if task["status"] not in ("queued", "running"):
            break
        await asyncio.sleep(0.05)
    assert task["status"] == "mismatch"
    assert task["result"]["sha256"] != wrong


@pytest.mark.asyncio
async def test_fifo_stall_capture_makes_report_with_real_stack(client):
    stall = (await client.post("/admin/stall", json={"mode": "fifo"})).json()
    assert stall["dispatched"] is True
    taken = (await client.post("/takeover", json={"capture_timeout_s": 5})).json()
    assert taken["outcome"] == "resumed"
    assert taken["capture"]["status"] == "complete"
    stack = taken["capture"]["stack_text"]
    assert "STACK BEGIN" in stack and "STACK END" in stack
    # The frame that holds the FIFO open() must be visible.
    assert "_sha256_file" in stack
    assert taken["duration"]["from_takeover_to_resume_ms"] > 0
    assert taken["checks"]["old_process_exited"] is True
    assert taken["checks"]["standby_ready"] is True
    assert taken["old_worker"]["pid"] == stall["worker_pid"]


@pytest.mark.asyncio
async def test_deaf_worker_capture_times_out_and_quarantines_late_dump(client):
    stall = (await client.post("/admin/stall", json={"mode": "deaf"})).json()
    taken = (await client.post("/takeover", json={"capture_timeout_s": 1.5})).json()
    assert taken["outcome"] == "resumed"
    assert taken["capture"]["status"] == "timed_out"
    assert taken["capture"]["reason"]
    assert taken["capture"]["late_dump_detected"] is True
    assert taken["capture"]["late_dump_bytes"] > 0
    # The late dump must not be embedded anywhere in the persisted report.
    persisted = (await client.get(f"/reports/{taken['report_id']}")).json()
    assert "STACK BEGIN" not in json.dumps(persisted)
    markdown = (await client.get(f"/reports/{taken['report_id']}/markdown")).json()
    assert "STACK BEGIN" not in markdown["markdown"]
    assert "Late dump detected" in markdown["markdown"]
    assert taken["capture"]["stack_report_file"] is None
    assert persisted.get("stack_report_file") is None
    assert taken["duration"]["from_takeover_to_resume_ms"] is not None
    assert stall["worker_pid"] == taken["old_worker"]["pid"]


@pytest.mark.asyncio
async def test_dispatch_halted_during_takeover_and_carried_over(client):
    awaiting = (await client.post("/tasks", json={"artifact": "ping.txt"})).json()
    # Wait until that task is dispatched so the next one is genuinely queued.
    for _ in range(100):
        state = (await client.get(f"/tasks/{awaiting['task_id']}")).json()
        if state["status"] not in ("queued", "running"):
            break
        await asyncio.sleep(0.02)

    (await client.post("/admin/stall", json={"mode": "deaf"})).json()
    takeover_task = asyncio.create_task(
        client.post("/takeover", json={"capture_timeout_s": 1.0})
    )
    await asyncio.sleep(0.2)  # takeover in progress, capture running
    denied = await client.post("/tasks", json={"artifact": "ping.txt"})
    assert denied.status_code == 409
    assert denied.json()["detail"]["error"] == "dispatch_halted"
    taken = (await takeover_task).json()
    assert taken["outcome"] == "resumed"
    assert taken["dispatch"]["rejected_task_requests"] >= 1

    # After resume the standby accepts work again.
    after = (await client.post("/tasks", json={"artifact": "ping.txt"})).json()
    for _ in range(100):
        state = (await client.get(f"/tasks/{after['task_id']}")).json()
        if state["status"] not in ("queued", "running"):
            break
        await asyncio.sleep(0.05)
    assert state["status"] == "succeeded"
    assert state["worker_pid"] == taken["standby_worker"]["pid"]


@pytest.mark.asyncio
async def test_second_takeover_while_running_is_rejected(client):
    # 'deaf' keeps the capture phase busy for the full timeout, which is the
    # window in which a second takeover must be rejected.
    await client.post("/admin/stall", json={"mode": "deaf"})
    first = asyncio.create_task(client.post("/takeover", json={"capture_timeout_s": 2}))
    await asyncio.sleep(0.1)
    second = await client.post("/takeover", json={"capture_timeout_s": 2})
    assert second.status_code == 409
    result = await first
    assert result.status_code == 200


@pytest.mark.asyncio
async def test_resume_is_blocked_when_standby_is_not_ready(client, monkeypatch):
    """The hard gate: no resume unless the standby is confirmed ready."""
    from app import manager as manager_module

    async def broken_prepare(self):
        raise manager_module.WorkerGone("simulated standby failure")

    monkeypatch.setattr(manager_module.Manager, "prepare_standby", broken_prepare)
    await client.post("/admin/stall", json={"mode": "fifo"})
    taken = (await client.post("/takeover", json={"capture_timeout_s": 1})).json()
    assert taken["outcome"] == "failed"
    assert taken["mode_after"] == "failed"
    assert taken["checks"]["resume_allowed"] is False
    assert taken["checks"]["standby_ready"] is False
    assert taken["duration"]["from_takeover_to_resume_ms"] is None
    assert any("standby" in reason for reason in taken["failure_reasons"])

    denied = await client.post("/tasks", json={"artifact": "ping.txt"})
    assert denied.status_code == 409
    status = (await client.get("/status")).json()
    assert status["mode"] == "failed"
