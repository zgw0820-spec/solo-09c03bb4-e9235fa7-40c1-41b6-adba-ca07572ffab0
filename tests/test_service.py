"""End-to-end tests: real subprocess, real SIGUSR1, real FIFO stall."""

from __future__ import annotations

import asyncio
import json
import os
import stat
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


async def wait_report_write(http, report_id, timeout_s=10.0):
    """Poll the report-write status until the background write settles."""
    deadline = time.monotonic() + timeout_s
    last = None
    while time.monotonic() < deadline:
        resp = await http.get(f"/report-writes/{report_id}")
        assert resp.status_code == 200, resp.text
        last = resp.json()
        if last["status"] in ("ready", "failed"):
            return last
        await asyncio.sleep(0.05)
    raise AssertionError(f"report {report_id} write did not settle: {last}")


async def wait_published_report(http, report_id, timeout_s=10.0):
    write = await wait_report_write(http, report_id, timeout_s)
    assert write["status"] == "ready", write
    detail = await http.get(f"/reports/{report_id}")
    assert detail.status_code == 200, detail.text
    return detail.json()


async def wait_task_done(http, task_id, timeout_s=10.0):
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        task = (await http.get(f"/tasks/{task_id}")).json()
        if task["status"] not in ("queued", "running"):
            return task
        await asyncio.sleep(0.05)
    raise AssertionError(f"task {task_id} never finished")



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
    persisted = await wait_published_report(client, taken["report_id"])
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


@pytest.mark.asyncio
async def test_fifo_takeover_publishes_all_report_files(client, tmp_path):
    """JSON + Markdown + standalone stack file appear together, ready only."""
    await client.post("/admin/stall", json={"mode": "fifo"})
    taken = (await client.post("/takeover", json={"capture_timeout_s": 5})).json()
    report_id = taken["report_id"]

    # The takeover response answers before the background write settles and
    # already carries the report id plus the write status.
    assert taken["accepting_tasks"] is True
    assert taken["dispatch_outcome"] == "resumed"
    assert taken["report_write"]["report_id"] == report_id
    assert taken["report_write"]["status"] in ("writing", "ready")

    # While writing, the report must not be visible through list/detail.
    await wait_report_write(client, report_id)
    listing = (await client.get("/reports")).json()["reports"]
    assert any(item["report_id"] == report_id for item in listing)

    persisted = (await client.get(f"/reports/{report_id}")).json()
    assert persisted["capture"]["status"] == "complete"
    stack_name = persisted["stack_report_file"]
    assert stack_name == f"stack-{report_id}.txt"
    markdown = (await client.get(f"/reports/{report_id}/markdown")).json()["markdown"]
    assert "STACK BEGIN" in markdown

    report_dir = tmp_path / "reports"
    for name in (f"{report_id}.json", f"{report_id}.md", stack_name):
        path = report_dir / name
        assert path.is_file(), name
        assert path.stat().st_size > 0
    stack_text = (report_dir / stack_name).read_text(encoding="utf-8")
    assert "STACK BEGIN" in stack_text and "STACK END" in stack_text
    # No temporary files are left behind after publication.
    assert not list(report_dir.glob("*.tmp"))
    assert not list(report_dir.glob(".*.tmp"))


@pytest.mark.asyncio
async def test_unwritable_report_dir_does_not_block_dispatch_or_takeover(
    client, tmp_path
):
    """A failing report write is reported by id, while the standby keeps serving."""
    report_dir = tmp_path / "reports"
    # First establish a readable baseline report.
    await client.post("/admin/stall", json={"mode": "fifo"})
    first = (await client.post("/takeover", json={"capture_timeout_s": 2})).json()
    first_id = first["report_id"]
    first_write = await wait_report_write(client, first_id)
    assert first_write["status"] == "ready"

    # Make the report directory unwritable for the (non-root) test user.
    os.chmod(report_dir, stat.S_IRUSR | stat.S_IXUSR)
    try:
        await client.post("/admin/stall", json={"mode": "fifo"})
        taken = await client.post("/takeover", json={"capture_timeout_s": 2})
        # No 500: the takeover itself succeeded even though persistence cannot.
        assert taken.status_code == 200, taken.text
        body = taken.json()
        assert body["outcome"] == "resumed"
        assert body["accepting_tasks"] is True
        second_id = body["report_id"]
        assert second_id != first_id

        write = await wait_report_write(client, second_id)
        assert write["status"] == "failed"
        assert write["error"] and "Permission" in write["error"]

        # The failed report is invisible to the list/detail endpoints ...
        assert (await client.get(f"/reports/{second_id}")).status_code == 404
        listing = (await client.get("/reports")).json()["reports"]
        assert all(item["report_id"] != second_id for item in listing)
        # ... but its write status (and failure reason) is queryable by id.
        writes = (await client.get("/report-writes")).json()["report_writes"]
        by_id = {item["report_id"]: item for item in writes}
        assert by_id[second_id]["status"] == "failed"
        assert by_id[first_id]["status"] == "ready"

        # Old, previously published reports stay readable.
        old = await client.get(f"/reports/{first_id}")
        assert old.status_code == 200
        assert old.json()["report_id"] == first_id

        # Dispatch was never held hostage: the standby accepts new work.
        task = (await client.post("/tasks", json={"artifact": "ping.txt"})).json()
        done = await wait_task_done(client, task["task_id"])
        assert done["status"] == "succeeded"
        assert done["worker_pid"] == body["standby_worker"]["pid"]

        status = (await client.get("/status")).json()
        assert status["mode"] == "running"
        assert status["report_writes"]["failed"] >= 1
    finally:
        os.chmod(report_dir, stat.S_IRWXU)


@pytest.mark.asyncio
async def test_slow_report_write_keeps_dispatch_open_and_allows_next_takeover(
    client, monkeypatch
):
    """A still-writing previous report neither blocks dispatch nor takeover."""
    import threading

    from app import manager as manager_module

    release = threading.Event()
    original = manager_module.Manager._write_report_files

    def slow_write(self, report):
        # Runs inside the to_thread worker: block until the test releases.
        release.wait(timeout=15)
        return original(self, report)

    monkeypatch.setattr(manager_module.Manager, "_write_report_files", slow_write)

    await client.post("/admin/stall", json={"mode": "fifo"})
    first = (await client.post("/takeover", json={"capture_timeout_s": 2})).json()
    first_id = first["report_id"]
    # Give the background task a moment to enter the blocked writer.
    await asyncio.sleep(0.3)
    pending = (await client.get(f"/report-writes/{first_id}")).json()
    assert pending["status"] == "writing"

    # While the first report is still writing, dispatch already works ...
    task = (await client.post("/tasks", json={"artifact": "ping.txt"})).json()
    done = await wait_task_done(client, task["task_id"])
    assert done["status"] == "succeeded"

    # ... and a second takeover runs end-to-end without waiting on the writer.
    await client.post("/admin/stall", json={"mode": "fifo"})
    second = await client.post("/takeover", json={"capture_timeout_s": 2})
    assert second.status_code == 200, second.text
    second_body = second.json()
    assert second_body["outcome"] == "resumed"
    second_id = second_body["report_id"]
    assert second_id != first_id

    # The first write is still pending; the second is queued behind it.
    assert (await client.get(f"/report-writes/{first_id}")).json()["status"] == "writing"

    # Release the blocker; both writes must then settle successfully.
    release.set()
    first_write = await wait_report_write(client, first_id)
    second_write = await wait_report_write(client, second_id)
    assert first_write["status"] == "ready"
    assert second_write["status"] == "ready"

    first_report = (await client.get(f"/reports/{first_id}")).json()
    second_report = (await client.get(f"/reports/{second_id}")).json()
    assert first_report["worker_generation"] + 1 == second_report["worker_generation"]


@pytest.mark.asyncio
async def test_takeover_response_carries_report_id_and_acceptance(client):
    await client.post("/admin/stall", json={"mode": "deaf"})
    taken = (await client.post("/takeover", json={"capture_timeout_s": 1})).json()
    assert taken["outcome"] == "resumed"
    assert taken["accepting_tasks"] is True
    assert taken["dispatch_outcome"] == "resumed"
    assert isinstance(taken["report_id"], str) and taken["report_id"]
    assert taken["report_write"]["report_id"] == taken["report_id"]
    write = await wait_report_write(client, taken["report_id"])
    assert write["status"] == "ready"

