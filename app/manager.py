"""Worker lifecycle, task dispatch, stack capture and takeover orchestration."""

from __future__ import annotations

import asyncio
import collections
import json
import os
import re
import signal
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

from .artifacts import load_manifest
from .settings import Settings

STACK_BEGIN = "=== STACK BEGIN ==="
STACK_END = "=== STACK END ==="

MODE_RUNNING = "running"
MODE_TAKEOVER = "takeover"
MODE_FAILED = "failed"


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


class WorkerGone(RuntimeError):
    """The worker process is not available (not spawned or already exited)."""


class CommandTimeout(TimeoutError):
    """No response from the worker before the command deadline."""


class TakeoverHalt(RuntimeError):
    """Dispatch was halted because a takeover started."""


REPORT_WRITE_WRITING = "writing"
REPORT_WRITE_READY = "ready"
REPORT_WRITE_FAILED = "failed"


@dataclass
class ReportWrite:
    """Lifecycle of one takeover report's background persistence.

    The takeover itself never waits on report IO.  This record lets API clients
    track a report by its id while it is still being written, and inspect the
    failure reason when the report directory is not writable.
    """

    report_id: str
    started_at: str = field(default_factory=utc_now)
    status: str = REPORT_WRITE_WRITING
    finished_at: Optional[str] = None
    elapsed_ms: Optional[int] = None
    error: Optional[str] = None
    files: list[dict] = field(default_factory=list)

    def public(self) -> dict:
        return {
            "report_id": self.report_id,
            "status": self.status,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "elapsed_ms": self.elapsed_ms,
            "error": self.error,
            "files": list(self.files),
        }


@dataclass
class Task:
    id: str
    artifact: str
    path: Optional[str]
    expected_sha256: Optional[str]
    timeout_s: Optional[float]
    origin: str = "api"
    status: str = "queued"
    created_at: str = field(default_factory=utc_now)
    started_at: Optional[str] = None
    finished_at: Optional[str] = None
    worker_pid: Optional[int] = None
    result: Optional[dict] = None
    error: Optional[str] = None
    error_code: Optional[str] = None

    def public(self) -> dict:
        return {
            "task_id": self.id,
            "artifact": self.artifact,
            "expected_sha256": self.expected_sha256,
            "timeout_s": self.timeout_s,
            "origin": self.origin,
            "status": self.status,
            "created_at": self.created_at,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "worker_pid": self.worker_pid,
            "result": self.result,
            "error": self.error,
            "error_code": self.error_code,
        }


class WorkerProcess:
    """One verifier subprocess speaking line-delimited JSON over stdio."""

    def __init__(self, settings: Settings, role: str) -> None:
        self.settings = settings
        self.role = role
        self.proc: Optional[asyncio.subprocess.Process] = None
        self.pid: Optional[int] = None
        self.ready_pid: Optional[int] = None
        self.ready_event = asyncio.Event()
        self.started_at: Optional[str] = None
        self.ready_at: Optional[str] = None
        self.stack_path = settings.stack_dir / (
            f"worker-{role}-{int(time.time() * 1000)}-{uuid.uuid4().hex[:6]}.stack"
        )
        self._pending: dict[int, asyncio.Future] = {}
        self._seq = 0
        self._reader_task: Optional[asyncio.Task] = None
        self._stderr_task: Optional[asyncio.Task] = None
        self.stderr_tail: collections.deque[str] = collections.deque(maxlen=20)

    # -- lifecycle ---------------------------------------------------------
    async def spawn(self, ready_timeout_s: float) -> None:
        self.started_at = utc_now()
        env = os.environ.copy()
        env["VERIFIER_STACK_DUMP"] = str(self.stack_path)
        env["PYTHONUNBUFFERED"] = "1"
        try:
            self.proc = await asyncio.create_subprocess_exec(
                self.settings.python_executable,
                "-I",
                str(self.settings.worker_path),
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                cwd=str(self.settings.worker_path.parent.parent),
                env=env,
                start_new_session=True,
            )
        except OSError as exc:
            raise WorkerGone(f"failed to spawn worker: {exc}") from exc
        self.pid = self.proc.pid
        self._reader_task = asyncio.create_task(self._read_stdout())
        self._stderr_task = asyncio.create_task(self._read_stderr())
        try:
            await asyncio.wait_for(self.ready_event.wait(), ready_timeout_s)
        except asyncio.TimeoutError as exc:
            await self.stop(grace_s=0.5, kill_wait_s=1.0)
            raise WorkerGone(
                f"worker pid {self.pid} did not become ready within {ready_timeout_s}s"
            ) from exc
        if self.ready_pid != self.pid:
            raise WorkerGone(
                f"ready handshake pid mismatch: reported {self.ready_pid}, expected {self.pid}"
            )
        # A ping proves the command loop itself is alive, not just the banner.
        await self.request({"cmd": "ping"}, timeout=5.0)
        self.ready_at = utc_now()

    async def _read_stdout(self) -> None:
        assert self.proc is not None and self.proc.stdout is not None
        while True:
            line = await self.proc.stdout.readline()
            if not line:
                break
            try:
                payload = json.loads(line.decode("utf-8", "replace").strip())
            except json.JSONDecodeError:
                continue
            if payload.get("event") == "ready":
                self.ready_pid = payload.get("pid")
                self.ready_event.set()
                continue
            future = self._pending.pop(payload.get("id"), None)
            if future is not None and not future.done():
                future.set_result(payload)
        self._fail_pending(WorkerGone(f"worker pid {self.pid} closed its stdout"))

    def _fail_pending(self, error: Exception) -> None:
        for future in list(self._pending.values()):
            if not future.done():
                future.set_exception(error)
        self._pending.clear()

    async def _read_stderr(self) -> None:
        assert self.proc is not None and self.proc.stderr is not None
        while True:
            line = await self.proc.stderr.readline()
            if not line:
                break
            self.stderr_tail.append(line.decode("utf-8", "replace").rstrip())

    @property
    def alive(self) -> bool:
        return (
            self.proc is not None
            and self.proc.returncode is None
            and self.pid is not None
            and self.ready_pid == self.pid
        )

    async def request(
        self,
        command: dict,
        timeout: Optional[float] = None,
        halt_event: Optional[asyncio.Event] = None,
    ) -> dict:
        if self.proc is None or self.proc.returncode is not None:
            raise WorkerGone(f"worker pid {self.pid} is not running")
        if self.proc.stdin is None:
            raise WorkerGone(f"worker pid {self.pid} stdin is closed")
        self._seq += 1
        request_id = self._seq
        payload = dict(command)
        payload["id"] = request_id
        future: asyncio.Future = asyncio.get_running_loop().create_future()
        self._pending[request_id] = future
        try:
            self.proc.stdin.write((json.dumps(payload, ensure_ascii=False) + "\n").encode())
            await self.proc.stdin.drain()
        except (BrokenPipeError, ConnectionResetError, AttributeError) as exc:
            self._pending.pop(request_id, None)
            raise WorkerGone(f"failed to write to worker pid {self.pid}: {exc}") from exc

        halt_task: Optional[asyncio.Task] = None
        try:
            if halt_event is None:
                if timeout is None:
                    return await future
                return await asyncio.wait_for(future, timeout)
            halt_task = asyncio.create_task(halt_event.wait())
            done, _ = await asyncio.wait(
                {future, halt_task},
                timeout=timeout,
                return_when=asyncio.FIRST_COMPLETED,
            )
            if future in done:
                return future.result()
            if halt_task in done:
                raise TakeoverHalt("dispatch halted by takeover")
            raise CommandTimeout(f"worker did not answer within {timeout}s")
        except asyncio.TimeoutError as exc:
            raise CommandTimeout(f"worker did not answer within {timeout}s") from exc
        finally:
            self._pending.pop(request_id, None)
            # Do NOT cancel the future here.  A worker may legitimately answer
            # a moment after the caller gave up (e.g. the verify response is
            # written right before the old process exits).  Cancelling the
            # read mid-line would corrupt the stream, so the response is read
            # and then dropped because the pending entry is already gone.
            if halt_task is not None:
                halt_task.cancel()

    async def stop(self, grace_s: float, kill_wait_s: float) -> dict:
        """SIGTERM, then SIGKILL after the grace period; report the outcome."""
        started = time.monotonic()
        info: dict[str, Any] = {
            "pid": self.pid,
            "signal_used": None,
            "exited": False,
            "exit_code": None,
            "elapsed_ms": None,
            "grace_s": grace_s,
            "kill_wait_s": kill_wait_s,
        }
        proc = self.proc
        if proc is None:
            info.update(signal_used="no_process", exited=True)
            info["elapsed_ms"] = 0
            return info
        if proc.returncode is not None:
            info.update(
                signal_used="already_exited",
                exited=True,
                exit_code=proc.returncode,
                elapsed_ms=round((time.monotonic() - started) * 1000),
            )
            self._close_pipes()
            return info

        proc.terminate()
        info["signal_used"] = "SIGTERM"
        exited = await self._wait_exit(proc, grace_s)
        if not exited:
            proc.kill()
            info["signal_used"] = "SIGKILL"
            exited = await self._wait_exit(proc, kill_wait_s)
        info["exited"] = exited
        info["exit_code"] = proc.returncode
        info["elapsed_ms"] = round((time.monotonic() - started) * 1000)
        self._close_pipes()
        return info

    async def _wait_exit(self, proc: asyncio.subprocess.Process, timeout: float) -> bool:
        try:
            await asyncio.wait_for(proc.wait(), timeout)
            return True
        except asyncio.TimeoutError:
            return False

    def _close_pipes(self) -> None:
        for task in (self._reader_task, self._stderr_task):
            if task is not None and not task.done():
                task.cancel()
        if self.proc is not None and self.proc.stdin is not None:
            try:
                self.proc.stdin.close()
            except Exception:  # pragma: no cover - best effort
                pass


class TakeoverConflict(RuntimeError):
    pass


class Manager:
    def __init__(self, settings: Settings, manifest: dict) -> None:
        self.settings = settings
        self.manifest = manifest
        self.artifact_index: dict[str, dict] = {
            entry["name"]: entry for entry in manifest["artifacts"]
        }
        self.mode = "starting"
        self.current: Optional[WorkerProcess] = None
        self.standby: Optional[WorkerProcess] = None
        self.generation = 0
        self.tasks: dict[str, Task] = {}
        self.queue: collections.deque[str] = collections.deque()
        self._inflight: Optional[Task] = None
        self._dispatcher_task: Optional[asyncio.Task] = None
        self._halt_event = asyncio.Event()
        self._takeover_lock = asyncio.Lock()
        self._standby_lock = asyncio.Lock()
        self._closing = False
        self._takeover_rejected = 0
        self._task_seq = 0
        self._last_report: Optional[dict] = None
        # report_id -> ReportWrite.  Report persistence runs in background
        # tasks so it can never delay or break takeover/dispatch.
        self.report_writes: dict[str, ReportWrite] = {}
        self._report_tasks: set[asyncio.Task] = set()
        self.started_at = utc_now()
        self.counters = {
            "tasks_accepted": 0,
            "tasks_succeeded": 0,
            "tasks_failed": 0,
            "takeovers": 0,
            "takeover_rejections": 0,
        }

    # -- startup / shutdown -------------------------------------------------
    async def start(self) -> None:
        self.settings.prepare_dirs()
        worker = WorkerProcess(self.settings, "primary")
        await worker.spawn(self.settings.ready_timeout_s)
        self.current = worker
        self.mode = MODE_RUNNING
        self._dispatcher_task = asyncio.create_task(self._dispatch_loop())

    async def shutdown(self) -> None:
        self._closing = True
        if self._dispatcher_task is not None:
            self._dispatcher_task.cancel()
            await asyncio.gather(self._dispatcher_task, return_exceptions=True)
        # Let in-flight report writes settle briefly; a blocked or unwritable
        # report directory must not hang process shutdown.
        if self._report_tasks:
            await asyncio.wait(
                set(self._report_tasks), timeout=10.0, return_when=asyncio.ALL_COMPLETED
            )
        for worker in (self.current, self.standby):
            if worker is not None:
                await worker.stop(grace_s=1.0, kill_wait_s=2.0)
        self.current = None
        self.standby = None
        self.mode = "stopped"

    # -- tasks --------------------------------------------------------------
    def resolve_artifact(self, name: str) -> dict:
        if name not in self.artifact_index:
            raise KeyError(f"unknown artifact {name!r}")
        return self.artifact_index[name]

    def submit_task(
        self,
        artifact: str,
        expected_sha256: Optional[str] = None,
        timeout_s: Optional[float] = None,
        origin: str = "api",
    ) -> Task:
        entry = self.resolve_artifact(artifact)
        if self.mode != MODE_RUNNING:
            self._takeover_rejected += 1
            self.counters["takeover_rejections"] += 1
            raise TakeoverConflict(f"dispatch is stopped: mode={self.mode}")
        effective_timeout = (
            self.settings.default_task_timeout_s if timeout_s is None else timeout_s
        )
        if effective_timeout is not None and effective_timeout == 0:
            effective_timeout = None
        self._task_seq += 1
        task = Task(
            id=f"task-{self._task_seq:04d}-{uuid.uuid4().hex[:6]}",
            artifact=artifact,
            path=entry["path"],
            expected_sha256=(
                expected_sha256 if expected_sha256 is not None else entry["sha256"]
            ),
            timeout_s=effective_timeout,
            origin=origin,
        )
        self.tasks[task.id] = task
        self.queue.append(task.id)
        self.counters["tasks_accepted"] += 1
        return task

    async def wait_dispatched(self, task_id: str, timeout_s: float = 2.0) -> bool:
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            task = self.tasks.get(task_id)
            if task is not None and task.status == "running":
                return True
            await asyncio.sleep(0.05)
        return False

    async def _dispatch_loop(self) -> None:
        while not self._closing:
            if self.mode != MODE_RUNNING or not self.queue:
                await asyncio.sleep(0.02)
                continue
            # No await between the mode check and dequeue: a takeover handler
            # cannot interleave here because it sets mode synchronously first.
            task_id = self.queue.popleft()
            task = self.tasks.get(task_id)
            if task is None or task.status != "queued":
                continue
            await self._run_task(task)

    async def _run_task(self, task: Task) -> None:
        worker = self.current
        if worker is None or not worker.alive:
            task.status = "failed"
            task.error_code = "no_worker"
            task.error = "no live worker available"
            task.finished_at = utc_now()
            self.counters["tasks_failed"] += 1
            return
        task.status = "running"
        task.started_at = utc_now()
        task.worker_pid = worker.pid
        self._inflight = task
        command = {
            "cmd": "verify",
            "path": task.path,
            "expected_sha256": task.expected_sha256,
        }
        try:
            response = await worker.request(
                command, timeout=task.timeout_s, halt_event=self._halt_event
            )
        except TakeoverHalt:
            if task.status == "running":
                task.status = "aborted_takeover"
                task.error_code = "takeover_aborted"
                task.error = "old worker stopped when takeover began"
                task.finished_at = utc_now()
                self.counters["tasks_failed"] += 1
            return
        except CommandTimeout as exc:
            if task.status == "running":
                task.status = "timeout"
                task.error_code = "task_timeout"
                task.error = str(exc)
                task.finished_at = utc_now()
                self.counters["tasks_failed"] += 1
            return
        except (WorkerGone, OSError) as exc:
            if task.status == "running":
                task.status = "failed"
                task.error_code = "worker_gone"
                task.error = str(exc)
                task.finished_at = utc_now()
                self.counters["tasks_failed"] += 1
            return
        finally:
            if self._inflight is task:
                self._inflight = None

        # A takeover may have already marked the task while the response raced.
        if task.status != "running":
            return
        task.result = {
            "sha256": response.get("sha256"),
            "expected_sha256": response.get("expected_sha256"),
            "match": response.get("match"),
            "bytes": response.get("bytes"),
            "elapsed_ms": response.get("elapsed_ms"),
        }
        if not response.get("ok"):
            task.status = "failed"
            task.error_code = "verify_error"
            task.error = response.get("error", "worker reported failure")
            self.counters["tasks_failed"] += 1
        elif task.expected_sha256 is not None and response.get("match") is False:
            task.status = "mismatch"
            task.error_code = "sha256_mismatch"
            task.error = "computed digest does not match the manifest"
            self.counters["tasks_failed"] += 1
        else:
            task.status = "succeeded"
            self.counters["tasks_succeeded"] += 1
        task.finished_at = utc_now()

    # -- standby ------------------------------------------------------------
    async def prepare_standby(self) -> WorkerProcess:
        async with self._standby_lock:
            if self.standby is not None and self.standby.alive:
                return self.standby
            if self.standby is not None:
                await self.standby.stop(grace_s=1.0, kill_wait_s=2.0)
                self.standby = None
            worker = WorkerProcess(self.settings, "standby")
            try:
                await worker.spawn(self.settings.ready_timeout_s)
            except BaseException:
                await worker.stop(grace_s=0.5, kill_wait_s=2.0)
                raise
            self.standby = worker
            return worker

    # -- stall fixtures -----------------------------------------------------
    async def arm_stall(
        self, mode: str, stack_delay_ms: int = 6000, artifact: str = "stall.fifo"
    ) -> dict:
        if self.mode != MODE_RUNNING:
            raise TakeoverConflict(f"cannot arm stall: mode={self.mode}")
        if self._inflight is not None:
            raise TakeoverConflict(
                "worker is busy with a task; trigger the stall while it is idle"
            )
        worker = self.current
        if worker is None or not worker.alive:
            raise WorkerGone("no live worker to arm")
        if mode in ("deaf", "slow_stack"):
            # Worker command names use hyphens; API modes use underscores.
            command: dict[str, Any] = {"cmd": "arm-" + mode.replace("_", "-")}
            if mode == "slow_stack":
                command["delay_ms"] = stack_delay_ms
            reply = await worker.request(command, timeout=5.0)
            if not reply.get("ok"):
                raise WorkerGone(
                    f"worker refused stall arming: {reply.get('error', 'unknown error')}"
                )
        elif mode != "fifo":
            raise ValueError(f"unknown stall mode {mode!r}")

        entry = self.resolve_artifact(artifact)
        task = Task(
            id=f"task-{uuid.uuid4().hex[:10]}",
            artifact=artifact,
            path=entry["path"],
            expected_sha256=entry["sha256"],
            timeout_s=None,
            origin=f"admin-stall:{mode}",
        )
        self.tasks[task.id] = task
        self.queue.append(task.id)
        self.counters["tasks_accepted"] += 1
        dispatched = await self.wait_dispatched(task.id)
        return {
            "mode": mode,
            "task_id": task.id,
            "worker_pid": worker.pid,
            "dispatched": dispatched,
            "task_status": task.status,
        }

    # -- stack capture ------------------------------------------------------
    async def _capture_stack(
        self, worker: WorkerProcess, timeout_s: float, report_id: str
    ) -> dict:
        staging = worker.stack_path
        try:
            if staging.exists():
                staging.unlink()
        except OSError:
            pass
        started = time.monotonic()
        result: dict[str, Any] = {
            "status": "failed",
            "method": "SIGUSR1 -> faulthandler.dump_traceback(all_threads=True)",
            "signal": "SIGUSR1",
            "timeout_s": timeout_s,
            "waited_ms": None,
            "reason": None,
            "stack_text": None,
            "stack_report_file": None,
            "late_dump_detected": False,
            "late_dump_bytes": None,
            "late_dump_note": None,
        }
        try:
            os.kill(worker.pid, signal.SIGUSR1)
        except (ProcessLookupError, PermissionError) as exc:
            result["waited_ms"] = round((time.monotonic() - started) * 1000)
            result["reason"] = f"could not signal worker pid {worker.pid}: {exc}"
            return result

        deadline = started + timeout_s
        observed = "absent"
        text: Optional[str] = None
        while True:
            try:
                content = staging.read_text(encoding="utf-8", errors="replace")
            except FileNotFoundError:
                content = ""
                observed = "absent"
            except OSError as exc:
                content = ""
                observed = f"read_error: {exc}"
            if content:
                if STACK_END in content and STACK_BEGIN in content:
                    text = content
                    break
                if STACK_BEGIN in content:
                    observed = "begin_only"
                else:
                    observed = "unexpected_content"
            if time.monotonic() >= deadline:
                break
            await asyncio.sleep(0.05)

        waited_ms = round((time.monotonic() - started) * 1000)
        result["waited_ms"] = waited_ms
        if text is not None:
            result["status"] = "complete"
            result["stack_text"] = text
            # The standalone stack file is published together with the JSON and
            # Markdown report by _write_report_files(), only after dispatch has
            # resumed.  Writing here would couple an unwritable report dir to
            # the takeover critical path.
            result["stack_report_file"] = f"stack-{report_id}.txt"
        else:
            result["status"] = "timed_out"
            result["reason"] = (
                f"no complete stack dump within {timeout_s}s "
                f"(staging file state: {observed}); late content will be discarded"
            )
        return result

    def _quarantine_late_dump(
        self, staging: Path, report_id: str, capture: dict
    ) -> None:
        """Move anything written after the decision into quarantine.

        Called once at the deadline and once after the old process exited, so a
        handler that was still running (or opens the path later) cannot leak
        content into the takeover report.
        """
        candidates: list[Path] = []
        for suffix, source in (("a", staging),):
            if source.exists():
                target = self.settings.stack_dir / f"{report_id}.late-{suffix}.stack"
                try:
                    os.replace(source, target)
                    candidates.append(target)
                except OSError:
                    pass
        if not candidates:
            return
        late_bytes = sum(p.stat().st_size for p in candidates)
        contains_end = any(
            STACK_END in p.read_text(encoding="utf-8", errors="replace")
            for p in candidates
        )
        capture["late_dump_detected"] = contains_end
        capture["late_dump_bytes"] = late_bytes
        capture["late_dump_note"] = (
            "late dump content was quarantined and is NOT part of this report"
            if contains_end
            else "post-deadline bytes were quarantined and are NOT part of this report"
        )

    # -- takeover -----------------------------------------------------------
    async def takeover(
        self,
        capture_timeout_s: Optional[float] = None,
        terminate_grace_s: Optional[float] = None,
        note: Optional[str] = None,
    ) -> dict:
        if self.mode != MODE_RUNNING:
            raise TakeoverConflict(f"takeover unavailable: mode={self.mode}")
        async with self._takeover_lock:
            if self.mode != MODE_RUNNING:
                raise TakeoverConflict(f"takeover unavailable: mode={self.mode}")
            # Flip the mode before the first await inside the lock so a second
            # caller sees "takeover" and is rejected rather than queued.
            self.mode = MODE_TAKEOVER
            return await self._takeover_locked(
                capture_timeout_s, terminate_grace_s, note
            )

    async def _takeover_locked(
        self,
        capture_timeout_s: Optional[float],
        terminate_grace_s: Optional[float],
        note: Optional[str],
    ) -> dict:
        capture_timeout = (
            self.settings.capture_timeout_s
            if capture_timeout_s is None
            else capture_timeout_s
        )
        grace = (
            self.settings.terminate_grace_s
            if terminate_grace_s is None
            else terminate_grace_s
        )
        t0 = time.monotonic()
        t0_at = utc_now()
        report_id = (
            datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%f")
            + "-"
            + uuid.uuid4().hex[:6]
        )
        old = self.current
        if old is None or not old.alive:
            raise TakeoverConflict("no live primary worker to take over")
        was_standby_prepared = self.standby is not None and self.standby.alive

        # 1. Stop dispatching immediately, before any await.  The mode flip
        #    makes submit_task() return 409, and the halt event aborts the
        #    in-flight worker request with TakeoverHalt.
        self.mode = MODE_TAKEOVER
        halted_inflight = self._inflight
        self._halt_event.set()
        self._takeover_rejected = 0

        phase: dict[str, int] = {"dispatch_stopped_ms": 0}
        aborted_task = None
        if halted_inflight is not None and halted_inflight.status == "running":
            aborted_task = halted_inflight
            aborted_task.status = "aborted_takeover"
            aborted_task.error_code = "takeover_aborted"
            aborted_task.error = "old worker stopped when takeover began"
            aborted_task.finished_at = utc_now()
            self.counters["tasks_failed"] += 1
        queued_tasks = [tid for tid in self.queue if tid in self.tasks]

        # 2. Pre-initialize the standby while the stack is being captured.
        standby_task = asyncio.create_task(self.prepare_standby())

        # 3. Time-limited capture of the real thread stacks of the OLD process.
        capture_started_at = time.monotonic()
        phase["capture_started_ms"] = round((capture_started_at - t0) * 1000)
        capture = await self._capture_stack(old, capture_timeout, report_id)
        capture_finished_at = time.monotonic()
        phase["capture_finished_ms"] = round((capture_finished_at - t0) * 1000)
        if capture["status"] != "complete":
            self._quarantine_late_dump(old.stack_path, report_id, capture)

        # 4. Only now stop the old process (capture complete or deadline hit).
        stop_info = await old.stop(grace, self.settings.kill_wait_s)
        stop_finished_at = time.monotonic()
        phase["old_process_stopped_ms"] = round((stop_finished_at - t0) * 1000)
        # Anything that landed between the deadline and process exit.
        if capture["status"] != "complete":
            self._quarantine_late_dump(old.stack_path, report_id, capture)

        # 5. Confirm the standby is ready (spawned concurrently above).
        standby: Optional[WorkerProcess] = None
        standby_error: Optional[str] = None
        standby_ready = False
        try:
            standby = await asyncio.wait_for(
                standby_task, self.settings.preinit_timeout_s
            )
            standby_ready = standby.alive
            phase["standby_ready_ms"] = round((time.monotonic() - t0) * 1000)
        except Exception as exc:  # noqa: BLE001 - reported in the takeover report
            standby_error = f"{type(exc).__name__}: {exc}"
            if isinstance(exc, asyncio.TimeoutError):
                standby_error = (
                    f"standby did not become ready within "
                    f"{self.settings.preinit_timeout_s}s"
                )

        # 6. Resume only when BOTH hard conditions are proven.
        checks = {
            "old_process_exited": bool(
                stop_info["exited"] and old.proc is not None and old.proc.returncode is not None
            ),
            "standby_ready": bool(standby_ready and standby is not None and standby.alive),
            "resume_allowed": False,
        }
        checks["resume_allowed"] = (
            checks["old_process_exited"] and checks["standby_ready"]
        )
        resumed_at: Optional[str] = None
        resumed_ms: Optional[int] = None
        outcome = "failed"
        if checks["resume_allowed"] and standby is not None:
            self.current = standby
            self.standby = None
            self.generation += 1
            self._halt_event = asyncio.Event()
            self.mode = MODE_RUNNING
            resumed_at = utc_now()
            resumed_ms = round((time.monotonic() - t0) * 1000)
            phase["dispatch_resumed_ms"] = resumed_ms
            outcome = "resumed"
        else:
            self.mode = MODE_FAILED
            if standby is not None and not standby.alive:
                await standby.stop(grace_s=1.0, kill_wait_s=2.0)

        total_ms = round((time.monotonic() - t0) * 1000)
        report: dict[str, Any] = {
            "report_id": report_id,
            "generated_at": utc_now(),
            "note": note,
            "outcome": outcome,
            "mode_after": self.mode,
            "takeover_started_at": t0_at,
            "resumed_at": resumed_at,
            "duration": {
                "from_takeover_to_resume_ms": total_ms if outcome == "resumed" else None,
                "from_takeover_to_resume_s": (
                    round(total_ms / 1000, 2) if outcome == "resumed" else None
                ),
                "takeover_sequence_total_ms": total_ms,
                "capture_ms": capture["waited_ms"],
                "stop_old_process_ms": stop_info["elapsed_ms"],
                "phases_ms": phase,
                "note": (
                    "from_takeover_to_resume_ms is measured from takeover start "
                    "to the moment new task dispatch was re-enabled"
                    if outcome == "resumed"
                    else "dispatch was never resumed, so no takeover-to-resume duration exists"
                ),
            },
            "old_worker": {
                "pid": old.pid,
                "role": old.role,
                "started_at": old.started_at,
                "ready_at": old.ready_at,
                "stack_path": str(old.stack_path),
            },
            "standby_worker": {
                "pid": standby.pid if standby is not None else None,
                "role": "standby",
                "started_at": standby.started_at if standby is not None else None,
                "ready_at": standby.ready_at if standby is not None else None,
                "prepared_before_takeover": was_standby_prepared,
                "ready_confirmed": checks["standby_ready"],
                "error": standby_error,
            },
            "capture": capture,
            "stop_old_process": stop_info,
            "dispatch": {
                "dispatch_stopped_at": t0_at,
                "rejected_task_requests": self._takeover_rejected,
                "aborted_inflight": (
                    {
                        "task_id": aborted_task.id,
                        "artifact": aborted_task.artifact,
                        "worker_pid": aborted_task.worker_pid,
                    }
                    if aborted_task is not None
                    else None
                ),
                "queued_carried_over": queued_tasks,
                "queued_carried_over_count": len(queued_tasks),
            },
            "checks": checks,
            "worker_generation": self.generation,
        }
        if outcome != "resumed":
            report["failure_reasons"] = [
                reason
                for reason, ok in (
                    ("old process exit could not be confirmed", checks["old_process_exited"]),
                    (f"standby not ready: {standby_error}", checks["standby_ready"]),
                )
                if not ok
            ]
        report_id = report["report_id"]
        report["report_file"] = f"{report_id}.json"
        report["report_markdown_file"] = f"{report_id}.md"
        report["stack_report_file"] = report["capture"].get("stack_report_file")

        # Dispatch has already been resumed (or the manager has failed).  All
        # disk IO now happens in a detached task: a slow or unwritable report
        # directory can neither delay the takeover response nor stop dispatch,
        # and the next takeover does not wait for this report to finish.
        write = ReportWrite(report_id=report_id)
        self.report_writes[report_id] = write
        task = asyncio.create_task(self._persist_report_async(report, write))
        self._report_tasks.add(task)
        task.add_done_callback(self._report_tasks.discard)

        self._last_report = report
        self.counters["takeovers"] += 1
        response = dict(report)
        response["dispatch_outcome"] = outcome
        response["accepting_tasks"] = self.mode == MODE_RUNNING
        response["report_write"] = write.public()
        return response

    # -- report persistence -------------------------------------------------
    async def _persist_report_async(self, report: dict, write: ReportWrite) -> None:
        started = time.monotonic()
        try:
            files = await asyncio.to_thread(self._write_report_files, report)
        except OSError as exc:
            write.status = REPORT_WRITE_FAILED
            write.error = f"{type(exc).__name__}: {exc}"
            write.finished_at = utc_now()
            write.elapsed_ms = round((time.monotonic() - started) * 1000)
            return
        except Exception as exc:  # noqa: BLE001 - surfaced via report status, never raised
            write.status = REPORT_WRITE_FAILED
            write.error = f"{type(exc).__name__}: {exc}"
            write.finished_at = utc_now()
            write.elapsed_ms = round((time.monotonic() - started) * 1000)
            return
        write.files = files
        write.status = REPORT_WRITE_READY
        write.finished_at = utc_now()
        write.elapsed_ms = round((time.monotonic() - started) * 1000)

    def _write_report_files(self, report: dict) -> list[dict]:
        """Atomically publish every file belonging to one report.

        All files are fully written to temporary names first and only then
        renamed into place.  If anything fails, the temporary (and any
        partially published) files are removed, so the report is either
        complete and readable through the list/detail endpoints or invisible.
        """
        report_dir = self.settings.report_dir
        report_dir.mkdir(parents=True, exist_ok=True)
        report_id = report["report_id"]
        plan: list[tuple[str, str]] = [
            (f"{report_id}.json", json.dumps(report, indent=2, ensure_ascii=False) + "\n"),
            (f"{report_id}.md", self._render_markdown(report)),
        ]
        if report.get("stack_report_file"):
            stack_text = report["capture"].get("stack_text")
            if stack_text:
                plan.append((report["stack_report_file"], stack_text))

        tmp_paths: list[Path] = []
        final_paths: list[Path] = []
        try:
            for final_name, content in plan:
                final_path = report_dir / final_name
                tmp_path = report_dir / f".{final_name}.{uuid.uuid4().hex[:8]}.tmp"
                tmp_path.write_text(content, encoding="utf-8")
                tmp_paths.append(tmp_path)
                final_paths.append(final_path)
            # Everything is on disk; publication is a sequence of renames.
            for tmp_path, final_path in zip(tmp_paths, final_paths):
                os.replace(tmp_path, final_path)
            tmp_paths = []
        except OSError:
            for path in (*tmp_paths, *final_paths):
                try:
                    path.unlink()
                except OSError:
                    pass
            raise
        return [
            {"file": final_path.name, "bytes": final_path.stat().st_size}
            for final_path in final_paths
        ]

    def _is_report_published(self, report_id: str) -> bool:
        write = self.report_writes.get(report_id)
        if write is not None:
            return write.status == REPORT_WRITE_READY
        # Reports from a previous process have no in-memory record: trust the
        # JSON file, which only ever appears under its final name atomically.
        return (self.settings.report_dir / f"{report_id}.json").is_file()

    def get_report_write(self, report_id: str) -> Optional[ReportWrite]:
        if not re.fullmatch(r"[0-9A-Za-z_.-]+", report_id):
            raise KeyError("invalid report id")
        return self.report_writes.get(report_id)

    def list_report_writes(self) -> list[dict]:
        return [
            write.public()
            for write in sorted(
                self.report_writes.values(),
                key=lambda item: item.started_at,
                reverse=True,
            )
        ]

    @staticmethod
    def _render_markdown(report: dict) -> str:
        capture = report["capture"]
        duration = report["duration"]
        lines = [
            f"# Takeover report {report['report_id']}",
            "",
            f"- Outcome: **{report['outcome']}** (mode after: `{report['mode_after']}`)",
            "- From takeover start to dispatch resumed: "
            + (
                f"**{duration['from_takeover_to_resume_ms']} ms** "
                f"({duration['from_takeover_to_resume_s']} s)"
                if report["outcome"] == "resumed"
                else "n/a (dispatch was not resumed)"
            ),
            f"- Takeover sequence total: {duration['takeover_sequence_total_ms']} ms",
            f"- Old worker pid: {report['old_worker']['pid']}",
            f"- Old process exited: {report['checks']['old_process_exited']} "
            f"(signal {report['stop_old_process']['signal_used']}, "
            f"exit code {report['stop_old_process']['exit_code']})",
            f"- Standby pid: {report['standby_worker']['pid']} "
            f"(ready confirmed: {report['checks']['standby_ready']})",
            f"- Stack capture: `{capture['status']}` after {capture['waited_ms']} ms "
            f"(timeout {capture['timeout_s']} s)",
            f"- Task requests rejected during takeover: "
            f"{report['dispatch']['rejected_task_requests']}",
            f"- Queued tasks carried over to standby: "
            f"{report['dispatch']['queued_carried_over_count']}",
        ]
        if capture["status"] != "complete":
            lines.append(f"- Capture failure reason: {capture['reason']}")
            if capture["late_dump_detected"]:
                lines.append(
                    f"- Late dump detected ({capture['late_dump_bytes']} bytes) and "
                    "discarded; its content is NOT included in this report."
                )
        lines.append("")
        if capture["status"] == "complete":
            lines += ["## Thread stacks of the old worker", "", "```text"]
            lines += capture["stack_text"].rstrip("\n").splitlines()
            lines += ["```", ""]
        else:
            lines += [
                "## Thread stacks",
                "",
                "Not available: " + (capture["reason"] or "capture failed"),
                "",
            ]
        return "\n".join(lines) + "\n"

    # -- introspection ------------------------------------------------------
    def status(self) -> dict:
        worker = self.current
        standby = self.standby
        return {
            "mode": self.mode,
            "started_at": self.started_at,
            "generation": self.generation,
            "queue_depth": len(self.queue),
            "inflight_task": self._inflight.id if self._inflight else None,
            "worker": (
                {
                    "pid": worker.pid if worker else None,
                    "started_at": worker.started_at if worker else None,
                    "ready_at": worker.ready_at if worker else None,
                    "alive": worker.alive if worker else False,
                    "stderr_tail": list(worker.stderr_tail) if worker else [],
                }
                if worker is not None
                else None
            ),
            "standby": (
                {
                    "pid": standby.pid,
                    "alive": standby.alive,
                    "ready_at": standby.ready_at,
                }
                if standby is not None
                else None
            ),
            "counters": dict(self.counters),
            "report_writes": {
                "writing": sum(
                    1 for w in self.report_writes.values() if w.status == REPORT_WRITE_WRITING
                ),
                "ready": sum(
                    1 for w in self.report_writes.values() if w.status == REPORT_WRITE_READY
                ),
                "failed": sum(
                    1 for w in self.report_writes.values() if w.status == REPORT_WRITE_FAILED
                ),
            },
            "last_report": (
                {
                    "report_id": self._last_report["report_id"],
                    "outcome": self._last_report["outcome"],
                    "capture_status": self._last_report["capture"]["status"],
                    "from_takeover_to_resume_ms": self._last_report["duration"][
                        "from_takeover_to_resume_ms"
                    ],
                }
                if self._last_report
                else None
            ),
        }

    def list_reports(self) -> list[dict]:
        reports = []
        for path in sorted(self.settings.report_dir.glob("*.json")):
            if not path.stem.startswith(("takeover-", "20")):
                continue
            try:
                data = json.loads(path.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError):
                continue
            report_id = data.get("report_id")
            # A still-writing or failed report must not appear here: only
            # fully published reports are listed.
            if report_id and not self._is_report_published(report_id):
                continue
            reports.append(
                {
                    "report_id": report_id,
                    "generated_at": data.get("generated_at"),
                    "outcome": data.get("outcome"),
                    "capture_status": data.get("capture", {}).get("status"),
                    "from_takeover_to_resume_ms": data.get("duration", {}).get(
                        "from_takeover_to_resume_ms"
                    ),
                    "file": path.name,
                }
            )
        return sorted(reports, key=lambda item: item["generated_at"] or "", reverse=True)

    def get_report(self, report_id: str) -> dict:
        if not re.fullmatch(r"[0-9A-Za-z_.-]+", report_id):
            raise KeyError("invalid report id")
        if not self._is_report_published(report_id):
            raise KeyError(f"report {report_id} not found")
        path = self.settings.report_dir / f"{report_id}.json"
        if not path.is_file():
            raise KeyError(f"report {report_id} not found")
        return json.loads(path.read_text(encoding="utf-8"))


def load_artifact_manifest(path: Path) -> dict:
    return load_manifest(path)
