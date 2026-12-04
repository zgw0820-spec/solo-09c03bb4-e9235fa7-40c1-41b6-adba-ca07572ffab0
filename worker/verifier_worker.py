#!/usr/bin/env python3
"""Long-lived artifact verifier subprocess managed by the FastAPI service.

Protocol: one JSON object per line on stdin (commands), one JSON object per
line on stdout (responses).  A SIGUSR1 signal asks the process to dump every
thread's Python stack into the file named by VERIFIER_STACK_DUMP.  The dump is
written between STACK_BEGIN / STACK_END markers and fsync'ed so the parent can
tell a complete dump from a partial one.

The process deliberately provides three demo behaviours:

* ``verify`` on the blocking FIFO artifact stalls forever inside ``open()``.
* ``arm-deaf`` blocks SIGUSR1 in the main thread, so stack capture times out.
* ``arm-slow-stack`` delays the dump handler, producing a *late* dump that the
  parent must ignore once its capture deadline has passed.  It also pins a
  busy background thread so the dump shows a non-main thread mid-work.

The dump is written to a *staging* path.  The parent only adopts it when the
file carries both markers; otherwise it quarantines whatever appeared once the
deadline passed, so a late dump can never be merged into a report.
"""

from __future__ import annotations

import faulthandler
import hashlib
import json
import os
import queue
import signal
import sys
import threading
import time
from datetime import datetime, timezone

STACK_BEGIN = "=== STACK BEGIN ==="
STACK_END = "=== STACK END ==="

_started_monotonic = time.monotonic()
_slow_stack_delay_ms = 0
_deaf = False
_busy_threads: list[threading.Thread] = []
_dump_path = os.environ.get("VERIFIER_STACK_DUMP")
_write_lock = threading.Lock()
_cmd_queue: "queue.Queue[dict]" = queue.Queue()


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _emit(payload: dict) -> None:
    line = json.dumps(payload, ensure_ascii=False)
    with _write_lock:
        sys.stdout.write(line + "\n")
        sys.stdout.flush()


def _dump_stacks() -> None:
    if not _dump_path:
        return
    try:
        with open(_dump_path, "w", encoding="utf-8") as handle:
            handle.write(STACK_BEGIN + "\n")
            handle.flush()
            faulthandler.dump_traceback(file=handle, all_threads=True)
            handle.write(STACK_END + "\n")
            handle.flush()
            os.fsync(handle.fileno())
    except Exception:  # pragma: no cover - dump errors must never kill the worker
        pass


def _on_sigusr1(signum, frame) -> None:
    # A configured delay makes the dump arrive after the parent's deadline.
    if _slow_stack_delay_ms:
        _settle = time.monotonic() + _slow_stack_delay_ms / 1000.0
        while time.monotonic() < _settle:
            time.sleep(0.001)
    _dump_stacks()


def _busy_worker(deadline_monotonic: float) -> None:
    """Burn CPU with a named frame so a stack dump is visibly useful."""
    while time.monotonic() < deadline_monotonic:
        sum(i * i for i in range(2000))


def _on_sigterm(signum, frame) -> None:
    raise SystemExit(0)


signal.signal(signal.SIGUSR1, _on_sigusr1)
signal.signal(signal.SIGTERM, _on_sigterm)
signal.signal(signal.SIGINT, _on_sigterm)


def _sha256_file(path: str, chunk_size: int = 1 << 20) -> tuple[str, int]:
    digest = hashlib.sha256()
    total = 0
    with open(path, "rb") as handle:  # FIFO without a writer blocks here
        while True:
            chunk = handle.read(chunk_size)
            if not chunk:
                break
            total += len(chunk)
            digest.update(chunk)
    return digest.hexdigest(), total


def _handle(command: dict) -> None:
    global _slow_stack_delay_ms, _deaf
    cmd_id = command.get("id")
    name = command.get("cmd")

    try:
        if name == "ping":
            _emit(
                {
                    "id": cmd_id,
                    "cmd": "ping",
                    "ok": True,
                    "pid": os.getpid(),
                    "started_at": _started_at,
                    "uptime_ms": round((time.monotonic() - _started_monotonic) * 1000),
                    "deaf": _deaf,
                    "slow_stack_delay_ms": _slow_stack_delay_ms,
                }
            )
            return

        if name == "verify":
            started = time.monotonic()
            path = command["path"]
            expected = command.get("expected_sha256")
            try:
                actual, total_bytes = _sha256_file(path)
            except Exception as exc:  # noqa: BLE001 - reported to parent
                _emit(
                    {
                        "id": cmd_id,
                        "cmd": "verify",
                        "ok": False,
                        "error": f"{type(exc).__name__}: {exc}",
                        "elapsed_ms": round((time.monotonic() - started) * 1000),
                    }
                )
                return
            _emit(
                {
                    "id": cmd_id,
                    "cmd": "verify",
                    "ok": True,
                    "path": path,
                    "bytes": total_bytes,
                    "sha256": actual,
                    "expected_sha256": expected,
                    "match": actual == expected if expected else None,
                    "elapsed_ms": round((time.monotonic() - started) * 1000),
                }
            )
            return

        if name == "arm-deaf":
            # Block SIGUSR1 in every thread: subsequent stack requests stay
            # pending and the dump handler never runs.
            signal.pthread_sigmask(signal.SIG_BLOCK, {signal.SIGUSR1})
            _deaf = True
            _emit({"id": cmd_id, "cmd": name, "ok": True, "deaf": True})
            return

        if name == "arm-slow-stack":
            _slow_stack_delay_ms = max(0, int(command.get("delay_ms", 0)))
            busy_for_ms = max(1, int(command.get("busy_ms", 4000)))
            thread = threading.Thread(
                target=_busy_worker,
                args=(time.monotonic() + busy_for_ms / 1000.0,),
                name="busy-payload-thread",
                daemon=True,
            )
            thread.start()
            _busy_threads.append(thread)
            _emit(
                {
                    "id": cmd_id,
                    "cmd": name,
                    "ok": True,
                    "slow_stack_delay_ms": _slow_stack_delay_ms,
                    "busy_thread_name": thread.name,
                }
            )
            return

        if name == "shutdown":
            _emit({"id": cmd_id, "cmd": name, "ok": True})
            raise SystemExit(0)

        _emit({"id": cmd_id, "cmd": name, "ok": False, "error": "unknown command"})
    except SystemExit:
        raise
    except Exception as exc:  # noqa: BLE001 - keep the worker alive
        _emit(
            {
                "id": cmd_id,
                "cmd": name,
                "ok": False,
                "error": f"{type(exc).__name__}: {exc}",
            }
        )


def _read_stdin() -> None:
    try:
        for raw in sys.stdin:
            raw = raw.strip()
            if not raw:
                continue
            try:
                _cmd_queue.put(json.loads(raw))
            except json.JSONDecodeError:
                continue
    finally:
        _cmd_queue.put({"cmd": "__eof__"})
        os._exit(0)


def main() -> None:
    global _started_at
    _started_at = _now_iso()
    threading.Thread(target=_read_stdin, name="stdin-reader", daemon=True).start()
    _emit(
        {
            "event": "ready",
            "pid": os.getpid(),
            "started_at": _started_at,
            "stack_dump_path": _dump_path,
        }
    )
    while True:
        command = _cmd_queue.get()
        if command.get("cmd") == "__eof__":
            return
        _handle(command)


if __name__ == "__main__":
    main()
