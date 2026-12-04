from __future__ import annotations

import os
import sys
from dataclasses import dataclass
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[1]


def _env_path(name: str, default: Path) -> Path:
    raw = os.environ.get(name)
    return Path(raw).expanduser().resolve() if raw else default


@dataclass(frozen=True)
class Settings:
    artifact_dir: Path
    stack_dir: Path
    report_dir: Path
    worker_path: Path
    python_executable: str
    ready_timeout_s: float
    preinit_timeout_s: float
    capture_timeout_s: float
    terminate_grace_s: float
    kill_wait_s: float
    default_task_timeout_s: float
    max_pending_tasks: int

    @classmethod
    def from_env(cls) -> "Settings":
        data_dir = _env_path("DATA_DIR", PROJECT_ROOT / "data")
        return cls(
            artifact_dir=_env_path("ARTIFACT_DIR", data_dir / "artifacts"),
            stack_dir=_env_path("STACK_DIR", data_dir / "stacks"),
            report_dir=_env_path("REPORT_DIR", data_dir / "reports"),
            worker_path=_env_path(
                "WORKER_PATH", PROJECT_ROOT / "worker" / "verifier_worker.py"
            ),
            python_executable=os.environ.get("WORKER_PYTHON", sys.executable),
            ready_timeout_s=float(os.environ.get("READY_TIMEOUT_S", "10")),
            preinit_timeout_s=float(os.environ.get("PREINIT_TIMEOUT_S", "10")),
            capture_timeout_s=float(os.environ.get("CAPTURE_TIMEOUT_S", "5")),
            terminate_grace_s=float(os.environ.get("TERMINATE_GRACE_S", "3")),
            kill_wait_s=float(os.environ.get("KILL_WAIT_S", "5")),
            default_task_timeout_s=float(
                os.environ.get("DEFAULT_TASK_TIMEOUT_S", "15")
            ),
            max_pending_tasks=int(os.environ.get("MAX_PENDING_TASKS", "200")),
        )

    def prepare_dirs(self) -> None:
        self.artifact_dir.mkdir(parents=True, exist_ok=True)
        self.stack_dir.mkdir(parents=True, exist_ok=True)
        self.report_dir.mkdir(parents=True, exist_ok=True)
