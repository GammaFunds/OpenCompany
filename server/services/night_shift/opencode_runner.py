"""OpenCode-only bounded subprocess runner.

Canonical runner (frozen contract):
    timeout <budget> opencode run --format json --pure --dir <worktree>
        --agent <agent> [-m <provider>/<model>] <message...>

No native timeout flag on OpenCode — external ``timeout`` bounding only.
No fallbacks, no resume, no relaunch, no ``--auto``.
"""

from __future__ import annotations

import hashlib
import shutil
import subprocess
from dataclasses import dataclass
from pathlib import Path
from typing import Optional, Sequence

from services.night_shift.contracts import (
    OPENCODE_BINARY_PATH,
    OPENCODE_SHA256,
    OPENCODE_VERSION,
    NightShiftContractError,
)


@dataclass(frozen=True)
class OpenCodeRunResult:
    exit_code: int
    stdout: str
    stderr: str
    timed_out: bool
    binary_path: str
    binary_sha256: str


def verify_opencode_identity() -> str:
    """Fail closed on OpenCode path/version/hash drift before first run."""
    path = Path(OPENCODE_BINARY_PATH)
    if not path.is_file():
        raise NightShiftContractError(
            f"OPENCODE_BINARY_MISSING: {OPENCODE_BINARY_PATH}"
        )
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    if digest != OPENCODE_SHA256:
        raise NightShiftContractError(
            f"OPENCODE_SHA256_DRIFT: expected {OPENCODE_SHA256}, got {digest}"
        )
    try:
        version_out = subprocess.run(
            [OPENCODE_BINARY_PATH, "--version"],
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise NightShiftContractError(
            f"OPENCODE_VERSION_PROBE_FAILED: {exc}"
        ) from exc
    version = (version_out.stdout or version_out.stderr or "").strip()
    if OPENCODE_VERSION not in version:
        raise NightShiftContractError(
            f"OPENCODE_VERSION_DRIFT: expected {OPENCODE_VERSION}, got {version!r}"
        )
    return digest


def build_argv(
    *,
    budget_seconds: int,
    worktree: str,
    agent: str,
    message: str,
    model: Optional[str] = None,
) -> list[str]:
    """Build the canonical bounded argv. Never injects --auto."""
    if budget_seconds <= 0:
        raise NightShiftContractError("INVALID_BUDGET")
    if not worktree:
        raise NightShiftContractError("INVALID_WORKTREE")
    if not agent:
        raise NightShiftContractError("INVALID_AGENT")
    if not message or not message.strip():
        raise NightShiftContractError("EMPTY_MESSAGE")
    timeout_bin = shutil.which("timeout")
    if timeout_bin is None:
        raise NightShiftContractError("TIMEOUT_BINARY_MISSING")
    argv = [
        timeout_bin,
        f"{budget_seconds}s",
        OPENCODE_BINARY_PATH,
        "run",
        "--format",
        "json",
        "--pure",
        "--dir",
        worktree,
        "--agent",
        agent,
    ]
    if model:
        argv.extend(["-m", model])
    argv.append(message)
    return argv


async def run_opencode(
    *,
    budget_seconds: int,
    worktree: str,
    agent: str,
    message: str,
    model: Optional[str] = None,
) -> OpenCodeRunResult:
    """Run OpenCode once under an external timeout bound.

    Identity is verified before every spawn. A non-zero exit (including
    timeout's 124) is returned, never silently retried.
    """
    sha = verify_opencode_identity()
    argv = build_argv(
        budget_seconds=budget_seconds,
        worktree=worktree,
        agent=agent,
        message=message,
        model=model,
    )
    try:
        proc = subprocess.run(
            argv,
            capture_output=True,
            text=True,
            timeout=budget_seconds + 5,
            check=False,
        )
    except subprocess.TimeoutExpired as exc:
        return OpenCodeRunResult(
            exit_code=124,
            stdout=exc.stdout or "" if isinstance(exc.stdout, str) else "",
            stderr=exc.stderr or "" if isinstance(exc.stderr, str) else "",
            timed_out=True,
            binary_path=OPENCODE_BINARY_PATH,
            binary_sha256=sha,
        )
    except OSError as exc:
        raise NightShiftContractError(f"OPENCODE_SPAWN_FAILED: {exc}") from exc
    return OpenCodeRunResult(
        exit_code=proc.returncode,
        stdout=proc.stdout or "",
        stderr=proc.stderr or "",
        timed_out=proc.returncode == 124,
        binary_path=OPENCODE_BINARY_PATH,
        binary_sha256=sha,
    )


def digest_of_stdout(stdout: str) -> str:
    """Tagged result digest over the runner's stdout payload."""
    return "sha256:" + hashlib.sha256(stdout.encode("utf-8")).hexdigest()


__all__ = [
    "OpenCodeRunResult",
    "build_argv",
    "digest_of_stdout",
    "run_opencode",
    "verify_opencode_identity",
]
