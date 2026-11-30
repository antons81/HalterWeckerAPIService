#!/usr/bin/env python3
"""Stop an owned build process before it consumes the disk reserve.

Created by Anton on 2026-10-10.
"""

from __future__ import annotations

import argparse
import os
import signal
import shutil
import sys
import subprocess
import time
import threading
from contextlib import contextmanager
from pathlib import Path
from typing import Callable

GIB = 1024 ** 3
MINIMUM_FREE_GIB = 20


def free_bytes(root: Path) -> int:
    filesystem = os.statvfs(root)
    return filesystem.f_bavail * filesystem.f_frsize


def terminate_build(process: subprocess.Popen) -> None:
    """Terminate only the process group created by this guard."""
    try:
        os.killpg(process.pid, signal.SIGTERM)
    except ProcessLookupError:
        return
    try:
        process.wait(timeout=5)
    except subprocess.TimeoutExpired:
        os.killpg(process.pid, signal.SIGKILL)
        process.wait()


def background_command(command: list[str]) -> list[str]:
    """Give production API requests priority over owned candidate builders."""
    nice = shutil.which("nice")
    if nice is None:
        raise RuntimeError("nice is required for background candidate builds")
    arguments = [nice, "-n", "19", "--"]
    if sys.platform.startswith("linux"):
        ionice = shutil.which("ionice")
        if ionice is None:
            raise RuntimeError("ionice is required for Linux candidate builds")
        arguments.extend([ionice, "-c", "3", "--"])
    return [*arguments, *command]


def guard_threshold_bytes(minimum_gib: int) -> int:
    if minimum_gib < MINIMUM_FREE_GIB:
        raise ValueError("disk reserve cannot be lower than 20 GiB")
    # A buffer leaves room for buffered writes and process termination.
    return (minimum_gib + 5) * GIB



def disposable_staging_peak_bytes(
    *, database: int, retained_artifacts: int, preparation: int, staging_workspace: int,
) -> int:
    """Peak for one candidate with no disk journal and a pre-copy cleanup barrier."""
    return retained_artifacts + max(preparation, database + staging_workspace)


@contextmanager
def supervised_worker(supervisor_pid: int):
    """Stop writes if SIGKILL or an outage removes the owner of the disk guard."""
    if os.getppid() != supervisor_pid:
        raise ValueError("SQLite worker has no live build supervisor")
    stop = threading.Event()

    def watch():
        while not stop.wait(0.1):
            if os.getppid() != supervisor_pid:
                os._exit(125)

    watchdog = threading.Thread(target=watch, daemon=True)
    watchdog.start()
    try:
        yield
        if os.getppid() != supervisor_pid:
            raise ValueError("SQLite build supervisor disappeared")
    finally:
        stop.set()
        watchdog.join()


def run_guarded(
    command: list[str], root: Path, minimum_gib: int = 20, *, interval: float = 0.25,
    minimum_available_bytes: int = 0, observe_free: Callable[[int], object] | None = None, pass_fds: tuple[int, ...] = (),
) -> int:
    threshold = max(guard_threshold_bytes(minimum_gib), minimum_available_bytes)

    def sample():
        available = free_bytes(root)
        if observe_free is not None:
            observe_free(available)
        return available

    minimum_observed = sample()
    if minimum_observed < threshold:
        print("[DiskBudget] FAIL: insufficient free space before build", flush=True)
        return 75
    process = subprocess.Popen(background_command(command), start_new_session=True, **({'pass_fds': pass_fds} if pass_fds else {}))
    previous_handlers = {}

    def interrupted(signum, _frame):
        raise InterruptedError(f"build interrupted by signal {signum}")

    try:
        for signum in (signal.SIGINT, signal.SIGTERM):
            previous_handlers[signum] = signal.signal(signum, interrupted)
        while True:
            minimum_observed = min(minimum_observed, sample())
            if minimum_observed < threshold:
                print("[DiskBudget] FAIL: disk reserve reached; stopping candidate build", flush=True)
                terminate_build(process)
                return 75
            status = process.poll()
            if status is not None:
                return status if status >= 0 else 128 - status
            time.sleep(interval)
    finally:
        # Repeated termination signals must not interrupt child-group cleanup.
        for signum in previous_handlers:
            signal.signal(signum, signal.SIG_IGN)
        try:
            if process.poll() is None:
                terminate_build(process)
        finally:
            for signum, handler in previous_handlers.items():
                signal.signal(signum, handler)
            print(f"[DiskBudget] minimum_free_bytes={minimum_observed} reserve_gib={minimum_gib}", flush=True)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--minimum-free-gib", type=int, default=20)
    parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    command = args.command[1:] if args.command[:1] == ["--"] else args.command
    if not command:
        parser.error("a build command is required")
    raise SystemExit(run_guarded(command, args.root, args.minimum_free_gib))


if __name__ == "__main__":
    main()
