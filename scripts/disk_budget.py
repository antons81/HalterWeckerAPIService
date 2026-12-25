#!/usr/bin/env python3
"""Stop an owned build process before it consumes the disk reserve.

Created by Anton on 2026-10-10.
"""

from __future__ import annotations

import argparse
import contextvars
import fcntl
import io
import json
import os
import signal
import shutil
import stat
import sys
import subprocess
import time
import threading
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable

if __package__:
    from .pipeline_observability import emit_event
else:
    from pipeline_observability import emit_event

GIB = 1024 ** 3
MINIMUM_FREE_GIB = 25
MINIMUM_GUARD_GIB = 20
MAX_INCREMENTAL_ADDITIONAL_BYTES = 70 * GIB
WRITE_SAFETY_BUFFER_GIB = 5
DEFAULT_OPERATION_LOCKS = (
    ("STOP_DATA_LOCK", "/run/lock/haltewecker-stop-data.lock"),
    ("STATIC_DEPARTURES_LOCK", "/run/lock/haltewecker-static-departures.lock"),
    ("HALTEWECKER_VBB_REFRESH_LOCK", "/run/lock/haltewecker-vbb-refresh.lock"),
)


class DiskBudgetExceeded(RuntimeError):
    """The active incremental operation reached its shared disk budget."""


class OperationLockUnavailable(RuntimeError):
    """Another full, cleanup, or incremental operation owns a shared lock."""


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
    if minimum_gib < MINIMUM_GUARD_GIB:
        raise ValueError("disk reserve cannot be lower than 20 GiB")
    # A buffer leaves room for buffered writes and process termination.
    return (minimum_gib + WRITE_SAFETY_BUFFER_GIB) * GIB


def effective_budget_bytes(available_bytes: int, minimum_gib: int = MINIMUM_FREE_GIB) -> int:
    if available_bytes < 0:
        raise ValueError("available disk bytes cannot be negative")
    if minimum_gib < MINIMUM_FREE_GIB:
        raise ValueError("disk reserve cannot be lower than 25 GiB")
    return max(0, min(MAX_INCREMENTAL_ADDITIONAL_BYTES, available_bytes - minimum_gib * GIB))


def manifest_input_paths(payload: dict, base: Path) -> tuple[Path, ...]:
    paths = []
    sources = payload.get("sources")
    if not isinstance(sources, dict):
        return ()
    for source in sources.values():
        if not isinstance(source, dict):
            continue
        entries = [source]
        components = source.get("components")
        if isinstance(components, dict):
            entries.extend(item for item in components.values() if isinstance(item, dict))
        for entry in entries:
            value = entry.get("path")
            if isinstance(value, str) and value:
                path = Path(value)
                candidate = path if path.is_absolute() else base / path
                if candidate.exists() or candidate.is_symlink():
                    paths.append(candidate)
    return tuple(paths)


def _lock_paths(root: Path) -> tuple[Path, ...]:
    root_text = root.as_posix()
    production_root = root_text == "/data" or root_text.startswith("/data/") \
        or root_text == "/srv/haltewecker/data" or root_text.startswith("/srv/haltewecker/data/")
    configured = os.environ.get("HALTEWECKER_INCREMENTAL_LOCK_PATHS")
    if configured:
        if production_root:
            raise OperationLockUnavailable("test lock-path overrides are forbidden for production data roots")
        paths = tuple(Path(value) for value in configured.split(os.pathsep) if value)
        if not paths:
            raise OperationLockUnavailable("incremental lock path configuration is empty")
        return paths

    production_lock_paths = tuple(
        Path(os.environ.get(name, default)) for name, default in DEFAULT_OPERATION_LOCKS
    )
    service_lock_configured = any(os.environ.get(name) for name, _ in DEFAULT_OPERATION_LOCKS)
    if production_lock_paths[0].parent.is_dir() and (production_root or service_lock_configured):
        return production_lock_paths
    local_lock_root = root / ".incremental-operation-locks"
    return tuple(local_lock_root / Path(default).name for _, default in DEFAULT_OPERATION_LOCKS)


@dataclass
class OperationBudget:
    """One process-shared-by-supervision view of the operation's peak disk use."""

    root: Path
    initial_available_bytes: int
    available_at_operation_entry_bytes: int | None = None
    minimum_free_gib: int = MINIMUM_FREE_GIB
    maximum_additional_bytes: int = MAX_INCREMENTAL_ADDITIONAL_BYTES
    lock_fds: tuple[int, ...] = ()
    peak_additional_bytes: int = 0
    minimum_observed_available_bytes: int | None = None
    filesystem_device: int = 0
    accounted_inodes: set[tuple[int, int]] = field(default_factory=set)
    preexisting_allocated_bytes: int = 0

    def __post_init__(self):
        if self.available_at_operation_entry_bytes is None:
            self.available_at_operation_entry_bytes = self.initial_available_bytes

    @property
    def effective_budget(self) -> int:
        return min(
            self.maximum_additional_bytes,
            max(0, self.initial_available_bytes - self.minimum_free_gib * GIB),
        )

    @property
    def runtime_stop_threshold(self) -> int:
        return max(
            guard_threshold_bytes(self.minimum_free_gib),
            self.initial_available_bytes - self.effective_budget,
        )

    @property
    def runtime_additional_budget(self) -> int:
        return max(0, min(self.effective_budget, self.initial_available_bytes - self.runtime_stop_threshold))

    def observe(self, available: int | None = None) -> int:
        measured = free_bytes(self.root) if available is None else available
        spent = max(0, self.initial_available_bytes - measured)
        self.peak_additional_bytes = max(self.peak_additional_bytes, spent)
        if self.minimum_observed_available_bytes is None:
            self.minimum_observed_available_bytes = measured
        else:
            self.minimum_observed_available_bytes = min(self.minimum_observed_available_bytes, measured)
        if measured < self.runtime_stop_threshold:
            raise DiskBudgetExceeded("runtime free-space safety threshold reached")
        if self.peak_additional_bytes > self.runtime_additional_budget:
            raise DiskBudgetExceeded("runtime guard additional-storage budget exceeded")
        if self.peak_additional_bytes > self.maximum_additional_bytes:
            raise DiskBudgetExceeded("shared incremental additional-storage cap exceeded")
        return measured

    def account_paths(self, paths: list[Path] | tuple[Path, ...]) -> int:
        """Count allocated input bytes already written by an earlier stage."""
        added = 0
        for path in paths:
            value = Path(path).lstat()
            if stat.S_ISLNK(value.st_mode):
                raise DiskBudgetExceeded("cannot account a symlink as an incremental input")
            candidates = []
            if stat.S_ISREG(value.st_mode):
                candidates.append(Path(path))
            elif stat.S_ISDIR(value.st_mode):
                for current, directories, files in os.walk(path, followlinks=False):
                    for name in (*directories, *files):
                        child = Path(current, name)
                        child_stat = child.lstat()
                        if stat.S_ISLNK(child_stat.st_mode):
                            raise DiskBudgetExceeded("incremental input tree contains a symlink")
                        if stat.S_ISREG(child_stat.st_mode):
                            candidates.append(child)
            else:
                raise DiskBudgetExceeded("incremental input is not a regular file or directory")
            for candidate in candidates:
                item = candidate.stat()
                if item.st_dev != self.filesystem_device:
                    continue
                identity = (item.st_dev, item.st_ino)
                if identity not in self.accounted_inodes:
                    self.accounted_inodes.add(identity)
                    added += item.st_blocks * 512
        if added:
            self.initial_available_bytes += added
            self.preexisting_allocated_bytes += added
            self.observe()
        return added

    def snapshot(self) -> dict:
        return {
            "filesystemDevice": self.filesystem_device,
            "availableAtOperationEntryBytes": self.available_at_operation_entry_bytes,
            "budgetBaselineAvailableBytes": self.initial_available_bytes,
            "minimumObservedAvailableBytes": self.minimum_observed_available_bytes,
            "peakObservedNetFilesystemUseBytes": self.peak_additional_bytes,
            "preexistingAllocatedBytes": self.preexisting_allocated_bytes,
            "maximumAdditionalBytes": self.maximum_additional_bytes,
            "effectiveAdditionalBudgetBytes": self.effective_budget,
            "runtimeGuardAdditionalBudgetBytes": self.runtime_additional_budget,
            "minimumFreeBytes": self.minimum_free_gib * GIB,
            "runtimeStopThresholdBytes": self.runtime_stop_threshold,
            "writeSafetyBufferBytes": WRITE_SAFETY_BUFFER_GIB * GIB,
        }


_CURRENT_OPERATION: contextvars.ContextVar[OperationBudget | None] = contextvars.ContextVar(
    "haltewecker_incremental_operation", default=None,
)


def current_operation() -> OperationBudget | None:
    return _CURRENT_OPERATION.get()


@contextmanager
def operation_context(root: Path, minimum_gib: int = MINIMUM_FREE_GIB):
    """Acquire the production pipeline locks and share one budget across nested stages."""
    if minimum_gib < MINIMUM_FREE_GIB:
        raise ValueError("disk reserve cannot be lower than 25 GiB")
    filesystem_root = Path(root).resolve(strict=True)
    current = current_operation()
    if current is not None:
        if filesystem_root.stat().st_dev != current.filesystem_device:
            raise OperationLockUnavailable("nested incremental stages must use one filesystem")
        yield current
        return

    lock_handles = []
    try:
        lock_paths = _lock_paths(filesystem_root)
        inherited = os.environ.get("HALTEWECKER_INCREMENTAL_INHERITED_LOCK_FDS")
        inherited_fds = None
        if inherited is not None:
            try:
                inherited_fds = tuple(int(value) for value in inherited.split(","))
            except ValueError as error:
                raise OperationLockUnavailable("invalid inherited pipeline lock descriptors") from error
            if len(inherited_fds) != len(lock_paths) or len(set(inherited_fds)) != len(lock_paths):
                raise OperationLockUnavailable("incomplete inherited pipeline lock descriptors")
        for index, lock_path in enumerate(lock_paths):
            lock_path.parent.mkdir(parents=True, exist_ok=True)
            if lock_path.is_symlink():
                raise OperationLockUnavailable(f"unsafe lock path: {lock_path}")
            try:
                descriptor = (os.dup(inherited_fds[index]) if inherited_fds is not None else
                              os.open(lock_path, os.O_RDWR | os.O_CREAT | getattr(os, "O_NOFOLLOW", 0), 0o660))
            except OSError as error:
                raise OperationLockUnavailable(f"pipeline lock descriptor unavailable: {lock_path.name}") from error
            handle_stat = os.fstat(descriptor)
            try:
                path_stat = os.stat(lock_path, follow_symlinks=False)
            except OSError:
                os.close(descriptor)
                raise OperationLockUnavailable(f"lock path changed while opening: {lock_path}")
            if (
                not stat.S_ISREG(handle_stat.st_mode)
                or handle_stat.st_nlink != 1
                or (handle_stat.st_dev, handle_stat.st_ino) != (path_stat.st_dev, path_stat.st_ino)
            ):
                os.close(descriptor)
                raise OperationLockUnavailable(f"lock path is not a private regular file: {lock_path}")
            try:
                fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError as error:
                os.close(descriptor)
                raise OperationLockUnavailable(f"resource operation is already active: {lock_path.name}") from error
            lock_handles.append(descriptor)

        initial = free_bytes(filesystem_root)
        budget = OperationBudget(
            root=filesystem_root,
            initial_available_bytes=initial,
            minimum_free_gib=minimum_gib,
            lock_fds=tuple(lock_handles),
            minimum_observed_available_bytes=initial,
            filesystem_device=filesystem_root.stat().st_dev,
        )
        budget.observe(initial)
        token = _CURRENT_OPERATION.set(budget)
        try:
            yield budget
        except BaseException as error:
            print(
                "[DiskBudget] " + json.dumps({
                    "status": "FAILED",
                    "reason": type(error).__name__,
                    **budget.snapshot(),
                }, sort_keys=True),
                file=sys.stderr,
                flush=True,
            )
            raise
        finally:
            _CURRENT_OPERATION.reset(token)
    finally:
        for descriptor in reversed(lock_handles):
            os.close(descriptor)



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
    command: list[str], root: Path, minimum_gib: int = MINIMUM_FREE_GIB, *, interval: float = 0.25,
    minimum_available_bytes: int = 0, observe_free: Callable[[int], object] | None = None,
    pass_fds: tuple[int, ...] = (), heartbeat_seconds: float = 45.0,
) -> int:
    threshold = max(guard_threshold_bytes(minimum_gib), minimum_available_bytes)
    budget = current_operation()
    if budget is not None:
        if Path(root).resolve(strict=True).stat().st_dev != budget.filesystem_device:
            raise OperationLockUnavailable("guarded worker is outside the locked filesystem")
        threshold = max(threshold, budget.runtime_stop_threshold)

    def sample():
        available = free_bytes(root)
        if budget is not None:
            budget.observe(available)
        if observe_free is not None:
            observe_free(available)
        return available

    started_at = time.monotonic()
    last_available = 0
    minimum_observed = 0
    process = None
    previous_handlers = {}
    final_status = "FAIL"
    failure_reason = "operation-did-not-complete"
    exit_code = None
    operation = os.environ.get("HALTEWECKER_PIPELINE_OPERATION")
    if not operation:
        candidate = next((value for value in command if value.endswith(".py")), command[0])
        operation = Path(candidate).name
    stage = os.environ.get("HALTEWECKER_PIPELINE_STAGE")
    release_id = os.environ.get("HALTEWECKER_PIPELINE_RELEASE_ID")
    provider_id = os.environ.get("HALTEWECKER_PIPELINE_PROVIDER_ID")
    observed_child: dict[str, str | None] = {
        "stage": stage,
        "operation": None,
        "providerID": provider_id,
    }
    observed_child_lock = threading.Lock()
    output_thread = None
    heartbeat_seconds = max(1.0, heartbeat_seconds)
    next_heartbeat = started_at + heartbeat_seconds
    emit_event("START", operation=operation, stage=stage, release_id=release_id,
               provider_id=provider_id, elapsed_seconds=0,
               details={"state": "starting", "minimumFreeBytes": minimum_gib * GIB,
                        "runtimeStopThresholdBytes": threshold})

    try:
        try:
            minimum_observed = sample()
            last_available = minimum_observed
        except DiskBudgetExceeded as error:
            diagnostic = budget.snapshot() if budget else {}
            print("[DiskBudget] " + json.dumps({
                "status": "FAIL", "reason": str(error), **diagnostic,
            }, sort_keys=True), flush=True)
            failure_reason = str(error)
            last_available = budget.minimum_observed_available_bytes if budget else 0
            return 75
        if minimum_observed < threshold:
            print("[DiskBudget] FAIL: insufficient free space before build", flush=True)
            failure_reason = "insufficient-free-space-before-start"
            return 75
        try:
            from scripts.incremental_workspace import current_workspace_fds

            workspace_fds = current_workspace_fds()
        except ImportError:
            workspace_fds = ()
        inherited_fds = tuple(dict.fromkeys((
            *pass_fds,
            *(budget.lock_fds if budget else ()),
            *workspace_fds,
        )))
        process_options = {"start_new_session": True}
        if inherited_fds:
            process_options["pass_fds"] = inherited_fds
        child_env = os.environ.copy()
        child_env["PYTHONUNBUFFERED"] = "1"
        if budget is not None:
            child_env["HALTEWECKER_INCREMENTAL_SUPERVISED"] = "1"
            child_env["HALTEWECKER_INCREMENTAL_INHERITED_LOCK_FDS"] = ",".join(map(str, budget.lock_fds))
        process_options["env"] = child_env
        process_options.update(stderr=subprocess.PIPE, text=True, encoding="utf-8", errors="replace")
        process = subprocess.Popen(background_command(command), **process_options)

        if isinstance(process.stderr, io.TextIOBase):
            def relay_child_events() -> None:
                for line in process.stderr:
                    sys.stderr.write(line)
                    sys.stderr.flush()
                    prefix = "[Pipeline] "
                    if not line.startswith(prefix):
                        continue
                    try:
                        payload = json.loads(line[len(prefix):])
                    except (json.JSONDecodeError, TypeError):
                        continue
                    if not isinstance(payload, dict):
                        continue
                    with observed_child_lock:
                        child_stage = payload.get("stage")
                        child_operation = payload.get("operation")
                        child_provider = payload.get("providerID")
                        if isinstance(child_stage, str) and child_stage:
                            observed_child["stage"] = child_stage
                        if isinstance(child_operation, str) and child_operation:
                            observed_child["operation"] = child_operation
                        if isinstance(child_provider, str) and child_provider:
                            observed_child["providerID"] = child_provider

            output_thread = threading.Thread(
                target=relay_child_events,
                name="guarded-child-event-relay",
                daemon=True,
            )
            output_thread.start()

        def interrupted(signum, _frame):
            raise InterruptedError(f"build interrupted by signal {signum}")

        for signum in (signal.SIGINT, signal.SIGTERM):
            previous_handlers[signum] = signal.signal(signum, interrupted)
        while True:
            try:
                available = sample()
                last_available = available
                minimum_observed = min(minimum_observed, available)
            except DiskBudgetExceeded as error:
                diagnostic = budget.snapshot() if budget else {}
                if budget is not None and budget.minimum_observed_available_bytes is not None:
                    last_available = budget.minimum_observed_available_bytes
                print("[DiskBudget] " + json.dumps({
                    "status": "FAIL", "reason": str(error), "action": "terminate-owned-worker",
                    **diagnostic,
                }, sort_keys=True), flush=True)
                terminate_build(process)
                failure_reason = str(error)
                return 75
            if minimum_observed < threshold:
                print("[DiskBudget] FAIL: disk reserve reached; stopping candidate build", flush=True)
                terminate_build(process)
                failure_reason = "runtime-disk-reserve-reached"
                return 75
            status = process.poll()
            if status is not None:
                exit_code = status if status >= 0 else 128 - status
                final_status = "PASS" if status == 0 else "FAIL"
                failure_reason = "child-exit-nonzero" if status != 0 else ""
                return exit_code
            now = time.monotonic()
            if now >= next_heartbeat:
                details = {"state": "running", "freeBytes": available,
                           "minimumFreeBytes": minimum_gib * GIB,
                           "runtimeStopThresholdBytes": threshold}
                if budget is not None:
                    details.update({
                        "peakAdditionalBytes": budget.peak_additional_bytes,
                        "effectiveAdditionalBudgetBytes": budget.effective_budget,
                    })
                with observed_child_lock:
                    current_stage = observed_child["stage"]
                    current_child_operation = observed_child["operation"]
                    current_provider = observed_child["providerID"]
                if current_child_operation:
                    details["childOperation"] = current_child_operation
                emit_event("HEARTBEAT", operation=operation, stage=current_stage,
                           release_id=release_id, provider_id=current_provider,
                           elapsed_seconds=now - started_at, details=details)
                next_heartbeat = now + heartbeat_seconds
            time.sleep(interval)
    except BaseException as error:
        failure_reason = type(error).__name__
        raise
    finally:
        # Repeated termination signals must not interrupt child-group cleanup.
        for signum in previous_handlers:
            signal.signal(signum, signal.SIG_IGN)
        try:
            if process is not None and process.poll() is None:
                terminate_build(process)
        finally:
            if output_thread is not None:
                output_thread.join(timeout=5)
            if process is not None and isinstance(process.stderr, io.TextIOBase):
                process.stderr.close()
            for signum, handler in previous_handlers.items():
                signal.signal(signum, handler)
            print(f"[DiskBudget] minimum_free_bytes={minimum_observed} reserve_gib={minimum_gib}", flush=True)
            details = {"state": "completed" if final_status == "PASS" else "failed",
                       "minimumFreeBytes": minimum_gib * GIB,
                       "runtimeStopThresholdBytes": threshold}
            if last_available > 0:
                details["freeBytes"] = last_available
            if exit_code is not None:
                details["exitCode"] = exit_code
            if failure_reason:
                details["reason"] = failure_reason
            if budget is not None:
                details.update({
                    "peakAdditionalBytes": budget.peak_additional_bytes,
                    "effectiveAdditionalBudgetBytes": budget.effective_budget,
                })
            with observed_child_lock:
                final_stage = observed_child["stage"]
                final_child_operation = observed_child["operation"]
                final_provider = observed_child["providerID"]
            if final_child_operation:
                details["childOperation"] = final_child_operation
            emit_event(final_status, operation=operation, stage=final_stage,
                       release_id=release_id, provider_id=final_provider,
                       elapsed_seconds=time.monotonic() - started_at, details=details)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--minimum-free-gib", type=int, default=MINIMUM_FREE_GIB)
    parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    command = args.command[1:] if args.command[:1] == ["--"] else args.command
    if not command:
        parser.error("a build command is required")
    if os.environ.get("HALTEWECKER_INCREMENTAL_INHERITED_LOCK_FDS") is not None:
        with operation_context(args.root, args.minimum_free_gib):
            status = run_guarded(command, args.root, args.minimum_free_gib)
        raise SystemExit(status)
    raise SystemExit(run_guarded(command, args.root, args.minimum_free_gib))


if __name__ == "__main__":
    main()
