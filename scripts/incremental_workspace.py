"""Lease and collect only owned experimental SQLite workspaces."""

import fcntl
import json
import os
import shutil
import stat
import tempfile
import contextvars
import warnings
from contextlib import ExitStack, contextmanager
from pathlib import Path

PREFIXES = (
    ".phase2-artifacts-",
    ".phase3-sqlite-",
    ".phase41-release-",
    ".phase510-upstream-",
    ".detached-geometry-",
    "haltewecker-geometry-fingerprint-",
    ".semantic-fingerprint-",
)
LEASE = ".incremental-lease"
_ACTIVE_LEASES: contextvars.ContextVar[tuple[int, ...]] = contextvars.ContextVar(
    "haltewecker_incremental_workspace_leases", default=(),
)


def current_workspace_fds() -> tuple[int, ...]:
    return _ACTIVE_LEASES.get()


def lock_owned(directory: Path, stack: ExitStack) -> int:
    value = directory.lstat()
    if not stat.S_ISDIR(value.st_mode) or value.st_uid != os.getuid():
        raise ValueError("foreign workspace")
    parent = directory.parent.resolve(strict=True)
    if value.st_dev != parent.stat().st_dev:
        raise ValueError("workspace is a mount point")
    fd = os.open(directory / LEASE, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    handle = stack.enter_context(os.fdopen(fd))
    lease = os.fstat(fd)
    path_lease = (directory / LEASE).lstat()
    if (
        not stat.S_ISREG(lease.st_mode)
        or lease.st_uid != os.getuid()
        or lease.st_nlink != 1
        or (lease.st_dev, lease.st_ino) != (path_lease.st_dev, path_lease.st_ino)
        or lease.st_size > 4096
    ):
        raise ValueError("foreign lease")
    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    if json.load(handle) != [directory.name, value.st_dev, value.st_ino]:
        raise ValueError("lease does not identify this directory")
    return fd


def _contains_mount(directory: Path, device: int) -> bool:
    failed = False

    def mark_failed(_error):
        nonlocal failed
        failed = True

    for current, directories, files in os.walk(directory, followlinks=False, onerror=mark_failed):
        for name in (*directories, *files):
            path = Path(current, name)
            try:
                value = path.lstat()
            except OSError:
                return True
            if not stat.S_ISLNK(value.st_mode) and value.st_dev != device:
                return True
    return failed


def _protected_release_targets(parent: Path) -> set[Path]:
    protected = set()
    for ancestor in (parent, *parent.parents):
        for name in ("current-release", "previous-release", "rollback-release", "static-departures-release"):
            pointer = ancestor / name
            try:
                if pointer.is_symlink():
                    protected.add(pointer.resolve(strict=True))
            except OSError:
                continue
    return protected


def _is_protected_release(directory: Path, targets: set[Path]) -> bool:
    for target in targets:
        if directory == target or directory in target.parents or target in directory.parents:
            return True
    return False


def _owned_descendants(directory: Path):
    for current, directories, _files in os.walk(directory, followlinks=False):
        for name in tuple(directories):
            child = Path(current, name)
            if name.startswith(PREFIXES):
                yield child


def _remove_owned(directory: Path, lease_fd: int) -> bool:
    try:
        original = directory.lstat()
        parent = directory.parent.resolve(strict=True)
        if (
            not stat.S_ISDIR(original.st_mode)
            or original.st_uid != os.getuid()
            or original.st_dev != parent.stat().st_dev
            or directory.parent.name == "releases"
            or _is_protected_release(directory, _protected_release_targets(parent))
            or _contains_mount(directory, original.st_dev)
        ):
            return False
        lease_stat = os.fstat(lease_fd)
        path_stat = (directory / LEASE).lstat()
        if (
            not stat.S_ISREG(lease_stat.st_mode)
            or (lease_stat.st_dev, lease_stat.st_ino) != (path_stat.st_dev, path_stat.st_ino)
            or json.loads((directory / LEASE).read_text(encoding="utf-8"))
            != [directory.name, original.st_dev, original.st_ino]
        ):
            return False
        with ExitStack() as nested_locks:
            for child in _owned_descendants(directory):
                lock_owned(child, nested_locks)
            current = directory.lstat()
            if (current.st_dev, current.st_ino) != (original.st_dev, original.st_ino):
                return False
            if _contains_mount(directory, original.st_dev):
                return False
            shutil.rmtree(directory)
            return True
    except (OSError, ValueError, TypeError):
        return False


def collect(parent: Path) -> None:
    parent = parent.resolve(strict=True)
    parent_device = parent.stat().st_dev
    release_targets = _protected_release_targets(parent)
    for directory in tuple(parent.iterdir()):
        if not directory.name.startswith(PREFIXES):
            continue
        with ExitStack() as locks:
            try:
                directory_stat = directory.lstat()
                if (
                    not stat.S_ISDIR(directory_stat.st_mode)
                    or directory_stat.st_uid != os.getuid()
                    or directory_stat.st_dev != parent_device
                    or directory.parent.resolve(strict=True) != parent
                    or _is_protected_release(directory, release_targets)
                    or directory.parent.name == "releases"
                    or _contains_mount(directory, parent_device)
                ):
                    continue
                lock_owned(directory, locks)
                for child in _owned_descendants(directory):
                    lock_owned(child, locks)
            except (OSError, ValueError):
                continue
            current = directory.lstat()
            if (current.st_dev, current.st_ino) != (directory_stat.st_dev, directory_stat.st_ino):
                continue
            if _contains_mount(directory, parent_device):
                continue
            shutil.rmtree(directory)


@contextmanager
def workspace(parent: Path, prefix: str):
    if prefix not in PREFIXES:
        raise ValueError("workspace prefix is not registered for safe recovery")
    parent = Path(parent).resolve(strict=True)
    collect(parent)
    directory = Path(tempfile.mkdtemp(prefix=prefix, dir=parent))
    value = directory.stat()
    with (directory / LEASE).open("x+") as lease:
        fcntl.flock(lease, fcntl.LOCK_EX)
        json.dump([directory.name, value.st_dev, value.st_ino], lease)
        lease.flush()
        active = current_workspace_fds()
        token = _ACTIVE_LEASES.set((*active, lease.fileno()))
        try:
            yield directory, lease.fileno()
        finally:
            _ACTIVE_LEASES.reset(token)
            if not _remove_owned(directory, lease.fileno()):
                warnings.warn(
                    f"preserving workspace that failed ownership-safe cleanup: {directory}",
                    RuntimeWarning,
                )
