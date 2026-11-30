"""Lease and collect only owned experimental SQLite workspaces."""

import fcntl
import json
import os
import shutil
import stat
import tempfile
from contextlib import ExitStack, contextmanager
from pathlib import Path

PREFIXES = (".phase3-sqlite-", ".phase41-release-")
LEASE = ".incremental-lease"


def lock_owned(directory: Path, stack: ExitStack) -> int:
    value = directory.lstat()
    if not stat.S_ISDIR(value.st_mode) or value.st_uid != os.getuid():
        raise ValueError("foreign workspace")
    fd = os.open(directory / LEASE, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    handle = stack.enter_context(os.fdopen(fd))
    lease = os.fstat(fd)
    if not stat.S_ISREG(lease.st_mode) or lease.st_uid != os.getuid() or lease.st_nlink != 1:
        raise ValueError("foreign lease")
    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    if json.load(handle) != [directory.name, value.st_dev, value.st_ino]:
        raise ValueError("lease does not identify this directory")
    return fd


def collect(parent: Path) -> None:
    for directory in parent.iterdir():
        if not directory.name.startswith(PREFIXES):
            continue
        with ExitStack() as locks:
            try:
                lock_owned(directory, locks)
                for child in directory.iterdir():
                    if child.name.startswith(PREFIXES):
                        lock_owned(child, locks)
            except (OSError, ValueError):
                continue
            shutil.rmtree(directory)


@contextmanager
def workspace(parent: Path, prefix: str):
    collect(parent)
    directory = Path(tempfile.mkdtemp(prefix=prefix, dir=parent))
    value = directory.stat()
    with (directory / LEASE).open("x+") as lease:
        fcntl.flock(lease, fcntl.LOCK_EX)
        json.dump([directory.name, value.st_dev, value.st_ino], lease)
        lease.flush()
        try:
            yield directory, lease.fileno()
        finally:
            shutil.rmtree(directory)
