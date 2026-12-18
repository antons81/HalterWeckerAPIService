"""A file digest reusable only while a transaction keeps the file unchanged."""

from __future__ import annotations

import hashlib
import os
import stat
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path


def _identity(value: os.stat_result) -> tuple[int, ...]:
    return (
        value.st_dev, value.st_ino, value.st_size, value.st_mtime_ns,
        value.st_ctime_ns, value.st_nlink,
    )


def _check_database(path: Path) -> os.stat_result:
    value = path.lstat()
    if not stat.S_ISREG(value.st_mode) or value.st_nlink != 1:
        raise ValueError("transaction database must be an independent regular file")
    for suffix in ("-wal", "-shm", "-journal"):
        sidecar = Path(str(path) + suffix)
        if sidecar.exists() or sidecar.is_symlink():
            raise ValueError("transaction database has a SQLite sidecar")
    return value


@dataclass(frozen=True)
class TransactionFileSeal:
    """An in-memory seal for one locked transaction; never persist or share it."""

    path: Path
    identity: tuple[int, ...]
    sha256: str | None

    @classmethod
    def capture(
        cls, path: Path, progress: Callable[[int, int, int, int], None] | None = None,
    ) -> TransactionFileSeal:
        before = _check_database(path)
        digest = hashlib.sha256()
        descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
        with os.fdopen(descriptor, "rb") as stream:
            if _identity(os.fstat(stream.fileno())) != _identity(before):
                raise ValueError("transaction database changed before hashing")
            processed = 0
            while block := stream.read(1024 * 1024):
                digest.update(block)
                processed += len(block)
                if progress is not None:
                    progress(processed, before.st_size, 0, 1)
            if progress is not None:
                progress(processed, before.st_size, 1, 1)
            if _identity(os.fstat(stream.fileno())) != _identity(before):
                raise ValueError("transaction database changed while hashing")
        seal = cls(path.absolute(), _identity(before), digest.hexdigest())
        seal.record(path)
        return seal

    @classmethod
    def capture_identity(cls, path: Path) -> TransactionFileSeal:
        value = _check_database(path)
        seal = cls(path.absolute(), _identity(value), None)
        seal.record(path)
        return seal

    def record(self, path: Path) -> dict[str, object]:
        if path.absolute() != self.path or _identity(_check_database(path)) != self.identity:
            raise ValueError("transaction database seal is no longer valid")
        if self.sha256 is not None:
            return {"sha256": self.sha256, "size": self.identity[2]}
        value = _check_database(path)
        return {
            "fileIdentity": {
                "device": value.st_dev,
                "inode": value.st_ino,
                "size": value.st_size,
                "mtimeNs": value.st_mtime_ns,
                "ctimeNs": value.st_ctime_ns,
                "links": value.st_nlink,
            },
            "size": value.st_size,
        }
