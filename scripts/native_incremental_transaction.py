"""Journaled, bounded in-place updates for unified SQLite releases."""

from __future__ import annotations

import argparse
import base64
import fcntl
import hashlib
import json
import os
import shutil
import sqlite3
import stat
import sys
import time
import uuid
import zlib
from collections.abc import Callable, Iterator, Sequence
from contextlib import closing, contextmanager
from dataclasses import dataclass
from datetime import date
from pathlib import Path

GIB = 1024**3
MIN_FREE_BYTES = 25 * GIB
RUNTIME_BUFFER_BYTES = 5 * GIB
TRANSACTION_ROOT = ".native-incremental-transactions"
LOCK_NAME = ".native-incremental-update.lock"
HEAD_KEY = "nativeIncrementalHead"
MARKER_PREFIX = "nativeIncrementalOperation:"
JOURNAL_VERSION = 1
BLOCKING_READER_STATES = frozenset({"PUBLISHING", "RESEALING", "ROLLING_BACK", "RECOVERY_REQUIRED"})
UNDO_CHUNK_BYTES = 1024 * 1024
UNDO_GUARD_INTERVAL = 128
UNDO_FORMAT = "zlib-chunks-v1"


class NativeTransactionError(RuntimeError):
    """The native update could not be proven safe or recovered."""


@dataclass(frozen=True)
class SQLMutation:
    """One reversible, data-only SQLite mutation."""

    forward: str
    parameters: tuple[object, ...]
    reverse: str
    reverse_parameters: tuple[object, ...]


@dataclass(frozen=True)
class ArtifactReplacement:
    """A staged file that replaces one file inside the unpublished candidate."""

    source: Path
    target_relative_path: str


def _fsync_directory(path: Path) -> None:
    descriptor = os.open(path, os.O_RDONLY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def _remove_owned_transaction(directory: Path, root: Path) -> None:
    value = directory.lstat()
    parent = directory.parent.resolve(strict=True)
    if (
        not stat.S_ISDIR(value.st_mode)
        or value.st_uid != os.getuid()
        or value.st_dev != root.stat().st_dev
        or parent != root / TRANSACTION_ROOT
        or directory.is_symlink()
    ):
        raise NativeTransactionError(
            "refusing to remove an unowned transaction directory"
        )
    pending = [directory]
    while pending:
        current = pending.pop()
        for child in current.iterdir():
            item = child.lstat()
            if stat.S_ISLNK(item.st_mode) or item.st_dev != value.st_dev:
                raise NativeTransactionError(
                    "refusing to remove a symlink or mount from transaction data"
                )
            if stat.S_ISDIR(item.st_mode):
                pending.append(child)
            elif (
                not stat.S_ISREG(item.st_mode)
                or item.st_nlink != 1
                or item.st_uid != os.getuid()
            ):
                raise NativeTransactionError(
                    "refusing to remove an unowned transaction file"
                )
    shutil.rmtree(directory)
    _fsync_directory(parent)


def _owner_path(directory: Path) -> Path:
    return directory / "owner.json"


def _read_owner(directory: Path) -> dict[str, object]:
    try:
        payload = json.loads(_owner_path(directory).read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as error:
        raise NativeTransactionError(
            "transaction ownership marker is unreadable"
        ) from error
    if not isinstance(payload, dict) or payload.get("operationID") != directory.name:
        raise NativeTransactionError(
            "transaction ownership marker does not identify this directory"
        )
    return payload


def _atomic_json(path: Path, payload: dict[str, object]) -> None:
    temporary = path.with_name(f".{path.name}.{uuid.uuid4().hex}.tmp")
    descriptor = os.open(temporary, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8") as stream:
            descriptor = -1
            json.dump(payload, stream, sort_keys=True, separators=(",", ":"))
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
        _fsync_directory(path.parent)
    finally:
        if descriptor >= 0:
            os.close(descriptor)
        temporary.unlink(missing_ok=True)


def _sha256(path: Path) -> tuple[str, int]:
    digest = hashlib.sha256()
    size = 0
    with path.open("rb") as stream:
        while block := stream.read(1024 * 1024):
            digest.update(block)
            size += len(block)
    return digest.hexdigest(), size


def _allocated_bytes(path: Path) -> int:
    value = path.stat()
    return value.st_blocks * 512


def _transaction_tree_allocated_bytes(path: Path) -> int:
    if not path.exists():
        return 0
    if path.is_symlink() or not path.is_dir():
        raise NativeTransactionError(
            "native transaction root contains an unsafe object"
        )
    device = path.stat().st_dev
    seen: set[tuple[int, int]] = set()
    total = 0
    for current, directories, files in os.walk(path, followlinks=False):
        for name in (*directories, *files):
            child = Path(current, name)
            value = child.lstat()
            if stat.S_ISLNK(value.st_mode) or value.st_dev != device:
                raise NativeTransactionError(
                    "native transaction data contains a symlink or mount"
                )
            if stat.S_ISDIR(value.st_mode):
                continue
            if not stat.S_ISREG(value.st_mode):
                raise NativeTransactionError(
                    "native transaction data contains a special file"
                )
            identity = (value.st_dev, value.st_ino)
            if identity not in seen:
                seen.add(identity)
                total += value.st_blocks * 512
    return total


def _encode_value(value: object) -> object:
    if value is None or type(value) in (str, int, float):
        return value
    if isinstance(value, bytes):
        return {"bytesBase64": base64.b64encode(value).decode("ascii")}
    raise NativeTransactionError(
        f"unsupported SQL parameter type: {type(value).__name__}"
    )


def _decode_value(value: object) -> object:
    if isinstance(value, dict) and set(value) == {"bytesBase64"}:
        try:
            return base64.b64decode(value["bytesBase64"], validate=True)
        except (ValueError, TypeError) as error:
            raise NativeTransactionError(
                "transaction journal contains invalid binary SQL data"
            ) from error
    return value


def _mutation_payload(mutation: SQLMutation) -> dict[str, object]:
    for statement in (mutation.forward, mutation.reverse):
        token = (
            statement.lstrip().split(None, 1)[0].upper() if statement.strip() else ""
        )
        if token not in {"INSERT", "UPDATE", "DELETE"}:
            raise NativeTransactionError(
                "native updates accept only reversible INSERT, UPDATE, or DELETE statements"
            )
    return {
        "forward": mutation.forward,
        "parameters": [_encode_value(value) for value in mutation.parameters],
        "reverse": mutation.reverse,
        "reverseParameters": [
            _encode_value(value) for value in mutation.reverse_parameters
        ],
    }


def _mutation_from_payload(payload: dict[str, object]) -> SQLMutation:
    return SQLMutation(
        str(payload["forward"]),
        tuple(_decode_value(value) for value in payload["parameters"]),
        str(payload["reverse"]),
        tuple(_decode_value(value) for value in payload["reverseParameters"]),
    )


def _lock_file(root: Path, *, shared: bool, nonblocking: bool = True) -> int:
    path = root / LOCK_NAME
    flags = os.O_RDONLY if shared else os.O_CREAT | os.O_RDWR
    flags |= getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0)
    try:
        descriptor = os.open(path, flags, 0o660)
    except OSError as error:
        raise NativeTransactionError(
            f"shared update lock is unavailable: {path.name}"
        ) from error
    try:
        value = os.fstat(descriptor)
        if not stat.S_ISREG(value.st_mode) or value.st_nlink != 1:
            raise NativeTransactionError(
                "shared update lock must be a singly linked regular file"
            )
        operation = fcntl.LOCK_SH if shared else fcntl.LOCK_EX
        if nonblocking:
            operation |= fcntl.LOCK_NB
        try:
            fcntl.flock(descriptor, operation)
        except BlockingIOError as error:
            raise NativeTransactionError(
                "an active reader or writer holds the shared update lock"
            ) from error
        return descriptor
    except BaseException:
        os.close(descriptor)
        raise


@contextmanager
def reader_lease(data_root: Path | str) -> Iterator[None]:
    """Fence one consumer read against a native writer using the same lock file."""

    root = Path(data_root).resolve(strict=True)
    descriptor = _lock_file(root, shared=True)
    try:
        transaction_root = root / TRANSACTION_ROOT
        if transaction_root.exists():
            if transaction_root.is_symlink() or not transaction_root.is_dir():
                raise NativeTransactionError("native transaction root is unsafe")
            for directory in transaction_root.iterdir():
                if directory.is_symlink() or not directory.is_dir():
                    raise NativeTransactionError(
                        "unexpected object in native transaction root"
                    )
                journal_path = directory / "journal.json"
                if not journal_path.is_file():
                    owner = _read_owner(directory)
                    if owner.get("phase") == "INITIALIZING":
                        continue
                    raise NativeTransactionError(
                        "pending native transaction requires recovery"
                    )
                journal = _read_journal(directory)
                if journal.get("state") in BLOCKING_READER_STATES:
                    raise NativeTransactionError(
                        "pending native transaction requires recovery"
                    )
        yield
    finally:
        fcntl.flock(descriptor, fcntl.LOCK_UN)
        os.close(descriptor)


@contextmanager
def _writer_lease(root: Path) -> Iterator[None]:
    descriptor = _lock_file(root, shared=False)
    try:
        yield
    finally:
        fcntl.flock(descriptor, fcntl.LOCK_UN)
        os.close(descriptor)


@contextmanager
def _exclusive_operation(root: Path) -> Iterator[None]:
    """Share the pipeline-wide locks before taking the reader/writer gate."""

    try:
        from scripts.disk_budget import operation_context
    except ImportError as error:
        raise NativeTransactionError(
            "shared pipeline lock implementation is unavailable"
        ) from error
    with operation_context(root, minimum_gib=25), _writer_lease(root):
        yield


def _assert_candidate(
    data_root: Path,
    candidate: Path,
    database: Path,
    *,
    allow_recovery_journal: bool = False,
    allow_active: bool = False,
) -> None:
    root = data_root.resolve(strict=True)
    release_root = root / "releases"
    if not release_root.is_dir() or release_root.is_symlink():
        raise NativeTransactionError("release root is missing or unsafe")
    candidate_value = candidate.lstat()
    if (
        not stat.S_ISDIR(candidate_value.st_mode)
        or candidate_value.st_dev != root.stat().st_dev
    ):
        raise NativeTransactionError(
            "release target must be a real directory on the data filesystem"
        )
    resolved = candidate.resolve(strict=True)
    if release_root.resolve(strict=True) not in resolved.parents:
        raise NativeTransactionError("native updates are limited to release candidates")
    selected_pointers = []
    for name in (
        "current-release",
        "previous-release",
        "rollback",
        "rollback-release",
        "current",
    ):
        pointer = root / name
        if pointer.is_symlink():
            try:
                if pointer.resolve(strict=True) == resolved:
                    selected_pointers.append(name)
            except FileNotFoundError:
                continue
    if allow_active:
        active_pointer = root / "current-release"
        if (
            not active_pointer.is_symlink()
            or active_pointer.resolve(strict=True) != resolved
            or selected_pointers != ["current-release"]
        ):
            raise NativeTransactionError(
                "in-place update target is not the exclusively selected active release"
            )
    elif selected_pointers:
        raise NativeTransactionError(
            "refusing to mutate a published or rollback release"
        )
    if database != resolved / "departures.sqlite":
        raise NativeTransactionError(
            "release database path must be departures.sqlite inside the release"
        )
    value = database.lstat()
    if (
        not stat.S_ISREG(value.st_mode)
        or value.st_nlink != 1
        or value.st_dev != candidate_value.st_dev
    ):
        raise NativeTransactionError(
            "candidate SQLite must be an independent regular file with one link"
        )
    if value.st_size < 100:
        raise NativeTransactionError("candidate SQLite is empty or incomplete")
    for suffix in ("-wal", "-shm", "-journal"):
        sidecar = database.with_name(database.name + suffix)
        if sidecar.exists() or sidecar.is_symlink():
            if not (allow_recovery_journal and suffix == "-journal"):
                raise NativeTransactionError(
                    "candidate SQLite has a pre-existing sidecar"
                )
            sidecar_stat = sidecar.lstat()
            if (
                not stat.S_ISREG(sidecar_stat.st_mode)
                or sidecar_stat.st_nlink != 1
                or sidecar_stat.st_dev != value.st_dev
            ):
                raise NativeTransactionError(
                    "SQLite recovery journal is not a safe same-filesystem file"
                )
    with database.open("rb") as stream:
        if stream.read(16) != b"SQLite format 3\x00":
            raise NativeTransactionError("candidate is not a SQLite database")


def _assert_active_baseline(
    root: Path,
    release: Path,
    database: Path,
    evidence: dict[str, object] | None,
) -> None:
    if evidence is None:
        return
    pointer = root / "current-release"
    try:
        selected = pointer.resolve(strict=True)
    except OSError as error:
        raise NativeTransactionError("active release pointer is unavailable") from error
    if not pointer.is_symlink() or selected != release:
        raise NativeTransactionError("active release changed before native update")
    expected_identity = evidence.get("databaseIdentity")
    if not isinstance(expected_identity, list) or len(expected_identity) != 5:
        raise NativeTransactionError("active database identity evidence is malformed")
    current = database.stat()
    identity = [
        current.st_dev, current.st_ino, current.st_size,
        current.st_mtime_ns, current.st_ctime_ns,
    ]
    if identity != expected_identity:
        raise NativeTransactionError("active database changed after incremental planning")
    expected_metadata = evidence.get("releaseMetadata")
    metadata_path = release / "release-metadata.json"
    if not isinstance(expected_metadata, dict) or _sha256(metadata_path) != (
        expected_metadata.get("sha256"), expected_metadata.get("size")
    ):
        raise NativeTransactionError("active release metadata changed after incremental planning")
    freshness = evidence.get("legacyFreshness")
    if freshness is not None:
        path = release / "gtfs-artifacts.json"
        if (not isinstance(freshness, dict) or path.is_symlink() or not path.is_file()
                or _sha256(path) != (freshness.get("sha256"), freshness.get("size"))):
            raise NativeTransactionError("active freshness changed after incremental planning")


def _safe_relative_path(raw: str) -> Path:
    path = Path(raw)
    if (
        path.is_absolute()
        or not path.parts
        or any(part in {"", ".", ".."} for part in path.parts)
    ):
        raise NativeTransactionError(
            "artifact target must be a safe candidate-relative path"
        )
    return path


def _candidate_file(candidate: Path, raw_relative: str) -> Path:
    relative = _safe_relative_path(raw_relative)
    target = candidate / relative
    resolved_parent = target.parent.resolve(strict=True)
    if resolved_parent != candidate and candidate not in resolved_parent.parents:
        raise NativeTransactionError("artifact target escapes the candidate")
    current = candidate
    for part in relative.parts[:-1]:
        current = current / part
        value = current.lstat()
        if not stat.S_ISDIR(value.st_mode) or value.st_dev != candidate.stat().st_dev:
            raise NativeTransactionError(
                "artifact target parent is not a real candidate directory"
            )
    if target.exists() or target.is_symlink():
        value = target.lstat()
        if not stat.S_ISREG(value.st_mode) or value.st_nlink != 1:
            raise NativeTransactionError(
                "artifact target is not an independent regular file"
            )
    return target


def _write_journal(directory: Path, payload: dict[str, object]) -> None:
    _atomic_json(directory / "journal.json", payload)


def _read_journal(directory: Path) -> dict[str, object]:
    path = directory / "journal.json"
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as error:
        raise NativeTransactionError("transaction journal is unreadable") from error
    if not isinstance(payload, dict) or payload.get("schemaVersion") != JOURNAL_VERSION:
        raise NativeTransactionError("transaction journal schema is unsupported")
    operation_id = str(payload.get("operationID") or "")
    if (
        operation_id != directory.name
        or payload.get("markerKey") != MARKER_PREFIX + operation_id
        or payload.get("state")
        not in {
            "PREPARING",
            "PREPARED",
            "PUBLISHING",
            "RESEALING",
            "COMMITTED",
            "ROLLING_BACK",
            "ROLLED_BACK",
            "RECOVERY_REQUIRED",
        }
        or not isinstance(payload.get("mutations"), list)
        or not isinstance(payload.get("artifacts"), list)
        or not isinstance(payload.get("databasePath"), str)
        or payload.get("targetMode", "candidate") not in {"candidate", "active"}
    ):
        raise NativeTransactionError("transaction journal fields are invalid")
    for mutation in payload["mutations"]:
        if not isinstance(mutation, dict):
            raise NativeTransactionError(
                "transaction journal contains an invalid SQL mutation"
            )
        normalized = _mutation_from_payload(mutation)
        _mutation_payload(normalized)
    for entry in payload["artifacts"]:
        if not isinstance(entry, dict):
            raise NativeTransactionError(
                "transaction journal contains an invalid artifact entry"
            )
        _safe_relative_path(str(entry.get("relativePath") or ""))
        staged = _safe_relative_path(str(entry.get("stagedPath") or ""))
        backup = _safe_relative_path(str(entry.get("backupPath") or ""))
        if staged.parts[0] != "staged" or backup.parts[0] != "backup":
            raise NativeTransactionError(
                "transaction journal artifact storage path is invalid"
            )
        if not isinstance(entry.get("newSHA256"), str) or not isinstance(
            entry.get("originalExists"), bool
        ):
            raise NativeTransactionError(
                "transaction journal artifact evidence is incomplete"
            )
    return payload


def _metadata_value(connection: sqlite3.Connection, key: str) -> str | None:
    try:
        row = connection.execute(
            "SELECT value FROM metadata WHERE key=?", (key,)
        ).fetchone()
    except sqlite3.Error as error:
        raise NativeTransactionError(
            "unified SQLite metadata table is unavailable"
        ) from error
    return None if row is None else str(row[0])


def _validate_release_binding(connection: sqlite3.Connection, candidate: Path) -> None:
    if _metadata_value(connection, "releaseID") != candidate.name:
        raise NativeTransactionError(
            "SQLite releaseID does not match its release directory"
        )


def _set_metadata(connection: sqlite3.Connection, key: str, value: str | None) -> None:
    if value is None:
        connection.execute("DELETE FROM metadata WHERE key=?", (key,))
    else:
        connection.execute(
            "INSERT INTO metadata(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (key, value),
        )


def _shared_staging_limit() -> int:
    # Reader-only containers need no disk-budget module.
    from scripts.disk_budget import MAX_INCREMENTAL_ADDITIONAL_BYTES
    return MAX_INCREMENTAL_ADDITIONAL_BYTES


def _guard_free_space(
    root: Path,
    maximum_additional_bytes: int,
    minimum_free_bytes: int,
    *,
    retained_journal_bytes: int = 0,
    maximum_staging_bytes: int | None = None,
) -> None:
    if maximum_staging_bytes is None:
        maximum_staging_bytes = _shared_staging_limit()
    fs = os.statvfs(root)
    available = fs.f_bavail * fs.f_frsize
    if available < minimum_free_bytes + RUNTIME_BUFFER_BYTES:
        raise NativeTransactionError(
            "free-space reserve and runtime safety buffer are not available"
        )
    if retained_journal_bytes + maximum_additional_bytes > maximum_staging_bytes:
        raise NativeTransactionError(
            f"native staging exceeds the remaining shared disk budget: "
            f"allocated={retained_journal_bytes} requested={maximum_additional_bytes} limit={maximum_staging_bytes}"
        )
    if maximum_additional_bytes > max(
        0, available - minimum_free_bytes - RUNTIME_BUFFER_BYTES
    ):
        raise NativeTransactionError(
            "native operation exceeds the effective disk budget"
        )


def _copy_staged_artifacts(
    transaction_dir: Path,
    candidate: Path,
    replacements: Sequence[ArtifactReplacement],
    *,
    estimated_journal_bytes: int,
    minimum_free_bytes: int,
    retained_journal_bytes: int,
    index_offset: int = 0,
    maximum_staging_bytes: int | None = None,
    skip_unchanged: bool = True,
) -> list[dict[str, object]]:
    if estimated_journal_bytes < 0:
        raise NativeTransactionError("estimated SQLite journal size cannot be negative")
    staged_root = transaction_dir / "staged"
    backup_root = transaction_dir / "backup"
    staged_root.mkdir(exist_ok=True)
    backup_root.mkdir(exist_ok=True)
    entries = []
    allocated = retained_journal_bytes
    seen_targets: set[str] = set()
    for index, replacement in enumerate(replacements, start=index_offset):
        source = Path(replacement.source)
        source_stat = source.lstat()
        if not stat.S_ISREG(source_stat.st_mode) or source_stat.st_nlink < 1:
            raise NativeTransactionError(
                "staged artifact source must be a regular file"
            )
        relative = _safe_relative_path(replacement.target_relative_path)
        relative_text = relative.as_posix()
        if relative_text in seen_targets or relative_text.startswith("departures.sqlite"):
            raise NativeTransactionError("duplicate or forbidden artifact target")
        seen_targets.add(relative_text)
        target = _candidate_file(candidate, relative_text)
        if not target.parent.is_dir() or target.parent.is_symlink():
            raise NativeTransactionError(
                "artifact target parent must already exist and be a real directory"
            )
        if target.exists() or target.is_symlink():
            target_stat = target.lstat()
            if not stat.S_ISREG(target_stat.st_mode) or target_stat.st_nlink != 1:
                raise NativeTransactionError(
                    "existing artifact must be a singly linked regular file"
                )
            old_sha, old_size = _sha256(target)
        else:
            old_sha, old_size = None, 0
        staged = staged_root / f"{index:04d}.bin"
        unchanged = bool(skip_unchanged and old_sha is not None and old_size == source_stat.st_size
                         and _sha256(source)[0] == old_sha)
        digest = hashlib.sha256()
        size = 0
        if unchanged:
            size = source_stat.st_size
            new_sha = old_sha
        else:
            _guard_free_space(candidate, estimated_journal_bytes + source_stat.st_size, minimum_free_bytes,
                              retained_journal_bytes=allocated, maximum_staging_bytes=maximum_staging_bytes)
            with source.open("rb") as reader, staged.open("xb") as writer:
                while block := reader.read(1024 * 1024):
                    _guard_free_space(candidate, estimated_journal_bytes + len(block), minimum_free_bytes,
                                      retained_journal_bytes=allocated + size,
                                      maximum_staging_bytes=maximum_staging_bytes)
                    writer.write(block)
                    digest.update(block)
                    size += len(block)
                    if size > source_stat.st_size:
                        raise NativeTransactionError("artifact source changed while staging")
                writer.flush()
                os.fsync(writer.fileno())
            new_sha = digest.hexdigest()
            allocated += _allocated_bytes(staged)
        source_after = source.stat()
        if size != source_stat.st_size or (
            source_stat.st_dev, source_stat.st_ino, source_stat.st_size,
            source_stat.st_mtime_ns, source_stat.st_ctime_ns,
        ) != (
            source_after.st_dev, source_after.st_ino, source_after.st_size,
            source_after.st_mtime_ns, source_after.st_ctime_ns,
        ):
            raise NativeTransactionError("artifact source changed while staging")
        _guard_free_space(candidate, estimated_journal_bytes, minimum_free_bytes,
                          retained_journal_bytes=allocated, maximum_staging_bytes=maximum_staging_bytes)
        backup = backup_root / f"{index:04d}.bin"
        entries.append(
            {
                "relativePath": relative_text,
                "stagedPath": str(staged.relative_to(transaction_dir)),
                "backupPath": str(backup.relative_to(transaction_dir)),
                "oldSHA256": old_sha,
                "oldSize": old_size,
                "newSHA256": new_sha,
                "newSize": size,
                "unchanged": unchanged,
                "originalExists": old_sha is not None,
                "published": False,
            }
        )
    _guard_free_space(
        candidate,
        estimated_journal_bytes,
        minimum_free_bytes,
        retained_journal_bytes=allocated,
        maximum_staging_bytes=maximum_staging_bytes,
    )
    return entries


def _publish_artifacts(
    candidate: Path, transaction_dir: Path, journal: dict[str, object]
) -> None:
    for entry in journal["artifacts"]:
        target = _candidate_file(candidate, str(entry["relativePath"]))
        staged_relative = _safe_relative_path(str(entry["stagedPath"]))
        backup_relative = _safe_relative_path(str(entry["backupPath"]))
        if staged_relative.parts[0] != "staged" or backup_relative.parts[0] != "backup":
            raise NativeTransactionError(
                "journal artifact paths escaped transaction storage"
            )
        staged = transaction_dir / staged_relative
        backup = transaction_dir / backup_relative
        if target.exists() and _sha256(target)[0] == entry["newSHA256"]:
            entry["published"] = True
            _write_journal(transaction_dir, journal)
            continue
        if entry.get("unchanged"):
            raise NativeTransactionError("unchanged artifact no longer matches before publication")
        if entry["originalExists"] and not backup.exists() and target.exists():
            if _sha256(target)[0] != entry["oldSHA256"]:
                raise NativeTransactionError(
                    "artifact changed before native publication"
                )
            os.replace(target, backup)
            _fsync_directory(target.parent)
            _fsync_directory(backup.parent)
        if not staged.is_file():
            raise NativeTransactionError(
                "staged artifact is missing during publication recovery"
            )
        os.replace(staged, target)
        _fsync_directory(target.parent)
        entry["published"] = True
        _write_journal(transaction_dir, journal)


def _replace_journal_artifact(
    journal: dict[str, object],
    entries: list[dict[str, object]],
) -> None:
    """Keep one rollback record per path while allowing a final reseal pass."""
    if len(entries) != 1:
        raise NativeTransactionError("reseal must produce exactly one artifact entry")
    replacement = entries[0]
    target = replacement["relativePath"]
    existing_index = next(
        (index for index, entry in enumerate(journal["artifacts"])
         if entry["relativePath"] == target),
        None,
    )
    if existing_index is None:
        journal["artifacts"].append(replacement)
        return

    original = journal["artifacts"][existing_index]
    replacement["oldSHA256"] = original["oldSHA256"]
    replacement["oldSize"] = original["oldSize"]
    replacement["originalExists"] = original["originalExists"]
    replacement["backupPath"] = original["backupPath"]
    journal["artifacts"][existing_index] = replacement


def _restore_artifacts(
    candidate: Path, transaction_dir: Path, journal: dict[str, object]
) -> None:
    for entry in reversed(journal["artifacts"]):
        target = _candidate_file(candidate, str(entry["relativePath"]))
        backup_relative = _safe_relative_path(str(entry["backupPath"]))
        if backup_relative.parts[0] != "backup":
            raise NativeTransactionError(
                "journal backup path escaped transaction storage"
            )
        backup = transaction_dir / backup_relative
        if entry["originalExists"]:
            if backup.exists():
                if target.exists():
                    if _sha256(target)[0] not in {
                        entry["newSHA256"],
                        entry["oldSHA256"],
                    }:
                        raise NativeTransactionError("artifact changed during rollback")
                    if _sha256(target)[0] == entry["oldSHA256"]:
                        backup.unlink()
                        continue
                    target.unlink()
                os.replace(backup, target)
                _fsync_directory(target.parent)
            elif not target.exists() or _sha256(target)[0] != entry["oldSHA256"]:
                raise NativeTransactionError(
                    "old artifact backup is missing during rollback"
                )
        elif target.exists():
            if _sha256(target)[0] != entry["newSHA256"]:
                raise NativeTransactionError("new artifact changed during rollback")
            target.unlink()
            _fsync_directory(target.parent)


def _json_bytes(payload: dict[str, object]) -> bytes:
    return (json.dumps(payload, ensure_ascii=False, sort_keys=True, indent=2) + "\n").encode("utf-8")


def _reseal_scoped_sources(incremental, updates, freshness, window):
    """Store the accepted source checksum and calendar window after a scoped commit."""
    sources = incremental.get("sources")
    verified = freshness.get("verifiedSources")
    if not isinstance(sources, dict) or not isinstance(verified, dict):
        raise NativeTransactionError("scoped source evidence is incomplete")
    for provider, update in updates.items():
        source = sources.get(provider)
        incoming = verified.get(provider)
        if not isinstance(update, dict) or not isinstance(source, dict) or not isinstance(incoming, dict):
            raise NativeTransactionError("scoped source evidence is malformed")
        sha = update.get("inputSHA256")
        calendar = incoming.get("calendarEvidence")
        if (source.get("sha256") != update.get("previousSHA256") or not isinstance(sha, str)
                or incoming.get("sha256") != sha or incoming.get("validation") != "passed"
                or not isinstance(calendar, dict) or calendar.get("rawSHA256") != sha):
            raise NativeTransactionError(f"{provider}: scoped input evidence does not match")
        if calendar.get("complete") is not True:
            raise NativeTransactionError(f"{provider}: scoped calendar coverage is incomplete")
        previous_components = {key: value.get("sha256") for key, value in source.get("components", {}).items()}
        incoming_components = incoming.get("components", {})
        if not isinstance(incoming_components, dict) or any(
            not isinstance(value, dict) or value.get("status") != "verified"
            or not isinstance(value.get("sha256"), str) for value in incoming_components.values()
        ):
            raise NativeTransactionError(f"{provider}: scoped component provenance is invalid")
        current_components = {key: value["sha256"] for key, value in incoming_components.items()}
        if (previous_components != update.get("previousComponents", {})
                or current_components != update.get("inputComponents", {})):
            raise NativeTransactionError(f"{provider}: scoped component checksums differ from the writer inputs")
        source["components"] = incoming_components
        for key in ("etag", "lastModified", "httpStatus"):
            source.pop(key, None)
        source["sha256"] = sha
        source["status"] = "verified"
        source["calendarEvidence"] = calendar
        source["publishedServiceDates"] = list(calendar.get("serviceDates", []))
        source["publishedWindow"] = window
        source.pop("semanticFingerprints", None)
        source.pop("scopedOperationEvidence", None)
        source.pop("scopedInputEvidence", None)
        source.pop("calendarOnlyEvidence", None)
        source.pop("operations", None)
        if isinstance(incoming.get("dependencies"), dict):
            source["dependencies"] = incoming["dependencies"]
            source["configurationFingerprint"] = incoming.get("configurationFingerprint")


def _reseal_artifact_sources(incremental, updates, release: Path) -> None:
    """Record newly published artifact inputs and outputs in the active baseline."""
    from scripts.artifact_only_operations import output_inventory
    from scripts.artifact_reuse_evidence import generator_receipt

    sources = incremental.get("sources")
    if not isinstance(sources, dict) or not isinstance(updates, dict):
        raise NativeTransactionError("artifact source evidence is incomplete")
    for source_id, update in updates.items():
        source = sources.get(source_id)
        record = update.get("sourceRecord") if isinstance(update, dict) else None
        adapter = update.get("adapter") if isinstance(update, dict) else None
        input_sha = update.get("inputSHA256") if isinstance(update, dict) else None
        dependency_sha = update.get("dependencySHA256") if isinstance(update, dict) else None
        paths = update.get("outputPaths") if isinstance(update, dict) else None
        if (not isinstance(source, dict) or not isinstance(record, dict)
                or not isinstance(adapter, str) or not isinstance(input_sha, str)
                or not isinstance(dependency_sha, str) or not isinstance(paths, list)
                or any(not isinstance(path, str) or not path.startswith("stop-data/") for path in paths)):
            raise NativeTransactionError(f"{source_id}: artifact reseal evidence is malformed")
        if record.get("sha256") != input_sha or record.get("artifactDependencies") != dependency_sha:
            raise NativeTransactionError(f"{source_id}: artifact input evidence differs from planning")
        receipt = generator_receipt(release, source_id)
        if receipt.get("sha256") != input_sha:
            raise NativeTransactionError(f"{source_id}: published artifact receipt checksum differs")
        relative_paths = [Path(path).relative_to("stop-data").as_posix() for path in paths]
        try:
            outputs = output_inventory(release / "stop-data", relative_paths)
        except (OSError, ValueError, KeyError, TypeError) as error:
            raise NativeTransactionError(f"{source_id}: rebuilt artifact outputs are invalid") from error
        published = dict(source.get("publishedOutputEvidence", {}))
        published.update({
            "seal": "stop-data",
            "generatorInputSHA256": input_sha,
            "artifactEvidenceVerified": True,
            "artifactReuseVerified": True,
            "artifactEvidence": {
                "schemaVersion": 1,
                "adapter": adapter,
                "dependencySHA256": dependency_sha,
                "inputSHA256": input_sha,
                "outputs": outputs,
                "calendarEvidence": record.get("calendarEvidence"),
            },
        })
        for key in ("calendarSemantics", "scheduleFingerprint"):
            if key in record:
                published[key] = record[key]
        for key in (
            "sha256", "size", "status", "dependencies", "configurationFingerprint",
            "semanticFingerprints", "calendarEvidence", "publishedWindow",
            "publishedServiceDates", "artifactAdapter", "artifactDependencies",
            "sourceRole", "timezone", "namespace", "artifactGroup",
            "rawArtifactSHA256", "rawArtifactSize", "calendarSemantics", "scheduleFingerprint",
        ):
            if key in record:
                source[key] = record[key]
            elif key in {"calendarEvidence", "publishedWindow", "publishedServiceDates"}:
                source.pop(key, None)
        if "requiredWindow" in record:
            source["publishedWindow"] = record["requiredWindow"]
        if "coverage" in record:
            source["coverage"] = record["coverage"]
        if source_id == "rnv":
            dependency = receipt.get("rnvDependencyEvidence")
            if not isinstance(dependency, dict):
                raise NativeTransactionError("RNV dependency receipt is incomplete")
            published["rnvDependencyEvidence"] = dependency
            published["rnvDependencyFingerprint"] = dependency.get("fingerprint")
            published["rnvBkgMunicipalitySHA256"] = dependency.get("bkgMunicipalitySHA256")
            published["rnvGatewayURLSHA256"] = dependency.get("gatewayURLSHA256")
        source["publishedOutputEvidence"] = published


def _assert_legacy_release_contract(release: Path) -> None:
    """Accept a committed full release using its ordinary published metadata."""
    from scripts.release_state import read_state

    manifest = release / "release.json"
    if manifest.exists() or manifest.is_symlink():
        raise NativeTransactionError("legacy release unexpectedly has a release manifest")
    metadata_path = release / "release-metadata.json"
    if metadata_path.is_symlink() or not metadata_path.is_file():
        raise NativeTransactionError("legacy committed release metadata is unavailable")
    metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
    provenance = metadata.get("sourceArtifacts")
    if (metadata.get("releaseID") != release.name or not isinstance(provenance, dict)
            or not any(
                isinstance(item, dict)
                and isinstance(item.get("sha256"), str)
                and len(item["sha256"]) == 64
                and all(character in "0123456789abcdef" for character in item["sha256"].lower())
                for item in provenance.values()
            )):
        raise NativeTransactionError("legacy committed release provenance is incomplete")

    state = read_state(release, release.name)
    integrity = state.get("candidateIntegrity")
    files = integrity.get("files") if isinstance(integrity, dict) else None
    if (state.get("completedStage") != "commit" or not isinstance(files, dict)
            or not isinstance(files.get("departures.sqlite"), dict)
            or not isinstance(files.get("stop-data"), dict)):
        raise NativeTransactionError("legacy committed release checkpoint is incomplete")

    database = release / "departures.sqlite"
    try:
        with closing(sqlite3.connect(database.as_uri() + "?mode=ro", uri=True)) as connection:
            metadata_rows = dict(connection.execute("SELECT key, value FROM metadata"))
            ownership = connection.execute(
                "SELECT value FROM ownership_metadata WHERE key='schemaVersion'"
            ).fetchone()
            from scripts.static_departures_ownership import (
                OWNERSHIP_SCHEMA_VERSION,
                has_ownership_schema,
            )

            ownership_schema = has_ownership_schema(connection)
    except sqlite3.Error as error:
        raise NativeTransactionError("legacy committed release SQLite is unavailable") from error
    if (metadata_rows.get("releaseID") != release.name or not ownership_schema
            or ownership != (OWNERSHIP_SCHEMA_VERSION,)):
        raise NativeTransactionError("legacy committed release SQLite contract is incomplete")


def _reseal_active_release(
    root: Path,
    release: Path,
    transaction_dir: Path,
    journal: dict[str, object],
    *,
    minimum_free_bytes: int,
    fault_hook: Callable[[str], None] | None,
) -> None:
    """Refresh derived release seals through journaled atomic replacements."""
    from scripts.release_state import (
        STATE_FILE_NAME,
        _validate_integrity_tree,
        _verify_candidate_integrity,
        read_state,
    )
    from scripts.artifact_reuse_evidence import verify_output_seals
    from scripts.validate_release_consistency import validate_release
    from scripts.transaction_file_seal import TransactionFileSeal
    from scripts.pipeline_observability import OperationMonitor

    database = release / "departures.sqlite"
    with OperationMonitor("native-database-identity", release_id=release.name):
        database_seal = TransactionFileSeal.capture_identity(database)
    database_record = database_seal.record(database)
    database_size = database_record["size"]
    reseal = journal.get("resealEvidence", {})
    if not isinstance(reseal, dict):
        raise NativeTransactionError("active release reseal evidence is invalid")
    legacy = reseal.get("legacyCommittedRelease") is True
    if legacy:
        _assert_legacy_release_contract(release)
    scoped_sources = reseal.get("scopedSources", {})
    if not isinstance(scoped_sources, dict):
        raise NativeTransactionError("scoped source evidence is invalid")
    artifact_sources = reseal.get("artifactSources", {})
    if not isinstance(artifact_sources, dict):
        raise NativeTransactionError("artifact source evidence is invalid")
    freshness_record = None
    freshness = None
    if scoped_sources or artifact_sources:
        freshness_path = release / "gtfs-artifacts.json"
        if freshness_path.is_symlink() or not freshness_path.is_file():
            raise NativeTransactionError("scoped freshness manifest is unavailable")
        freshness_sha, freshness_size = _sha256(freshness_path)
        if freshness_sha != reseal.get("freshnessSHA256"):
            raise NativeTransactionError("scoped freshness manifest checksum differs")
        freshness_record = {"sha256": freshness_sha, "size": freshness_size}
        freshness = json.loads(freshness_path.read_text(encoding="utf-8"))
        if not isinstance(freshness, dict):
            raise NativeTransactionError("scoped freshness manifest is invalid")
    dynamic_root = transaction_dir / "reseal-input"
    dynamic_root.mkdir(exist_ok=True)

    def publish_json(relative_path: str, payload: dict[str, object], stage_name: str) -> None:
        source = dynamic_root / f"{len(journal['artifacts']):04d}.json"
        with source.open("xb") as stream:
            stream.write(_json_bytes(payload))
            stream.flush()
            os.fsync(stream.fileno())
        # Old artifacts moved into backup already occupied filesystem blocks
        # before this update; only net new use counts toward the operation cap.
        if "availableAtStartBytes" in journal:
            fs = os.statvfs(root)
            available = fs.f_bavail * fs.f_frsize
            retained_journal_bytes = int(journal["retainedJournalBytes"]) + max(
                0, int(journal["availableAtStartBytes"]) - available,
            )
        else:
            # Older recovery journals lack an initial filesystem observation.
            retained_journal_bytes = _transaction_tree_allocated_bytes(root / TRANSACTION_ROOT)
        entries = _copy_staged_artifacts(
            transaction_dir,
            release,
            [ArtifactReplacement(source, relative_path)],
            estimated_journal_bytes=0,
            minimum_free_bytes=minimum_free_bytes,
            retained_journal_bytes=retained_journal_bytes,
            index_offset=len(journal["artifacts"]),
            maximum_staging_bytes=journal.get("maximumStagingBytes"),
            skip_unchanged=False,
        )
        _replace_journal_artifact(journal, entries)
        journal["state"] = "RESEALING"
        _write_journal(transaction_dir, journal)
        _publish_artifacts(release, transaction_dir, journal)
        source.unlink()
        if fault_hook:
            fault_hook(stage_name)

    release_manifest_path = release / "release.json"
    if release_manifest_path.is_file() and not release_manifest_path.is_symlink():
        release_manifest = json.loads(release_manifest_path.read_text(encoding="utf-8"))
        if not isinstance(release_manifest, dict) or release_manifest.get("releaseID") != release.name:
            raise NativeTransactionError("active release manifest identity is invalid")
        fallback = release_manifest.get("fallbackDatabase")
        if isinstance(fallback, dict) and fallback.get("path") == "departures.sqlite":
            release_manifest["fallbackDatabase"] = {
                **{key: value for key, value in fallback.items() if key != "sha256"},
                "fileIdentity": database_record["fileIdentity"],
                "size": database_size,
            }
        if freshness_record is not None:
            reference = release_manifest.get("sourceFreshness")
            if reference is None:
                reference = {"path": "gtfs-artifacts.json"}
            if not isinstance(reference, dict) or reference.get("path") != "gtfs-artifacts.json":
                raise NativeTransactionError("scoped release freshness reference is invalid")
            release_manifest["sourceFreshness"] = {**reference, **freshness_record}
        if isinstance(fallback, dict) and fallback.get("path") == "departures.sqlite" or freshness_record:
            publish_json("release.json", release_manifest, "release-manifest-published")
    elif not legacy:
        raise NativeTransactionError("scoped release manifest is missing")

    metadata_path = release / "release-metadata.json"
    try:
        metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as error:
        raise NativeTransactionError("active release metadata is unreadable") from error
    if not isinstance(metadata, dict) or metadata.get("releaseID") != release.name:
        raise NativeTransactionError("active release metadata identity is invalid")
    stop_manifest = json.loads((release / "stop-data/manifest.json").read_text(encoding="utf-8"))
    if stop_manifest.get("releaseID") != release.name or not isinstance(stop_manifest.get("version"), str):
        raise NativeTransactionError("published stop-data manifest version is invalid")
    metadata["stopManifestVersion"] = stop_manifest["version"]
    incremental = metadata.get("incrementalBuild")
    baseline_manifest = reseal.get("baselineManifest")
    if baseline_manifest is None:
        # Older committed releases can be updated from their ordinary source
        # metadata without a separate Bootstrap certificate.
        baseline_manifest = {}
    if not isinstance(baseline_manifest, dict):
        raise NativeTransactionError("active source baseline is malformed")
    if not isinstance(incremental, dict):
        incremental = dict(baseline_manifest) or {"schemaVersion": 1}
        metadata["incrementalBuild"] = incremental
    else:
        for key in (
            "schemaVersion", "importerFingerprint", "databaseSchemaFingerprint",
            "sharedInputsFingerprint", "ownershipVerified", "skippedSources",
            "databaseWindow", "artifactDigests",
        ):
            if key not in incremental and key in baseline_manifest:
                incremental[key] = baseline_manifest[key]
    baseline_sources = baseline_manifest.get("sources")
    source_evidence = incremental.get("sources")
    if baseline_sources is None:
        baseline_sources = {}
    if not isinstance(baseline_sources, dict):
        raise NativeTransactionError("active checksum source baseline is malformed")
    if not isinstance(source_evidence, dict):
        source_evidence = dict(baseline_sources)
        incremental["sources"] = source_evidence
    else:
        for provider, source in baseline_sources.items():
            source_evidence.setdefault(provider, source)
    digests = incremental.get("artifactDigests")
    if not isinstance(digests, dict):
        digests = dict(baseline_manifest.get("artifactDigests", {}))
        incremental["artifactDigests"] = digests
    digests["departures.sqlite"] = database_record
    stop_data_size: list[int] = []
    stop_data_identity = _validate_integrity_tree(
        release / "stop-data", total_size_out=stop_data_size,
    )
    digests["stop-data"] = {
        "treeIdentity": stop_data_identity,
        "size": stop_data_size[0],
    }
    if freshness_record is not None:
        if "gtfs-artifacts.json" not in digests:
            raise NativeTransactionError("scoped freshness digest is missing")
        digests["gtfs-artifacts.json"] = freshness_record
    calendar_providers = reseal.get("calendarProviders", [])
    expected_inputs = reseal.get("expectedInputSHA256", {})
    calendar_evidence = reseal.get("calendarEvidence", {})
    if (
        not isinstance(calendar_providers, list)
        or any(not isinstance(provider, str) or not provider for provider in calendar_providers)
        or len(calendar_providers) != len(set(calendar_providers))
            or not isinstance(expected_inputs, dict)
            or not isinstance(calendar_evidence, dict)
    ):
        raise NativeTransactionError("active calendar reseal evidence is malformed")
    database_window = reseal.get("databaseWindow")
    if database_window is not None:
        if (
            not isinstance(database_window, dict)
            or set(database_window) != {"validFrom", "validThrough"}
            or any(not isinstance(database_window.get(key), str) for key in database_window)
        ):
            raise NativeTransactionError("active database window evidence is malformed")
        for key in ("validFrom", "validThrough"):
            try:
                if date.fromisoformat(database_window[key]).isoformat() != database_window[key]:
                    raise ValueError("noncanonical date")
            except ValueError as error:
                raise NativeTransactionError("active database window evidence is invalid") from error
        if database_window["validFrom"] > database_window["validThrough"]:
            raise NativeTransactionError("active database window evidence is inverted")
        incremental["databaseWindow"] = {
            **(incremental.get("databaseWindow", {}) if isinstance(incremental.get("databaseWindow"), dict) else {}),
            **database_window,
        }

    if calendar_providers or scoped_sources:
        source_evidence = incremental.get("sources")
        if not isinstance(source_evidence, dict):
            raise NativeTransactionError("active provider baseline is unavailable")
        if set(expected_inputs) != set(calendar_providers):
            raise NativeTransactionError("calendar input checksums are incomplete")
        from contextlib import closing

        with closing(sqlite3.connect(database.as_uri() + "?mode=ro", uri=True)) as connection:
            sqlite_metadata = dict(connection.execute("SELECT key, value FROM metadata"))
            valid_from = sqlite_metadata.get("validFrom")
            valid_through = sqlite_metadata.get("validThrough")
            if not valid_from or not valid_through:
                raise NativeTransactionError("updated SQLite calendar window is missing")
            if database_window is not None and (
                valid_from != database_window["validFrom"]
                or valid_through != database_window["validThrough"]
            ):
                raise NativeTransactionError(
                    "resealed calendar window differs from the committed SQLite metadata"
                )
            coverage_metadata = {"validFrom": valid_from, "validThrough": valid_through}
            for provider in calendar_providers:
                source = source_evidence.get(provider)
                expected_sha = expected_inputs.get(provider)
                evidence = calendar_evidence.get(provider)
                if (
                    not isinstance(source, dict)
                    or not isinstance(expected_sha, str)
                    or source.get("sha256") != expected_sha
                    or not isinstance(evidence, dict)
                    or evidence.get("rawSHA256") != expected_sha
                    or evidence.get("complete") is not True
                ):
                    raise NativeTransactionError(
                        f"{provider}: calendar reseal input no longer matches the baseline"
                    )
                source["calendarEvidence"] = evidence
                source["publishedServiceDates"] = list(evidence.get("serviceDates", []))
                source["publishedWindow"] = coverage_metadata
            if scoped_sources:
                _reseal_scoped_sources(incremental, scoped_sources, freshness, coverage_metadata)
    if artifact_sources:
        _reseal_artifact_sources(incremental, artifact_sources, release)
    if freshness_record is not None:
        if "gtfs-artifacts.json" not in digests:
            raise NativeTransactionError("source freshness digest is missing")
        digests["gtfs-artifacts.json"] = freshness_record
    publish_json("release-metadata.json", metadata, "release-metadata-published")

    state = read_state(release, release.name)
    stage = str(state["completedStage"])
    stored_integrity = state.get("candidateIntegrity")
    stored_files = stored_integrity.get("files") if isinstance(stored_integrity, dict) else None
    if not isinstance(stored_files, dict) or "stop-data" not in stored_files:
        raise NativeTransactionError("active release checkpoint is incomplete")
    integrity_files = dict(stored_files)
    integrity_files["departures.sqlite"] = database_record
    integrity_files["stop-data"] = dict(digests["stop-data"])
    for relative in ("gtfs-artifacts.json", "release-metadata.json"):
        path = release / relative
        if path.is_file() and not path.is_symlink():
            digest, size = _sha256(path)
            integrity_files[relative] = {"sha256": digest, "size": size}
    evidence = {**stored_integrity, "files": integrity_files}
    state["candidateIntegrity"] = evidence
    state["updatedAt"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    publish_json(STATE_FILE_NAME, state, "release-checkpoint-published")

    sealed_state = read_state(release, release.name)
    _verify_candidate_integrity(release, stage, sealed_state, database_seal=database_seal)
    validate_release(release)
    verify_output_seals(release, metadata, database_seal=database_seal, verify_stop_data=False)
    journal["sealEvidence"] = {
        name: {"sha256": _sha256(release / name)[0], "size": (release / name).stat().st_size}
        for name in ("release.json", "release-metadata.json", STATE_FILE_NAME)
        if (release / name).is_file() and not (release / name).is_symlink()
    }
    journal["sealVerified"] = True
    _write_journal(transaction_dir, journal)


def _capture_changes(db, directory, apply, guard):
    """Stream before-images to a synced undo file, without retaining rows in RAM."""
    from scripts.pipeline_observability import emit_event

    undo = directory / "undo.bin"
    templates = {}
    counts = {}
    triggers = []
    digest = hashlib.sha256()
    database_path = Path(db.execute("PRAGMA database_list").fetchone()[2])
    rollback_journal = database_path.with_name(database_path.name + "-journal")
    started_at = time.monotonic()
    last_progress_at = started_at
    last_progress_rows = 0
    captured_rows = 0
    guard_checks = 0
    raw_undo_bytes = 0
    last_mutation = None
    chunk = bytearray()

    def allocated_size(path: Path) -> int:
        try:
            return path.stat().st_blocks * 512
        except FileNotFoundError:
            return 0

    def flush_chunk(stream) -> None:
        if not chunk:
            return
        raw_length = len(chunk)
        compressed = zlib.compress(chunk, level=1)
        frame = raw_length.to_bytes(8, "big") + compressed + len(compressed).to_bytes(8, "big")
        stream.write(frame)
        digest.update(frame)
        chunk.clear()

    emit_event(
        "START",
        operation="sqlite-undo-capture",
        stage="native-write",
        details={"databaseBytes": database_path.stat().st_size},
    )
    with undo.open("xb") as stream:
        def record(key, *values):
            nonlocal captured_rows, guard_checks, raw_undo_bytes
            nonlocal last_mutation, last_progress_at, last_progress_rows
            data = json.dumps([key, [_encode_value(x) for x in values]],
                              allow_nan=False, separators=(",", ":")).encode()
            frame = data + len(data).to_bytes(8, "big")
            if captured_rows % UNDO_GUARD_INTERVAL == 0:
                guard_checks += 1
                if guard():
                    raise NativeTransactionError("undo budget exhausted")
            chunk.extend(frame)
            raw_undo_bytes += len(frame)
            if len(chunk) >= UNDO_CHUNK_BYTES:
                flush_chunk(stream)
            counts[key] = counts.get(key, 0) + 1
            captured_rows += 1
            last_mutation = key
            now = time.monotonic()
            total_rows = captured_rows
            if now - last_progress_at >= 45:
                flush_chunk(stream)
                stream.flush()
                interval = max(now - last_progress_at, 0.001)
                journal_stat = rollback_journal.stat() if rollback_journal.exists() else None
                filesystem = os.statvfs(database_path.parent)
                emit_event(
                    "PROGRESS",
                    operation="sqlite-undo-capture",
                    stage="native-write",
                    elapsed_seconds=now - started_at,
                    details={
                        "table": key.rsplit("_", 1)[0],
                        "mutation": key.rsplit("_", 1)[-1],
                        "capturedRows": total_rows,
                        "undoUncompressedBytes": raw_undo_bytes,
                        "rowsPerSecond": round((total_rows - last_progress_rows) / interval, 1),
                        "undoLogicalBytes": stream.tell(),
                        "undoAllocatedBytes": allocated_size(undo),
                        "rollbackJournalLogicalBytes": journal_stat.st_size if journal_stat else 0,
                        "rollbackJournalAllocatedBytes": (
                            journal_stat.st_blocks * 512 if journal_stat else 0
                        ),
                        "databaseLogicalBytes": database_path.stat().st_size,
                        "databaseAllocatedBytes": allocated_size(database_path),
                        "freeBytes": filesystem.f_bavail * filesystem.f_frsize,
                    },
                )
                last_progress_at = now
                last_progress_rows = total_rows
            return 0

        db.create_function("capture_row", -1, record)
        db.execute("PRAGMA recursive_triggers=ON")
        for table, sql in db.execute("SELECT name,sql FROM sqlite_schema WHERE type='table'"):
            if table.startswith("sqlite_"):
                continue
            if not table.isidentifier() or "VIRTUAL TABLE" in sql.upper():
                raise NativeTransactionError("unsupported undo table")
            columns = list(db.execute(f'PRAGMA table_xinfo("{table}")'))
            if any(row[6] or not row[1].isidentifier() for row in columns):
                raise NativeTransactionError("unsupported undo columns")
            names = [f'"{row[1]}"' for row in columns]
            if "WITHOUT ROWID" in sql.upper():
                keys = [f'"{row[1]}"' for row in columns if row[5]]
            else:
                if any(row[1].lower() == "rowid" for row in columns):
                    raise NativeTransactionError("shadowed rowid")
                keys = ["rowid"]
                names.insert(0, "rowid")
            where = " AND ".join(f"{key} IS ?" for key in keys)
            old = ["OLD." + name for name in names]
            new = ["NEW." + name for name in keys]
            for action, inverse, args in (
                ("INSERT", f'DELETE FROM "{table}" WHERE {where}', new),
                ("DELETE", f'INSERT INTO "{table}" ({",".join(names)}) VALUES ({",".join("?" for _ in names)})', old),
                ("UPDATE", f'UPDATE "{table}" SET {",".join(n+"=?" for n in names)} WHERE {where}', old + new),
            ):
                key = table + "_" + action
                templates[key] = inverse
                trigger = "undo_" + key
                db.execute(f"""CREATE TEMP TRIGGER "{trigger}" AFTER {action} ON main."{table}"
                           BEGIN SELECT capture_row('{key}',{",".join(args)}); END""")
                triggers.append(trigger)
        def authorize(action, arg, value, schema, origin):
            if action in (sqlite3.SQLITE_TRANSACTION, sqlite3.SQLITE_ATTACH, sqlite3.SQLITE_DETACH):
                return sqlite3.SQLITE_DENY
            return sqlite3.SQLITE_OK
        db.set_authorizer(authorize)
        try:
            apply(db)
        except BaseException as error:
            emit_event(
                "FAIL",
                operation="sqlite-undo-capture",
                stage="native-write",
                elapsed_seconds=time.monotonic() - started_at,
                details={
                    "errorType": type(error).__name__,
                    "lastMutation": last_mutation,
                    "capturedRows": captured_rows,
                    "undoLogicalBytes": stream.tell(),
                },
            )
            raise
        finally:
            db.set_authorizer(None)
        flush_chunk(stream)
        for trigger in triggers:
            db.execute(f'DROP TRIGGER temp."{trigger}"')
        stream.flush()
        os.fsync(stream.fileno())
    _fsync_directory(directory)
    emit_event(
        "PASS",
        operation="sqlite-undo-capture",
        stage="native-write",
        elapsed_seconds=time.monotonic() - started_at,
        details={
            "capturedRows": sum(counts.values()),
            "guardChecks": guard_checks,
            "undoUncompressedBytes": raw_undo_bytes,
            "undoLogicalBytes": undo.stat().st_size,
            "undoAllocatedBytes": allocated_size(undo),
            "rollbackJournalLogicalBytes": rollback_journal.stat().st_size
            if rollback_journal.exists()
            else 0,
            "rollbackJournalAllocatedBytes": allocated_size(rollback_journal),
        },
    )
    return {"sha256": digest.hexdigest(), "templates": templates, "counts": counts,
            "bytes": undo.stat().st_size, "rawBytes": raw_undo_bytes,
            "guardChecks": guard_checks, "format": UNDO_FORMAT}


def _undo_changes(db, directory, journal):
    evidence = journal.get("undo")
    if evidence is not None:
        path = directory / "undo.bin"
        if path.is_symlink() or _sha256(path) != (evidence["sha256"], evidence["bytes"]):
            raise NativeTransactionError("undo integrity mismatch")
        undo_format = evidence.get("format")
        if undo_format == UNDO_FORMAT:
            _undo_compressed_changes(db, path, evidence)
        elif undo_format is None:
            with path.open("rb") as stream:
                pos = evidence["bytes"]
                while pos:
                    stream.seek(pos - 8)
                    length = int.from_bytes(stream.read(8), "big")
                    pos -= length + 8
                    if pos < 0:
                        raise NativeTransactionError("invalid undo frame")
                    stream.seek(pos)
                    _undo_raw_frame(db, stream.read(length), evidence["templates"])
        else:
            raise NativeTransactionError("undo format is unsupported")
    for raw in reversed(journal["mutations"]):
        mutation = _mutation_from_payload(raw)
        db.execute(mutation.reverse, mutation.reverse_parameters)
    if db.execute("PRAGMA foreign_key_check").fetchone() or db.execute("PRAGMA integrity_check").fetchone() != ("ok",):
        raise NativeTransactionError("rollback failed database validation")


def _undo_compressed_changes(db: sqlite3.Connection, path: Path, evidence: dict) -> None:
    with path.open("rb") as stream:
        pos = evidence["bytes"]
        while pos:
            if pos < 16:
                raise NativeTransactionError("invalid compressed undo frame")
            stream.seek(pos - 8)
            compressed_length = int.from_bytes(stream.read(8), "big")
            compressed_start = pos - 8 - compressed_length
            raw_length_position = compressed_start - 8
            if compressed_length <= 0 or raw_length_position < 0:
                raise NativeTransactionError("invalid compressed undo frame")
            stream.seek(raw_length_position)
            raw_length = int.from_bytes(stream.read(8), "big")
            if raw_length <= 0 or raw_length > UNDO_CHUNK_BYTES + 16 * 1024 * 1024:
                raise NativeTransactionError("compressed undo frame exceeds its size limit")
            stream.seek(compressed_start)
            compressed = stream.read(compressed_length)
            if len(compressed) != compressed_length:
                raise NativeTransactionError("truncated compressed undo frame")
            decompressor = zlib.decompressobj()
            raw = decompressor.decompress(compressed, raw_length + 1)
            if (len(raw) != raw_length or not decompressor.eof
                    or decompressor.unconsumed_tail or decompressor.unused_data):
                raise NativeTransactionError("compressed undo frame is invalid")
            _undo_raw_frame_block(db, raw, evidence["templates"])
            pos = raw_length_position


def _undo_raw_frame_block(db: sqlite3.Connection, payload: bytes, templates: dict) -> None:
    position = len(payload)
    batch_key = None
    batch_values = []

    def apply_batch() -> None:
        if not batch_values:
            return
        template = templates[batch_key]
        cursor = db.executemany(
            template,
            (tuple(map(_decode_value, values)) for values in batch_values),
        )
        if cursor.rowcount != len(batch_values):
            raise NativeTransactionError("undo did not restore exactly one row")

    while position:
        if position < 8:
            raise NativeTransactionError("invalid undo frame")
        length = int.from_bytes(payload[position - 8:position], "big")
        frame_start = position - 8 - length
        if length <= 0 or frame_start < 0:
            raise NativeTransactionError("invalid undo frame")
        try:
            key, values = json.loads(payload[frame_start:position - 8])
            if key not in templates:
                raise KeyError(key)
        except (ValueError, TypeError, KeyError) as error:
            raise NativeTransactionError("undo frame is invalid") from error
        if batch_key is not None and key != batch_key:
            apply_batch()
            batch_values.clear()
        batch_key = key
        batch_values.append(values)
        position = frame_start
    apply_batch()


def _undo_raw_frame(db: sqlite3.Connection, payload: bytes, templates: dict) -> None:
    try:
        key, values = json.loads(payload)
        template = templates[key]
    except (ValueError, TypeError, KeyError) as error:
        raise NativeTransactionError("undo frame is invalid") from error
    cursor = db.execute(template, tuple(map(_decode_value, values)))
    if cursor.rowcount != 1:
        raise NativeTransactionError("undo did not restore exactly one row")


def apply_candidate_update(
    data_root: Path | str,
    candidate_release: Path | str,
    operation_id: str,
    mutations: Sequence[SQLMutation],
    replacements: Sequence[ArtifactReplacement] = (),
    *,
    estimated_journal_bytes: int,
    metrics: dict | None = None,
    apply_rows: Callable[[sqlite3.Connection], None] | None = None,
    scoped_validation: bool = False,
    minimum_free_bytes: int = MIN_FREE_BYTES,
    maximum_staging_bytes: int | None = None,
    fault_hook: Callable[[str], None] | None = None,
    _allow_active: bool = False,
    reseal_release: bool = False,
    reseal_evidence: dict[str, object] | None = None,
    expected_active_baseline: dict[str, object] | None = None,
) -> Path:
    """Update an unpublished candidate in place, retaining a reversible journal."""

    root = Path(data_root).resolve(strict=True)
    candidate = Path(candidate_release).resolve(strict=True)
    database = candidate / "departures.sqlite"
    _assert_candidate(root, candidate, database, allow_active=_allow_active)
    if _allow_active and not reseal_release:
        raise NativeTransactionError(
            "active release updates require transactional metadata resealing"
        )
    if not _allow_active and reseal_evidence is not None:
        raise NativeTransactionError("release reseal evidence is only valid for active updates")
    if reseal_evidence is not None and not isinstance(reseal_evidence, dict):
        raise NativeTransactionError("release reseal evidence must be an object")
    if reseal_evidence and reseal_evidence.get("legacyCommittedRelease") is True:
        if not _allow_active:
            raise NativeTransactionError("legacy release requires an active transaction")
        _assert_legacy_release_contract(candidate)
    if not _allow_active and expected_active_baseline is not None:
        raise NativeTransactionError("active baseline evidence is only valid for active updates")
    if not operation_id or any(
        character
        not in "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._-"
        for character in operation_id
    ):
        raise NativeTransactionError("operation ID is invalid")
    transaction_root = root / TRANSACTION_ROOT
    if transaction_root.exists() and transaction_root.is_symlink():
        raise NativeTransactionError("native transaction root cannot be a symlink")
    transaction_root.mkdir(mode=0o700, exist_ok=True)
    transaction_root_stat = transaction_root.lstat()
    if (
        not stat.S_ISDIR(transaction_root_stat.st_mode)
        or transaction_root_stat.st_uid != os.getuid()
        or transaction_root_stat.st_dev != root.stat().st_dev
    ):
        raise NativeTransactionError(
            "native transaction root is not an owned same-filesystem directory"
        )
    transaction_dir = transaction_root / operation_id
    if transaction_dir.exists() or transaction_dir.is_symlink():
        raise NativeTransactionError("operation journal already exists")
    if any(not isinstance(item, SQLMutation) for item in mutations):
        raise NativeTransactionError(
            "native update requires explicit reversible SQL mutations"
        )
    mutation_payload = [_mutation_payload(item) for item in mutations]
    if not mutations and apply_rows is None:
        raise NativeTransactionError("native update has no SQLite mutations")
    if scoped_validation and apply_rows is None:
        raise NativeTransactionError("scoped validation requires a provider-scoped writer")
    if maximum_staging_bytes is None:
        maximum_staging_bytes = _shared_staging_limit()
    if not 0 <= maximum_staging_bytes <= _shared_staging_limit():
        raise NativeTransactionError("native staging budget is outside the shared disk contract")
    retained_journal_bytes = _transaction_tree_allocated_bytes(transaction_root)
    _guard_free_space(
        root,
        estimated_journal_bytes,
        minimum_free_bytes,
        retained_journal_bytes=retained_journal_bytes,
        maximum_staging_bytes=maximum_staging_bytes,
    )
    started_available = os.statvfs(root).f_bavail * os.statvfs(root).f_frsize
    maximum_runtime_bytes = min(
        max(0, maximum_staging_bytes - retained_journal_bytes),
        max(0, started_available - minimum_free_bytes - RUNTIME_BUFFER_BYTES),
    )
    original_database_bytes = _allocated_bytes(database)
    transaction_dir.mkdir(mode=0o700)
    try:
        owner = {
            "schemaVersion": JOURNAL_VERSION,
            "operationID": operation_id,
            "candidate": str(candidate),
            "phase": "INITIALIZING",
        }
        _atomic_json(_owner_path(transaction_dir), owner)
        journal = {
            "schemaVersion": JOURNAL_VERSION,
            "operationID": operation_id,
            "releaseID": candidate.name,
            "targetMode": "active" if _allow_active else "candidate",
            "databasePath": str(database),
            "markerKey": MARKER_PREFIX + operation_id,
            "state": "PREPARING",
            "maximumStagingBytes": maximum_staging_bytes,
            "availableAtStartBytes": started_available,
            "retainedJournalBytes": retained_journal_bytes,
            "resealRequired": bool(_allow_active),
            "scopedValidation": scoped_validation,
            "sealVerified": False,
            "resealEvidence": reseal_evidence or {},
            "expectedActiveBaseline": expected_active_baseline,
            "mutations": mutation_payload,
            "artifacts": [],
        }
        _write_journal(transaction_dir, journal)
        artifacts = _copy_staged_artifacts(
            transaction_dir,
            candidate,
            replacements,
            estimated_journal_bytes=estimated_journal_bytes,
            minimum_free_bytes=minimum_free_bytes,
            retained_journal_bytes=retained_journal_bytes,
            maximum_staging_bytes=maximum_staging_bytes,
        )
        journal["artifacts"] = artifacts
        journal["state"] = "PREPARED"
        _write_journal(transaction_dir, journal)
        owner["phase"] = "MUTATING"
        _atomic_json(_owner_path(transaction_dir), owner)
        with _exclusive_operation(root):
            lock_start = time.monotonic()
            _assert_candidate(root, candidate, database, allow_active=_allow_active)
            if _allow_active:
                _assert_active_baseline(
                    root, candidate, database, expected_active_baseline
                )
            for suffix in ("-wal", "-shm", "-journal"):
                sidecar = database.with_name(database.name + suffix)
                if sidecar.exists() or sidecar.is_symlink():
                    raise NativeTransactionError(
                        "candidate SQLite acquired a sidecar before update"
                    )
            connection = sqlite3.connect(database, isolation_level=None)
            committed = False

            def disk_guard() -> int:
                available = os.statvfs(root).f_bavail * os.statvfs(root).f_frsize
                if available < minimum_free_bytes + RUNTIME_BUFFER_BYTES:
                    return 1
                if started_available - available > maximum_runtime_bytes:
                    return 1
                return 0

            try:
                if (
                    connection.execute("PRAGMA journal_mode=DELETE")
                    .fetchone()[0]
                    .casefold()
                    != "delete"
                ):
                    raise NativeTransactionError(
                        "native transaction requires SQLite rollback-journal mode"
                    )
                connection.execute("PRAGMA synchronous=FULL")
                connection.execute("PRAGMA temp_store=FILE")
                connection.execute("PRAGMA cache_size=-32768")
                connection.set_progress_handler(disk_guard, 10_000)
                _validate_release_binding(connection, candidate)
                connection.execute("BEGIN IMMEDIATE")
                if _metadata_value(connection, str(journal["markerKey"])) is not None:
                    raise NativeTransactionError(
                        "operation marker already exists in candidate metadata"
                    )
                if fault_hook:
                    fault_hook("transaction-started")
                if apply_rows is not None:
                    manifest_replacement = next((entry for entry in replacements
                                                 if entry.target_relative_path == "stop-data/manifest.json"), None)
                    def apply_with_manifest(db):
                        apply_rows(db)
                        if manifest_replacement is not None:
                            manifest = json.loads(manifest_replacement.source.read_text(encoding="utf-8"))
                            if manifest.get("releaseID") != candidate.name or not isinstance(manifest.get("version"), str):
                                raise NativeTransactionError("replacement stop-data manifest is invalid")
                            _set_metadata(db, "stopDataManifestVersion", manifest["version"])
                    journal["undo"] = _capture_changes(
                        connection, transaction_dir, apply_with_manifest, disk_guard
                    )
                    if metrics is not None:
                        metrics["undoGuardChecks"] = journal["undo"]["guardChecks"]
                        metrics["undoCapturedRows"] = sum(journal["undo"]["counts"].values())
                for mutation in mutations:
                    connection.execute(mutation.forward, mutation.parameters)
                    if fault_hook:
                        fault_hook("mutation-applied")
                _validate_release_binding(connection, candidate)
                journal["previousHead"] = _metadata_value(connection, HEAD_KEY)
                _set_metadata(connection, HEAD_KEY, operation_id)
                _set_metadata(connection, str(journal["markerKey"]), "COMMITTED")
                journal["state"] = "PUBLISHING"
                _write_journal(transaction_dir, journal)
                _publish_artifacts(candidate, transaction_dir, journal)
                if fault_hook:
                    fault_hook("artifacts-published")
                if not scoped_validation:
                    integrity = connection.execute("PRAGMA integrity_check").fetchone()
                    if integrity != ("ok",):
                        raise NativeTransactionError(
                            "candidate SQLite integrity_check failed"
                        )
                    foreign_key_error = connection.execute(
                        "PRAGMA foreign_key_check"
                    ).fetchone()
                    if foreign_key_error is not None:
                        raise NativeTransactionError(
                            "candidate SQLite foreign_key_check failed"
                        )
                if disk_guard():
                    raise NativeTransactionError(
                        "runtime disk guard reached its reserve"
                    )
                _assert_candidate(
                    root,
                    candidate,
                    database,
                    allow_recovery_journal=True,
                    allow_active=_allow_active,
                )
                # The forward rollback journal is released at commit. Reserve extra
                # space for newly allocated database pages that an inverse update may touch.
                growth = max(0, _allocated_bytes(database) - original_database_bytes)
                available = os.statvfs(root).f_bavail * os.statvfs(root).f_frsize
                if (available - growth < minimum_free_bytes + RUNTIME_BUFFER_BYTES
                        or started_available - available + growth > maximum_runtime_bytes):
                    raise NativeTransactionError("insufficient additional space for native rollback")
                if metrics is not None:
                    metrics["rollbackGrowthReserveBytes"] = growth
                    metrics["preCommitSidecarBytes"] = {
                        suffix: path.stat().st_size if path.exists() else 0
                        for suffix in ("-journal", "-wal", "-shm")
                        for path in (Path(str(database) + suffix),)
                    }
                    metrics["undoBytes"] = journal.get("undo", {}).get("bytes", 0)
                    metrics["rowMutations"] = journal.get("undo", {}).get("counts", {})
                    metrics["stagingAllocatedBytes"] = _transaction_tree_allocated_bytes(transaction_dir)
                connection.commit()
                committed = True
                if fault_hook:
                    fault_hook("sqlite-committed")
                if _allow_active:
                    journal["state"] = "RESEALING"
                    _write_journal(transaction_dir, journal)
                    _reseal_active_release(
                        root,
                        candidate,
                        transaction_dir,
                        journal,
                        minimum_free_bytes=minimum_free_bytes,
                        fault_hook=fault_hook,
                    )
                    journal["sealVerified"] = True
                journal["state"] = "COMMITTED"
                _write_journal(transaction_dir, journal)
                _fsync_directory(candidate)
            except BaseException:
                if not committed:
                    try:
                        connection.rollback()
                        _restore_artifacts(candidate, transaction_dir, journal)
                        journal["state"] = "ROLLED_BACK"
                        _write_journal(transaction_dir, journal)
                    except BaseException as recovery_error:
                        journal["state"] = "RECOVERY_REQUIRED"
                        journal["recoveryError"] = type(recovery_error).__name__
                        _write_journal(transaction_dir, journal)
                        raise NativeTransactionError(
                            "native update failed and needs journal recovery"
                        ) from recovery_error
                else:
                    journal["state"] = "RECOVERY_REQUIRED"
                    _write_journal(transaction_dir, journal)
                raise
            finally:
                connection.close()
                if metrics is not None:
                    metrics["exclusiveSeconds"] = time.monotonic() - lock_start
        return transaction_dir
    except BaseException:
        # A completed journal is deliberately retained for verified rollback.
        journal_path = transaction_dir / "journal.json"
        if journal_path.is_file():
            try:
                payload = _read_journal(transaction_dir)
            except NativeTransactionError:
                payload = {}
            if payload.get("state") in {"COMMITTED", "RECOVERY_REQUIRED", "PUBLISHING"}:
                raise
        _remove_owned_transaction(transaction_dir, root)
        raise


def apply_active_update(
    data_root: Path | str,
    active_release: Path | str,
    operation_id: str,
    mutations: Sequence[SQLMutation],
    replacements: Sequence[ArtifactReplacement] = (),
    *,
    estimated_journal_bytes: int,
    metrics: dict | None = None,
    apply_rows: Callable[[sqlite3.Connection], None] | None = None,
    scoped_validation: bool = False,
    minimum_free_bytes: int = MIN_FREE_BYTES,
    maximum_staging_bytes: int | None = None,
    fault_hook: Callable[[str], None] | None = None,
    reseal_evidence: dict[str, object] | None = None,
    expected_active_baseline: dict[str, object] | None = None,
) -> Path:
    """Update only the release selected by current-release under the shared writer gate."""

    return apply_candidate_update(
        data_root,
        active_release,
        operation_id,
        mutations,
        replacements,
        estimated_journal_bytes=estimated_journal_bytes,
        metrics=metrics,
        apply_rows=apply_rows,
        scoped_validation=scoped_validation,
        minimum_free_bytes=minimum_free_bytes,
        maximum_staging_bytes=maximum_staging_bytes,
        fault_hook=fault_hook,
        _allow_active=True,
        reseal_release=True,
        reseal_evidence=reseal_evidence,
        expected_active_baseline=expected_active_baseline,
    )


def _marker_state(database: Path, key: str) -> str | None:
    connection = sqlite3.connect(database, isolation_level=None)
    try:
        connection.execute("PRAGMA query_only=ON")
        if _metadata_value(connection, "releaseID") != database.parent.name:
            raise NativeTransactionError(
                "SQLite releaseID does not match its release directory"
            )
        return _metadata_value(connection, key)
    finally:
        connection.close()


def _rollback_committed_transaction(
    root: Path,
    directory: Path,
    candidate: Path,
    database: Path,
    journal: dict[str, object],
    *,
    active_target: bool,
    minimum_free_bytes: int,
    fault_hook: Callable[[str], None] | None,
) -> None:
    journal["state"] = "ROLLING_BACK"
    _write_journal(directory, journal)
    connection = sqlite3.connect(database, isolation_level=None)
    try:
        connection.execute("PRAGMA journal_mode=DELETE")
        connection.execute("PRAGMA synchronous=FULL")
        connection.execute("BEGIN IMMEDIATE")
        _undo_changes(connection, directory, journal)
        _set_metadata(connection, HEAD_KEY, journal["previousHead"])
        _set_metadata(connection, str(journal["markerKey"]), "ROLLED_BACK")
        if fault_hook:
            fault_hook("rollback-mutated")
        connection.commit()
        if fault_hook:
            fault_hook("rollback-committed")
    except BaseException:
        connection.rollback()
        raise
    finally:
        connection.close()

    _restore_artifacts(candidate, directory, journal)
    if active_target:
        journal["artifacts"] = []
        journal["sealVerified"] = False
        journal["state"] = "RESEALING"
        journal["recoveryAction"] = "rollback"
        # The published release files were restored from their journaled
        # before-images. New-input evidence must not be applied to that old
        # database state while repairing its derived integrity seals.
        legacy = journal.get("resealEvidence", {}).get("legacyCommittedRelease") is True
        journal["resealEvidence"] = {"legacyCommittedRelease": True} if legacy else {}
        _write_journal(directory, journal)
        _reseal_active_release(
            root,
            candidate,
            directory,
            journal,
            minimum_free_bytes=minimum_free_bytes,
            fault_hook=fault_hook,
        )
        journal["sealVerified"] = True
    journal["state"] = "ROLLED_BACK"
    _write_journal(directory, journal)


def _verify_active_commit(release: Path, journal: dict[str, object]) -> None:
    from scripts.artifact_reuse_evidence import verify_output_seals
    from scripts.release_state import (
        STATE_FILE_NAME,
        _verify_candidate_integrity,
        read_state,
    )
    from scripts.validate_release_consistency import validate_release
    from scripts.transaction_file_seal import TransactionFileSeal
    from scripts.pipeline_observability import OperationMonitor, ProgressReporter

    evidence = journal.get("sealEvidence")
    if journal.get("resealRequired") is not True or journal.get("sealVerified") is not True:
        raise NativeTransactionError("active transaction lacks verified metadata reseal")
    if not isinstance(evidence, dict):
        raise NativeTransactionError("active transaction seal evidence is missing")
    legacy = journal.get("resealEvidence", {}).get("legacyCommittedRelease") is True
    if legacy:
        _assert_legacy_release_contract(release)
    names = ("release-metadata.json", STATE_FILE_NAME) if legacy else (
        "release.json", "release-metadata.json", STATE_FILE_NAME,
    )
    for name in names:
        expected = evidence.get(name)
        path = release / name
        if (
            not isinstance(expected, dict)
            or not path.is_file()
            or path.is_symlink()
            or _sha256(path) != (expected.get("sha256"), expected.get("size"))
        ):
            raise NativeTransactionError("active transaction seal evidence changed")
    metadata = json.loads((release / "release-metadata.json").read_text(encoding="utf-8"))
    database = release / "departures.sqlite"
    database_record = metadata.get("incrementalBuild", {}).get("artifactDigests", {}).get(
        "departures.sqlite", {},
    )
    if isinstance(database_record, dict) and isinstance(database_record.get("fileIdentity"), dict):
        database_seal = TransactionFileSeal.capture_identity(database)
    else:
        with OperationMonitor("native-final-database-seal", release_id=release.name):
            database_seal = TransactionFileSeal.capture(database, ProgressReporter(
                "native-final-database-seal", release_id=release.name, artifact=database.name,
            ))
    state = read_state(release, release.name)
    stage = str(state["completedStage"])
    _verify_candidate_integrity(release, stage, state, database_seal=database_seal)
    validate_release(release)
    verify_output_seals(release, metadata, database_seal=database_seal, verify_stop_data=False)


def recover_transaction(data_root: Path | str, transaction_dir: Path | str) -> str:
    """Recover a journal after SIGKILL or an interrupted artifact publication."""

    root = Path(data_root).resolve(strict=True)
    directory = Path(transaction_dir).resolve(strict=True)
    if directory.parent != root / TRANSACTION_ROOT or not directory.is_dir():
        raise NativeTransactionError(
            "recovery journal is outside the owned transaction root"
        )
    directory_stat = directory.lstat()
    if (
        not stat.S_ISDIR(directory_stat.st_mode)
        or directory_stat.st_uid != os.getuid()
        or directory_stat.st_dev != root.stat().st_dev
    ):
        raise NativeTransactionError(
            "recovery journal directory is not owned by this process"
        )
    _read_owner(directory)
    if not (directory / "journal.json").is_file():
        raise NativeTransactionError(
            "transaction journal is missing; manual recovery is required"
        )
    journal = _read_journal(directory)
    candidate = Path(str(journal["databasePath"])).parent.resolve(strict=True)
    database = candidate / "departures.sqlite"
    active_target = journal.get("targetMode", "candidate") == "active"
    _assert_candidate(
        root,
        candidate,
        database,
        allow_recovery_journal=True,
        allow_active=active_target,
    )
    with _exclusive_operation(root):
        _assert_candidate(
            root,
            candidate,
            database,
            allow_recovery_journal=True,
            allow_active=active_target,
        )
        journal = _read_journal(directory)
        marker = _marker_state(database, str(journal["markerKey"]))
        if marker in {"COMMITTED", "ROLLED_BACK"} and marker == journal["state"]:
            if active_target and marker == "COMMITTED":
                try:
                    _verify_active_commit(candidate, journal)
                except (OSError, ValueError, KeyError, TypeError, NativeTransactionError):
                    _rollback_committed_transaction(
                        root,
                        directory,
                        candidate,
                        database,
                        journal,
                        active_target=True,
                        minimum_free_bytes=MIN_FREE_BYTES,
                        fault_hook=None,
                    )
                    return "ROLLED_BACK"
            return marker
        if marker == "COMMITTED" and _marker_state(database, HEAD_KEY) != directory.name:
            raise NativeTransactionError("recovery requires latest transaction")
        if marker == "COMMITTED":
            if journal.get("state") == "ROLLING_BACK" or (
                active_target
                and (journal.get("state") != "COMMITTED" or journal.get("sealVerified") is not True)
            ):
                _rollback_committed_transaction(
                    root,
                    directory,
                    candidate,
                    database,
                    journal,
                    active_target=active_target,
                    minimum_free_bytes=MIN_FREE_BYTES,
                    fault_hook=None,
                )
                return "ROLLED_BACK"
            _publish_artifacts(candidate, directory, journal)
            journal["state"] = "COMMITTED"
            _write_journal(directory, journal)
            return "COMMITTED"
        if marker == "ROLLED_BACK":
            _restore_artifacts(candidate, directory, journal)
            if active_target:
                journal["artifacts"] = []
                journal["sealVerified"] = False
                journal["state"] = "RESEALING"
                _write_journal(directory, journal)
                _reseal_active_release(
                    root,
                    candidate,
                    directory,
                    journal,
                    minimum_free_bytes=MIN_FREE_BYTES,
                    fault_hook=None,
                )
            journal["state"] = "ROLLED_BACK"
            _write_journal(directory, journal)
            return "ROLLED_BACK"
        if marker is not None:
            raise NativeTransactionError(
                "candidate transaction marker has an unknown state"
            )
        _restore_artifacts(candidate, directory, journal)
        _remove_owned_transaction(directory, root)
        return "ABORTED"


def rollback_candidate_update(
    data_root: Path | str,
    transaction_dir: Path | str,
    *,
    fault_hook: Callable[[str], None] | None = None,
) -> None:
    """Apply the recorded inverse SQL and restore prior artifact files."""

    root = Path(data_root).resolve(strict=True)
    directory = Path(transaction_dir).resolve(strict=True)
    if directory.parent != root / TRANSACTION_ROOT or not directory.is_dir():
        raise NativeTransactionError(
            "rollback journal is outside the owned transaction root"
        )
    journal = _read_journal(directory)
    candidate = Path(str(journal["databasePath"])).parent.resolve(strict=True)
    database = candidate / "departures.sqlite"
    active_target = journal.get("targetMode", "candidate") == "active"
    _assert_candidate(root, candidate, database, allow_active=active_target)
    with _exclusive_operation(root):
        _assert_candidate(root, candidate, database, allow_active=active_target)
        journal = _read_journal(directory)
        marker_key = str(journal["markerKey"])
        marker = _marker_state(database, marker_key)
        if marker == "ROLLED_BACK" and journal["state"] == "ROLLED_BACK":
            return
        if _marker_state(database, HEAD_KEY) != directory.name:
            raise NativeTransactionError("rollback requires latest transaction")
        if marker != "COMMITTED":
            raise NativeTransactionError(
                "only a committed candidate transaction can be rolled back"
            )
        _rollback_committed_transaction(
            root,
            directory,
            candidate,
            database,
            journal,
            active_target=active_target,
            minimum_free_bytes=MIN_FREE_BYTES,
            fault_hook=fault_hook,
        )


def finalize_transaction(data_root: Path | str, transaction_dir: Path | str) -> None:
    """Discard an owned undo journal only after its committed release is verified."""

    root = Path(data_root).resolve(strict=True)
    directory = Path(transaction_dir).resolve(strict=True)
    if directory.parent != root / TRANSACTION_ROOT or not directory.is_dir():
        raise NativeTransactionError("finalization journal is outside the transaction root")
    journal = _read_journal(directory)
    candidate = Path(str(journal["databasePath"])).parent.resolve(strict=True)
    database = candidate / "departures.sqlite"
    active_target = journal.get("targetMode", "candidate") == "active"
    with _exclusive_operation(root):
        _assert_candidate(root, candidate, database, allow_active=active_target)
        journal = _read_journal(directory)
        state = journal.get("state")
        if state not in {"COMMITTED", "ROLLED_BACK"} or (state == "ROLLED_BACK" and not active_target):
            raise NativeTransactionError("only a verified active rollback or committed transaction can be finalized")
        if _marker_state(database, str(journal["markerKey"])) != state:
            raise NativeTransactionError("SQLite commit marker does not match the journal")
        expected_head = directory.name if state == "COMMITTED" else journal.get("previousHead")
        if _marker_state(database, HEAD_KEY) != expected_head:
            raise NativeTransactionError("only the latest native transaction can be finalized")
        if active_target:
            _verify_active_commit(candidate, journal)
        _remove_owned_transaction(directory, root)


def recover_all(data_root: Path | str) -> list[tuple[str, str]]:
    """Recover all pending native operations without deleting committed rollback journals."""

    root = Path(data_root).resolve(strict=True)
    transaction_root = root / TRANSACTION_ROOT
    if not transaction_root.exists():
        return []
    if transaction_root.is_symlink() or not transaction_root.is_dir():
        raise NativeTransactionError("native transaction root is unsafe")
    results = []
    for directory in sorted(transaction_root.iterdir()):
        if directory.is_symlink() or not directory.is_dir():
            raise NativeTransactionError("unexpected object in native transaction root")
        if not (directory / "journal.json").exists():
            owner = _read_owner(directory)
            if owner.get("phase") != "INITIALIZING":
                raise NativeTransactionError(
                    "transaction journal is missing after mutation began"
                )
            _remove_owned_transaction(directory, root)
            results.append((directory.name, "ABORTED"))
            continue
        state = recover_transaction(root, directory)
        results.append((directory.name, state))
    return results


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="action", required=True)
    for action in ("rollback", "finalize"):
        command = subparsers.add_parser(action)
        command.add_argument("--data-root", type=Path, required=True)
        command.add_argument("--journal", type=Path, required=True)
    recovery = subparsers.add_parser("recover-all")
    recovery.add_argument("--data-root", type=Path, required=True)
    args = parser.parse_args(argv)
    try:
        if args.action == "rollback":
            rollback_candidate_update(args.data_root, args.journal)
        elif args.action == "finalize":
            finalize_transaction(args.data_root, args.journal)
        else:
            recover_all(args.data_root)
    except Exception as error:
        print(f"[NativeTransaction] action={args.action} status=FAIL reason={type(error).__name__}", file=sys.stderr)
        return 1
    print(f"[NativeTransaction] action={args.action} status=PASS")
    return 0


if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    raise SystemExit(main())
