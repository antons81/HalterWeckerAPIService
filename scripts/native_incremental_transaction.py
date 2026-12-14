"""Journaled, bounded in-place updates for unpublished unified SQLite candidates.

This module deliberately refuses to mutate a release selected by a production
pointer. Production activation needs every SQLite consumer to participate in
the shared reader lock before that restriction can be safely lifted.
"""

from __future__ import annotations

import base64
import fcntl
import hashlib
import json
import os
import shutil
import sqlite3
import stat
import time
import uuid
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path

GIB = 1024**3
MAX_STAGING_BYTES = 30 * GIB
MIN_FREE_BYTES = 25 * GIB
RUNTIME_BUFFER_BYTES = 5 * GIB
TRANSACTION_ROOT = ".native-incremental-transactions"
LOCK_NAME = ".native-incremental-update.lock"
HEAD_KEY = "nativeIncrementalHead"
MARKER_PREFIX = "nativeIncrementalOperation:"
JOURNAL_VERSION = 1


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
                if journal.get("state") in {
                    "PUBLISHING",
                    "ROLLING_BACK",
                    "RECOVERY_REQUIRED",
                }:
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
            "candidate must be a real directory on the data filesystem"
        )
    resolved = candidate.resolve(strict=True)
    if release_root.resolve(strict=True) not in resolved.parents:
        raise NativeTransactionError("native updates are limited to release candidates")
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
                    raise NativeTransactionError(
                        "refusing to mutate a published or rollback release"
                    )
            except FileNotFoundError:
                continue
    if database != resolved / "departures.sqlite":
        raise NativeTransactionError(
            "candidate database path must be departures.sqlite inside the candidate"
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
            "COMMITTED",
            "ROLLING_BACK",
            "ROLLED_BACK",
            "RECOVERY_REQUIRED",
        }
        or not isinstance(payload.get("mutations"), list)
        or not isinstance(payload.get("artifacts"), list)
        or not isinstance(payload.get("databasePath"), str)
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
            "SQLite releaseID does not match the unpublished candidate directory"
        )


def _set_metadata(connection: sqlite3.Connection, key: str, value: str | None) -> None:
    if value is None:
        connection.execute("DELETE FROM metadata WHERE key=?", (key,))
    else:
        connection.execute(
            "INSERT INTO metadata(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (key, value),
        )


def _guard_free_space(
    root: Path,
    maximum_additional_bytes: int,
    minimum_free_bytes: int,
    *,
    retained_journal_bytes: int = 0,
) -> None:
    available = os.statvfs(root).f_bavail * os.statvfs(root).f_frsize
    if available < minimum_free_bytes + RUNTIME_BUFFER_BYTES:
        raise NativeTransactionError(
            "free-space reserve and runtime safety buffer are not available"
        )
    if retained_journal_bytes + maximum_additional_bytes > MAX_STAGING_BYTES:
        raise NativeTransactionError(
            "native staging exceeds the 30 GiB incremental limit"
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
) -> list[dict[str, object]]:
    if estimated_journal_bytes < 0:
        raise NativeTransactionError("estimated SQLite journal size cannot be negative")
    staged_root = transaction_dir / "staged"
    backup_root = transaction_dir / "backup"
    staged_root.mkdir()
    backup_root.mkdir()
    entries = []
    total = estimated_journal_bytes
    seen_targets: set[str] = set()
    for index, replacement in enumerate(replacements):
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
        digest = hashlib.sha256()
        size = 0
        _guard_free_space(candidate, total + source_stat.st_size, minimum_free_bytes,
                          retained_journal_bytes=retained_journal_bytes)
        with source.open("rb") as reader, staged.open("xb") as writer:
            while block := reader.read(1024 * 1024):
                _guard_free_space(candidate, len(block), minimum_free_bytes)
                writer.write(block)
                digest.update(block)
                size += len(block)
                if size > source_stat.st_size:
                    raise NativeTransactionError(
                        "artifact source changed while staging"
                    )
            writer.flush()
            os.fsync(writer.fileno())
        staged_stat = staged.stat()
        source_after = source.stat()
        if size != source_stat.st_size or (
            source_stat.st_dev,
            source_stat.st_ino,
            source_stat.st_size,
            source_stat.st_mtime_ns,
            source_stat.st_ctime_ns,
        ) != (
            source_after.st_dev,
            source_after.st_ino,
            source_after.st_size,
            source_after.st_mtime_ns,
            source_after.st_ctime_ns,
        ):
            raise NativeTransactionError("artifact source changed while staging")
        total += staged_stat.st_blocks * 512
        _guard_free_space(
            candidate,
            total,
            minimum_free_bytes,
            retained_journal_bytes=retained_journal_bytes,
        )
        backup = backup_root / f"{index:04d}.bin"
        entries.append(
            {
                "relativePath": relative_text,
                "stagedPath": str(staged.relative_to(transaction_dir)),
                "backupPath": str(backup.relative_to(transaction_dir)),
                "oldSHA256": old_sha,
                "oldSize": old_size,
                "newSHA256": digest.hexdigest(),
                "newSize": size,
                "originalExists": old_sha is not None,
                "published": False,
            }
        )
    _guard_free_space(
        candidate,
        total,
        minimum_free_bytes,
        retained_journal_bytes=retained_journal_bytes,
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


def _capture_changes(db, directory, apply, guard):
    """Stream before-images to a synced undo file, without retaining rows in RAM."""
    undo = directory / "undo.bin"
    templates = {}
    counts = {}
    triggers = []
    digest = hashlib.sha256()
    with undo.open("xb") as stream:
        def record(key, *values):
            data = json.dumps([key, [_encode_value(x) for x in values]],
                              allow_nan=False, separators=(",", ":")).encode()
            frame = data + len(data).to_bytes(8, "big")
            if stream.tell() + len(frame) > MAX_STAGING_BYTES or guard():
                raise NativeTransactionError("undo budget exhausted")
            stream.write(frame)
            digest.update(frame)
            counts[key] = counts.get(key, 0) + 1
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
        finally:
            db.set_authorizer(None)
        for trigger in triggers:
            db.execute(f'DROP TRIGGER temp."{trigger}"')
        stream.flush()
        os.fsync(stream.fileno())
    _fsync_directory(directory)
    return {"sha256": digest.hexdigest(), "templates": templates, "counts": counts,
            "bytes": undo.stat().st_size}


def _undo_changes(db, directory, journal):
    evidence = journal.get("undo")
    if evidence is not None:
        path = directory / "undo.bin"
        if path.is_symlink() or _sha256(path) != (evidence["sha256"], evidence["bytes"]):
            raise NativeTransactionError("undo integrity mismatch")
        with path.open("rb") as stream:
            pos = evidence["bytes"]
            while pos:
                stream.seek(pos - 8)
                length = int.from_bytes(stream.read(8), "big")
                pos -= length + 8
                if pos < 0:
                    raise NativeTransactionError("invalid undo frame")
                stream.seek(pos)
                key, values = json.loads(stream.read(length))
                cursor = db.execute(evidence["templates"][key], tuple(map(_decode_value, values)))
                if cursor.rowcount != 1:
                    raise NativeTransactionError("undo did not restore exactly one row")
    for raw in reversed(journal["mutations"]):
        mutation = _mutation_from_payload(raw)
        db.execute(mutation.reverse, mutation.reverse_parameters)
    if db.execute("PRAGMA foreign_key_check").fetchone() or db.execute("PRAGMA integrity_check").fetchone() != ("ok",):
        raise NativeTransactionError("rollback failed database validation")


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
    minimum_free_bytes: int = MIN_FREE_BYTES,
    fault_hook: Callable[[str], None] | None = None,
) -> Path:
    """Update an unpublished candidate in place, retaining a reversible journal."""

    root = Path(data_root).resolve(strict=True)
    candidate = Path(candidate_release).resolve(strict=True)
    database = candidate / "departures.sqlite"
    _assert_candidate(root, candidate, database)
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
    retained_journal_bytes = _transaction_tree_allocated_bytes(transaction_root)
    _guard_free_space(
        root,
        estimated_journal_bytes,
        minimum_free_bytes,
        retained_journal_bytes=retained_journal_bytes,
    )
    started_available = os.statvfs(root).f_bavail * os.statvfs(root).f_frsize
    maximum_runtime_bytes = min(
        max(0, MAX_STAGING_BYTES - retained_journal_bytes),
        max(0, started_available - minimum_free_bytes - RUNTIME_BUFFER_BYTES),
    )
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
            "databasePath": str(database),
            "markerKey": MARKER_PREFIX + operation_id,
            "state": "PREPARING",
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
        )
        journal["artifacts"] = artifacts
        journal["state"] = "PREPARED"
        _write_journal(transaction_dir, journal)
        owner["phase"] = "MUTATING"
        _atomic_json(_owner_path(transaction_dir), owner)
        with _exclusive_operation(root):
            lock_start = time.monotonic()
            _assert_candidate(root, candidate, database)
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
                    journal["undo"] = _capture_changes(
                        connection, transaction_dir, apply_rows, disk_guard
                    )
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
                    root, candidate, database, allow_recovery_journal=True
                )
                if metrics is not None:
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
    _assert_candidate(root, candidate, database, allow_recovery_journal=True)
    with _exclusive_operation(root):
        _assert_candidate(root, candidate, database, allow_recovery_journal=True)
        journal = _read_journal(directory)
        marker = _marker_state(database, str(journal["markerKey"]))
        if marker in {"COMMITTED", "ROLLED_BACK"} and marker == journal["state"]:
            return marker
        if marker == "COMMITTED" and _marker_state(database, HEAD_KEY) != directory.name:
            raise NativeTransactionError("recovery requires latest transaction")
        if marker == "COMMITTED":
            if journal.get("state") == "ROLLING_BACK":
                connection = sqlite3.connect(database, isolation_level=None)
                try:
                    connection.execute("PRAGMA journal_mode=DELETE")
                    connection.execute("PRAGMA synchronous=FULL")
                    connection.execute("BEGIN IMMEDIATE")
                    _undo_changes(connection, directory, journal)
                    _set_metadata(connection, HEAD_KEY, journal["previousHead"])
                    _set_metadata(connection, str(journal["markerKey"]), "ROLLED_BACK")
                    connection.commit()
                except BaseException:
                    connection.rollback()
                    raise
                finally:
                    connection.close()
                _restore_artifacts(candidate, directory, journal)
                journal["state"] = "ROLLED_BACK"
                _write_journal(directory, journal)
                return "ROLLED_BACK"
            _publish_artifacts(candidate, directory, journal)
            journal["state"] = "COMMITTED"
            _write_journal(directory, journal)
            return "COMMITTED"
        if marker == "ROLLED_BACK":
            _restore_artifacts(candidate, directory, journal)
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
    _assert_candidate(root, candidate, database)
    with _exclusive_operation(root):
        _assert_candidate(root, candidate, database)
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
        journal["state"] = "ROLLING_BACK"
        _write_journal(directory, journal)
        connection = sqlite3.connect(database, isolation_level=None)
        try:
            if (
                connection.execute("PRAGMA journal_mode=DELETE")
                .fetchone()[0]
                .casefold()
                != "delete"
            ):
                raise NativeTransactionError(
                    "rollback requires SQLite rollback-journal mode"
                )
            connection.execute("PRAGMA synchronous=FULL")
            connection.execute("BEGIN IMMEDIATE")
            _undo_changes(connection, directory, journal)
            _set_metadata(connection, HEAD_KEY, journal["previousHead"])
            _set_metadata(connection, marker_key, "ROLLED_BACK")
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
        journal["state"] = "ROLLED_BACK"
        _write_journal(directory, journal)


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
