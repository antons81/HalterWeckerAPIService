"""Build one detached unified SQLite candidate from verified local inputs.

Created by Anton on 2026-11-30.
"""

from __future__ import annotations

import argparse
import ctypes
import errno
import fcntl
import hashlib
import heapq
import json
import os
import re
import resource
import shutil
import signal
import sqlite3
import stat
import sys
import tempfile
import time
import uuid
import zipfile
from contextlib import closing, contextmanager, suppress
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

from scripts.austrian_sources import load_austrian_sources
from scripts.build_german_departure_index import (
    connect as connect_provider_staging,
    gtfs_rows,
    populate_active_services,
    populate_gtfs,
    update_terminal_stops,
)
from scripts.disk_budget import (
    GIB, MINIMUM_FREE_GIB, current_operation, free_bytes, manifest_input_paths,
    operation_context, run_guarded, supervised_worker,
)
from scripts.external_gtfs import load_external_cities, load_external_gtfs_sources
from scripts.gtfs_agency import agency_scoped_archive, source_scoped_archive
from scripts.external_staging import NormalizedProviderContext
from scripts.incremental_artifacts import (
    GENERATORS, BuildBlocked, content_key, record, regular_file, structural_keys, write_json,
)
from scripts.incremental_build_planner import Manifest, Operation, build_plan, disk_plan, identifier, load_baseline, read_object
from scripts.static_departures_ownership import (
    OWNERSHIP_SCHEMA_VERSION,
    delete_provider_data,
    has_ownership_schema,
    provider_city_ids,
    rebuild_city_departure_modes,
    rebuild_city_stops,
    register_city_mode,
    register_city_stops,
)
from scripts.scoped_provider_operations import (
    classify_sql_adapter,
    configured_group_members,
)

from scripts.incremental_workspace import workspace
from scripts.pipeline_observability import ProgressReporter, emit_event

REPO = Path(__file__).resolve().parents[1]
DATABASE = "departures.sqlite"
RECEIPT = "phase3-sqlite.json"
REQUIRED_INDEXES = {"trips_by_route", "trips_by_service", "stop_times_by_trip", "stop_times_by_stop_departure",
                    "raw_stops_by_canonical", "provider_entities_by_provider"}
LINUX_FICLONE = 0x40049409
CLONE_UNAVAILABLE = frozenset({errno.ENOSYS, errno.EOPNOTSUPP, errno.EXDEV, errno.ENOTTY, errno.EINVAL})
NATIVE_PROVIDER_INPUT_CACHE_VERSION = 1
NATIVE_PROVIDER_INPUT_CACHE_LAYER = "native-provider-input"
NATIVE_DELTA_CACHE_VERSION = 2
NATIVE_DELTA_CACHE_LAYER = "native-incremental-delta"
NATIVE_DELTA_CACHE_PROVIDER = "native-incremental"


def scoped_adapter_archive(archive, adapter):
    source = adapter.get("source") or {}
    if source.get("routeTypes") is not None:
        return source_scoped_archive(archive, source)
    return agency_scoped_archive(archive, adapter.get("agencyID"))


def identity(path: Path) -> tuple:
    value = path.stat()
    return value.st_dev, value.st_ino, value.st_size, value.st_mtime_ns, value.st_ctime_ns


def assert_sealed(database: Path) -> None:
    if database.stat().st_size <= 100:
        raise BuildBlocked("SQLite is empty or incomplete")
    for suffix in ("-wal", "-shm", "-journal"):
        sidecar = database.with_name(database.name + suffix)
        if sidecar.exists() or sidecar.is_symlink():
            raise BuildBlocked("SQLite has sidecars")
    with database.open("rb") as stream:
        header = stream.read(20)
    if header[:16] != b"SQLite format 3\x00" or header[18:20] != b"\x01\x01":
        raise BuildBlocked("SQLite must be a sealed rollback-mode database")


def _provider_input_cache_file_identity(path: Path) -> dict[str, int]:
    value = path.stat(follow_symlinks=False)
    if (
        not stat.S_ISREG(value.st_mode)
        or value.st_nlink != 1
        or stat.S_IMODE(value.st_mode) & 0o222
    ):
        raise ValueError("cached provider database is not an independent regular file")
    return {
        "device": value.st_dev,
        "inode": value.st_ino,
        "size": value.st_size,
        "mtimeNs": value.st_mtime_ns,
        "ctimeNs": value.st_ctime_ns,
        "mode": stat.S_IMODE(value.st_mode),
        "links": value.st_nlink,
    }


def _provider_input_cache_context(job: dict, provider: str, adapter: dict) -> dict | None:
    cache_root_value = job.get("providerInputCacheRoot")
    input_sha = adapter.get("inputSHA256")
    if not isinstance(cache_root_value, (str, Path)) or not re.fullmatch(r"[0-9a-f]{64}", str(input_sha or "")):
        return None
    components = adapter.get("inputComponentsSHA256", {})
    if not isinstance(components, dict) or any(
        not isinstance(key, str) or not isinstance(value, str)
        or not re.fullmatch(r"[0-9a-f]{64}", value)
        for key, value in components.items()
    ):
        return None
    cache_root = Path(cache_root_value)
    if cache_root.is_symlink():
        raise ValueError("provider input cache root is a symlink")
    cache_root.mkdir(parents=True, exist_ok=True)
    cache_root = cache_root.resolve(strict=True)
    provider_root = cache_root / provider
    if provider_root.is_symlink():
        raise ValueError("provider input cache directory is a symlink")
    provider_root.mkdir(exist_ok=True)
    if not provider_root.is_dir():
        raise ValueError("provider input cache path is not a directory")

    city_memberships = adapter.get("cities", {})
    if not isinstance(city_memberships, dict):
        return None
    descriptor = {
        "cacheLayer": NATIVE_PROVIDER_INPUT_CACHE_LAYER,
        "cacheVersion": NATIVE_PROVIDER_INPUT_CACHE_VERSION,
        "providerID": provider,
        "inputSHA256": input_sha,
        "inputComponentsSHA256": dict(sorted(components.items())),
        "kind": adapter.get("kind"),
        "agencyID": adapter.get("agencyID"),
        "sqlEnabled": adapter.get("sqlEnabled"),
        "identifierPrefix": adapter.get("identifierPrefix", ""),
        "stopPrefix": adapter.get("stopPrefix", ""),
        "mode": adapter.get("mode", ""),
        "timezone": adapter.get("timezone", ""),
        "publicIdentifierPrefix": adapter.get("publicIdentifierPrefix", ""),
        "normalizedInputSHA256": adapter.get("normalizedInputSHA256"),
        "normalizationFingerprint": adapter.get("normalizationFingerprint"),
        "source": adapter.get("source", {}),
        "normalizedInput": adapter.get("normalized") is not None,
        "cities": {
            str(city): sorted({str(stop) for stop in stops})
            for city, stops in sorted(city_memberships.items())
        },
        "explicitModeCities": sorted(str(city) for city in adapter.get("explicitModeCities", ())),
    }
    encoded = json.dumps(descriptor, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    key = hashlib.sha256(encoded.encode("utf-8")).hexdigest()
    lock = (provider_root / ".lock").open("a+b")
    try:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
    except BaseException:
        lock.close()
        raise
    return {
        "providerRoot": provider_root,
        "directory": provider_root / key,
        "database": provider_root / key / "provider.sqlite",
        "key": key,
        "inputSHA256": input_sha,
        "descriptorSHA256": key,
        "lock": lock,
    }


def _native_delta_cache_context(job: dict, delta_work: list[tuple[str, tuple[str, ...]]]) -> dict | None:
    cache_root_value = job.get("providerInputCacheRoot")
    baseline_record = job.get("baselineManifestRecord")
    if not isinstance(cache_root_value, (str, Path)) or not isinstance(baseline_record, dict):
        return None
    adapters = job.get("adapters")
    if not isinstance(adapters, dict):
        return None

    provider_inputs = {}
    for provider, adapter in sorted(adapters.items()):
        if not isinstance(adapter, dict):
            return None
        provider_inputs[provider] = {
            name: adapter.get(name)
            for name in (
                "inputSHA256", "inputComponentsSHA256", "kind", "agencyID", "sqlEnabled",
                "identifierPrefix", "stopPrefix", "mode", "timezone", "publicIdentifierPrefix",
                "normalizedInputSHA256", "normalizationFingerprint", "source",
                "cities", "explicitModeCities",
            )
        }
        provider_inputs[provider]["normalizedInput"] = adapter.get("normalized") is not None
    descriptor = {
        "cacheLayer": NATIVE_DELTA_CACHE_LAYER,
        "cacheVersion": NATIVE_DELTA_CACHE_VERSION,
        "baselineReleaseID": job.get("baselineReleaseID"),
        "baselineManifestRecord": baseline_record,
        "providerInputs": provider_inputs,
        "preparedDeltaProviders": sorted(job.get("preparedDeltaProviders", ())),
        "groups": [
            {"groupID": key, "members": list(members)}
            for key, members in delta_work
        ],
    }
    try:
        encoded = json.dumps(
            descriptor, ensure_ascii=False, sort_keys=True, separators=(",", ":"),
        )
    except (TypeError, ValueError):
        return None

    cache_root = Path(cache_root_value)
    if cache_root.is_symlink():
        raise ValueError("native delta cache root is a symlink")
    cache_root.mkdir(parents=True, exist_ok=True)
    cache_root = cache_root.resolve(strict=True)
    provider_root = cache_root / NATIVE_DELTA_CACHE_PROVIDER
    if provider_root.is_symlink():
        raise ValueError("native delta cache directory is a symlink")
    provider_root.mkdir(exist_ok=True)
    if not provider_root.is_dir():
        raise ValueError("native delta cache path is not a directory")
    key = hashlib.sha256(encoded.encode("utf-8")).hexdigest()
    lock = (provider_root / ".lock").open("a+b")
    try:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
    except BaseException:
        lock.close()
        raise
    return {
        "providerRoot": provider_root,
        "directory": provider_root / key,
        "key": key,
        "descriptor": descriptor,
        "lock": lock,
    }


def _read_native_delta_cache(
    context: dict, delta_work: list[tuple[str, tuple[str, ...]]],
) -> dict[str, dict]:
    directory = context["directory"]
    if not directory.exists():
        return {}
    if directory.is_symlink() or not directory.is_dir():
        return {}
    manifest_path = directory / "manifest.json"
    if manifest_path.is_symlink() or not manifest_path.is_file():
        return {}
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        if not isinstance(manifest, dict):
            return {}
        groups = manifest.get("groups") if isinstance(manifest, dict) else None
        outputs = manifest.get("cachedOutputs") if isinstance(manifest, dict) else None
        if (
            manifest.get("cacheLayer") != NATIVE_DELTA_CACHE_LAYER
            or manifest.get("cacheVersion") != NATIVE_DELTA_CACHE_VERSION
            or manifest.get("status") != "complete"
            or manifest.get("providerID") != NATIVE_DELTA_CACHE_PROVIDER
            or manifest.get("key") != context["key"]
            or manifest.get("descriptor") != context["descriptor"]
            or not isinstance(groups, list)
            or not isinstance(outputs, list)
        ):
            return {}
        expected = {
            index: (group_id, members)
            for index, (group_id, members) in enumerate(delta_work)
        }
        output_by_path = {
            output.get("path"): output
            for output in outputs
            if isinstance(output, dict) and isinstance(output.get("path"), str)
        }
        cached = {}
        seen_indices = set()
        for group in groups:
            if not isinstance(group, dict):
                continue
            index = group.get("groupIndex")
            if not isinstance(index, int) or isinstance(index, bool) or index in seen_indices:
                continue
            seen_indices.add(index)
            expected_group = expected.get(index)
            filename = group.get("output")
            if (
                expected_group is None
                or group.get("groupID") != expected_group[0]
                or group.get("members") != list(expected_group[1])
                or not isinstance(group.get("metrics"), dict)
                or not isinstance(filename, str)
                or Path(filename).name != filename
                or not filename.startswith(f"delta-{index:03d}-")
                or not filename.endswith(".sqlite")
            ):
                continue
            output = output_by_path.get(filename)
            path = directory / filename
            try:
                if (
                    not isinstance(output, dict)
                    or output.get("size") != path.stat(follow_symlinks=False).st_size
                    or path.is_symlink()
                    or not path.is_file()
                    or output.get("fileIdentity") != _provider_input_cache_file_identity(path)
                ):
                    continue
                assert_sealed(path)
            except (OSError, ValueError, BuildBlocked):
                continue
            group_id = expected_group[0]
            cached[group_id] = {
                "path": str(path),
                "identity": list(identity(path)),
                "members": list(expected_group[1]),
                "metrics": group["metrics"],
            }
        return cached
    except (OSError, ValueError, TypeError, KeyError, json.JSONDecodeError):
        return {}


def _publish_native_delta_cache(
    context: dict,
    delta_work: list[tuple[str, tuple[str, ...]]],
    group_index: int,
    group_record: dict,
) -> dict | None:
    final_directory = context["directory"]
    if final_directory.is_symlink():
        return None
    provider_root = context["providerRoot"]
    if not final_directory.exists():
        final_directory.mkdir()
    if not final_directory.is_dir():
        return None
    previous_manifest_path = final_directory / "manifest.json"
    previous_manifest = None
    if previous_manifest_path.exists() or previous_manifest_path.is_symlink():
        if previous_manifest_path.is_symlink():
            return None
        try:
            previous_manifest = json.loads(previous_manifest_path.read_text(encoding="utf-8"))
        except (OSError, ValueError, TypeError):
            return None
        if (
            not isinstance(previous_manifest, dict)
            or
            previous_manifest.get("cacheLayer") != NATIVE_DELTA_CACHE_LAYER
            or previous_manifest.get("cacheVersion") != NATIVE_DELTA_CACHE_VERSION
            or previous_manifest.get("providerID") != NATIVE_DELTA_CACHE_PROVIDER
            or previous_manifest.get("key") != context["key"]
            or previous_manifest.get("descriptor") != context["descriptor"]
            or previous_manifest.get("status") != "complete"
        ):
            return None
    elif any(final_directory.iterdir()):
        unexpected = [
            path for path in final_directory.iterdir()
            if not path.is_file()
            or path.is_symlink()
            or not (
                re.fullmatch(r"delta-[0-9]{3}-[a-f0-9]{32}\.sqlite", path.name)
                or re.fullmatch(r"manifest\.json\.tmp-[a-f0-9]{32}", path.name)
            )
        ]
        if unexpected:
            return None

    expected_group = delta_work[group_index] if 0 <= group_index < len(delta_work) else None
    if expected_group is None or group_record.get("members") != list(expected_group[1]):
        return None
    group_id = expected_group[0]
    cached = _read_native_delta_cache(context, delta_work)
    if group_id in cached:
        return cached[group_id]

    source = Path(str(group_record["path"]))
    if source.is_symlink() or not source.is_file():
        return None
    expected_identity = group_record.get("identity")
    if expected_identity is not None and list(identity(source)) != list(expected_identity):
        return None
    filename = f"delta-{group_index:03d}-{uuid.uuid4().hex}.sqlite"
    target = final_directory / filename
    manifest_temp = final_directory / f"manifest.json.tmp-{uuid.uuid4().hex}"
    source_moved = False
    manifest_replaced = False
    old_files = set()
    if isinstance(previous_manifest, dict):
        for previous_group in previous_manifest.get("groups", []):
            if (
                isinstance(previous_group, dict)
                and previous_group.get("groupIndex") == group_index
                and isinstance(previous_group.get("output"), str)
            ):
                old_files.add(final_directory / previous_group["output"])
    try:
        if source.stat().st_dev != final_directory.stat().st_dev:
            return None
        os.replace(source, target)
        source_moved = True
        target.chmod(0o444)
        with target.open("rb") as stream:
            os.fsync(stream.fileno())
        file_identity = _provider_input_cache_file_identity(target)
        prior = _read_native_delta_cache(context, delta_work)
        prior[group_id] = {
            "path": str(target),
            "identity": list(identity(target)),
            "members": list(expected_group[1]),
            "metrics": group_record["metrics"],
        }
        group_indexes = {key: index for index, (key, _) in enumerate(delta_work)}
        groups = []
        outputs = []
        for key in sorted(prior, key=lambda value: group_indexes[value]):
            index = group_indexes[key]
            record = prior[key]
            output_path = Path(record["path"])
            output_identity = _provider_input_cache_file_identity(output_path)
            output_name = output_path.name
            groups.append({
                "groupIndex": index,
                "groupID": key,
                "members": list(record["members"]),
                "output": output_name,
                "metrics": record["metrics"],
            })
            outputs.append({
                "path": output_name,
                "size": output_identity["size"],
                "fileIdentity": output_identity,
            })
        manifest = {
            "cacheLayer": NATIVE_DELTA_CACHE_LAYER,
            "cacheVersion": NATIVE_DELTA_CACHE_VERSION,
            "providerID": NATIVE_DELTA_CACHE_PROVIDER,
            "key": context["key"],
            "descriptor": context["descriptor"],
            "createdAt": datetime.now(timezone.utc).isoformat(),
            "status": "complete",
            "groups": groups,
            "cachedOutputs": outputs,
        }
        with manifest_temp.open("x", encoding="utf-8") as stream:
            json.dump(manifest, stream, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        manifest_temp.chmod(0o444)
        os.replace(manifest_temp, previous_manifest_path)
        manifest_replaced = True
        sync_directory(final_directory)
        sync_directory(provider_root)
    except BaseException:
        cached_after_publish = _read_native_delta_cache(context, delta_work)
        if group_id in cached_after_publish:
            return cached_after_publish[group_id]
        if source_moved and target.exists() and not source.exists():
            try:
                os.replace(target, source)
            except OSError:
                if manifest_replaced:
                    raise BuildBlocked("prepared delta cache publication could not be recovered")
                raise
        raise
    finally:
        if manifest_temp.exists() and not manifest_temp.is_symlink():
            with suppress(OSError):
                manifest_temp.unlink()
    for old_path in old_files:
        old = Path(old_path)
        if old != target and old.parent == final_directory and old.is_file() and not old.is_symlink():
            with suppress(OSError):
                old.unlink()
    referenced_files = {Path(output["path"]).name for output in outputs}
    for orphan in final_directory.iterdir():
        if orphan.name in referenced_files or orphan.name == "manifest.json":
            continue
        if orphan.is_symlink() or not orphan.is_file():
            continue
        if (
            re.fullmatch(r"delta-[0-9]{3}-[a-f0-9]{32}\.sqlite", orphan.name)
            or re.fullmatch(r"manifest\.json\.tmp-[a-f0-9]{32}", orphan.name)
        ):
            with suppress(OSError):
                orphan.unlink()
    return {
        "path": str(target),
        "identity": list(identity(target)),
        "members": list(expected_group[1]),
        "metrics": group_record["metrics"],
    }


def _release_native_delta_cache_context(context: dict, *, discard: bool) -> None:
    directory = context["directory"]
    provider_root = context["providerRoot"]
    lock = context.get("lock")
    try:
        if discard and directory.exists() and not directory.is_symlink():
            if directory.parent != provider_root or directory.resolve(strict=True).parent != provider_root:
                raise ValueError("native delta cache path escaped its owner")
            shutil.rmtree(directory)
    except OSError as error:
        emit_event(
            "FAIL",
            operation="native-delta-cache-cleanup",
            stage="native-write",
            details={"errorType": type(error).__name__, "cleanupDeferred": True},
        )
    finally:
        if lock is not None:
            try:
                fcntl.flock(lock.fileno(), fcntl.LOCK_UN)
            finally:
                lock.close()


def _read_provider_input_cache(context: dict, provider: str) -> Path | None:
    directory = context["directory"]
    if not directory.exists():
        return None
    if directory.is_symlink() or not directory.is_dir():
        return None
    manifest_path = directory / "manifest.json"
    database = directory / "provider.sqlite"
    if manifest_path.is_symlink() or not manifest_path.is_file():
        return None
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        if not isinstance(manifest, dict):
            return None
        outputs = manifest.get("cachedOutputs")
        if (
            manifest.get("cacheLayer") != NATIVE_PROVIDER_INPUT_CACHE_LAYER
            or manifest.get("cacheVersion") != NATIVE_PROVIDER_INPUT_CACHE_VERSION
            or manifest.get("providerID") != provider
            or manifest.get("status") != "complete"
            or manifest.get("key") != context["key"]
            or manifest.get("inputSHA256") != context["inputSHA256"]
            or manifest.get("descriptorSHA256") != context["descriptorSHA256"]
            or not isinstance(outputs, list)
            or len(outputs) != 1
            or not isinstance(outputs[0], dict)
            or outputs[0].get("path") != "provider.sqlite"
            or database.is_symlink()
            or not database.is_file()
            or outputs[0].get("size") != database.stat(follow_symlinks=False).st_size
            or outputs[0].get("fileIdentity") != _provider_input_cache_file_identity(database)
        ):
            return None
        assert_sealed(database)
        return database
    except (OSError, ValueError, TypeError, json.JSONDecodeError):
        return None


def _publish_provider_input_cache(context: dict, provider: str, temporary_directory: Path) -> Path:
    database = temporary_directory / "provider.sqlite"
    database.chmod(0o444)
    file_identity = _provider_input_cache_file_identity(database)
    manifest = {
        "cacheLayer": NATIVE_PROVIDER_INPUT_CACHE_LAYER,
        "cacheVersion": NATIVE_PROVIDER_INPUT_CACHE_VERSION,
        "providerID": provider,
        "key": context["key"],
        "descriptorSHA256": context["descriptorSHA256"],
        "inputSHA256": context["inputSHA256"],
        "createdAt": datetime.now(timezone.utc).isoformat(),
        "status": "complete",
        "cachedOutputs": [{
            "path": "provider.sqlite",
            "size": file_identity["size"],
            "fileIdentity": file_identity,
        }],
    }
    manifest_path = temporary_directory / "manifest.json"
    with manifest_path.open("x", encoding="utf-8") as stream:
        json.dump(manifest, stream, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        stream.write("\n")
        stream.flush()
        os.fsync(stream.fileno())
    manifest_path.chmod(0o444)
    sync_directory(temporary_directory)
    final_directory = context["directory"]
    os.replace(temporary_directory, final_directory)
    sync_directory(context["providerRoot"])
    return final_directory / "provider.sqlite"


def _release_provider_input_cache_locks(job: dict) -> None:
    locks = job.pop("_providerInputCacheLocks", [])
    for lock in locks:
        try:
            fcntl.flock(lock.fileno(), fcntl.LOCK_UN)
        except OSError:
            pass
        lock.close()


def pin_database(release: Path) -> tuple[Path, tuple]:
    database = regular_file(release, DATABASE)
    assert_sealed(database)
    return database, identity(database)


def open_readonly(database: Path) -> sqlite3.Connection:
    return sqlite3.connect(database.as_uri() + "?mode=ro&immutable=1", uri=True)


def schema(connection: sqlite3.Connection) -> list[tuple]:
    return connection.execute(
        "SELECT type,name,tbl_name,sql FROM sqlite_schema WHERE name NOT LIKE 'sqlite_%' ORDER BY type,name"
    ).fetchall()


def try_copy_on_write_clone(source: Path, target: Path) -> bool:
    """Clone a sealed file only when the filesystem offers independent COW inodes."""
    if source.stat().st_dev != target.parent.stat().st_dev:
        return False
    if sys.platform == "darwin":
        clonefile = getattr(ctypes.CDLL(None, use_errno=True), "clonefile", None)
        if clonefile is None:
            return False
        clonefile.argtypes = (ctypes.c_char_p, ctypes.c_char_p, ctypes.c_int)
        clonefile.restype = ctypes.c_int
        if clonefile(os.fsencode(source), os.fsencode(target), 0) == 0:
            return True
        error_number = ctypes.get_errno()
        if error_number in CLONE_UNAVAILABLE:
            return False
        raise OSError(error_number, os.strerror(error_number), target)
    if sys.platform != "linux":
        return False
    with source.open("rb") as input_file:
        fd = os.open(target, os.O_CREAT | os.O_EXCL | os.O_WRONLY, source.stat().st_mode & 0o777)
        try:
            try:
                fcntl.ioctl(fd, LINUX_FICLONE, input_file.fileno())
            except BaseException:
                target.unlink()
                raise
        except OSError as error:
            if error.errno in CLONE_UNAVAILABLE:
                return False
            raise
        finally:
            os.close(fd)
    return True


def clone_database(source: Path, target: Path) -> sqlite3.Connection:
    if target.exists() or target.is_symlink():
        raise BuildBlocked("staging SQLite destination must be new")
    assert_sealed(source)
    original = identity(source)
    started = time.monotonic()
    emit_event("START", operation="sqlite-staging-clone", stage="incremental-sqlite",
               details={"databaseBytes": original[2]})
    cloned = try_copy_on_write_clone(source, target)
    if cloned:
        assert_sealed(target)
        if (target.stat().st_size != original[2] or target.stat().st_nlink != 1
                or os.path.samefile(source, target) or identity(source) != original):
            raise BuildBlocked("filesystem clone is not an independent copy of the sealed baseline")
    connection = sqlite3.connect(target)
    try:
        if connection.execute("PRAGMA journal_mode=OFF").fetchone()[0] != "off":
            raise BuildBlocked("disposable SQLite journal policy was not applied")
        connection.execute("PRAGMA synchronous=FULL")
        connection.execute("PRAGMA temp_store=FILE")
        connection.execute("PRAGMA cache_size=-65536")
        if not cloned:
            with closing(open_readonly(source)) as baseline:
                page_size = baseline.execute("PRAGMA page_size").fetchone()[0]
                progress = ProgressReporter("sqlite-staging-clone", stage="incremental-sqlite")

                def report_backup(_status, remaining, total):
                    progress((total - remaining) * page_size, total * page_size, int(remaining == 0), 1)

                baseline.backup(connection, pages=2048, progress=report_backup)
        if target.stat().st_nlink != 1 or os.path.samefile(source, target) or identity(source) != original:
            raise BuildBlocked("staging SQLite must have an independent inode")
        emit_event(
            "PASS", operation="sqlite-staging-clone", stage="incremental-sqlite",
            elapsed_seconds=time.monotonic() - started,
            details={"cloneMethod": "copy-on-write" if cloned else "sqlite-backup",
                     "databaseBytes": target.stat().st_size},
        )
        return connection
    except BaseException:
        connection.close()
        raise


def source_registry(repository: Path) -> dict:
    sources = {"germany": {"kind": "germany", "identifierPrefix": "", "stopPrefix": "",
                            "timezone": "Europe/Berlin", "mode": "canonical"}}
    austrian_rows = load_austrian_sources(repository / "config/austrian-sources.json")
    austrian_city_owners: dict[str, list[str]] = {}
    austrian_row_by_id = {str(row["id"]): row for row in austrian_rows}
    for row in austrian_rows:
        sources[row["id"]] = {
            "kind": "austria", "identifierPrefix": row["identifierPrefix"],
            "stopPrefix": "" if row.get("preserveStopIDs") else row["identifierPrefix"],
            "preserveStopIDs": row.get("preserveStopIDs") is True,
            "timezone": "Europe/Vienna", "mode": "exact-stop-with-parent-fallback",
            "cityIDs": sorted(row["cities"]),
        }
        for city_id in row["cities"]:
            austrian_city_owners.setdefault(str(city_id), []).append(str(row["id"]))
    parent = {provider_id: provider_id for provider_id in austrian_row_by_id}

    def find(provider_id: str) -> str:
        while parent[provider_id] != provider_id:
            parent[provider_id] = parent[parent[provider_id]]
            provider_id = parent[provider_id]
        return provider_id

    for members in austrian_city_owners.values():
        if len(members) > 1:
            root = find(members[0])
            for provider_id in members[1:]:
                parent[find(provider_id)] = root
    components: dict[str, list[str]] = {}
    for provider_id in sorted(parent):
        components.setdefault(find(provider_id), []).append(provider_id)
    for members in components.values():
        if len(members) < 2:
            continue
        group_id = "austria-city-overlap-" + "-".join(members)
        for provider_id in members:
            sources[provider_id]["mergeGroup"] = group_id
    for row in load_external_gtfs_sources(repository / "config/external-gtfs-sources.json"):
        prefix = str(row["identifierPrefix"])
        sources[row["id"]] = {
            "kind": "external", "identifierPrefix": prefix,
            "stopPrefix": str(row.get("staticStopIDPrefix", row.get("namespace") or prefix)),
            "timezone": row.get("timezone", "Europe/Berlin"), "mode": row.get("staticDepartureMode") or "canonical",
            "publicIdentifierPrefix": row.get("staticIdentifierPrefix", ""),
            "preserveNativeIDs": row.get("preserveNativeIDs") is True,
            "sqlEnabled": row.get("importIntoStaticDepartures", False), "mergeGroup": row.get("mergeGroup"),
            "components": [item["id"] for item in row.get("feedBundle", [])],
            "agencyID": row.get("agencyID"), "source": row,
        }
    return sources


def verified_input(root: Path, evidence: dict) -> Path:
    if not isinstance(evidence, dict):
        raise BuildBlocked("pinned input evidence must be an object")
    relative = evidence.get("path", "")
    if not isinstance(relative, str) or not relative:
        raise BuildBlocked("pinned input path required")
    path = regular_file(root, relative)
    expected_size = evidence.get("size")
    identity = evidence.get("fileIdentity")
    if isinstance(identity, dict):
        value = path.stat(follow_symlinks=False)
        observed = {
            "device": value.st_dev,
            "inode": value.st_ino,
            "size": value.st_size,
            "mtimeNs": value.st_mtime_ns,
            "ctimeNs": value.st_ctime_ns,
        }
        if identity == observed and expected_size == value.st_size:
            return path
    if record(path)["sha256"] != evidence.get("sha256"):
        raise BuildBlocked(f"pinned input checksum mismatch: {path.name}")
    return path


def adapter_archives(source_id: str, adapter: dict, raw: dict, root: Path) -> tuple[list[Path], list[Path]]:
    components = raw.get("components", {})
    if not isinstance(components, dict):
        raise BuildBlocked(f"{source_id}: component provenance must be an object")
    order = adapter.get("components", [])
    annual = adapter["kind"] == "austria" and bool(components)
    if set(order) != set(components) and not annual:
        raise BuildBlocked(f"{source_id}: incomplete compound feed evidence")
    archives = [verified_input(root, components[key]) for key in order] if order else [verified_input(root, raw)]
    pinned = list(archives)
    if annual:
        pinned.extend(verified_input(root, components[key]) for key in sorted(components))
    return archives, pinned


def adapter_inputs(source_id: str, adapter: dict, raw: dict, root: Path, source, *,
                   require_memberships: bool = True) -> dict:
    if adapter["kind"] == "external":
        if not adapter["sqlEnabled"]:
            raise BuildBlocked(f"{source_id}: package-only source requires a full rebuild")
        if adapter["agencyID"] and adapter["components"]:
            raise BuildBlocked(f"{source_id}: compound plus agency-filtered input needs a bounded adapter")
        adapter = adapter | {"cityIDs": sorted(str(item["id"]) for item in load_external_cities(adapter["source"], REPO))}
    archive, pinned = adapter_archives(source_id, adapter, raw, root)
    order = adapter.get("components", [])
    cities = None
    if require_memberships:
        city_path = verified_input(root, raw.get("sqliteMemberships", {}))
        cities = read_object(city_path)
        if "cityIDs" in adapter and list(sorted(cities)) != adapter["cityIDs"]:
            raise BuildBlocked(f"{source_id}: membership cities differ from adapter configuration")
        if not cities or any(not isinstance(stops, list) or not stops
                             or any(not isinstance(stop, str) or not stop for stop in stops)
                             for stops in cities.values()):
            raise BuildBlocked(f"{source_id}: incomplete pinned stop memberships")
        pinned.append(city_path)
    normalized = None
    normalized_input_sha256 = None
    normalization_fingerprint = None
    if "phase2Receipt" in raw and (adapter.get("source") or {}).get("routeTypes") is None:
        if adapter["kind"] != "external" or adapter["agencyID"] or len(archive) != 1:
            raise BuildBlocked(f"{source_id}: Phase 2 normalization does not cover this adapter")
        receipt_path = verified_input(root, raw["phase2Receipt"])
        receipt = read_object(receipt_path)
        generator = content_key({
            name: record(REPO / "scripts" / name)["sha256"] for name in GENERATORS
        }, "phase2-generator-files")
        if receipt.get("schemaVersion") != 1 or receipt.get("generatorFingerprint") != generator:
            raise BuildBlocked(f"{source_id}: unrecognized Phase 2 generator evidence")
        entry = receipt.get("sources", {}).get(source_id, {})
        config = adapter["source"]
        group_members = configured_group_members(source_registry(REPO), source_id)
        recipe = {"componentIDs": order, "fingerprint": content_key({
            "config": config,
            "cities": load_external_cities(config, REPO),
            "mergeGroupMembers": group_members if len(group_members) > 1 else (),
        }, "phase2-provider-config")}
        if entry.get("structuralKeys", {}).get("normalization") != structural_keys(source, recipe)["normalization"]:
            raise BuildBlocked(f"{source_id}: normalized input does not match the planned archive")
        relative = "structural/normalized.sqlite"
        normalized = regular_file(receipt_path.parent, f"phase2-artifacts/{source_id}/{relative}")
        assert_sealed(normalized)
        normalized_record = entry.get("files", {}).get(relative)
        if record(normalized) != normalized_record:
            raise BuildBlocked(f"{source_id}: normalized input checksum mismatch")
        if not isinstance(normalized_record, dict) or not isinstance(normalized_record.get("sha256"), str):
            raise BuildBlocked(f"{source_id}: normalized input checksum evidence is incomplete")
        normalized_input_sha256 = normalized_record["sha256"]
        normalization_fingerprint = receipt["generatorFingerprint"]
        pinned += [receipt_path, normalized]
    worker_fields = ("kind", "identifierPrefix", "stopPrefix", "timezone", "mode", "publicIdentifierPrefix", "agencyID")
    worker_adapter = {name: adapter[name] for name in worker_fields if name in adapter}
    if source is not None:
        worker_adapter["inputSHA256"] = source.archive.sha256
        worker_adapter["inputComponentsSHA256"] = {
            name: archive.sha256 for name, archive in sorted(source.archives().items())
        }
    else:
        worker_adapter["inputSHA256"] = raw.get("sha256")
        worker_adapter["inputComponentsSHA256"] = {
            str(name): str(item["sha256"])
            for name, item in sorted(raw.get("components", {}).items())
            if isinstance(item, dict) and isinstance(item.get("sha256"), str)
        }
    worker_adapter["source"] = {
        key: adapter["source"][key] for key in ("agencyID", "routeTypes", "stopIDFromCode", "omitUntimedNonRevenueTrips")
        if key in (adapter.get("source") or {})
    }
    worker_adapter["normalizedInputSHA256"] = normalized_input_sha256
    worker_adapter["normalizationFingerprint"] = normalization_fingerprint
    return worker_adapter | {"archives": [str(path) for path in archive], "cities": cities,
                      "normalized": str(normalized) if normalized else None,
                      "pinnedInputs": {str(path): identity(path) for path in pinned}}


def calendar_adapter_inputs(source_id: str, adapter: dict, raw: dict, root: Path) -> dict:
    supported = adapter.get("kind") in {"germany", "austria"} or (
        adapter.get("kind") == "external" and adapter.get("sqlEnabled") is True
        and not adapter.get("agencyID")
    )
    if not supported:
        raise BuildBlocked(f"{source_id}: calendar-only importer is unsupported")
    archives, pinned = adapter_archives(source_id, adapter, raw, root)
    fields = ("identifierPrefix", "agencyID")
    result = {name: adapter[name] for name in fields if name in adapter} | {
        "source": {key: adapter["source"][key] for key in ("agencyID", "routeTypes", "stopIDFromCode", "omitUntimedNonRevenueTrips")
                   if key in (adapter.get("source") or {})},
        "kind": adapter.get("kind"),
        "archives": [str(path) for path in archives],
        "pinnedInputs": {str(path): identity(path) for path in pinned},
    }
    if adapter.get("kind") == "external":
        result["sqlEnabled"] = adapter.get("sqlEnabled") is True
    return result


def import_provider_calendar(
    connection: sqlite3.Connection,
    provider: str,
    adapter: dict,
) -> set[str]:
    """Apply provider calendar changes and return service IDs whose dates changed."""
    if adapter.get("kind") not in {"external", "germany", "austria"}:
        raise BuildBlocked(f"{provider}: calendar-only importer is unsupported")
    if adapter.get("kind") == "external" and adapter.get("sqlEnabled") is not True:
        raise BuildBlocked(f"{provider}: package-only source requires a full rebuild")
    archive_paths = [Path(path) for path in adapter["archives"]]
    if not archive_paths:
        raise BuildBlocked(f"{provider}: calendar input archive is missing")

    if adapter["kind"] == "austria" and len(archive_paths) > 1:
        raise BuildBlocked(f"{provider}: Austrian annual sources require window-aware calendar preparation")

    names = ("phase3_calendar_new", "phase3_calendar_dates_new", "phase3_calendar_services_new",
             "phase3_calendar_services_old", "phase3_calendar_services_changed")
    connection.execute("""CREATE TEMP TABLE phase3_calendar_new (
        service_id TEXT PRIMARY KEY, start_date TEXT NOT NULL, end_date TEXT NOT NULL,
        monday INTEGER NOT NULL, tuesday INTEGER NOT NULL, wednesday INTEGER NOT NULL,
        thursday INTEGER NOT NULL, friday INTEGER NOT NULL, saturday INTEGER NOT NULL,
        sunday INTEGER NOT NULL) WITHOUT ROWID""")
    connection.execute("""CREATE TEMP TABLE phase3_calendar_dates_new (
        service_id TEXT NOT NULL, service_date TEXT NOT NULL, exception_type INTEGER NOT NULL,
        PRIMARY KEY(service_id, service_date)) WITHOUT ROWID""")
    connection.execute("""CREATE TEMP TABLE phase3_calendar_services_new (
        service_id TEXT PRIMARY KEY) WITHOUT ROWID""")
    connection.execute("""CREATE TEMP TABLE phase3_calendar_services_old (
        service_id TEXT PRIMARY KEY) WITHOUT ROWID""")
    connection.execute("""CREATE TEMP TABLE phase3_calendar_services_changed (
        service_id TEXT PRIMARY KEY) WITHOUT ROWID""")

    try:
        prefix = adapter.get("identifierPrefix", "")
        saw_calendar_table = False
        for archive_path in archive_paths:
            with zipfile.ZipFile(archive_path) as raw_archive:
                with closing(scoped_adapter_archive(raw_archive, adapter)) as selected:
                    members = set(selected.namelist())
                    if {"calendar.txt", "calendar_dates.txt"} & members:
                        saw_calendar_table = True
                    if "calendar.txt" in members:
                        for row in gtfs_rows(selected, "calendar.txt"):
                            service_id = prefix + str(row.get("service_id", "")).strip()
                            if not service_id:
                                continue
                            values = (
                                service_id,
                                str(row.get("start_date", "")).strip(),
                                str(row.get("end_date", "")).strip(),
                                *(int(row.get(day, "0") or 0) for day in
                                  ("monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday")),
                            )
                            existing = connection.execute(
                                "SELECT * FROM phase3_calendar_new WHERE service_id=?", (service_id,),
                            ).fetchone()
                            if existing is not None and tuple(existing) != values:
                                raise BuildBlocked(f"{provider}: conflicting duplicate calendar service {service_id}")
                            if existing is None:
                                connection.execute("INSERT INTO phase3_calendar_new VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                                                   values)
                    if "calendar_dates.txt" in members:
                        for row in gtfs_rows(selected, "calendar_dates.txt"):
                            service_id = prefix + str(row.get("service_id", "")).strip()
                            service_date = str(row.get("date", "")).strip()
                            if not service_id or not service_date:
                                continue
                            values = (service_id, service_date, int(row.get("exception_type", "0") or 0))
                            existing = connection.execute(
                                """SELECT * FROM phase3_calendar_dates_new
                                   WHERE service_id=? AND service_date=?""", values[:2],
                            ).fetchone()
                            if existing is not None and tuple(existing) != values:
                                raise BuildBlocked(
                                    f"{provider}: conflicting duplicate calendar exception {service_id}/{service_date}"
                                )
                            if existing is None:
                                connection.execute("INSERT INTO phase3_calendar_dates_new VALUES (?, ?, ?)", values)
        if not saw_calendar_table:
            raise BuildBlocked(f"{provider}: candidate contains no calendar tables")

        invalid_calendar = connection.execute(
            """SELECT 1 FROM phase3_calendar_new
               WHERE length(start_date)<>8 OR start_date GLOB '*[^0-9]*'
                  OR length(end_date)<>8 OR end_date GLOB '*[^0-9]*' OR start_date>end_date
                  OR monday NOT IN (0,1) OR tuesday NOT IN (0,1) OR wednesday NOT IN (0,1)
                  OR thursday NOT IN (0,1) OR friday NOT IN (0,1)
                  OR saturday NOT IN (0,1) OR sunday NOT IN (0,1) LIMIT 1""",
        ).fetchone()
        invalid_exceptions = connection.execute(
            """SELECT 1 FROM phase3_calendar_dates_new
               WHERE length(service_date)<>8 OR service_date GLOB '*[^0-9]*'
                  OR exception_type NOT IN (1,2) LIMIT 1""",
        ).fetchone()
        if invalid_calendar or invalid_exceptions:
            raise BuildBlocked(f"{provider}: candidate calendar rows are invalid")

        connection.execute("""INSERT OR IGNORE INTO phase3_calendar_services_new
            SELECT service_id FROM phase3_calendar_new
            UNION SELECT service_id FROM phase3_calendar_dates_new""")
        connection.execute("""INSERT OR IGNORE INTO phase3_calendar_services_old
            SELECT key_1 FROM provider_entities
            WHERE provider_id=? AND entity_type IN ('calendar','calendar_dates')""", (provider,))
        if not connection.execute("SELECT 1 FROM phase3_calendar_services_new LIMIT 1").fetchone():
            raise BuildBlocked(f"{provider}: candidate calendar tables contain no service IDs")

        shared_old_service = connection.execute("""SELECT 1 FROM provider_entities mine
            JOIN provider_entities other ON other.provider_id<>mine.provider_id
             AND other.key_1=mine.key_1 AND other.entity_type IN ('calendar','calendar_dates','trips')
            WHERE mine.provider_id=? AND mine.entity_type IN ('calendar','calendar_dates') LIMIT 1""",
            (provider,),
        ).fetchone()
        incoming_service_collision = connection.execute("""SELECT 1
            FROM provider_entities owner
            JOIN phase3_calendar_services_new candidate ON candidate.service_id=owner.key_1
            WHERE owner.provider_id<>? AND owner.entity_type IN ('calendar','calendar_dates')
            UNION ALL
            SELECT 1 FROM provider_entities trip_owner
            JOIN trips other_trip ON other_trip.trip_id=trip_owner.key_1
            JOIN phase3_calendar_services_new candidate ON candidate.service_id=other_trip.service_id
            WHERE trip_owner.provider_id<>? AND trip_owner.entity_type='trips' LIMIT 1""",
            (provider, provider),
        ).fetchone()
        if shared_old_service or incoming_service_collision:
            raise BuildBlocked(f"{provider}: shared service IDs require a full rebuild")

        unowned_calendar_collision = connection.execute("""SELECT 1
            FROM phase3_calendar_new incoming JOIN calendar existing
              ON existing.service_id=incoming.service_id
            WHERE NOT EXISTS (SELECT 1 FROM provider_entities owner
                WHERE owner.provider_id=? AND owner.entity_type='calendar'
                  AND owner.key_1=incoming.service_id) LIMIT 1""", (provider,)).fetchone()
        unowned_calendar_date_collision = connection.execute("""SELECT 1
            FROM phase3_calendar_dates_new incoming JOIN calendar_dates existing
              ON existing.service_id=incoming.service_id
             AND existing.service_date=incoming.service_date
            WHERE NOT EXISTS (SELECT 1 FROM provider_entities owner
                WHERE owner.provider_id=? AND owner.entity_type='calendar_dates'
                  AND owner.key_1=incoming.service_id AND owner.key_2=incoming.service_date) LIMIT 1""",
            (provider,),
        ).fetchone()
        if unowned_calendar_collision or unowned_calendar_date_collision:
            raise BuildBlocked(f"{provider}: calendar rows have unverified ownership")

        uncovered_trip_service = connection.execute("""SELECT 1 FROM trips trip
            JOIN provider_entities owner ON owner.provider_id=? AND owner.entity_type='trips'
             AND owner.key_1=trip.trip_id
            WHERE NOT EXISTS (SELECT 1 FROM phase3_calendar_services_new incoming
                              WHERE incoming.service_id=trip.service_id) LIMIT 1""",
            (provider,),
        ).fetchone()
        if uncovered_trip_service:
            raise BuildBlocked(f"{provider}: candidate calendar does not cover every owned trip service")

        connection.execute("""INSERT OR IGNORE INTO phase3_calendar_services_changed
            SELECT owner.key_1 FROM provider_entities owner JOIN calendar current
              ON current.service_id=owner.key_1
            WHERE owner.provider_id=? AND owner.entity_type='calendar'
              AND NOT EXISTS (
                  SELECT 1 FROM phase3_calendar_new incoming
                  WHERE incoming.service_id=current.service_id
                    AND incoming.start_date IS current.start_date
                    AND incoming.end_date IS current.end_date
                    AND incoming.monday=current.monday AND incoming.tuesday=current.tuesday
                    AND incoming.wednesday=current.wednesday AND incoming.thursday=current.thursday
                    AND incoming.friday=current.friday AND incoming.saturday=current.saturday
                    AND incoming.sunday=current.sunday
              )
            UNION
            SELECT incoming.service_id FROM phase3_calendar_new incoming
            WHERE NOT EXISTS (
                SELECT 1 FROM provider_entities owner JOIN calendar current
                  ON current.service_id=owner.key_1
                WHERE owner.provider_id=? AND owner.entity_type='calendar'
                  AND current.service_id=incoming.service_id
                  AND current.start_date IS incoming.start_date
                  AND current.end_date IS incoming.end_date
                  AND current.monday=incoming.monday AND current.tuesday=incoming.tuesday
                  AND current.wednesday=incoming.wednesday AND current.thursday=incoming.thursday
                  AND current.friday=incoming.friday AND current.saturday=incoming.saturday
                  AND current.sunday=incoming.sunday
            )
            UNION
            SELECT owner.key_1 FROM provider_entities owner
            WHERE owner.provider_id=? AND owner.entity_type='calendar_dates'
              AND NOT EXISTS (
                  SELECT 1 FROM phase3_calendar_dates_new incoming
                  WHERE incoming.service_id=owner.key_1 AND incoming.service_date=owner.key_2
                    AND CAST(incoming.exception_type AS TEXT)=owner.key_3
              )
            UNION
            SELECT incoming.service_id FROM phase3_calendar_dates_new incoming
            WHERE NOT EXISTS (
                SELECT 1 FROM provider_entities owner
                WHERE owner.provider_id=? AND owner.entity_type='calendar_dates'
                  AND owner.key_1=incoming.service_id AND owner.key_2=incoming.service_date
                  AND owner.key_3=CAST(incoming.exception_type AS TEXT)
            )""", (provider, provider, provider, provider))

        connection.execute("""DELETE FROM active_services
            WHERE service_id IN (SELECT service_id FROM phase3_calendar_services_changed)""")
        connection.execute("""DELETE FROM calendar
            WHERE service_id IN (SELECT key_1 FROM provider_entities
                WHERE provider_id=? AND entity_type='calendar')
              AND NOT EXISTS (SELECT 1 FROM phase3_calendar_new incoming
                WHERE incoming.service_id=calendar.service_id)""", (provider,))
        connection.execute("""UPDATE calendar AS current
            SET start_date=(SELECT incoming.start_date FROM phase3_calendar_new incoming
                            WHERE incoming.service_id=current.service_id),
                end_date=(SELECT incoming.end_date FROM phase3_calendar_new incoming
                          WHERE incoming.service_id=current.service_id),
                monday=(SELECT incoming.monday FROM phase3_calendar_new incoming
                        WHERE incoming.service_id=current.service_id),
                tuesday=(SELECT incoming.tuesday FROM phase3_calendar_new incoming
                         WHERE incoming.service_id=current.service_id),
                wednesday=(SELECT incoming.wednesday FROM phase3_calendar_new incoming
                           WHERE incoming.service_id=current.service_id),
                thursday=(SELECT incoming.thursday FROM phase3_calendar_new incoming
                          WHERE incoming.service_id=current.service_id),
                friday=(SELECT incoming.friday FROM phase3_calendar_new incoming
                        WHERE incoming.service_id=current.service_id),
                saturday=(SELECT incoming.saturday FROM phase3_calendar_new incoming
                          WHERE incoming.service_id=current.service_id),
                sunday=(SELECT incoming.sunday FROM phase3_calendar_new incoming
                        WHERE incoming.service_id=current.service_id)
            WHERE EXISTS (SELECT 1 FROM phase3_calendar_new incoming
                WHERE incoming.service_id=current.service_id
                  AND (incoming.start_date IS NOT current.start_date
                    OR incoming.end_date IS NOT current.end_date
                    OR incoming.monday<>current.monday OR incoming.tuesday<>current.tuesday
                    OR incoming.wednesday<>current.wednesday OR incoming.thursday<>current.thursday
                    OR incoming.friday<>current.friday OR incoming.saturday<>current.saturday
                    OR incoming.sunday<>current.sunday))""")
        connection.execute("""INSERT INTO calendar
            SELECT incoming.service_id,incoming.start_date,incoming.end_date,incoming.monday,
                   incoming.tuesday,incoming.wednesday,incoming.thursday,incoming.friday,
                   incoming.saturday,incoming.sunday
            FROM phase3_calendar_new incoming
            WHERE NOT EXISTS (SELECT 1 FROM calendar current
                              WHERE current.service_id=incoming.service_id)""")
        connection.execute("""DELETE FROM calendar_dates
            WHERE EXISTS (SELECT 1 FROM provider_entities owner
                WHERE owner.provider_id=? AND owner.entity_type='calendar_dates'
                  AND owner.key_1=calendar_dates.service_id AND owner.key_2=calendar_dates.service_date)
              AND NOT EXISTS (SELECT 1 FROM phase3_calendar_dates_new incoming
                WHERE incoming.service_id=calendar_dates.service_id
                  AND incoming.service_date=calendar_dates.service_date)""", (provider,))
        connection.execute("""UPDATE calendar_dates AS current
            SET exception_type=(SELECT incoming.exception_type
                FROM phase3_calendar_dates_new incoming
                WHERE incoming.service_id=current.service_id
                  AND incoming.service_date=current.service_date)
            WHERE EXISTS (SELECT 1 FROM phase3_calendar_dates_new incoming
                WHERE incoming.service_id=current.service_id
                  AND incoming.service_date=current.service_date
                  AND incoming.exception_type<>current.exception_type)""")
        connection.execute("""INSERT INTO calendar_dates
            SELECT incoming.service_id,incoming.service_date,incoming.exception_type
            FROM phase3_calendar_dates_new incoming
            WHERE NOT EXISTS (SELECT 1 FROM calendar_dates current
                WHERE current.service_id=incoming.service_id
                  AND current.service_date=incoming.service_date)""")
        connection.execute("""DELETE FROM provider_entities
            WHERE provider_id=? AND entity_type='calendar'
              AND NOT EXISTS (SELECT 1 FROM phase3_calendar_new incoming
                              WHERE incoming.service_id=provider_entities.key_1)""", (provider,))
        connection.execute("""INSERT OR IGNORE INTO provider_entities(
                entity_type,provider_id,key_1,key_2,key_3)
            SELECT 'calendar',?,service_id,'','' FROM phase3_calendar_new""", (provider,))
        connection.execute("""DELETE FROM provider_entities
            WHERE provider_id=? AND entity_type='calendar_dates'
              AND NOT EXISTS (SELECT 1 FROM phase3_calendar_dates_new incoming
                  WHERE incoming.service_id=provider_entities.key_1
                    AND incoming.service_date=provider_entities.key_2
                    AND CAST(incoming.exception_type AS TEXT)=provider_entities.key_3)""", (provider,))
        connection.execute("""INSERT OR IGNORE INTO provider_entities(
                entity_type,provider_id,key_1,key_2,key_3)
            SELECT 'calendar_dates',?,service_id,service_date,CAST(exception_type AS TEXT)
            FROM phase3_calendar_dates_new""", (provider,))

        for path, expected in adapter["pinnedInputs"].items():
            if tuple(expected) != identity(Path(path)):
                raise BuildBlocked(f"{provider}: pinned calendar input changed")
        return {
            str(service_id)
            for (service_id,) in connection.execute(
                "SELECT service_id FROM phase3_calendar_services_changed"
            )
        }
    finally:
        for name in names:
            connection.execute(f'DROP TABLE IF EXISTS temp."{name}"')


def owned_count(connection: sqlite3.Connection, provider_ids: list[str]) -> int:
    if not provider_ids:
        return 0
    params = ",".join("?" for _ in provider_ids)
    return connection.execute(
        f"""SELECT count(*) FROM stop_times WHERE trip_id IN (
            SELECT key_1 FROM provider_entities WHERE entity_type='trips' AND provider_id IN ({params}))""",
        provider_ids,
    ).fetchone()[0]


def touched_ids(connection: sqlite3.Connection, providers: list[str]) -> set[str]:
    return set(provider_city_ids(connection, providers)) if providers else set()


def uncovered_calendar_dates(connection: sqlite3.Connection, provider: str, dates: list[date]) -> list[date]:
    uncovered = []
    for day in dates:
        compact = day.strftime("%Y%m%d")
        calendar_rule = connection.execute(
            """SELECT 1 FROM calendar AS c
               JOIN provider_entities AS owner
                 ON owner.provider_id=? AND owner.entity_type='calendar' AND owner.key_1=c.service_id
               WHERE c.start_date<=? AND c.end_date>=?
                 AND (c.monday=1 OR c.tuesday=1 OR c.wednesday=1 OR c.thursday=1
                      OR c.friday=1 OR c.saturday=1 OR c.sunday=1)
                 AND EXISTS (SELECT 1 FROM trips AS t WHERE t.service_id=c.service_id
                     AND EXISTS (SELECT 1 FROM provider_entities AS trip_owner
                         WHERE trip_owner.provider_id=? AND trip_owner.entity_type='trips'
                           AND trip_owner.key_1=t.trip_id)
                     AND EXISTS (SELECT 1 FROM stop_times AS st WHERE st.trip_id=t.trip_id))
               LIMIT 1""",
            (provider, compact, compact, provider),
        ).fetchone()
        explicit_service = connection.execute(
            """SELECT 1 FROM calendar_dates AS d
               JOIN provider_entities AS owner
                 ON owner.provider_id=? AND owner.entity_type='calendar_dates'
                AND owner.key_1=d.service_id AND owner.key_2=d.service_date
               WHERE d.service_date=? AND d.exception_type=1
                 AND EXISTS (SELECT 1 FROM trips AS t WHERE t.service_id=d.service_id
                     AND EXISTS (SELECT 1 FROM provider_entities AS trip_owner
                         WHERE trip_owner.provider_id=? AND trip_owner.entity_type='trips'
                           AND trip_owner.key_1=t.trip_id)
                     AND EXISTS (SELECT 1 FROM stop_times AS st WHERE st.trip_id=t.trip_id))
               LIMIT 1""",
            (provider, compact, provider),
        ).fetchone()
        if calendar_rule is None and explicit_service is None:
            uncovered.append(day)
    return uncovered


def update_window(
    connection: sqlite3.Connection,
    provider: str,
    window: dict,
    calendar_evidence: dict | None = None,
    *,
    commit: bool = True,
    previous_window: dict | None = None,
    reprocess_existing_dates: bool = False,
    update_metrics: dict | None = None,
) -> None:
    from scripts.incremental_build_planner import Window

    dates = Window.parse(window)
    allowed_no_service: set[str] = set()
    if calendar_evidence is not None:
        if calendar_evidence.get("schemaVersion") != 1 or calendar_evidence.get("complete") is not True:
            raise BuildBlocked(f"{provider}: verified complete calendar evidence is required")
        if calendar_evidence.get("coverageStatus") not in {"confirmed-full", "confirmed-no-service"}:
            raise BuildBlocked(f"{provider}: calendar evidence status is not complete")
        raw_sha = calendar_evidence.get("rawSHA256")
        expected_sha = calendar_evidence.get("expectedRawSHA256")
        if not isinstance(raw_sha, str) or raw_sha != expected_sha:
            raise BuildBlocked(f"{provider}: calendar evidence is not bound to the verified input")
        if calendar_evidence.get("requiredWindow") != {
            "validFrom": dates.start.isoformat(), "validThrough": dates.end.isoformat(),
        }:
            raise BuildBlocked(f"{provider}: calendar evidence window differs from the requested window")
        raw_no_service = calendar_evidence.get("noServiceDates")
        raw_coverage = calendar_evidence.get("coverageDates")
        raw_service = calendar_evidence.get("serviceDates")
        if not all(isinstance(value, list) for value in (raw_no_service, raw_coverage, raw_service)):
            raise BuildBlocked(f"{provider}: calendar evidence date sets are invalid")
        for values in (raw_no_service, raw_coverage, raw_service):
            if any(not isinstance(value, str) for value in values):
                raise BuildBlocked(f"{provider}: calendar evidence contains a non-string date")
            try:
                if any(date.fromisoformat(value).isoformat() != value for value in values):
                    raise ValueError("noncanonical date")
            except ValueError as error:
                raise BuildBlocked(f"{provider}: calendar evidence contains an invalid date") from error
            if values != sorted(set(values)):
                raise BuildBlocked(f"{provider}: calendar evidence dates are not unique and sorted")
        expected_dates = {
            (dates.start + timedelta(days=offset)).isoformat()
            for offset in range((dates.end - dates.start).days + 1)
        }
        if (len(set(raw_no_service)) != len(raw_no_service)
                or set(raw_no_service) & set(raw_service)
                or set(raw_coverage) != set(raw_no_service) | set(raw_service)
                or set(raw_coverage) != expected_dates):
            raise BuildBlocked(f"{provider}: calendar evidence does not partition the requested window")
        if (calendar_evidence["coverageStatus"] == "confirmed-no-service" and raw_service
                or calendar_evidence["coverageStatus"] == "confirmed-full" and not raw_service):
            raise BuildBlocked(f"{provider}: calendar evidence status conflicts with service dates")
        allowed_no_service = set(raw_no_service)

    if connection.execute(
        """SELECT 1 FROM provider_entities mine JOIN provider_entities other
           ON mine.key_1=other.key_1 AND other.provider_id<>mine.provider_id
           WHERE mine.provider_id=? AND mine.entity_type IN ('calendar','calendar_dates')
             AND other.entity_type IN ('calendar','calendar_dates') LIMIT 1""", (provider,),
    ).fetchone():
        raise BuildBlocked(f"{provider}: shared service IDs require a full rebuild")
    requested = [dates.start + timedelta(days=offset) for offset in range((dates.end - dates.start).days + 1)]
    max_departure = connection.execute(
        """SELECT max(s.departure_seconds) FROM stop_times s WHERE s.trip_id IN (
            SELECT key_1 FROM provider_entities WHERE provider_id=? AND entity_type='trips')""",
        (provider,),
    ).fetchone()[0] or 0
    # Include overnight service and allow for the local DST transition.
    lookback_days = max_departure // 86400 + 1
    target_start = dates.start - timedelta(days=lookback_days)
    target_end = dates.end
    target_dates = [
        target_start + timedelta(days=offset)
        for offset in range((target_end - target_start).days + 1)
    ]
    deleted_rows = 0
    processed_dates = target_dates
    update_mode = "window-rebuild"
    if previous_window is not None:
        previous = Window.parse(previous_window)
        previous_start = previous.start - timedelta(days=lookback_days)
        previous_end = previous.end
        previous_dates = {
            previous_start + timedelta(days=offset)
            for offset in range((previous_end - previous_start).days + 1)
        }
        processed_dates = (
            target_dates
            if reprocess_existing_dates
            else [day for day in target_dates if day not in previous_dates]
        )
        cursor = connection.execute(
            """DELETE FROM active_services
               WHERE service_id IN (
                   SELECT key_1 FROM provider_entities
                   WHERE provider_id=? AND entity_type IN ('calendar','calendar_dates')
               ) AND (service_date<? OR service_date>?)""",
            (provider, target_start.strftime("%Y%m%d"), target_end.strftime("%Y%m%d")),
        )
        deleted_rows = max(0, cursor.rowcount)
        update_mode = "calendar-delta" if reprocess_existing_dates else "window-delta"
    else:
        connection.execute(
            """DELETE FROM active_services WHERE service_id IN (
               SELECT key_1 FROM provider_entities
               WHERE provider_id=? AND entity_type IN ('calendar','calendar_dates'))""",
            (provider,),
        )
    inserted_rows = populate_active_services(
        connection, processed_dates, [provider], commit=False
    )
    if update_metrics is not None:
        update_metrics.update({
            "mode": update_mode,
            "processedDates": len(processed_dates),
            "targetDates": len(target_dates),
            "activeServiceRowsDeleted": deleted_rows,
            "activeServiceRowsInserted": inserted_rows,
        })
    missing = uncovered_calendar_dates(connection, provider, requested)
    missing = [day for day in missing if day.isoformat() not in allowed_no_service]
    if missing:
        raise BuildBlocked(
            f"{provider}: calendar coverage is unproven for "
            f"{missing[0].isoformat()} through {missing[-1].isoformat()}"
        )
    if commit:
        connection.commit()



class CanonicalTripsInput:
    """Read native trip fields where the package normalizer may supply defaults."""

    def __init__(self, normalized: NormalizedProviderContext, archive: zipfile.ZipFile) -> None:
        self.normalized = normalized
        self.archive = archive

    def namelist(self):
        return self.normalized.namelist()

    def iter_table(self, filename):
        if filename == "trips.txt":
            yield from gtfs_rows(self.archive, filename)
        else:
            yield from self.normalized.iter_table(filename)


def import_provider(
    connection: sqlite3.Connection,
    provider: str,
    adapter: dict,
    workspace: Path,
    *,
    delta_stop_times: bool = False,
    stop_times_delta_metrics: dict[str, int] | None = None,
    stage_runner=None,
) -> None:
    parameters = {"provider_id": provider, "identifier_prefix": adapter["identifierPrefix"],
                  "stop_id_prefix": adapter["stopPrefix"],
                  "delta_stop_times": delta_stop_times,
                  "stop_times_delta_metrics": stop_times_delta_metrics}
    if stage_runner is not None:
        parameters["stage_runner"] = stage_runner
    if adapter["normalized"]:
        path = Path(adapter["normalized"])
        assert_sealed(path)
        with closing(NormalizedProviderContext.from_database(path)) as normalized, zipfile.ZipFile(
            adapter["archives"][0],
        ) as raw:
            populate_gtfs(connection, CanonicalTripsInput(normalized, raw), commit=False, **parameters)
    else:
        archives = [Path(path) for path in adapter["archives"]]
        if adapter["kind"] == "austria" and len(archives) > 1:
            raise BuildBlocked(f"{provider}: Austrian annual sources require window-aware scoped preparation")
        bundle = workspace / "bundle.zip"
        archive = archives[0]
        try:
            if len(archives) > 1:
                sys.path.insert(0, str(REPO / "scripts"))
                try:
                    from prepare_gtfs_artifacts import merge_gtfs_feed_bundle

                    merge_gtfs_feed_bundle(archives, bundle)
                finally:
                    sys.path.pop(0)
                archive = bundle
            with zipfile.ZipFile(archive) as feed, closing(scoped_adapter_archive(feed, adapter)) as selected:
                populate_gtfs(connection, selected, commit=False, **parameters)
        finally:
            bundle.unlink(missing_ok=True)
    for path, expected in adapter["pinnedInputs"].items():
        if tuple(expected) != identity(Path(path)):
            raise BuildBlocked(f"{provider}: pinned import input changed")
    for city, stops in sorted(adapter["cities"].items()):
        identifier(city, "city ID")
        for stop in set(stops):
            if connection.execute(
                "SELECT 1 FROM provider_entities WHERE provider_id=? AND entity_type='raw_stops' AND key_1=?",
                (provider, stop),
            ).fetchone() is None:
                raise BuildBlocked(f"{provider}: unknown stop in city membership")
        register_city_stops(connection, provider, ((city, stop) for stop in sorted(set(stops))))
        # Canonical Germany releases use the implicit default for these cities.
        if adapter["kind"] != "germany" or city in adapter.get("explicitModeCities", ()):
            register_city_mode(connection, provider, city, adapter["mode"], adapter["timezone"],
                               adapter["stopPrefix"] if adapter["kind"] == "external" else "",
                               adapter.get("publicIdentifierPrefix", ""))


def prepare_provider_datasets(job: dict, workspace: Path) -> dict[str, Path]:
    """Materialize changed providers before the active SQLite writer is acquired."""
    workspace = workspace.resolve(strict=True)
    if not workspace.is_dir() or workspace.is_symlink():
        raise BuildBlocked("provider preparation workspace is not a real directory")
    prepared_paths: dict[str, Path] = {}
    persistent_paths: set[Path] = set()
    temporary_cache_directories: set[Path] = set()
    cache_locks: list = []
    try:
        providers = list(job["adapters"].items())
        for provider_number, (provider, adapter) in enumerate(providers, start=1):
            started = time.monotonic()
            cache_context = None
            cache_status = "DISABLED"
            temporary_cache_directory = None
            try:
                cache_context = _provider_input_cache_context(job, provider, adapter)
                if cache_context is not None:
                    cache_locks.append(cache_context["lock"])
                    cached_path = _read_provider_input_cache(cache_context, provider)
                    if cached_path is not None:
                        prepared_paths[provider] = cached_path
                        persistent_paths.add(cached_path)
                        cache_status = "HIT"
                    elif cache_context["directory"].exists():
                        cache_status = "BYPASS_INVALID"
                        cache_context["lock"].close()
                        cache_locks.remove(cache_context["lock"])
                        cache_context = None
                    else:
                        cache_status = "MISS"
                        temporary_cache_directory = Path(tempfile.mkdtemp(
                            prefix=f".{cache_context['key']}.tmp-",
                            dir=cache_context["providerRoot"],
                        ))
                        temporary_cache_directories.add(temporary_cache_directory)
                        prepared_paths[provider] = temporary_cache_directory / "provider.sqlite"
            except (OSError, ValueError, TypeError) as error:
                if cache_context is not None:
                    lock = cache_context.get("lock")
                    if lock in cache_locks:
                        cache_locks.remove(lock)
                        lock.close()
                cache_context = None
                cache_status = "SKIP_" + type(error).__name__
            if cache_status == "HIT":
                cached_path = prepared_paths[provider]
                emit_event(
                    "PROGRESS",
                    operation="provider-input-preparation",
                    stage="incremental-preflight",
                    provider_id=provider,
                    elapsed_seconds=time.monotonic() - started,
                    details={
                        "state": "completed",
                        "providerNumber": provider_number,
                        "providerCount": len(providers),
                        "cacheStatus": "HIT",
                        "allocatedBytes": cached_path.stat().st_blocks * 512,
                    },
                )
                continue

            prepared_path = prepared_paths.get(provider)
            if prepared_path is None:
                prepared_path = workspace / f"native-provider-inputs-{uuid.uuid4().hex}.sqlite"
                prepared_paths[provider] = prepared_path
            connection = connect_provider_staging(prepared_path)
            emit_event(
                "START",
                operation="provider-input-preparation",
                stage="incremental-preflight",
                provider_id=provider,
                details={
                    "providerNumber": provider_number,
                    "providerCount": len(providers),
                    "adapterKind": adapter.get("kind"),
                    "archiveCount": len(adapter.get("archives", [])),
                    "preparedInputCache": cache_status,
                },
            )

            def observe_import_stage(
                stage_name: str,
                callback,
                *,
                provider_id=provider,
                provider_index=provider_number,
                output_path=prepared_path,
            ):
                stage_started_at = time.monotonic()
                emit_event(
                    "START",
                    operation="provider-input-stage",
                    stage="incremental-preflight",
                    provider_id=provider_id,
                    details={
                        "providerNumber": provider_index,
                        "providerCount": len(providers),
                        "table": stage_name,
                    },
                )
                row_count = callback()
                emit_event(
                    "PROGRESS",
                    operation="provider-input-stage",
                    stage="incremental-preflight",
                    provider_id=provider_id,
                    elapsed_seconds=time.monotonic() - stage_started_at,
                    details={
                        "state": "completed",
                        "providerNumber": provider_index,
                        "providerCount": len(providers),
                        "table": stage_name,
                        "rowsProcessed": int(row_count) if isinstance(row_count, int) else None,
                        "allocatedBytes": output_path.stat().st_blocks * 512
                        if output_path.exists() else 0,
                    },
                )
                return row_count

            try:
                import_provider(
                    connection,
                    provider,
                    adapter,
                    workspace,
                    stage_runner=observe_import_stage,
                )
                connection.commit()
                if connection.execute("PRAGMA integrity_check").fetchall() != [("ok",)]:
                    raise BuildBlocked(f"{provider}: prepared provider integrity_check failed")
                if connection.execute("PRAGMA foreign_key_check").fetchone() is not None:
                    raise BuildBlocked(f"{provider}: prepared provider foreign_key_check failed")
                connection.commit()
            finally:
                connection.close()
            assert_sealed(prepared_path)
            if cache_context is not None and cache_status == "MISS":
                try:
                    cached_path = _publish_provider_input_cache(
                        cache_context, provider, temporary_cache_directory,
                    )
                    temporary_cache_directories.discard(temporary_cache_directory)
                    prepared_paths[provider] = cached_path
                    persistent_paths.add(cached_path)
                    cache_status = "PUBLISHED"
                except OSError as error:
                    if error.errno == errno.ENOSPC:
                        raise
                    cache_status = "MISS_NOT_PERSISTED"
                except (ValueError, TypeError):
                    cache_status = "MISS_NOT_PERSISTED"
            emit_event(
                "PROGRESS",
                operation="provider-input-preparation",
                stage="incremental-preflight",
                provider_id=provider,
                elapsed_seconds=time.monotonic() - started,
                details={
                    "state": "completed",
                    "providerNumber": provider_number,
                    "providerCount": len(providers),
                    "cacheStatus": cache_status,
                    "allocatedBytes": prepared_paths[provider].stat().st_blocks * 512,
                },
            )
    except BaseException:
        for prepared_path in prepared_paths.values():
            if prepared_path in persistent_paths:
                continue
            if any(prepared_path.is_relative_to(directory) for directory in temporary_cache_directories):
                continue
            for suffix in ("", "-wal", "-shm", "-journal"):
                prepared_path.with_name(prepared_path.name + suffix).unlink(missing_ok=True)
        for directory in temporary_cache_directories:
            if directory.exists() and not directory.is_symlink():
                shutil.rmtree(directory)
        for lock in cache_locks:
            try:
                fcntl.flock(lock.fileno(), fcntl.LOCK_UN)
            except OSError:
                pass
            lock.close()
        raise
    job["_persistentProviderInputPaths"] = {str(path) for path in persistent_paths}
    job["_temporaryProviderInputCacheDirectories"] = [str(path) for path in temporary_cache_directories]
    job["_providerInputCacheLocks"] = cache_locks
    return prepared_paths


_PREPARED_PROVIDER_TABLES = (
    ("raw_stops", "raw_stops", ("stop_id",)),
    ("routes", "routes", ("route_id",)),
    ("trips", "trips", ("trip_id",)),
    ("calendar", "calendar", ("service_id",)),
    ("calendar_dates", "calendar_dates", ("service_id", "service_date")),
    (
        "transfers",
        "transfers",
        ("from_stop_id", "to_stop_id", "from_trip_id", "to_trip_id", "from_route_id", "to_route_id"),
    ),
    ("pathways", "pathways", ("pathway_id",)),
)


def _prepared_provider_query(table: str, columns: list[str] | None = None) -> str:
    owner_join = {
        "raw_stops": "p.entity_type='raw_stops' AND p.key_1=t.stop_id",
        "routes": "p.entity_type='routes' AND p.key_1=t.route_id",
        "trips": "p.entity_type='trips' AND p.key_1=t.trip_id",
        "calendar": "p.entity_type='calendar' AND p.key_1=t.service_id",
        "calendar_dates": (
            "p.entity_type='calendar_dates' AND p.key_1=t.service_id "
            "AND p.key_2=t.service_date"
        ),
        "transfers": (
            "p.entity_type='transfers' AND p.key_1=(t.from_stop_id || char(31) || "
            "t.to_stop_id || char(31) || t.from_trip_id || char(31) || t.to_trip_id || "
            "char(31) || t.from_route_id || char(31) || t.to_route_id)"
        ),
        "pathways": (
            "p.entity_type='pathways' AND p.key_1=t.pathway_id "
            "AND p.key_2=t.from_stop_id AND p.key_3=t.to_stop_id"
        ),
    }
    if table not in owner_join:
        raise BuildBlocked(f"unsupported prepared provider table: {table}")
    selection = "*" if columns is None else ",".join(f't."{column}"' for column in columns)
    return f"SELECT {selection} FROM {table} AS t JOIN provider_entities AS p " \
           f"ON p.provider_id=? AND {owner_join[table]}"


def _prepared_provider_owner_clause(table: str) -> tuple[str, str]:
    entity_type = {
        "raw_stops": "raw_stops",
        "routes": "routes",
        "trips": "trips",
        "calendar": "calendar",
        "calendar_dates": "calendar_dates",
        "transfers": "transfers",
        "pathways": "pathways",
    }.get(table)
    owner_match = {
        "raw_stops": "p.key_1=t.stop_id",
        "routes": "p.key_1=t.route_id",
        "trips": "p.key_1=t.trip_id",
        "calendar": "p.key_1=t.service_id",
        "calendar_dates": "p.key_1=t.service_id AND p.key_2=t.service_date",
        "transfers": (
            "p.key_1=(t.from_stop_id || char(31) || t.to_stop_id || char(31) || "
            "t.from_trip_id || char(31) || t.to_trip_id || char(31) || "
            "t.from_route_id || char(31) || t.to_route_id)"
        ),
        "pathways": (
            "p.key_1=t.pathway_id AND p.key_2=t.from_stop_id AND p.key_3=t.to_stop_id"
        ),
    }.get(table)
    if entity_type is None or owner_match is None:
        raise BuildBlocked(f"unsupported prepared provider table: {table}")
    return entity_type, owner_match


def _destination_provider_table_query(
    table: str,
    columns: list[str],
    key_columns: tuple[str, ...],
    entity_type: str,
    provider_scope: tuple[str, ...],
) -> tuple[str, tuple[str, ...]]:
    """Build an ownership-driven read that probes the destination table by key."""
    lookup_columns = {
        "raw_stops": ("stop_id",),
        "routes": ("route_id",),
        "trips": ("trip_id",),
        "calendar": ("service_id",),
        "calendar_dates": ("service_id", "service_date"),
        "pathways": ("pathway_id", "from_stop_id", "to_stop_id"),
    }
    table_lookup_columns = lookup_columns.get(table)
    if table_lookup_columns is None:
        raise BuildBlocked(f"unsupported destination provider table: {table}")
    if not provider_scope:
        raise BuildBlocked("destination provider scope is empty")

    owner_columns = tuple(f"key_{index}" for index in range(1, len(table_lookup_columns) + 1))
    selected_columns = ",".join(f't."{column}"' for column in columns)
    owner_select = ",".join(f'p."{column}"' for column in owner_columns)
    owner_match = " AND ".join(
        f'o."{owner_column}"=t."{table_column}"'
        for owner_column, table_column in zip(owner_columns, table_lookup_columns)
    )
    ordered_keys = ",".join(f't."{column}"' for column in key_columns)
    placeholders = ",".join("?" for _ in provider_scope)
    sql = (
        f"WITH owned_keys({','.join(owner_columns)}) AS MATERIALIZED ("
        f"SELECT DISTINCT {owner_select} FROM provider_entities AS p "
        "INDEXED BY provider_entities_by_provider "
        f"WHERE p.provider_id IN ({placeholders}) AND p.entity_type=?) "
        f'SELECT {selected_columns} FROM owned_keys AS o CROSS JOIN "{table}" AS t '
        f"WHERE {owner_match} ORDER BY {ordered_keys}"
    )
    return sql, (*provider_scope, entity_type)


def _destination_provider_table_rows(
    destination: sqlite3.Connection,
    table: str,
    columns: list[str],
    key_columns: tuple[str, ...],
    entity_type: str,
    provider_scope: tuple[str, ...],
):
    """Yield each destination row owned by a provider scope exactly once."""
    if table != "transfers":
        query, parameters = _destination_provider_table_query(
            table, columns, key_columns, entity_type, provider_scope,
        )
        return destination.execute(query, parameters), None

    placeholders = ",".join("?" for _ in provider_scope)
    owner_rows = destination.execute(
        "SELECT DISTINCT p.key_1 FROM provider_entities AS p "
        "INDEXED BY provider_entities_by_provider "
        f"WHERE p.provider_id IN ({placeholders}) AND p.entity_type=? ORDER BY p.key_1",
        (*provider_scope, entity_type),
    )
    scope_table = "phase7_transfer_scope"
    destination.execute(f'DROP TABLE IF EXISTS temp."{scope_table}"')
    destination.execute(
        f'CREATE TEMP TABLE "{scope_table}" ('
        "from_stop_id TEXT NOT NULL,to_stop_id TEXT NOT NULL,"
        "from_trip_id TEXT NOT NULL,to_trip_id TEXT NOT NULL,"
        "from_route_id TEXT NOT NULL,to_route_id TEXT NOT NULL,"
        "PRIMARY KEY(from_stop_id,to_stop_id,from_trip_id,to_trip_id,from_route_id,to_route_id)"
        ") WITHOUT ROWID"
    )
    transfer_keys = []
    for (encoded_key,) in owner_rows:
        parts = str(encoded_key).split("\x1f")
        if len(parts) != 6:
            raise BuildBlocked("destination transfer ownership key is malformed")
        transfer_keys.append(tuple(parts))
        if len(transfer_keys) >= 5_000:
            destination.executemany(
                f'INSERT OR IGNORE INTO temp."{scope_table}" VALUES (?,?,?,?,?,?)',
                transfer_keys,
            )
            transfer_keys.clear()
    if transfer_keys:
        destination.executemany(
            f'INSERT OR IGNORE INTO temp."{scope_table}" VALUES (?,?,?,?,?,?)',
            transfer_keys,
        )

    predicates = " AND ".join(
        f'o."{column}"=t."{column}"' for column in key_columns
    )
    selected_columns = ",".join(f't."{column}"' for column in columns)
    ordered_keys = ",".join(f't."{column}"' for column in key_columns)
    query = (
        f'SELECT {selected_columns} FROM temp."{scope_table}" AS o '
        f'CROSS JOIN transfers AS t WHERE {predicates} ORDER BY {ordered_keys}'
    )
    return destination.execute(query), scope_table


def _destination_provider_agency_rows(
    destination: sqlite3.Connection,
    provider_scope: tuple[str, ...],
):
    """Read only agencies referenced by routes owned by the selected providers."""
    if not provider_scope:
        raise BuildBlocked("destination agency scope is empty")
    placeholders = ",".join("?" for _ in provider_scope)
    query = (
        "WITH owned_routes(route_id) AS MATERIALIZED ("
        "SELECT DISTINCT key_1 FROM provider_entities "
        "INDEXED BY provider_entities_by_provider "
        f"WHERE provider_id IN ({placeholders}) AND entity_type='routes'), "
        "owned_agencies(agency_id) AS MATERIALIZED ("
        "SELECT DISTINCT r.agency_id FROM owned_routes AS o "
        "CROSS JOIN routes AS r WHERE r.route_id=o.route_id AND r.agency_id<>'') "
        "SELECT a.agency_id,a.agency_name FROM owned_agencies AS o "
        "CROSS JOIN agencies AS a WHERE a.agency_id=o.agency_id ORDER BY a.agency_id"
    )
    return destination.execute(query, provider_scope)


def _prepared_table_rows(
    prepared: sqlite3.Connection,
    provider: str,
    table: str,
    columns: list[str],
    key_columns: tuple[str, ...],
):
    if table == "agencies":
        query = """SELECT DISTINCT a.agency_id,a.agency_name
                   FROM agencies a JOIN routes r ON r.agency_id=a.agency_id
                   JOIN provider_entities p ON p.provider_id=?
                     AND p.entity_type='routes' AND p.key_1=r.route_id
                   ORDER BY a.agency_id"""
    else:
        query = _prepared_provider_query(table, columns)
        query += " ORDER BY " + ",".join(f't."{column}"' for column in key_columns)
    return prepared.execute(query, (provider,))


def _prepared_group_rows(
    prepared_paths: dict[str, Path],
    provider_scope: tuple[str, ...],
    table: str,
    columns: list[str],
    key_columns: tuple[str, ...],
):
    """Merge ordered provider rows and keep the last imported row for each key."""
    key_positions = tuple(columns.index(column) for column in key_columns)
    connections: list[sqlite3.Connection] = []
    try:
        streams = []
        for rank, provider in enumerate(provider_scope):
            prepared = open_readonly(prepared_paths[provider])
            connections.append(prepared)
            cursor = _prepared_table_rows(prepared, provider, table, columns, key_columns)

            def tagged_rows(cursor=cursor, rank=rank):
                for row in cursor:
                    values = tuple(row)
                    key = tuple(values[position] for position in key_positions)
                    yield key, rank, values

            streams.append(tagged_rows())
        merged = heapq.merge(*streams, key=lambda row: (row[0], row[1]))
        current_key = None
        current_row = None
        for key, _rank, row in merged:
            if current_key is not None and key != current_key:
                yield current_row
            current_key = key
            current_row = row
        if current_row is not None:
            yield current_row
    finally:
        for prepared in connections:
            prepared.close()


def _prepare_structural_table_delta(
    destination_path: Path,
    prepared_paths: dict[str, Path],
    provider_scope: tuple[str, ...],
    delta: sqlite3.Connection,
    *,
    observe_staging,
    group_number: int = 0,
    group_count: int = 0,
) -> dict[str, dict[str, int]]:
    """Stage only changed structural rows before the active write transaction."""
    destination = open_readonly(destination_path)
    results: dict[str, dict[str, int]] = {}
    try:
        tables = (("agencies", "agencies", ("agency_id",)),) + _PREPARED_PROVIDER_TABLES
        for table_number, (table, entity_type, key_columns) in enumerate(tables, start=1):
            table_started_at = time.monotonic()
            last_progress_at = table_started_at
            emit_event(
                "START",
                operation="structural-delta-preparation",
                stage="incremental-preflight",
                provider_id="|".join(provider_scope),
                details={
                    "table": table,
                    "groupNumber": group_number,
                    "groupCount": group_count,
                    "tableNumber": table_number,
                    "tableCount": len(tables),
                },
            )
            destination_info = destination.execute(f'PRAGMA table_info("{table}")').fetchall()
            prepared_info = None
            for provider in provider_scope:
                with closing(open_readonly(prepared_paths[provider])) as prepared:
                    prepared_info = prepared.execute(
                        f'PRAGMA table_info("{table}")'
                    ).fetchall()
                if prepared_info:
                    break
            if not destination_info or not prepared_info:
                raise BuildBlocked(f"{provider_scope[0]}: prepared table is missing: {table}")
            destination_columns = [str(row[1]) for row in destination_info]
            prepared_columns = [str(row[1]) for row in prepared_info]
            derived_columns = {"canonical_stop_id", "terminal_stop_id"}
            columns = [column for column in prepared_columns
                       if column in destination_columns and column not in derived_columns]
            ignored_update_columns = {"source_order"} if table == "raw_stops" else set()
            if not set(key_columns) <= set(columns):
                raise BuildBlocked(f"{provider_scope[0]}: prepared key is missing for {table}")

            delta_table = f"structural_delta_{table}"
            delta_before_schema = []
            delta_target_schema = []
            for info in destination_info:
                column = str(info[1])
                if column in columns:
                    declared_type = str(info[2] or "")
                    delta_before_schema.append(
                        f'"__phase7_before_{column}" {declared_type}'.rstrip()
                    )
                    delta_target_schema.append(f'"{column}" {declared_type}'.rstrip())
            delta_schema = [*delta_before_schema, *delta_target_schema]
            delta.execute(
                f'CREATE TABLE "{delta_table}" '
                f'(operation TEXT NOT NULL,{",".join(delta_schema)})'
            )

            if table == "agencies":
                old_cursor = _destination_provider_agency_rows(destination, provider_scope)
                scope_table = None
            else:
                old_cursor, scope_table = _destination_provider_table_rows(
                    destination, table, columns, key_columns, entity_type, provider_scope,
                )
            old_rows = iter(old_cursor)
            incoming_rows = iter(_prepared_group_rows(
                prepared_paths, provider_scope, table, columns, key_columns,
            ))
            # Emit START before the first fetch; the old query used to hide a full
            # destination scan while waiting for this first row.
            old = next(old_rows, None)
            incoming = next(incoming_rows, None)
            key_positions = tuple(columns.index(column) for column in key_columns)
            ignored_update_positions = tuple(
                columns.index(column) for column in ignored_update_columns if column in columns
            )
            changed_fields = {
                column: 0 for column in columns
                if column not in key_columns and column not in ignored_update_columns
            }
            rows_read = rows_compared = rows_inserted = rows_updated = rows_unchanged = 0
            staged: list[tuple] = []

            def stage_rows() -> None:
                if not staged:
                    return
                placeholders = ",".join("?" for _ in range((len(columns) * 2) + 1))
                delta.executemany(
                    f'INSERT INTO "{delta_table}" VALUES ({placeholders})', staged,
                )
                staged.clear()
                observe_staging()
                delta.commit()
                observe_staging()

            while old is not None or incoming is not None:
                old_key = tuple(old[position] for position in key_positions) if old is not None else None
                new_key = tuple(incoming[position] for position in key_positions) if incoming is not None else None
                if incoming is None or (old is not None and old_key < new_key):
                    rows_read += 1
                    old = next(old_rows, None)
                elif old is None or new_key < old_key:
                    rows_read += 1
                    staged.append(("insert", *((None,) * len(columns)), *incoming))
                    rows_inserted += 1
                    incoming = next(incoming_rows, None)
                else:
                    rows_read += 2
                    rows_compared += 1
                    target = list(incoming)
                    for position in ignored_update_positions:
                        target[position] = old[position]
                    changed_positions = [
                        position for position, (previous, current) in enumerate(zip(old, target))
                        if previous != current
                    ]
                    if changed_positions:
                        staged.append(("update", *old, *target))
                        rows_updated += 1
                        for position in changed_positions:
                            changed_fields[columns[position]] += 1
                    else:
                        rows_unchanged += 1
                    old = next(old_rows, None)
                    incoming = next(incoming_rows, None)
                if len(staged) >= 5_000:
                    stage_rows()
                now = time.monotonic()
                if now - last_progress_at >= 45:
                    delta_bytes = int(delta.execute("PRAGMA page_count").fetchone()[0]) * int(
                        delta.execute("PRAGMA page_size").fetchone()[0]
                    )
                    emit_event(
                        "PROGRESS",
                        operation="structural-delta-preparation",
                        stage="incremental-preflight",
                        provider_id="|".join(provider_scope),
                        elapsed_seconds=now - table_started_at,
                        details={
                            "state": "running",
                            "table": table,
                            "groupNumber": group_number,
                            "groupCount": group_count,
                            "rowsRead": rows_read,
                            "rowsCompared": rows_compared,
                            "rowsChanged": rows_inserted + rows_updated,
                            "rowsInserted": rows_inserted,
                            "rowsUpdated": rows_updated,
                            "rowsDeleted": 0,
                            "rowsUnchanged": rows_unchanged,
                            "changedFields": changed_fields.copy(),
                            "stagingBytes": delta_bytes,
                            "freeBytes": free_bytes(destination_path.parent),
                        },
                    )
                    last_progress_at = now
            stage_rows()
            old_cursor.close()
            if scope_table is not None:
                destination.execute(f'DROP TABLE temp."{scope_table}"')
            results[table] = {
                "rowsRead": rows_read,
                "rowsComparedBeforeWrite": rows_compared,
                "rowsInserted": rows_inserted,
                "rowsUpdated": rows_updated,
                "rowsDeleted": 0,
                "rowsUnchanged": rows_unchanged,
                "rowsChanged": rows_inserted + rows_updated,
                "changedFields": changed_fields.copy(),
                "elapsedSeconds": round(time.monotonic() - table_started_at, 3),
            }
            emit_event(
                "PROGRESS",
                operation="structural-delta-preparation",
                stage="incremental-preflight",
                provider_id="|".join(provider_scope),
                details={
                    "table": table,
                    "groupNumber": group_number,
                    "groupCount": group_count,
                    "rowsRead": rows_read,
                    "rowsChanged": rows_inserted + rows_updated,
                    "rowsInserted": rows_inserted,
                    "rowsUpdated": rows_updated,
                    "rowsUnchanged": rows_unchanged,
                    "changedFields": changed_fields.copy(),
                    "elapsedSeconds": round(time.monotonic() - table_started_at, 3),
                    "freeBytes": free_bytes(destination_path.parent),
                },
            )
        return results
    finally:
        destination.close()


def _prepare_ownership_table_delta(
    destination_path: Path,
    prepared_paths: dict[str, Path],
    provider_scope: tuple[str, ...],
    delta: sqlite3.Connection,
    *,
    observe_staging,
    group_number: int = 0,
    group_count: int = 0,
) -> dict[str, dict[str, int]]:
    """Stage provider-ownership changes before the writer lock is acquired."""
    ownership_tables = (
        ("provider_entities", ("entity_type", "provider_id", "key_1", "key_2", "key_3")),
        ("provider_city_stops", ("provider_id", "city_id", "stop_id")),
        ("provider_city_modes", ("provider_id", "city_id")),
    )
    destination = open_readonly(destination_path)
    results: dict[str, dict[str, int]] = {}
    try:
        delta.execute(
            'CREATE TABLE "ownership_old_routes" '
            '(route_id TEXT PRIMARY KEY) WITHOUT ROWID'
        )
        delta.execute(
            'CREATE TABLE "ownership_old_route_agencies" '
            '(agency_id TEXT PRIMARY KEY) WITHOUT ROWID'
        )
        for provider in provider_scope:
            rows = destination.execute(
                "SELECT key_1 FROM provider_entities "
                "WHERE provider_id=? AND entity_type='routes' ORDER BY key_1",
                (provider,),
            )
            while batch := rows.fetchmany(5_000):
                delta.executemany(
                    'INSERT OR IGNORE INTO "ownership_old_routes" VALUES (?)', batch
                )
                observe_staging()
                delta.commit()
                observe_staging()
            agency_rows = destination.execute(
                """WITH owned_routes(route_id) AS MATERIALIZED (
                     SELECT DISTINCT key_1 FROM provider_entities
                     INDEXED BY provider_entities_by_provider
                     WHERE provider_id=? AND entity_type='routes'
                   )
                   SELECT DISTINCT route.agency_id
                   FROM owned_routes owner CROSS JOIN routes route
                   WHERE route.route_id=owner.route_id AND route.agency_id<>''
                   ORDER BY route.agency_id""",
                (provider,),
            )
            while batch := agency_rows.fetchmany(5_000):
                delta.executemany(
                    'INSERT OR IGNORE INTO "ownership_old_route_agencies" VALUES (?)', batch
                )
                observe_staging()
                delta.commit()
                observe_staging()
        for table, key_columns in ownership_tables:
            table_started_at = time.monotonic()
            last_progress_at = table_started_at
            info = destination.execute(f'PRAGMA table_info("{table}")').fetchall()
            columns = [str(row[1]) for row in info]
            if not set(key_columns) <= set(columns):
                raise BuildBlocked(f"ownership schema is incomplete for {table}")
            delta_table = f"ownership_delta_{table}"
            schema_columns = []
            for row in info:
                name = str(row[1])
                declared_type = str(row[2] or "")
                schema_columns.append(f'"{name}" {declared_type}'.rstrip())
            delta.execute(
                f'CREATE TABLE "{delta_table}" '
                f'(operation TEXT NOT NULL,{",".join(schema_columns)})'
            )
            placeholders = ",".join("?" for _ in columns)
            insert_sql = f'INSERT INTO "{delta_table}" VALUES (?,{placeholders})'
            key_positions = tuple(columns.index(column) for column in key_columns)
            rows_read = rows_compared = rows_inserted = rows_updated = rows_deleted = rows_unchanged = 0
            staged: list[tuple] = []

            emit_event(
                "START",
                operation="ownership-delta-preparation",
                stage="incremental-preflight",
                provider_id="|".join(provider_scope),
                details={
                    "table": table,
                    "groupNumber": group_number,
                    "groupCount": group_count,
                    "providerCount": len(provider_scope),
                },
            )

            def flush() -> None:
                if not staged:
                    return
                delta.executemany(insert_sql, staged)
                staged.clear()
                observe_staging()
                delta.commit()
                observe_staging()

            for provider in provider_scope:
                with closing(open_readonly(prepared_paths[provider])) as prepared:
                    quoted_columns = ",".join(f'"{column}"' for column in columns)
                    ordered_keys = ",".join(f'"{column}"' for column in key_columns)
                    old_rows = iter(destination.execute(
                        f'SELECT {quoted_columns} '
                        f'FROM "{table}" WHERE provider_id=? ORDER BY '
                        f'{ordered_keys}',
                        (provider,),
                    ))
                    incoming_rows = iter(prepared.execute(
                        f'SELECT {quoted_columns} '
                        f'FROM "{table}" WHERE provider_id=? ORDER BY '
                        f'{ordered_keys}',
                        (provider,),
                    ))
                    old = next(old_rows, None)
                    incoming = next(incoming_rows, None)
                    while old is not None or incoming is not None:
                        old_key = tuple(old[position] for position in key_positions) if old is not None else None
                        new_key = tuple(incoming[position] for position in key_positions) if incoming is not None else None
                        if incoming is None or (old is not None and old_key < new_key):
                            staged.append(("delete", *old))
                            rows_deleted += 1
                            rows_read += 1
                            old = next(old_rows, None)
                        elif old is None or new_key < old_key:
                            staged.append(("insert", *incoming))
                            rows_inserted += 1
                            rows_read += 1
                            incoming = next(incoming_rows, None)
                        else:
                            rows_read += 2
                            rows_compared += 1
                            if tuple(old) != tuple(incoming):
                                staged.append(("update", *incoming))
                                rows_updated += 1
                            else:
                                rows_unchanged += 1
                            old = next(old_rows, None)
                            incoming = next(incoming_rows, None)
                        if len(staged) >= 5_000:
                            flush()
                        if rows_read and rows_read % 10_000 == 0:
                            now = time.monotonic()
                            if now - last_progress_at >= 45:
                                delta_bytes = int(delta.execute("PRAGMA page_count").fetchone()[0]) * int(
                                    delta.execute("PRAGMA page_size").fetchone()[0]
                                )
                                emit_event(
                                    "PROGRESS",
                                    operation="ownership-delta-preparation",
                                    stage="incremental-preflight",
                                    provider_id="|".join(provider_scope),
                                    elapsed_seconds=now - table_started_at,
                                    details={
                                        "state": "running",
                                        "table": table,
                                        "groupNumber": group_number,
                                        "groupCount": group_count,
                                        "rowsRead": rows_read,
                                        "rowsCompared": rows_compared,
                                        "rowsChanged": rows_inserted + rows_updated + rows_deleted,
                                        "rowsInserted": rows_inserted,
                                        "rowsUpdated": rows_updated,
                                        "rowsDeleted": rows_deleted,
                                        "rowsUnchanged": rows_unchanged,
                                        "stagingBytes": delta_bytes,
                                        "freeBytes": free_bytes(destination_path.parent),
                                    },
                                )
                                last_progress_at = now
            flush()
            results[table] = {
                "rowsRead": rows_read,
                "rowsComparedBeforeWrite": rows_compared,
                "rowsInserted": rows_inserted,
                "rowsUpdated": rows_updated,
                "rowsDeleted": rows_deleted,
                "rowsUnchanged": rows_unchanged,
                "rowsChanged": rows_inserted + rows_updated + rows_deleted,
            }
            emit_event(
                "PROGRESS",
                operation="ownership-delta-preparation",
                stage="incremental-preflight",
                provider_id="|".join(provider_scope),
                details={
                    "table": table,
                    "groupNumber": group_number,
                    "groupCount": group_count,
                    "rowsRead": rows_read,
                    "rowsChanged": rows_inserted + rows_updated + rows_deleted,
                    "rowsInserted": rows_inserted,
                    "rowsUpdated": rows_updated,
                    "rowsDeleted": rows_deleted,
                    "rowsUnchanged": rows_unchanged,
                    "elapsedSeconds": round(time.monotonic() - table_started_at, 3),
                    "freeBytes": free_bytes(destination_path.parent),
                },
            )
        unique_old_route_count = int(delta.execute(
            'SELECT count(*) FROM "ownership_old_routes"'
        ).fetchone()[0])
        results["oldRouteIds"] = {
            "rowsRead": unique_old_route_count,
            "rowsChanged": unique_old_route_count,
        }
        old_route_agency_count = int(delta.execute(
            'SELECT count(*) FROM "ownership_old_route_agencies"'
        ).fetchone()[0])
        results["oldRouteAgencyIds"] = {
            "rowsRead": old_route_agency_count,
            "rowsChanged": old_route_agency_count,
        }
        return results
    finally:
        destination.close()


def _apply_prepared_structural_table_delta(
    destination: sqlite3.Connection,
    delta_path: Path,
    table: str,
    key_columns: tuple[str, ...],
    prepared_metrics: dict[str, int],
    provider_scope: tuple[str, ...] = (),
) -> dict[str, int]:
    delta_table = f"structural_delta_{table}"
    with closing(open_readonly(delta_path)) as delta:
        delta_info = delta.execute(f'PRAGMA table_info("{delta_table}")').fetchall()
        delta_columns = [str(row[1]) for row in delta_info]
        columns = [
            column for column in delta_columns
            if column != "operation" and not column.startswith("__phase7_before_")
        ]
        before_columns = [f"__phase7_before_{column}" for column in columns]
        if (
            not columns
            or not set(key_columns) <= set(columns)
            or delta_columns != ["operation", *before_columns, *columns]
        ):
            raise BuildBlocked(f"prepared structural delta is invalid: {table}")
        update_columns = [column for column in columns if column not in key_columns]
        placeholders = ",".join("?" for _ in columns)
        quoted_columns = ",".join(f'"{column}"' for column in columns)
        sql = f'INSERT INTO "{table}" ({quoted_columns}) VALUES ({placeholders})'
        if update_columns:
            conflict = ",".join(f'"{column}"' for column in key_columns)
            assignments = ",".join(
                f'"{column}"=excluded."{column}"' for column in update_columns
            )
            changed = " OR ".join(
                f'"{table}"."{column}" IS NOT excluded."{column}"'
                for column in update_columns
            )
            sql += f" ON CONFLICT({conflict}) DO UPDATE SET {assignments} WHERE {changed}"
        else:
            sql += " ON CONFLICT DO NOTHING"
        selected = ",".join(f'"{column}"' for column in delta_columns)
        rows = delta.execute(f'SELECT {selected} FROM "{delta_table}" ORDER BY rowid')
        batch_table = f"phase7_structural_batch_{table}"
        destination.execute(f'DROP TABLE IF EXISTS temp."{batch_table}"')
        batch_columns = ["operation TEXT NOT NULL"]
        batch_columns.extend(f'"baseline_{index}"' for index in range(len(columns)))
        batch_columns.extend(f'"target_{index}"' for index in range(len(columns)))
        destination.execute(
            f'CREATE TEMP TABLE "{batch_table}" ({",".join(batch_columns)})'
        )
        batch_insert = (
            f'INSERT INTO temp."{batch_table}" VALUES '
            f'({",".join("?" for _ in range((len(columns) * 2) + 1))})'
        )
        target_positions = {column: index for index, column in enumerate(columns)}
        join = " AND ".join(
            f't."{column}"=d."target_{target_positions[column]}"'
            for column in key_columns
        )
        target_matches = " AND ".join(
            f't."{column}" IS d."target_{index}"'
            for index, column in enumerate(columns)
        )
        baseline_matches = " AND ".join(
            f't."{column}" IS d."baseline_{index}"'
            for index, column in enumerate(columns)
        )
        row_exists = f't."{key_columns[0]}" IS NOT NULL'
        insert_conflict = (
            f"(d.operation='insert' AND {row_exists} AND NOT ({target_matches}))"
        )
        update_conflict = (
            f"(d.operation='update' AND (NOT ({row_exists}) OR "
            f"(NOT ({target_matches}) AND NOT ({baseline_matches}))))"
        )
        duplicate_query = (
            f'SELECT count(*), '
            f'COALESCE(sum(CASE WHEN d.operation=\'insert\' THEN 1 ELSE 0 END),0), '
            f'COALESCE(sum(CASE WHEN d.operation=\'update\' THEN 1 ELSE 0 END),0) '
            f'FROM temp."{batch_table}" AS d JOIN "{table}" AS t ON {join} '
            f'WHERE ({target_matches}) AND '
            f"(d.operation='insert' OR NOT ({baseline_matches}))"
        )
        selected_keys = ",".join(
            f'd."target_{target_positions[column]}"' for column in key_columns
        )
        conflict_query = (
            f'SELECT {selected_keys} '
            f'FROM temp."{batch_table}" AS d LEFT JOIN "{table}" AS t ON {join} '
            f'WHERE ({insert_conflict} OR {update_conflict}) LIMIT 1'
        )
        changed_rows = 0
        duplicate_rows = duplicate_inserts = duplicate_updates = 0
        try:
            while batch := rows.fetchmany(5_000):
                prepared_batch = []
                target_batch = []
                for row in batch:
                    operation = str(row[0])
                    if operation not in {"insert", "update"}:
                        raise BuildBlocked(f"prepared structural delta has invalid operation: {table}")
                    baseline = tuple(row[1:1 + len(columns)])
                    target = tuple(row[1 + len(columns):])
                    prepared_batch.append((operation, *baseline, *target))
                    target_batch.append(target)
                destination.executemany(batch_insert, prepared_batch)
                conflict = destination.execute(conflict_query).fetchone()
                if conflict is not None:
                    conflict_key = tuple(conflict)
                    scope = "|".join(provider_scope) or "unknown"
                    raise BuildBlocked(
                        f"prepared structural delta conflicts with an already-applied target: "
                        f"table={table};providers={scope};key={conflict_key}"
                    )
                duplicate_count, duplicate_insert_count, duplicate_update_count = (
                    destination.execute(duplicate_query).fetchone()
                )
                duplicate_rows += int(duplicate_count or 0)
                duplicate_inserts += int(duplicate_insert_count or 0)
                duplicate_updates += int(duplicate_update_count or 0)
                changed_rows += max(0, destination.executemany(sql, target_batch).rowcount)
                destination.execute(f'DELETE FROM temp."{batch_table}"')
        finally:
            destination.execute(f'DROP TABLE IF EXISTS temp."{batch_table}"')
    expected = int(prepared_metrics.get("rowsChanged", -1))
    expected_changes = expected - duplicate_rows
    if expected < 0 or expected_changes < 0 or changed_rows != expected_changes:
        scope = "|".join(provider_scope) or "unknown"
        raise BuildBlocked(
            f"prepared structural delta no longer matches the SQLite baseline: "
            f"table={table};providers={scope};expected={expected};"
            f"alreadyApplied={duplicate_rows};actual={changed_rows}"
        )
    return {
        "rowsRead": int(prepared_metrics.get("rowsRead", 0)),
        "rowsReadBeforeWrite": int(prepared_metrics.get("rowsRead", 0)),
        "rowsComparedBeforeWrite": int(prepared_metrics.get("rowsComparedBeforeWrite", 0)),
        "rowsChanged": changed_rows,
        "rowsInserted": int(prepared_metrics.get("rowsInserted", 0)) - duplicate_inserts,
        "rowsUpdated": int(prepared_metrics.get("rowsUpdated", 0)) - duplicate_updates,
        "rowsDeleted": int(prepared_metrics.get("rowsDeleted", 0)),
        "rowsUnchanged": int(prepared_metrics.get("rowsUnchanged", 0)),
    }


def _apply_prepared_ownership_delta(
    destination: sqlite3.Connection,
    delta_path: Path,
    prepared_metrics: dict[str, dict[str, int]],
) -> dict[str, dict[str, int]]:
    key_columns = {
        "provider_entities": ("entity_type", "provider_id", "key_1", "key_2", "key_3"),
        "provider_city_stops": ("provider_id", "city_id", "stop_id"),
        "provider_city_modes": ("provider_id", "city_id"),
    }
    results: dict[str, dict[str, int]] = {}
    with closing(open_readonly(delta_path)) as staged:
        for table, keys in key_columns.items():
            expected = prepared_metrics.get(table)
            delta_table = f"ownership_delta_{table}"
            columns = [
                str(row[1]) for row in staged.execute(f'PRAGMA table_info("{delta_table}")')
                if str(row[1]) != "operation"
            ]
            if not isinstance(expected, dict) or not set(keys) <= set(columns):
                raise BuildBlocked(f"prepared ownership delta is invalid: {table}")
            selected = ",".join(f'"{column}"' for column in columns)
            placeholders = ",".join("?" for _ in columns)
            key_match = " AND ".join(
                f'target."{column}"=?' for column in keys
            )
            delete_sql = f'DELETE FROM "{table}" AS target WHERE {key_match}'
            update_columns = [column for column in columns if column not in keys]
            upsert_sql = f'INSERT INTO "{table}" ({selected}) VALUES ({placeholders})'
            if update_columns:
                conflict = ",".join(f'"{column}"' for column in keys)
                assignments = ",".join(
                    f'"{column}"=excluded."{column}"' for column in update_columns
                )
                changed = " OR ".join(
                    f'"{table}"."{column}" IS NOT excluded."{column}"'
                    for column in update_columns
                )
                upsert_sql += f" ON CONFLICT({conflict}) DO UPDATE SET {assignments} WHERE {changed}"
            else:
                upsert_sql += " ON CONFLICT DO NOTHING"
            actual = {"delete": 0, "update": 0, "insert": 0}
            for operation in ("delete", "update", "insert"):
                rows = staged.execute(
                    f'SELECT {selected} FROM "{delta_table}" '
                    "WHERE operation=? ORDER BY rowid",
                    (operation,),
                )
                while batch := rows.fetchmany(5_000):
                    if operation == "delete":
                        actual[operation] += max(0, destination.executemany(
                            delete_sql,
                            (tuple(row[columns.index(column)] for column in keys) for row in batch),
                        ).rowcount)
                    else:
                        actual[operation] += max(0, destination.executemany(
                            upsert_sql, batch,
                        ).rowcount)
            expected_counts = {
                "delete": int(expected.get("rowsDeleted", -1)),
                "update": int(expected.get("rowsUpdated", -1)),
                "insert": int(expected.get("rowsInserted", -1)),
            }
            if actual != expected_counts:
                raise BuildBlocked(f"prepared ownership delta no longer matches the SQLite baseline: {table}")
            results[table] = {
                "rowsRead": int(expected.get("rowsRead", 0)),
                "rowsReadBeforeWrite": int(expected.get("rowsRead", 0)),
                "rowsComparedBeforeWrite": int(expected.get("rowsComparedBeforeWrite", 0)),
                "rowsChanged": sum(actual.values()),
                "rowsInserted": actual["insert"],
                "rowsUpdated": actual["update"],
                "rowsDeleted": actual["delete"],
                "rowsUnchanged": int(expected.get("rowsUnchanged", 0)),
            }
    return results


def _table_columns(connection: sqlite3.Connection, table: str) -> list[str]:
    return [str(row[1]) for row in connection.execute(f'PRAGMA table_info("{table}")')]


def _apply_prepared_table(
    destination: sqlite3.Connection,
    prepared: sqlite3.Connection,
    provider: str,
    table: str,
    key_columns: tuple[str, ...],
    *,
    delta: bool,
) -> dict[str, int]:
    destination_columns = _table_columns(destination, table)
    prepared_columns = _table_columns(prepared, table)
    if not destination_columns or not prepared_columns:
        raise BuildBlocked(f"{provider}: prepared table is missing: {table}")
    # Derived values are recalculated after all source rows have been applied.
    derived_columns = {"canonical_stop_id", "terminal_stop_id"}
    columns = [column for column in prepared_columns if column in destination_columns
               and column not in derived_columns]
    if not set(key_columns) <= set(columns):
        raise BuildBlocked(f"{provider}: prepared key is missing for {table}")
    query = _prepared_provider_query(table, columns)
    placeholders = ",".join("?" for _ in columns)
    quoted_columns = ",".join(f'"{column}"' for column in columns)
    sql = f'INSERT INTO "{table}" ({quoted_columns}) VALUES ({placeholders})'
    if delta:
        ignored_update_columns = {"source_order"} if table == "raw_stops" else set()
        update_columns = [
            column for column in columns
            if column not in key_columns and column not in ignored_update_columns
        ]
        if update_columns:
            conflict = ",".join(f'"{column}"' for column in key_columns)
            assignments = ",".join(
                f'"{column}"=excluded."{column}"' for column in update_columns
            )
            changed = " OR ".join(
                f'"{table}"."{column}" IS NOT excluded."{column}"'
                for column in update_columns
            )
            sql += f" ON CONFLICT({conflict}) DO UPDATE SET {assignments} WHERE {changed}"
        else:
            sql += " ON CONFLICT DO NOTHING"
    rows_read = 0
    rows_changed = 0
    cursor = prepared.execute(query, (provider,))
    while batch := cursor.fetchmany(5_000):
        rows_read += len(batch)
        rows_changed += max(0, destination.executemany(sql, batch).rowcount)
    return {"rowsRead": rows_read, "rowsChanged": rows_changed}


def _apply_prepared_agencies(
    destination: sqlite3.Connection,
    prepared: sqlite3.Connection,
    provider: str,
    *,
    delta: bool,
) -> dict[str, int]:
    rows_read = 0
    rows_changed = 0
    cursor = prepared.execute(
        """SELECT DISTINCT a.agency_id, a.agency_name
           FROM agencies a JOIN routes r ON r.agency_id=a.agency_id
           JOIN provider_entities p ON p.provider_id=? AND p.entity_type='routes'
                                      AND p.key_1=r.route_id
           ORDER BY a.agency_id""",
        (provider,),
    )
    sql = "INSERT INTO agencies(agency_id,agency_name) VALUES (?,?)"
    if delta:
        sql += " ON CONFLICT(agency_id) DO UPDATE SET agency_name=excluded.agency_name " \
               "WHERE agencies.agency_name IS NOT excluded.agency_name"
    else:
        sql = "INSERT OR REPLACE INTO agencies(agency_id,agency_name) VALUES (?,?)"
    while batch := cursor.fetchmany(5_000):
        rows_read += len(batch)
        rows_changed += max(0, destination.executemany(sql, batch).rowcount)
    return {"rowsRead": rows_read, "rowsChanged": rows_changed}


def _copy_prepared_ownership(
    destination: sqlite3.Connection,
    prepared: sqlite3.Connection,
    provider: str,
) -> dict[str, dict[str, int]]:
    result: dict[str, dict[str, int]] = {}
    for table, columns in (
        ("provider_entities", "entity_type, provider_id, key_1, key_2, key_3"),
        ("provider_city_stops", "provider_id, city_id, stop_id"),
        ("provider_city_modes", "provider_id, city_id, mode, timezone, stop_id_prefix, identifier_prefix"),
    ):
        rows_read = 0
        rows_changed = 0
        rows = prepared.execute(
            f"SELECT {columns} FROM {table} WHERE provider_id=?", (provider,)
        )
        while values := rows.fetchmany(5_000):
            placeholders = ",".join("?" for _ in values[0])
            rows_read += len(values)
            if table == "provider_city_modes":
                sql = f"""INSERT INTO {table}({columns}) VALUES ({placeholders})
                    ON CONFLICT(provider_id,city_id) DO UPDATE SET
                      mode=excluded.mode, timezone=excluded.timezone,
                      stop_id_prefix=excluded.stop_id_prefix,
                      identifier_prefix=excluded.identifier_prefix
                    WHERE provider_city_modes.mode IS NOT excluded.mode
                       OR provider_city_modes.timezone IS NOT excluded.timezone
                       OR provider_city_modes.stop_id_prefix IS NOT excluded.stop_id_prefix
                       OR provider_city_modes.identifier_prefix IS NOT excluded.identifier_prefix"""
            else:
                sql = f"INSERT OR IGNORE INTO {table}({columns}) VALUES ({placeholders})"
            rows_changed += max(0, destination.executemany(sql, values).rowcount)
        result[table] = {"rowsRead": rows_read, "rowsChanged": rows_changed}
    return result


def _reconcile_delta_ownership(
    destination: sqlite3.Connection,
    prepared: sqlite3.Connection,
    provider: str,
) -> dict[str, int]:
    destination.execute("""CREATE TEMP TABLE phase3_new_entities (
        entity_type TEXT NOT NULL, provider_id TEXT NOT NULL,
        key_1 TEXT NOT NULL, key_2 TEXT NOT NULL, key_3 TEXT NOT NULL,
        PRIMARY KEY(entity_type,provider_id,key_1,key_2,key_3)
    ) WITHOUT ROWID""")
    cursor = prepared.execute(
        """SELECT entity_type,provider_id,key_1,key_2,key_3
           FROM provider_entities WHERE provider_id=?""", (provider,)
    )
    while batch := cursor.fetchmany(5_000):
        destination.executemany(
            "INSERT INTO temp.phase3_new_entities VALUES (?,?,?,?,?)", batch
        )
    removed_entities = max(0, destination.execute(
        """DELETE FROM provider_entities WHERE provider_id=? AND NOT EXISTS (
             SELECT 1 FROM temp.phase3_new_entities incoming
             WHERE incoming.entity_type=provider_entities.entity_type
               AND incoming.provider_id=provider_entities.provider_id
               AND incoming.key_1=provider_entities.key_1
               AND incoming.key_2=provider_entities.key_2
               AND incoming.key_3=provider_entities.key_3)""", (provider,)
    ).rowcount)
    inserted_entities = max(0, destination.execute(
        """INSERT OR IGNORE INTO provider_entities(entity_type,provider_id,key_1,key_2,key_3)
           SELECT entity_type,provider_id,key_1,key_2,key_3 FROM temp.phase3_new_entities"""
    ).rowcount)
    destination.execute("DROP TABLE temp.phase3_new_entities")

    destination.execute("""CREATE TEMP TABLE phase3_new_city_stops (
        provider_id TEXT NOT NULL,city_id TEXT NOT NULL,stop_id TEXT NOT NULL,
        PRIMARY KEY(provider_id,city_id,stop_id)
    ) WITHOUT ROWID""")
    cursor = prepared.execute(
        "SELECT provider_id,city_id,stop_id FROM provider_city_stops WHERE provider_id=?",
        (provider,),
    )
    while batch := cursor.fetchmany(5_000):
        destination.executemany(
            "INSERT INTO temp.phase3_new_city_stops VALUES (?,?,?)", batch
        )
    removed_city_stops = max(0, destination.execute(
        """DELETE FROM provider_city_stops WHERE provider_id=? AND NOT EXISTS (
             SELECT 1 FROM temp.phase3_new_city_stops incoming
             WHERE incoming.provider_id=provider_city_stops.provider_id
               AND incoming.city_id=provider_city_stops.city_id
               AND incoming.stop_id=provider_city_stops.stop_id)""", (provider,)
    ).rowcount)
    inserted_city_stops = max(0, destination.execute(
        """INSERT OR IGNORE INTO provider_city_stops(provider_id,city_id,stop_id)
           SELECT provider_id,city_id,stop_id FROM temp.phase3_new_city_stops"""
    ).rowcount)
    destination.execute("DROP TABLE temp.phase3_new_city_stops")
    destination.execute("""CREATE TEMP TABLE phase3_new_city_modes (
        provider_id TEXT NOT NULL,city_id TEXT NOT NULL,mode TEXT NOT NULL,
        timezone TEXT NOT NULL,stop_id_prefix TEXT NOT NULL,identifier_prefix TEXT NOT NULL,
        PRIMARY KEY(provider_id,city_id)
    ) WITHOUT ROWID""")
    cursor = prepared.execute(
        """SELECT provider_id,city_id,mode,timezone,stop_id_prefix,identifier_prefix
           FROM provider_city_modes WHERE provider_id=?""", (provider,)
    )
    while batch := cursor.fetchmany(5_000):
        destination.executemany(
            "INSERT INTO temp.phase3_new_city_modes VALUES (?,?,?,?,?,?)", batch
        )
    removed_city_modes = max(0, destination.execute(
        """DELETE FROM provider_city_modes WHERE provider_id=? AND NOT EXISTS (
             SELECT 1 FROM temp.phase3_new_city_modes incoming
             WHERE incoming.provider_id=provider_city_modes.provider_id
               AND incoming.city_id=provider_city_modes.city_id)""", (provider,)
    ).rowcount)
    inserted_city_modes = max(0, destination.execute(
        """INSERT OR IGNORE INTO provider_city_modes(
               provider_id,city_id,mode,timezone,stop_id_prefix,identifier_prefix)
           SELECT provider_id,city_id,mode,timezone,stop_id_prefix,identifier_prefix
           FROM temp.phase3_new_city_modes"""
    ).rowcount)
    destination.execute("DROP TABLE temp.phase3_new_city_modes")
    return {
        "providerEntitiesRead": destination.execute(
            "SELECT count(*) FROM provider_entities WHERE provider_id=?", (provider,)
        ).fetchone()[0],
        "providerEntitiesChanged": removed_entities + inserted_entities,
        "providerCityStopsChanged": removed_city_stops + inserted_city_stops,
        "providerCityModesChanged": removed_city_modes + inserted_city_modes,
    }


def _apply_prepared_stop_times_delta(
    destination: sqlite3.Connection,
    delta_path: Path,
    provider_scope: tuple[str, ...],
    prepared_metrics: dict[str, int],
) -> dict[str, int]:
    if not provider_scope or not isinstance(prepared_metrics, dict):
        raise BuildBlocked("prepared stop-time delta scope is malformed")
    delta_path = delta_path.resolve(strict=True)
    if delta_path.is_symlink() or not delta_path.is_file():
        raise BuildBlocked("prepared stop-time delta is not a regular file")
    expected = {
        "rowsUpdated": int(prepared_metrics.get("rowsUpdated", -1)),
        "rowsInserted": int(prepared_metrics.get("rowsInserted", -1)),
        "rowsDeleted": int(prepared_metrics.get("rowsDeleted", -1)),
    }
    if any(value < 0 for value in expected.values()):
        raise BuildBlocked("prepared stop-time delta counts are malformed")

    with closing(open_readonly(delta_path)) as delta:
        delete_rows = delta.execute(
            "SELECT trip_id,stop_sequence FROM stop_times_deletes ORDER BY trip_id,stop_sequence"
        )
        deleted = 0
        while batch := delete_rows.fetchmany(5_000):
            deleted += max(0, destination.executemany(
                "DELETE FROM stop_times WHERE trip_id=? AND stop_sequence=?", batch
            ).rowcount)

        update_rows = delta.execute(
            """SELECT trip_id,raw_stop_id,arrival_time,departure_time,
                      departure_seconds,stop_sequence
               FROM stop_times_updates ORDER BY trip_id,stop_sequence"""
        )
        updated = 0
        while batch := update_rows.fetchmany(5_000):
            updated += max(0, destination.executemany(
                """UPDATE stop_times SET raw_stop_id=?,arrival_time=?,departure_time=?,
                           departure_seconds=? WHERE trip_id=? AND stop_sequence=?""",
                ((row[1], row[2], row[3], row[4], row[0], row[5]) for row in batch),
            ).rowcount)

        insert_rows = delta.execute(
            """SELECT trip_id,raw_stop_id,arrival_time,departure_time,
                      departure_seconds,stop_sequence
               FROM stop_times_inserts ORDER BY trip_id,stop_sequence"""
        )
        inserted = 0
        while batch := insert_rows.fetchmany(5_000):
            inserted += max(0, destination.executemany(
                """INSERT INTO stop_times(trip_id,raw_stop_id,arrival_time,departure_time,
                                            departure_seconds,stop_sequence)
                   VALUES (?,?,?,?,?,?)""",
                batch,
            ).rowcount)

    if (updated, inserted, deleted) != (
        expected["rowsUpdated"], expected["rowsInserted"], expected["rowsDeleted"]
    ):
        raise BuildBlocked("prepared stop-time delta no longer matches the SQLite baseline")
    return {
        "rowsRead": int(prepared_metrics.get("rowsRead", 0)),
        "rowsReadBeforeWrite": int(prepared_metrics.get("rowsRead", 0)),
        "rowsComparedBeforeWrite": int(prepared_metrics.get("rowsCompared", 0)),
        "rowsChanged": updated + inserted + deleted,
        "rowsUpdated": updated,
        "rowsInserted": inserted,
        "rowsDeleted": deleted,
        "rowsUnchanged": int(prepared_metrics.get("rowsUnchanged", 0)),
    }


def _prepared_stop_times_rows(prepared: sqlite3.Connection, provider: str):
    return prepared.execute(
        """SELECT s.trip_id,s.raw_stop_id,s.arrival_time,s.departure_time,
                  s.departure_seconds,s.stop_sequence
           FROM stop_times s JOIN provider_entities p
             ON p.provider_id=? AND p.entity_type='trips' AND p.key_1=s.trip_id
           ORDER BY s.trip_id,s.stop_sequence""",
        (provider,),
    )


def _winner_stop_times_rows(
    prepared: sqlite3.Connection,
    winner_reader: sqlite3.Connection,
    provider: str,
):
    """Yield the complete stop-time lists for trips won by one merge member."""
    winners = iter(winner_reader.execute(
        "SELECT trip_id FROM trip_winners WHERE provider_id=? ORDER BY trip_id", (provider,)
    ))
    current_winner = next(winners, None)
    for row in _prepared_stop_times_rows(prepared, provider):
        trip_id = row[0]
        while current_winner is not None and current_winner[0] < trip_id:
            current_winner = next(winners, None)
        if current_winner is not None and current_winner[0] == trip_id:
            yield tuple(row)


def _destination_stop_times_query(
    provider_scope: tuple[str, ...],
) -> tuple[str, tuple[str, ...]]:
    """Build an ownership-driven stop-time read using the trip index."""
    if not provider_scope:
        raise BuildBlocked("stop-time delta provider scope is empty")
    placeholders = ",".join("?" for _ in provider_scope)
    sql = (
        "WITH owned_trip_ids(trip_id) AS MATERIALIZED ("
        "SELECT DISTINCT p.key_1 FROM provider_entities AS p "
        "INDEXED BY provider_entities_by_provider "
        f"WHERE p.provider_id IN ({placeholders}) AND p.entity_type='trips') "
        "SELECT s.trip_id,s.raw_stop_id,s.arrival_time,s.departure_time,"
        "s.departure_seconds,s.stop_sequence "
        "FROM owned_trip_ids AS o CROSS JOIN stop_times AS s INDEXED BY stop_times_by_trip "
        "WHERE s.trip_id=o.trip_id ORDER BY s.trip_id,s.stop_sequence"
    )
    return sql, provider_scope


def _prepare_stop_times_delta(
    destination_path: Path,
    prepared_paths: dict[str, Path],
    provider_scope: tuple[str, ...],
    output_path: Path,
    *,
    data_root: Path,
    reserved_staging_bytes: int,
    maximum_staging_bytes: int,
    minimum_free_bytes: int,
    group_number: int = 0,
    group_count: int = 0,
) -> dict[str, int]:
    """Compare old and prepared stop times before opening the write transaction."""
    if not provider_scope or any(provider not in prepared_paths for provider in provider_scope):
        raise BuildBlocked("stop-time delta provider scope is incomplete")
    output_path = output_path.resolve()
    if output_path.exists() or output_path.is_symlink():
        raise BuildBlocked("stop-time delta output already exists")
    old_sql, old_parameters = _destination_stop_times_query(provider_scope)
    incoming_connections: list[sqlite3.Connection] = []
    winner_connection = None
    winner_writer = None
    winner_created = False
    winner_path = output_path.with_name(output_path.name + ".winners.sqlite")
    delta = sqlite3.connect(output_path)
    peak_staging_bytes = 0
    delta_started_at = time.monotonic()
    last_progress_at = delta_started_at
    last_progress_rows = 0

    def allocated(path: Path) -> int:
        try:
            return path.stat().st_blocks * 512
        except FileNotFoundError:
            return 0

    def observe_staging() -> None:
        nonlocal peak_staging_bytes
        current = sum(allocated(path) for path in (
            output_path, Path(str(output_path) + "-journal"), Path(str(output_path) + "-wal"),
            Path(str(output_path) + "-shm"), winner_path,
            Path(str(winner_path) + "-journal"), Path(str(winner_path) + "-wal"),
            Path(str(winner_path) + "-shm"),
        ))
        peak_staging_bytes = max(peak_staging_bytes, current)
        if reserved_staging_bytes + current > maximum_staging_bytes:
            raise BuildBlocked("prepared stop-time delta exceeds the remaining incremental disk budget")
        if free_bytes(data_root) < minimum_free_bytes + 5 * GIB:
            raise BuildBlocked("stop-time delta preparation reached the protected free-space reserve")

    try:
        emit_event(
            "START",
            operation="stop-time-delta-preparation",
            stage="incremental-preflight",
            provider_id="|".join(provider_scope),
            details={
                "providerScope": list(provider_scope),
                "groupNumber": group_number,
                "groupCount": group_count,
                "table": "stop_times",
            },
        )
        delta.execute("PRAGMA temp_store=FILE")
        delta.execute("PRAGMA synchronous=OFF")
        delta.executescript("""
            CREATE TABLE stop_times_updates(
                trip_id TEXT NOT NULL, raw_stop_id TEXT NOT NULL,
                arrival_time TEXT NOT NULL, departure_time TEXT NOT NULL,
                departure_seconds INTEGER NOT NULL, stop_sequence INTEGER NOT NULL,
                PRIMARY KEY(trip_id,stop_sequence)
            ) WITHOUT ROWID;
            CREATE TABLE stop_times_inserts(
                trip_id TEXT NOT NULL, raw_stop_id TEXT NOT NULL,
                arrival_time TEXT NOT NULL, departure_time TEXT NOT NULL,
                departure_seconds INTEGER NOT NULL, stop_sequence INTEGER NOT NULL,
                PRIMARY KEY(trip_id,stop_sequence)
            ) WITHOUT ROWID;
            CREATE TABLE stop_times_deletes(
                trip_id TEXT NOT NULL, stop_sequence INTEGER NOT NULL,
                PRIMARY KEY(trip_id,stop_sequence)
            ) WITHOUT ROWID;
        """)

        if len(provider_scope) > 1:
            if winner_path.exists() or winner_path.is_symlink():
                raise BuildBlocked("merge-group winner staging already exists")
            winner_writer = sqlite3.connect(winner_path)
            winner_created = True
            winner_writer.execute("""CREATE TABLE trip_winners(
                trip_id TEXT PRIMARY KEY, provider_id TEXT NOT NULL
            ) WITHOUT ROWID""")
            for provider in provider_scope:
                with closing(open_readonly(prepared_paths[provider])) as prepared:
                    cursor = prepared.execute(
                        """SELECT key_1 FROM provider_entities
                           WHERE provider_id=? AND entity_type='trips' ORDER BY key_1""",
                        (provider,),
                    )
                    while batch := cursor.fetchmany(20_000):
                        winner_writer.executemany(
                            """INSERT INTO trip_winners(trip_id,provider_id) VALUES (?,?)
                               ON CONFLICT(trip_id) DO UPDATE SET provider_id=excluded.provider_id""",
                            ((row[0], provider) for row in batch),
                        )
                        observe_staging()
                        winner_writer.commit()
                        observe_staging()
            winner_writer.close()
            winner_writer = None
            winner_connection = open_readonly(winner_path)
            group_streams = []
            for provider in provider_scope:
                prepared_connection = open_readonly(prepared_paths[provider])
                incoming_connections.append(prepared_connection)
                group_streams.append(
                    _winner_stop_times_rows(prepared_connection, winner_connection, provider)
                )
            incoming_rows = heapq.merge(*group_streams, key=lambda row: (row[0], row[5]))
        else:
            provider = provider_scope[0]
            connection = open_readonly(prepared_paths[provider])
            incoming_connections.append(connection)
            incoming_rows = (tuple(row) for row in _prepared_stop_times_rows(connection, provider))

        source = open_readonly(destination_path)
        try:
            old_rows = iter(source.execute(old_sql, old_parameters))
            old = next(old_rows, None)
            incoming = iter(incoming_rows)
            new = next(incoming, None)
            old_count = incoming_count = update_count = insert_count = delete_count = unchanged_count = 0
            changed_fields = {
                "raw_stop_id": 0,
                "arrival_time": 0,
                "departure_time": 0,
                "departure_seconds": 0,
            }
            batches = {"updates": [], "inserts": [], "deletes": []}

            def report_progress() -> None:
                nonlocal last_progress_at, last_progress_rows
                now = time.monotonic()
                if now - last_progress_at < 45:
                    return
                rows_read = old_count + incoming_count
                interval = max(now - last_progress_at, 0.001)
                emit_event(
                    "PROGRESS",
                    operation="stop-time-delta-preparation",
                    stage="incremental-preflight",
                    provider_id="|".join(provider_scope),
                    elapsed_seconds=now - delta_started_at,
                    details={
                        "state": "running",
                        "providerScope": list(provider_scope),
                        "groupNumber": group_number,
                        "groupCount": group_count,
                        "table": "stop_times",
                        "oldRows": old_count,
                        "incomingRows": incoming_count,
                        "rowsRead": rows_read,
                        "rowsPerSecond": round(
                            (rows_read - last_progress_rows) / interval, 1,
                        ),
                        "rowsChanged": update_count + insert_count + delete_count,
                        "rowsUpdated": update_count,
                        "rowsInserted": insert_count,
                        "rowsDeleted": delete_count,
                        "changedFields": changed_fields.copy(),
                        "deltaAllocatedBytes": allocated(output_path),
                        "peakStagingBytes": peak_staging_bytes,
                        "freeBytes": free_bytes(data_root),
                    },
                )
                last_progress_at = now
                last_progress_rows = rows_read

            def flush(kind: str) -> None:
                batch = batches[kind]
                if not batch:
                    return
                if kind == "deletes":
                    delta.executemany("INSERT INTO stop_times_deletes VALUES (?,?)", batch)
                elif kind == "updates":
                    delta.executemany("INSERT INTO stop_times_updates VALUES (?,?,?,?,?,?)", batch)
                else:
                    delta.executemany("INSERT INTO stop_times_inserts VALUES (?,?,?,?,?,?)", batch)
                batch.clear()
                observe_staging()
                delta.commit()
                observe_staging()

            while old is not None or new is not None:
                old_key = (old[0], old[5]) if old is not None else None
                new_key = (new[0], new[5]) if new is not None else None
                if new is None or (old is not None and old_key < new_key):
                    batches["deletes"].append((old[0], old[5]))
                    delete_count += 1
                    old_count += 1
                    old = next(old_rows, None)
                elif old is None or new_key < old_key:
                    batches["inserts"].append(tuple(new))
                    insert_count += 1
                    incoming_count += 1
                    new = next(incoming, None)
                else:
                    old_count += 1
                    incoming_count += 1
                    if tuple(old[1:5]) != tuple(new[1:5]):
                        batches["updates"].append(tuple(new))
                        update_count += 1
                        for column, position in (
                            ("raw_stop_id", 1),
                            ("arrival_time", 2),
                            ("departure_time", 3),
                            ("departure_seconds", 4),
                        ):
                            if old[position] != new[position]:
                                changed_fields[column] += 1
                    else:
                        unchanged_count += 1
                    old = next(old_rows, None)
                    new = next(incoming, None)
                for kind in batches:
                    if len(batches[kind]) >= 5_000:
                        flush(kind)
                report_progress()
            for kind in batches:
                flush(kind)
            delta.commit()
            emit_event(
                "PROGRESS",
                operation="stop-time-delta-preparation",
                stage="incremental-preflight",
                provider_id="|".join(provider_scope),
                elapsed_seconds=time.monotonic() - delta_started_at,
                details={
                    "state": "completed",
                    "providerScope": list(provider_scope),
                    "groupNumber": group_number,
                    "groupCount": group_count,
                    "table": "stop_times",
                    "oldRows": old_count,
                    "incomingRows": incoming_count,
                    "rowsRead": old_count + incoming_count,
                    "rowsChanged": update_count + insert_count + delete_count,
                    "rowsUpdated": update_count,
                    "rowsInserted": insert_count,
                    "rowsDeleted": delete_count,
                    "rowsUnchanged": unchanged_count,
                    "changedFields": changed_fields.copy(),
                    "deltaAllocatedBytes": allocated(output_path),
                    "peakStagingBytes": peak_staging_bytes,
                },
            )
        finally:
            source.close()

        if winner_connection is not None:
            winner_connection.close()
            winner_connection = None
            winner_path.unlink(missing_ok=True)
        structural_metrics = _prepare_structural_table_delta(
            destination_path,
            prepared_paths,
            provider_scope,
            delta,
            observe_staging=observe_staging,
            group_number=group_number,
            group_count=group_count,
        )
        ownership_metrics = _prepare_ownership_table_delta(
            destination_path,
            prepared_paths,
            provider_scope,
            delta,
            observe_staging=observe_staging,
            group_number=group_number,
            group_count=group_count,
        )
        delta.commit()
        observe_staging()
        if delta.execute("PRAGMA integrity_check").fetchall() != [("ok",)]:
            raise BuildBlocked("prepared provider delta integrity_check failed")
        return {
            "oldRows": old_count,
            "incomingRows": incoming_count,
            "rowsRead": old_count + incoming_count,
            "rowsCompared": old_count + incoming_count,
            "rowsUpdated": update_count,
            "rowsInserted": insert_count,
            "rowsDeleted": delete_count,
            "rowsUnchanged": unchanged_count,
            "changedFields": changed_fields,
            "peakStagingBytes": peak_staging_bytes,
            "deltaAllocatedBytes": allocated(output_path),
                    "freeBytes": free_bytes(data_root),
            "structuralTables": structural_metrics,
            "ownershipTables": ownership_metrics,
        }
    finally:
        if winner_connection is not None:
            winner_connection.close()
        for connection in incoming_connections:
            connection.close()
        if winner_writer is not None:
            winner_writer.close()
        delta.close()
        if winner_created:
            for suffix in ("-journal", "-wal", "-shm"):
                winner_path.with_name(winner_path.name + suffix).unlink(missing_ok=True)
            winner_path.unlink(missing_ok=True)


def _validate_prepared_provider_collisions(
    destination_path: Path,
    prepared_paths: dict[str, Path],
    *,
    scoped_delta_providers: set[str] | None = None,
    merge_group_members: dict[str, tuple[str, ...]] | None = None,
) -> set[str]:
    """Reject new provider keys that would overwrite rows owned by another source."""
    destination_path = destination_path.resolve(strict=True)
    destination = sqlite3.connect(destination_path.as_uri() + "?mode=ro", uri=True)
    try:
        # Ownership comparison is deliberately performed before BEGIN IMMEDIATE.
        # Build a small indexed key set for the scoped providers, then scan the
        # ownership table once and probe that set by identity. This replaces the
        # old self-join, which could grow quadratically while the writer held the
        # SQLite transaction open.
        shared_ownership: set[str] = set()
        scoped_delta_providers = scoped_delta_providers or set()
        merge_group_members = merge_group_members or {}
        if scoped_delta_providers:
            destination.execute("PRAGMA temp_store=FILE")
            destination.execute("""CREATE TEMP TABLE phase7_delta_ownership (
                entity_type TEXT NOT NULL,
                provider_id TEXT NOT NULL,
                key_1 TEXT NOT NULL,
                key_2 TEXT NOT NULL,
                key_3 TEXT NOT NULL,
                PRIMARY KEY(entity_type, provider_id, key_1, key_2, key_3)
            ) WITHOUT ROWID""")
            destination.execute("""CREATE INDEX temp.phase7_delta_ownership_by_identity
                ON phase7_delta_ownership(entity_type, key_1, key_2, key_3, provider_id)""")
            provider_placeholders = ",".join("?" for _ in scoped_delta_providers)
            supported_types = (
                "raw_stops", "routes", "trips", "calendar", "calendar_dates",
                "transfers", "pathways",
            )
            type_placeholders = ",".join("?" for _ in supported_types)
            destination.execute(
                f"""INSERT INTO temp.phase7_delta_ownership
                    SELECT entity_type, provider_id, key_1, key_2, key_3
                    FROM main.provider_entities
                    WHERE provider_id IN ({provider_placeholders})
                      AND entity_type IN ({type_placeholders})""",
                (*sorted(scoped_delta_providers), *supported_types),
            )
            shared_pairs = destination.execute("""SELECT DISTINCT
                    scope.provider_id,other.provider_id,scope.entity_type
                    FROM main.provider_entities AS other NOT INDEXED
                    CROSS JOIN temp.phase7_delta_ownership AS scope
                        INDEXED BY phase7_delta_ownership_by_identity
                    WHERE other.entity_type=scope.entity_type
                      AND other.key_1=scope.key_1
                      AND other.key_2=scope.key_2
                      AND other.key_3=scope.key_3
                      AND other.provider_id<>scope.provider_id""")
            for scope_provider, other_provider, entity_type in shared_pairs:
                scope_provider = str(scope_provider)
                other_provider = str(other_provider)
                same_group = other_provider in set(
                    merge_group_members.get(scope_provider, (scope_provider,))
                )
                if same_group and entity_type not in {"calendar", "calendar_dates"}:
                    continue
                shared_ownership.add(scope_provider)
            destination.execute("DROP TABLE temp.phase7_delta_ownership")
            destination.commit()

        for index, (provider, raw_path) in enumerate(sorted(prepared_paths.items())):
            path = Path(raw_path)
            if path.is_symlink() or not path.is_file():
                raise BuildBlocked(f"{provider}: prepared provider input is not a regular file")
            alias = f"prepared_input_{index}"
            destination.execute(
                f'ATTACH DATABASE ? AS "{alias}"', (path.resolve(strict=True).as_uri() + "?mode=ro",)
            )
            try:
                for table, entity_type, key_columns in _PREPARED_PROVIDER_TABLES:
                    if not destination.execute(
                        f"SELECT 1 FROM {alias}.sqlite_master WHERE type='table' AND name=?",
                        (table,),
                    ).fetchone():
                        continue
                    destination_columns = _table_columns(destination, table)
                    prepared_columns = [
                        str(row[1]) for row in destination.execute(
                            f'PRAGMA {alias}.table_info("{table}")'
                        )
                    ]
                    if not destination_columns or not prepared_columns:
                        raise BuildBlocked(f"{provider}: prepared table is missing: {table}")
                    if not set(key_columns) <= set(prepared_columns):
                        raise BuildBlocked(f"{provider}: prepared key is missing for {table}")
                    if not destination.execute(
                        f"SELECT 1 FROM {alias}.provider_entities "
                        "WHERE provider_id=? AND entity_type=? LIMIT 1",
                        (provider, entity_type),
                    ).fetchone():
                        continue
                    joins = " AND ".join(
                        f"current.{column}=incoming.{column}" for column in key_columns
                    )
                    if table == "transfers":
                        owner_key = "(incoming.from_stop_id || char(31) || incoming.to_stop_id || " \
                                    "char(31) || incoming.from_trip_id || char(31) || incoming.to_trip_id || " \
                                    "char(31) || incoming.from_route_id || char(31) || incoming.to_route_id)"
                        owner_match = f"owner.key_1={owner_key}"
                    elif table == "pathways":
                        owner_match = (
                            "owner.key_1=incoming.pathway_id "
                            "AND owner.key_2=incoming.from_stop_id "
                            "AND owner.key_3=incoming.to_stop_id"
                        )
                    elif table == "calendar_dates":
                        owner_match = (
                            "owner.key_1=incoming.service_id "
                            "AND owner.key_2=incoming.service_date"
                        )
                    else:
                        owner_match = f"owner.key_1=incoming.{key_columns[0]}"
                    conflict = destination.execute(
                        f"""SELECT 1 FROM {alias}."{table}" incoming
                            JOIN main."{table}" current ON {joins}
                            WHERE NOT EXISTS (
                                SELECT 1 FROM main.provider_entities owner
                                WHERE owner.provider_id=? AND owner.entity_type=? AND {owner_match}
                            ) LIMIT 1""",
                        (provider, entity_type),
                    ).fetchone()
                    if conflict:
                        raise BuildBlocked(
                            f"{provider}: prepared {entity_type} key conflicts with an unowned destination row"
                        )
            finally:
                destination.execute(f'DETACH DATABASE "{alias}"')
    finally:
        destination.close()
    return shared_ownership


def _apply_prepared_stop_times_full(
    destination: sqlite3.Connection,
    prepared: sqlite3.Connection,
    provider: str,
) -> dict[str, int]:
    rows_read = 0
    rows_changed = 0
    cursor = prepared.execute(
        """SELECT s.trip_id,s.raw_stop_id,s.arrival_time,s.departure_time,
                  s.departure_seconds,s.stop_sequence
           FROM stop_times s JOIN provider_entities p
             ON p.provider_id=? AND p.entity_type='trips' AND p.key_1=s.trip_id
           ORDER BY s.trip_id,s.stop_sequence""",
        (provider,),
    )
    while batch := cursor.fetchmany(20_000):
        rows_read += len(batch)
        rows_changed += max(0, destination.executemany(
            "INSERT INTO stop_times VALUES (?,?,?,?,?,?)", batch
        ).rowcount)
    return {"rowsRead": rows_read, "rowsChanged": rows_changed}


def _apply_prepared_provider(
    destination: sqlite3.Connection,
    prepared: sqlite3.Connection,
    provider: str,
    *,
    delta: bool,
    stop_times_delta: dict | None = None,
    defer_stop_times: bool = False,
    defer_structural: bool = False,
    defer_ownership: bool = False,
) -> dict[str, dict[str, int]]:
    changes: dict[str, dict[str, int]] = {}
    if delta and defer_structural:
        changes["agencies"] = {"rowsRead": 0, "rowsChanged": 0}
        for table, _entity_type, _key_columns in _PREPARED_PROVIDER_TABLES:
            changes[table] = {"rowsRead": 0, "rowsChanged": 0}
    else:
        changes["agencies"] = _apply_prepared_agencies(
            destination, prepared, provider, delta=delta
        )
        for table, _entity_type, key_columns in _PREPARED_PROVIDER_TABLES:
            changes[table] = _apply_prepared_table(
                destination, prepared, provider, table, key_columns, delta=delta
            )
    if delta:
        if defer_stop_times:
            changes["stop_times"] = {
                "rowsReadBeforeWrite": 0,
                "rowsComparedBeforeWrite": 0,
                "rowsChanged": 0,
                "rowsUpdated": 0,
                "rowsInserted": 0,
                "rowsDeleted": 0,
                "rowsUnchanged": 0,
            }
        elif isinstance(stop_times_delta, dict):
            changes["stop_times"] = _apply_prepared_stop_times_delta(
                destination,
                Path(str(stop_times_delta.get("path") or "")),
                (provider,),
                stop_times_delta.get("metrics", {}),
            )
        else:
            raise BuildBlocked(f"{provider}: prepared scoped update lacks a stop-time delta")
    else:
        changes["stop_times"] = _apply_prepared_stop_times_full(
            destination, prepared, provider
        )
    if delta and defer_ownership:
        ownership_changes = {
            "provider_entities": {"rowsRead": 0, "rowsChanged": 0},
            "provider_city_stops": {"rowsRead": 0, "rowsChanged": 0},
            "provider_city_modes": {"rowsRead": 0, "rowsChanged": 0},
        }
    else:
        ownership_changes = _copy_prepared_ownership(destination, prepared, provider)
        if delta:
            ownership_changes["reconciliation"] = _reconcile_delta_ownership(
                destination, prepared, provider
            )
    changes["ownership"] = ownership_changes
    return changes


def _remove_stale_delta_provider_rows(connection: sqlite3.Connection) -> dict[str, int]:
    if not connection.execute(
        "SELECT 1 FROM sqlite_temp_schema WHERE type='table' AND name='phase3_old_entities'"
    ).fetchone():
        return {}
    statements = {
        "transfers": """DELETE FROM transfers AS target
            WHERE EXISTS (SELECT 1 FROM temp.phase3_old_entities old
              WHERE old.entity_type='transfers'
                AND old.key_1=(target.from_stop_id || char(31) || target.to_stop_id || char(31) ||
                   target.from_trip_id || char(31) || target.to_trip_id || char(31) ||
                   target.from_route_id || char(31) || target.to_route_id)
                AND NOT EXISTS (SELECT 1 FROM provider_entities owner
                    WHERE owner.provider_id=old.provider_id
                      AND owner.entity_type='transfers' AND owner.key_1=old.key_1))""",
        "pathways": """DELETE FROM pathways AS target
            WHERE EXISTS (SELECT 1 FROM temp.phase3_old_entities old
                WHERE old.entity_type='pathways' AND old.key_1=target.pathway_id
                  AND old.key_2=target.from_stop_id AND old.key_3=target.to_stop_id
                  AND NOT EXISTS (SELECT 1 FROM provider_entities owner
                    WHERE owner.provider_id=old.provider_id
                      AND owner.entity_type='pathways' AND owner.key_1=old.key_1
                      AND owner.key_2=old.key_2 AND owner.key_3=old.key_3))""",
        "trips": """DELETE FROM trips AS target
            WHERE EXISTS (SELECT 1 FROM temp.phase3_old_entities old
                WHERE old.entity_type='trips' AND old.key_1=target.trip_id
                  AND NOT EXISTS (SELECT 1 FROM provider_entities owner
                    WHERE owner.provider_id=old.provider_id
                      AND owner.entity_type='trips' AND owner.key_1=old.key_1))""",
        "routes": """DELETE FROM routes AS target
            WHERE EXISTS (SELECT 1 FROM temp.phase3_old_entities old
                WHERE old.entity_type='routes' AND old.key_1=target.route_id
                  AND NOT EXISTS (SELECT 1 FROM provider_entities owner
                    WHERE owner.provider_id=old.provider_id
                      AND owner.entity_type='routes' AND owner.key_1=old.key_1))""",
        "calendar_dates": """DELETE FROM calendar_dates AS target
            WHERE EXISTS (SELECT 1 FROM temp.phase3_old_entities old
                WHERE old.entity_type='calendar_dates' AND old.key_1=target.service_id
                  AND old.key_2=target.service_date
                  AND NOT EXISTS (SELECT 1 FROM provider_entities owner
                    WHERE owner.provider_id=old.provider_id
                      AND owner.entity_type='calendar_dates' AND owner.key_1=old.key_1
                      AND owner.key_2=old.key_2))""",
        "calendar": """DELETE FROM calendar AS target
            WHERE EXISTS (SELECT 1 FROM temp.phase3_old_entities old
                WHERE old.entity_type='calendar' AND old.key_1=target.service_id
                  AND NOT EXISTS (SELECT 1 FROM provider_entities owner
                    WHERE owner.provider_id=old.provider_id
                      AND owner.entity_type='calendar' AND owner.key_1=old.key_1))""",
        "raw_stops": """DELETE FROM raw_stops AS target
            WHERE EXISTS (SELECT 1 FROM temp.phase3_old_entities old
                WHERE old.entity_type='raw_stops' AND old.key_1=target.stop_id
                  AND NOT EXISTS (SELECT 1 FROM provider_entities owner
                    WHERE owner.provider_id=old.provider_id
                      AND owner.entity_type='raw_stops' AND owner.key_1=old.key_1))""",
    }
    removed: dict[str, int] = {}
    for table in ("transfers", "pathways", "trips", "routes", "calendar_dates", "calendar", "raw_stops"):
        if connection.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)
        ).fetchone():
            removed[table] = max(0, connection.execute(statements[table]).rowcount)
    tables = {
        str(row[0]) for row in connection.execute(
            "SELECT name FROM sqlite_master WHERE type='table'"
        )
    }
    if {"trip_operator_assignments", "schedule_operators"} <= tables:
        operator_keys = connection.execute(
            """SELECT DISTINCT assignment.operator_key
               FROM trip_operator_assignments assignment
               JOIN temp.phase3_old_entities old
                 ON old.entity_type='trips' AND old.key_1=assignment.trip_id
               WHERE NOT EXISTS (SELECT 1 FROM provider_entities owner
                   WHERE owner.provider_id=old.provider_id
                     AND owner.entity_type='trips' AND owner.key_1=old.key_1)"""
        ).fetchall()
        connection.execute(
            """DELETE FROM trip_operator_assignments
               WHERE EXISTS (SELECT 1 FROM temp.phase3_old_entities old
                 WHERE old.entity_type='trips' AND old.key_1=trip_operator_assignments.trip_id
                   AND NOT EXISTS (SELECT 1 FROM provider_entities owner
                     WHERE owner.provider_id=old.provider_id
                       AND owner.entity_type='trips' AND owner.key_1=old.key_1))"""
        )
        connection.executemany(
            """DELETE FROM schedule_operators WHERE operator_key=?
               AND NOT EXISTS (SELECT 1 FROM trip_operator_assignments WHERE operator_key=?)""",
            ((key, key) for (key,) in operator_keys),
        )
    return removed


def validate_candidate(
    connection: sqlite3.Connection,
    expected_schema: list[tuple],
    *,
    defer_sqlite_checks: bool = False,
    provider_ids: set[str] | None = None,
) -> None:
    if schema(connection) != expected_schema:
        raise BuildBlocked("SQLite schema changed in an incremental update")
    if provider_ids is not None:
        _validate_provider_scope(connection, provider_ids)
        return
    # The native writer performs both checks under its exclusive lock before commit.
    if not defer_sqlite_checks:
        if connection.execute("PRAGMA integrity_check").fetchall() != [("ok",)]:
            raise BuildBlocked("SQLite integrity_check failed")
        if connection.execute("PRAGMA foreign_key_check").fetchone() is not None:
            raise BuildBlocked("SQLite foreign_key_check failed")
    for name, sql in (
        ("stop_times.trip_id", "SELECT 1 FROM stop_times s WHERE NOT EXISTS(SELECT 1 FROM trips t WHERE t.trip_id=s.trip_id)"),
        ("stop_times.raw_stop_id", "SELECT 1 FROM stop_times s WHERE NOT EXISTS(SELECT 1 FROM raw_stops r WHERE r.stop_id=s.raw_stop_id)"),
        ("trips.route_id", "SELECT 1 FROM trips t WHERE NOT EXISTS(SELECT 1 FROM routes r WHERE r.route_id=t.route_id)"),
        ("trips.service_id", """SELECT 1 FROM trips t WHERE NOT EXISTS(SELECT 1 FROM calendar c WHERE c.service_id=t.service_id)
                                  AND NOT EXISTS(SELECT 1 FROM calendar_dates c WHERE c.service_id=t.service_id)"""),
        ("raw_stops.canonical", "SELECT 1 FROM raw_stops s WHERE s.canonical_stop_id IS NULL OR NOT EXISTS(SELECT 1 FROM raw_stops r WHERE r.stop_id=s.canonical_stop_id)"),
        ("city_stops.stop_id", "SELECT 1 FROM city_stops s WHERE NOT EXISTS(SELECT 1 FROM raw_stops r WHERE r.stop_id=s.stop_id)"),
        ("provider_city_stops.stop_id", "SELECT 1 FROM provider_city_stops s WHERE NOT EXISTS(SELECT 1 FROM raw_stops r WHERE r.stop_id=s.stop_id)"),
    ):
        if connection.execute(sql + " LIMIT 1").fetchone():
            raise BuildBlocked(f"orphan reference: {name}")
    for table, key in (("raw_stops", "stop_id"), ("routes", "route_id"), ("trips", "trip_id"), ("calendar", "service_id")):
        # The ordered EXCEPT uses an on-disk temporary B-tree with legacy indexes.
        if connection.execute(
            f"""SELECT {key} FROM {table} EXCEPT SELECT key_1 FROM provider_entities
                WHERE entity_type=? LIMIT 1""", (table,),
        ).fetchone():
            raise BuildBlocked(f"unowned structural row: {table}")
        if connection.execute(
            f"""SELECT 1 FROM provider_entities p WHERE p.entity_type=? AND NOT EXISTS (
                SELECT 1 FROM {table} t WHERE t.{key}=p.key_1) LIMIT 1""", (table,),
        ).fetchone():
            raise BuildBlocked(f"orphan ownership: {table}")
    for name, sql in (
        ("trips.terminal_stop_id", """SELECT 1 FROM trips t WHERE t.terminal_stop_id<>''
            AND NOT EXISTS(SELECT 1 FROM raw_stops r WHERE r.stop_id=t.terminal_stop_id)"""),
        ("routes.agency_id", """SELECT 1 FROM routes r WHERE r.agency_id<>''
            AND NOT EXISTS(SELECT 1 FROM agencies a WHERE a.agency_id=r.agency_id)"""),
        ("calendar_dates ownership", """SELECT 1 FROM provider_entities p WHERE p.entity_type='calendar_dates'
            AND NOT EXISTS(SELECT 1 FROM calendar_dates c WHERE c.service_id=p.key_1 AND c.service_date=p.key_2)"""),
        ("active_services.service_id", """SELECT 1 FROM active_services a WHERE
            NOT EXISTS(SELECT 1 FROM calendar c WHERE c.service_id=a.service_id)
            AND NOT EXISTS(SELECT 1 FROM calendar_dates d WHERE d.service_id=a.service_id AND d.service_date=a.service_date)"""),
    ):
        if connection.execute(sql + " LIMIT 1").fetchone():
            raise BuildBlocked(f"orphan reference: {name}")
    for table, relationships in (
        ("transfers", (("from_stop_id", "raw_stops", "stop_id"), ("to_stop_id", "raw_stops", "stop_id"),
                       ("from_trip_id", "trips", "trip_id"), ("to_trip_id", "trips", "trip_id"),
                       ("from_route_id", "routes", "route_id"), ("to_route_id", "routes", "route_id"))),
        ("pathways", (("from_stop_id", "raw_stops", "stop_id"), ("to_stop_id", "raw_stops", "stop_id"))),
    ):
        for column, target, key in relationships:
            # These identifiers are fixed to the existing importer schema above.
            if connection.execute(f"""SELECT 1 FROM {table} e WHERE e.{column}<>''
                AND NOT EXISTS(SELECT 1 FROM {target} t WHERE t.{key}=e.{column}) LIMIT 1""").fetchone():
                raise BuildBlocked(f"orphan reference: {table}.{column}")


def _validate_provider_scope(connection: sqlite3.Connection, provider_ids: set[str]) -> None:
    selected = tuple(sorted(provider_ids))
    if not selected:
        raise BuildBlocked("provider-scoped validation requires a changed source")
    placeholders = ",".join("?" for _ in selected)
    for entity_type, table, key in (
        ("raw_stops", "raw_stops", "stop_id"),
        ("routes", "routes", "route_id"),
        ("trips", "trips", "trip_id"),
        ("calendar", "calendar", "service_id"),
    ):
        if connection.execute(
            f"""SELECT 1 FROM provider_entities p LEFT JOIN {table} t ON t.{key}=p.key_1
                WHERE p.provider_id IN ({placeholders}) AND p.entity_type=? AND t.{key} IS NULL
                LIMIT 1""",
            (*selected, entity_type),
        ).fetchone():
            raise BuildBlocked(f"orphan ownership: {table}")
    if connection.execute(
        f"""SELECT 1 FROM provider_entities p LEFT JOIN calendar_dates d
              ON d.service_id=p.key_1 AND d.service_date=p.key_2
            WHERE p.provider_id IN ({placeholders}) AND p.entity_type='calendar_dates'
              AND d.service_id IS NULL LIMIT 1""",
        selected,
    ).fetchone():
        raise BuildBlocked("orphan ownership: calendar_dates")
    for label, sql in (
        ("trips.route_id", f"""SELECT 1 FROM trips t JOIN provider_entities p
            ON p.provider_id IN ({placeholders}) AND p.entity_type='trips' AND p.key_1=t.trip_id
            WHERE NOT EXISTS(SELECT 1 FROM routes r WHERE r.route_id=t.route_id) LIMIT 1"""),
        ("trips.service_id", f"""SELECT 1 FROM trips t JOIN provider_entities p
            ON p.provider_id IN ({placeholders}) AND p.entity_type='trips' AND p.key_1=t.trip_id
            WHERE NOT EXISTS(SELECT 1 FROM calendar c WHERE c.service_id=t.service_id)
              AND NOT EXISTS(SELECT 1 FROM calendar_dates d WHERE d.service_id=t.service_id) LIMIT 1"""),
        ("stop_times references", f"""SELECT 1 FROM stop_times s JOIN provider_entities p
            ON p.provider_id IN ({placeholders}) AND p.entity_type='trips' AND p.key_1=s.trip_id
            WHERE NOT EXISTS(SELECT 1 FROM trips t WHERE t.trip_id=s.trip_id)
               OR NOT EXISTS(SELECT 1 FROM raw_stops r WHERE r.stop_id=s.raw_stop_id) LIMIT 1"""),
        ("stops.canonical_stop_id", f"""SELECT 1 FROM raw_stops s JOIN provider_entities p
            ON p.provider_id IN ({placeholders}) AND p.entity_type='raw_stops' AND p.key_1=s.stop_id
            WHERE s.canonical_stop_id IS NULL OR NOT EXISTS(
                SELECT 1 FROM raw_stops r WHERE r.stop_id=s.canonical_stop_id) LIMIT 1"""),
        ("routes.agency_id", f"""SELECT 1 FROM routes r JOIN provider_entities p
            ON p.provider_id IN ({placeholders}) AND p.entity_type='routes' AND p.key_1=r.route_id
            WHERE r.agency_id<>'' AND NOT EXISTS(
                SELECT 1 FROM agencies a WHERE a.agency_id=r.agency_id) LIMIT 1"""),
    ):
        if connection.execute(sql, selected).fetchone():
            raise BuildBlocked(f"orphan reference: {label}")
    for provider in selected:
        if connection.execute(
            """SELECT 1 FROM stop_times WHERE trip_id IN (
                 SELECT key_1 FROM provider_entities WHERE provider_id=? AND entity_type='trips')
               GROUP BY trip_id, stop_sequence HAVING count(*)>1 LIMIT 1""",
            (provider,),
        ).fetchone():
            raise BuildBlocked(f"{provider}: duplicate stop sequence in imported trip")


@contextmanager
def timed(metrics: dict, stage: str):
    started = time.monotonic()
    try:
        yield
    finally:
        metrics["seconds"][stage] = metrics["seconds"].get(stage, 0) + time.monotonic() - started


def database_stats(connection: sqlite3.Connection) -> dict:
    return {name: connection.execute(f"PRAGMA {name}").fetchone()[0]
            for name in ("page_count", "freelist_count", "page_size")}


_RELEASE_BOUND_METADATA = frozenset({"releaseID", "stopDataReleaseID", "stopDataManifestVersion"})


def _hash_sql_value(digest, value) -> None:
    if value is None:
        encoded = b"n"
    elif isinstance(value, bytes):
        encoded = b"b" + value
    elif isinstance(value, str):
        encoded = b"s" + value.encode("utf-8")
    elif isinstance(value, int):
        encoded = b"i" + str(value).encode("ascii")
    elif isinstance(value, float):
        encoded = b"f" + value.hex().encode("ascii")
    else:
        raise BuildBlocked(f"unsupported SQLite value type in logical comparison: {type(value).__name__}")
    digest.update(len(encoded).to_bytes(8, "big"))
    digest.update(encoded)


def logical_database_equivalence(source: sqlite3.Connection, candidate: sqlite3.Connection) -> str:
    """Compare a backup row-by-row and return a stable logical content digest."""
    source_schema = schema(source)
    if source_schema != schema(candidate):
        raise BuildBlocked("artifact-only SQLite clone changed schema")
    logical = hashlib.sha256()
    for kind, name, _, statement in source_schema:
        _hash_sql_value(logical, kind)
        _hash_sql_value(logical, name)
        _hash_sql_value(logical, statement)
        if kind != "table":
            continue
        quoted = '"' + name.replace('"', '""') + '"'
        if name == "metadata":
            left = source.execute(f"SELECT key, value FROM {quoted} ORDER BY key")
            right = candidate.execute(f"SELECT key, value FROM {quoted} ORDER BY key")
            while True:
                left_rows, right_rows = left.fetchmany(2048), right.fetchmany(2048)
                if left_rows != right_rows:
                    left_normalized = [
                        (key, "<release-bound>") if key in _RELEASE_BOUND_METADATA else (key, value)
                        for key, value in left_rows
                    ]
                    right_normalized = [
                        (key, "<release-bound>") if key in _RELEASE_BOUND_METADATA else (key, value)
                        for key, value in right_rows
                    ]
                    if left_normalized != right_normalized:
                        raise BuildBlocked("artifact-only SQLite clone changed non-release metadata")
                if not left_rows:
                    break
                for key, value in left_rows:
                    _hash_sql_value(logical, key)
                    _hash_sql_value(logical, "<release-bound>" if key in _RELEASE_BOUND_METADATA else value)
            continue

        without_rowid = bool(statement and "WITHOUT ROWID" in statement.upper())
        if without_rowid:
            primary_key = [
                row[1] for row in sorted(
                    (row for row in source.execute(f"PRAGMA table_info({quoted})") if row[5]),
                    key=lambda row: row[5],
                )
            ]
            if not primary_key:
                raise BuildBlocked(f"WITHOUT ROWID table has no declared key: {name}")
            order = ", ".join('"' + column.replace('"', '""') + '"' for column in primary_key)
            left = source.execute(f"SELECT * FROM {quoted} ORDER BY {order}")
            right = candidate.execute(f"SELECT * FROM {quoted} ORDER BY {order}")
        else:
            left = source.execute(f"SELECT rowid, * FROM {quoted} ORDER BY rowid")
            right = candidate.execute(f"SELECT rowid, * FROM {quoted} ORDER BY rowid")
        while True:
            left_rows, right_rows = left.fetchmany(2048), right.fetchmany(2048)
            if left_rows != right_rows:
                raise BuildBlocked(f"artifact-only SQLite clone changed rows in {name}")
            if not left_rows:
                break
            for row in left_rows:
                for value in row:
                    _hash_sql_value(logical, value)
    return logical.hexdigest()


def prepare_artifact_only_database(source: Path, connection: sqlite3.Connection, job: dict,
                                   metrics: dict) -> None:
    if any(value != Operation.REUSE for value in job["work"].values()):
        raise BuildBlocked("artifact-only staging cannot contain SQLite provider work")
    if not isinstance(job.get("releaseManifest"), dict):
        raise BuildBlocked("artifact-only staging requires the complete candidate stop-data manifest")
    with closing(open_readonly(source)) as baseline:
        before = logical_database_equivalence(baseline, connection)
    manifest = job["releaseManifest"]
    if not isinstance(manifest.get("version"), str) or manifest.get("releaseID") != job["releaseID"]:
        raise BuildBlocked("artifact-only stop-data manifest does not match the candidate release")
    connection.execute("BEGIN IMMEDIATE")
    connection.executemany(
        """INSERT INTO metadata(key, value) VALUES(?, ?)
           ON CONFLICT(key) DO UPDATE SET value=excluded.value""",
        (("releaseID", job["releaseID"]), ("stopDataReleaseID", job["releaseID"]),
         ("stopDataManifestVersion", manifest["version"])),
    )
    connection.commit()
    with closing(open_readonly(source)) as baseline, closing(open_readonly(connection_path(connection))) as candidate:
        after = logical_database_equivalence(baseline, candidate)
    if before != after:
        raise BuildBlocked("artifact-only SQLite logical content changed during release metadata binding")
    metrics["artifactOnly"] = True
    metrics["logicalDataSHA256"] = after


def connection_path(connection: sqlite3.Connection) -> Path:
    row = connection.execute("PRAGMA database_list").fetchone()
    if not row or not row[2]:
        raise BuildBlocked("staging SQLite path is unavailable")
    return Path(row[2])


def _atomic_merge_groups(providers, registry: dict) -> dict[str, tuple[str, ...]]:
    groups: dict[str, tuple[str, ...]] = {}
    for provider in providers:
        configured = configured_group_members(registry, provider)
        if len(configured) > 1:
            configured_set = set(configured)
            members = tuple(item for item in providers if item in configured_set)
            groups["|".join(sorted(configured))] = members
    return groups


def _apply_provider_changes(connection, source, destination, job, metrics, expected):
    work = job["work"]
    removed = [key for key, value in work.items() if value in (Operation.SCOPED_UPDATE, Operation.REMOVE_SOURCE)]
    imported = list(job["adapters"])
    if any(name == "trip_operator_assignments" and kind == "table" for kind, name, _, _ in expected):
        for provider, operation in work.items():
            if operation not in (Operation.CALENDAR_ONLY, Operation.SCOPED_UPDATE):
                continue
            if connection.execute("""
                SELECT 1 FROM provider_entities p JOIN trip_operator_assignments o ON o.trip_id=p.key_1
                 WHERE p.provider_id=? AND p.entity_type='trips' LIMIT 1
            """, (provider,)).fetchone():
                raise BuildBlocked(f"{provider}: scoped writes require verified temporal operator preparation")
    registry = source_registry(REPO)
    changed_groups = set(_atomic_merge_groups(imported, registry).values())
    metrics["before"] = database_stats(connection)
    metrics["baseline_bytes"] = source.stat().st_size
    stored_window = dict(connection.execute(
        "SELECT key, value FROM metadata WHERE key IN ('validFrom', 'validThrough')"
    ))
    previous_database_window = (
        {"validFrom": stored_window["validFrom"], "validThrough": stored_window["validThrough"]}
        if set(stored_window) == {"validFrom", "validThrough"}
        else None
    )
    prepared_mode = bool(job.get("preparedProviderDatabases"))
    atomic_group_providers = {
        provider for group in changed_groups for provider in group
    }
    delta_candidates = {
        provider for provider in imported
        if work.get(provider) == Operation.SCOPED_UPDATE and provider in removed
    }
    delta_providers = set(delta_candidates) if prepared_mode else (
        delta_candidates - atomic_group_providers
    )
    metrics["deltaFallbackReasons"] = {
        provider: "atomic-merge-group-requires-cross-provider-row-comparison"
        for provider in imported if provider in atomic_group_providers
    }
    if prepared_mode:
        for group in changed_groups:
            if set(group) <= delta_providers:
                for provider in group:
                    metrics["deltaFallbackReasons"].pop(provider, None)
            else:
                delta_providers.difference_update(group)
    prepared_delta_providers = set(delta_providers) if prepared_mode else set()
    shared_ownership = job.get("sharedOwnershipProviders", [])
    if prepared_delta_providers and job.get("preparedOwnershipPreflight") is not True:
        raise BuildBlocked("prepared scoped update is missing ownership preflight")
    if not isinstance(shared_ownership, list) or any(
        not isinstance(provider, str) for provider in shared_ownership
    ):
        raise BuildBlocked("prepared shared ownership result is malformed")
    unsafe_shared = set(shared_ownership) & prepared_delta_providers
    for group in changed_groups:
        if set(group) & unsafe_shared:
            unsafe_shared.update(group)
    for provider in sorted(unsafe_shared):
        delta_providers.discard(provider)
        prepared_delta_providers.discard(provider)
        if provider in atomic_group_providers:
            metrics["deltaFallbackReasons"][provider] = (
                "merge-group-identifiers-overlap-outside-the-atomic-group"
            )
        else:
            metrics["deltaFallbackReasons"][provider] = (
                "existing-shared-identifiers-require-cross-provider-row-comparison"
            )
    prepared_delta_entries = [
        entry for mapping in (
            job.get("preparedStopTimesDeltaByProvider", {}),
            job.get("preparedStopTimesDeltaGroups", {}),
        )
        for entry in mapping.values()
        if isinstance(entry, dict)
        and set(entry.get("members", ())) <= prepared_delta_providers
    ]
    staged_delta_members = {
        provider for entry in prepared_delta_entries
        for provider in entry.get("members", ())
    }
    if prepared_delta_providers and staged_delta_members != prepared_delta_providers:
        raise BuildBlocked("prepared scoped update is missing a provider data delta")
    prepared_delta_metrics_active = bool(prepared_mode and prepared_delta_providers)
    prepared_old_rows = sum(
        int(entry.get("metrics", {}).get("oldRows", 0))
        for entry in prepared_delta_entries
    )
    prepared_incoming_rows = sum(
        int(entry.get("metrics", {}).get("incomingRows", 0))
        for entry in prepared_delta_entries
    )
    fallback_removed = [
        provider for provider in removed if provider not in prepared_delta_providers
    ]
    original_touched = (
        prepared_old_rows + owned_count(connection, fallback_removed)
        if prepared_delta_metrics_active else owned_count(connection, removed)
    )
    if "germany" in job["adapters"]:
        job["adapters"]["germany"]["explicitModeCities"] = [
            city for (city,) in connection.execute(
                "SELECT city_id FROM provider_city_modes WHERE provider_id='germany'"
            )
        ]
    cities = touched_ids(connection, removed)
    if any(not connection.execute("SELECT 1 FROM provider_entities WHERE provider_id=? LIMIT 1", (key,)).fetchone()
           for key in removed):
        raise BuildBlocked("structural scope lacks verified provider ownership")
    connection.execute("CREATE TEMP TABLE phase3_stops(stop_id TEXT PRIMARY KEY) WITHOUT ROWID")
    connection.execute("CREATE TEMP TABLE phase3_agencies(agency_id TEXT PRIMARY KEY) WITHOUT ROWID")
    connection.execute(
        """CREATE TEMP TABLE phase3_stop_time_scope (
            provider_id TEXT NOT NULL,
            trip_id TEXT NOT NULL,
            PRIMARY KEY(provider_id, trip_id)
        ) WITHOUT ROWID"""
    )
    for provider in sorted(delta_providers - prepared_delta_providers):
        connection.execute(
            """INSERT INTO phase3_stop_time_scope(provider_id, trip_id)
               SELECT ?, key_1 FROM provider_entities
               WHERE provider_id=? AND entity_type='trips'""",
            (provider, provider),
        )
    if not connection.in_transaction:
        connection.execute("BEGIN IMMEDIATE")
    connection.execute("""CREATE TEMP TABLE phase3_old_entities (
        entity_type TEXT NOT NULL, provider_id TEXT NOT NULL,
        key_1 TEXT NOT NULL, key_2 TEXT NOT NULL, key_3 TEXT NOT NULL,
        PRIMARY KEY(entity_type,provider_id,key_1,key_2,key_3)
    ) WITHOUT ROWID""")
    connection.execute(
        """CREATE INDEX temp.phase3_old_entities_by_identity
           ON phase3_old_entities(entity_type,key_1,key_2,key_3,provider_id)"""
    )
    connection.execute(
        "CREATE TEMP TABLE phase3_old_routes(route_id TEXT PRIMARY KEY) WITHOUT ROWID"
    )
    if prepared_delta_providers:
        for entry in prepared_delta_entries:
            delta_path = Path(str(entry.get("path") or ""))
            if identity(delta_path) != tuple(entry.get("identity", ())):
                raise BuildBlocked("prepared ownership delta changed before the SQLite write")
            with closing(open_readonly(delta_path)) as staged:
                deleted_entities = staged.execute(
                    'SELECT entity_type,provider_id,key_1,key_2,key_3 '
                    'FROM "ownership_delta_provider_entities" '
                    "WHERE operation='delete'"
                )
                connection.executemany(
                    "INSERT OR IGNORE INTO temp.phase3_old_entities VALUES (?,?,?,?,?)",
                    deleted_entities,
                )
                old_routes = staged.execute(
                    'SELECT route_id FROM "ownership_old_routes"'
                )
                connection.executemany(
                    "INSERT OR IGNORE INTO temp.phase3_old_routes VALUES (?)",
                    old_routes,
                )
                old_agencies = staged.execute(
                    'SELECT agency_id FROM "ownership_old_route_agencies"'
                )
                connection.executemany(
                    "INSERT OR IGNORE INTO temp.phase3_agencies VALUES (?)",
                    old_agencies,
                )
        connection.execute(
            """INSERT OR IGNORE INTO temp.phase3_stops
               SELECT key_1 FROM temp.phase3_old_entities
               WHERE entity_type='raw_stops'"""
        )
    for provider in removed:
        if provider not in prepared_delta_providers:
            track_keys(connection, provider)
    with timed(metrics, "delete"):
        for provider in removed:
            if provider in prepared_delta_providers:
                # Preserve published service dates until the prepared calendar
                # delta proves they need refresh. The unchanged-calendar case is
                # common and should not delete/reinsert every active date.
                continue
            else:
                delete_provider_data(
                    connection,
                    [provider],
                    bounded_foreign=True,
                    preserve_stop_times=provider in delta_providers,
                )
            for (table,) in connection.execute(
                "SELECT name FROM sqlite_temp_schema WHERE type='table' AND name GLOB 'scoped_*'"
            ).fetchall():
                connection.execute(f'DROP TABLE temp."{table}"')
    fallback_delta_providers = sorted(delta_providers - prepared_delta_providers)
    if prepared_delta_metrics_active:
        after_delete = prepared_old_rows + owned_count(connection, fallback_delta_providers)
    else:
        fully_removed = [provider for provider in removed if provider not in delta_providers]
        after_delete = owned_count(connection, fully_removed)
        for provider in delta_providers:
            after_delete += connection.execute(
                """SELECT count(*) FROM stop_times
                   WHERE trip_id IN (
                       SELECT trip_id FROM phase3_stop_time_scope WHERE provider_id=?
                   )""",
                (provider,),
            ).fetchone()[0]
    connection.execute("""CREATE TEMP TRIGGER phase3_agency_collision BEFORE INSERT ON main.agencies
        WHEN EXISTS (SELECT 1 FROM agencies a WHERE a.agency_id=NEW.agency_id AND a.agency_name<>NEW.agency_name)
         AND EXISTS (SELECT 1 FROM routes r WHERE r.agency_id=NEW.agency_id
             AND NOT EXISTS (SELECT 1 FROM temp.phase3_old_routes old
                 WHERE old.route_id=r.route_id))
        BEGIN SELECT RAISE(ABORT, 'agency ID collision with retained routes'); END""")
    stop_times_delta_metrics: dict[str, dict[str, int]] = {}
    prepared_calendar_refresh: set[str] = set()
    with timed(metrics, "import"):
        prepared_databases = job.get("preparedProviderDatabases")
        stop_time_deltas = job.get("preparedStopTimesDeltaByProvider", {})
        stop_time_group_deltas = job.get("preparedStopTimesDeltaGroups", {})
        if not isinstance(stop_time_deltas, dict) or not isinstance(stop_time_group_deltas, dict):
            raise BuildBlocked("prepared stop-time delta maps are malformed")
        grouped_stop_time_providers = {
            provider
            for entry in stop_time_group_deltas.values()
            if isinstance(entry, dict)
            for provider in entry.get("members", ())
        }
        if prepared_databases:
            if not isinstance(prepared_databases, dict) or set(prepared_databases) != set(job["adapters"]):
                raise BuildBlocked("prepared provider database set does not match the update plan")
            for key, entry in prepared_databases.items():
                if not isinstance(entry, dict) or not isinstance(entry.get("path"), str):
                    raise BuildBlocked(f"{key}: prepared provider input descriptor is invalid")
                prepared_path = Path(entry["path"])
                if identity(prepared_path) != tuple(entry.get("identity", ())):
                    raise BuildBlocked(f"{key}: prepared provider input changed before the SQLite write")
                stop_times_delta = stop_time_deltas.get(key)
                if key in prepared_delta_providers and key not in grouped_stop_time_providers:
                    if not isinstance(stop_times_delta, dict):
                        raise BuildBlocked(f"{key}: prepared stop-time delta descriptor is missing")
                    if identity(Path(str(stop_times_delta.get("path") or ""))) != tuple(
                        stop_times_delta.get("identity", ())
                    ):
                        raise BuildBlocked(f"{key}: prepared stop-time delta changed before the SQLite write")
                with closing(open_readonly(prepared_path)) as prepared:
                    provider_table_changes = _apply_prepared_provider(
                        connection,
                        prepared,
                        key,
                        delta=key in prepared_delta_providers,
                        stop_times_delta=stop_times_delta,
                        defer_stop_times=key in prepared_delta_providers,
                        defer_structural=key in prepared_delta_providers,
                        defer_ownership=key in prepared_delta_providers,
                    )
                metrics.setdefault("providerTableChanges", {})[key] = provider_table_changes
                if key in delta_providers:
                    stop_times_delta_metrics[key] = provider_table_changes["stop_times"]
                    if any(
                        provider_table_changes[table]["rowsChanged"]
                        for table in ("calendar", "calendar_dates")
                    ):
                        prepared_calendar_refresh.add(key)
                if key not in prepared_delta_providers:
                    track_keys(connection, key, agencies=False)
            for provider, entry in sorted(stop_time_deltas.items()):
                if provider not in prepared_delta_providers:
                    continue
                structural_metrics = entry.get("metrics", {}).get("structuralTables")
                if not isinstance(structural_metrics, dict):
                    raise BuildBlocked(f"{provider}: prepared structural delta metrics are missing")
                provider_changes = metrics.setdefault("providerTableChanges", {}).setdefault(
                    provider, {}
                )
                for table, (_entity_type, key_columns) in {
                    "agencies": ("agencies", ("agency_id",)),
                    **{table: (entity_type, key_columns)
                       for table, entity_type, key_columns in _PREPARED_PROVIDER_TABLES},
                }.items():
                    counts = structural_metrics.get(table)
                    if not isinstance(counts, dict):
                        raise BuildBlocked(f"{provider}: structural delta is missing for {table}")
                    provider_changes[table] = _apply_prepared_structural_table_delta(
                        connection, Path(entry["path"]), table, key_columns, counts,
                        (provider,),
                    )
                with closing(open_readonly(Path(entry["path"]))) as staged:
                    connection.executemany(
                        "INSERT OR IGNORE INTO temp.phase3_stops VALUES (?)",
                        staged.execute(
                            'SELECT stop_id FROM "structural_delta_raw_stops"'
                        ),
                    )
                ownership_metrics = entry.get("metrics", {}).get("ownershipTables")
                if not isinstance(ownership_metrics, dict):
                    raise BuildBlocked(f"{provider}: prepared ownership delta metrics are missing")
                provider_changes["ownership"] = _apply_prepared_ownership_delta(
                    connection, Path(entry["path"]), ownership_metrics,
                )
                stop_time_metrics = entry.get("metrics", {})
                stop_time_changes = _apply_prepared_stop_times_delta(
                    connection, Path(entry["path"]), (provider,), stop_time_metrics,
                )
                provider_changes["stop_times"] = stop_time_changes
                stop_times_delta_metrics[provider] = stop_time_changes
                if any(
                    provider_changes[table]["rowsChanged"]
                    for table in ("calendar", "calendar_dates")
                ):
                    prepared_calendar_refresh.add(provider)
            for group_key, entry in sorted(stop_time_group_deltas.items()):
                if not isinstance(entry, dict) or not isinstance(entry.get("path"), str):
                    raise BuildBlocked(f"{group_key}: prepared merge-group stop-time delta is invalid")
                delta_path = Path(entry["path"])
                if identity(delta_path) != tuple(entry.get("identity", ())):
                    raise BuildBlocked(f"{group_key}: prepared merge-group stop-time delta changed")
                members = tuple(entry.get("members", ()))
                if not members or not set(members) <= prepared_delta_providers:
                    raise BuildBlocked(f"{group_key}: prepared merge-group delta closure is incomplete")
                structural_metrics = entry.get("metrics", {}).get("structuralTables")
                if not isinstance(structural_metrics, dict):
                    raise BuildBlocked(f"{group_key}: prepared structural delta metrics are missing")
                structural_changes = {}
                for table, (_entity_type, key_columns) in {
                    "agencies": ("agencies", ("agency_id",)),
                    **{table: (entity_type, key_columns)
                       for table, entity_type, key_columns in _PREPARED_PROVIDER_TABLES},
                }.items():
                    counts = structural_metrics.get(table)
                    if not isinstance(counts, dict):
                        raise BuildBlocked(f"{group_key}: structural delta is missing for {table}")
                    structural_changes[table] = _apply_prepared_structural_table_delta(
                        connection, delta_path, table, key_columns, counts, members,
                    )
                group_metrics = metrics.setdefault("mergeGroupTableChanges", {}).setdefault(
                    group_key, {"members": list(members)}
                )
                group_metrics["tables"] = structural_changes
                with closing(open_readonly(delta_path)) as staged:
                    connection.executemany(
                        "INSERT OR IGNORE INTO temp.phase3_stops VALUES (?)",
                        staged.execute(
                            'SELECT stop_id FROM "structural_delta_raw_stops"'
                        ),
                    )
                ownership_metrics = entry.get("metrics", {}).get("ownershipTables")
                if not isinstance(ownership_metrics, dict):
                    raise BuildBlocked(f"{group_key}: prepared ownership delta metrics are missing")
                group_metrics["ownership"] = _apply_prepared_ownership_delta(
                    connection, delta_path, ownership_metrics,
                )
                group_changes = _apply_prepared_stop_times_delta(
                    connection, delta_path, members, entry.get("metrics", {})
                )
                group_metrics["stop_times"] = group_changes
                stop_times_delta_metrics[group_key] = group_changes
                if any(
                    structural_changes[table]["rowsChanged"]
                    for table in ("calendar", "calendar_dates")
                ):
                    prepared_calendar_refresh.update(members)
        else:
            for key, adapter in job["adapters"].items():
                provider_delta_metrics: dict[str, int] = {}
                import_provider(
                    connection,
                    key,
                    adapter,
                    destination.parent,
                    delta_stop_times=key in delta_providers,
                    stop_times_delta_metrics=provider_delta_metrics,
                )
                if key in delta_providers:
                    stop_times_delta_metrics[key] = provider_delta_metrics
                track_keys(connection, key, agencies=False)
    if prepared_delta_providers and job.get("preparedProviderDatabases"):
        stale_rows_removed = _remove_stale_delta_provider_rows(connection)
        metrics["staleProviderRowsRemoved"] = stale_rows_removed
        prepared_calendar_refresh.update(
            provider for provider in prepared_delta_providers
            if stale_rows_removed.get("calendar", 0)
            or stale_rows_removed.get("calendar_dates", 0)
        )
        for provider in sorted(prepared_calendar_refresh):
            connection.execute("""DELETE FROM active_services
                WHERE service_id IN (
                    SELECT key_1 FROM temp.phase3_old_entities
                    WHERE provider_id=? AND entity_type IN ('calendar','calendar_dates')
                    UNION
                    SELECT key_1 FROM provider_entities
                    WHERE provider_id=? AND entity_type IN ('calendar','calendar_dates'))""",
                (provider, provider),
            )
    provider_inputs = job.get("providerInputs", {})
    if not isinstance(provider_inputs, dict) or set(provider_inputs) - set(imported):
        raise BuildBlocked("provider input receipts do not match imported providers")
    for provider, input_record in sorted(provider_inputs.items()):
        if not isinstance(input_record, dict) or not isinstance(input_record.get("sha256"), str):
            raise BuildBlocked(f"{provider}: provider input receipt is invalid")
        encoded = json.dumps(input_record, sort_keys=True, separators=(",", ":"))
        connection.execute(
            """INSERT INTO metadata(key, value) VALUES(?, ?)
               ON CONFLICT(key) DO UPDATE SET value=excluded.value""",
            (f"providerInput:{provider}", encoded),
        )
    with timed(metrics, "derived"):
        if removed or imported:
            connection.execute("""UPDATE raw_stops SET canonical_stop_id=COALESCE(
                (SELECT p.stop_id FROM raw_stops p WHERE p.stop_id=raw_stops.parent_station), stop_id)
                WHERE (stop_id IN (SELECT stop_id FROM phase3_stops)
                   OR parent_station IN (SELECT stop_id FROM phase3_stops))
                  AND canonical_stop_id IS NOT COALESCE(
                    (SELECT p.stop_id FROM raw_stops p WHERE p.stop_id=raw_stops.parent_station), stop_id)""")
            full_terminal_providers = [
                provider for provider in imported
                if provider not in prepared_delta_providers
            ]
            if full_terminal_providers:
                update_terminal_stops(
                    connection, full_terminal_providers, commit=False
                )
            changed_terminal_trip_ids: set[str] = set()
            for entry in (
                *job.get("preparedStopTimesDeltaByProvider", {}).values(),
                *job.get("preparedStopTimesDeltaGroups", {}).values(),
            ):
                if not isinstance(entry, dict) or not isinstance(entry.get("path"), str):
                    continue
                with closing(open_readonly(Path(entry["path"]))) as staged:
                    for table in (
                        "stop_times_updates", "stop_times_inserts", "stop_times_deletes",
                    ):
                        changed_terminal_trip_ids.update(
                            str(row[0]) for row in staged.execute(
                                f'SELECT DISTINCT trip_id FROM "{table}"'
                            )
                        )
            if changed_terminal_trip_ids:
                update_terminal_stops(
                    connection,
                    trip_ids=changed_terminal_trip_ids,
                    commit=False,
                )
            cities.update(touched_ids(connection, imported))
            for city in cities:
                modes = connection.execute(
                    "SELECT DISTINCT mode, timezone FROM provider_city_modes WHERE city_id=? LIMIT 2", (city,),
                ).fetchall()
                if len(modes) > 1:
                    raise BuildBlocked(f"{city}: incompatible shared-city modes or timezones")
            rebuild_city_stops(connection, cities)
            rebuild_city_departure_modes(connection, cities)
            connection.execute("""DELETE FROM agencies WHERE agency_id IN (SELECT agency_id FROM phase3_agencies)
                AND NOT EXISTS (SELECT 1 FROM routes r WHERE r.agency_id=agencies.agency_id)""")
            for configured_members in changed_groups:
                if not set(configured_members) <= set(removed) | set(imported):
                    raise BuildBlocked("candidate merge-group operation is incomplete")
    with timed(metrics, "calendar"):
        calendar_changed_services = {}
        for provider, adapter in job.get("calendarAdapters", {}).items():
            calendar_changed_services[provider] = import_provider_calendar(
                connection, provider, adapter
            )
        calendar_updates = {}
        for provider, window in job["windows"].items():
            window_metrics = {}
            imported_full = provider in imported and provider not in prepared_delta_providers
            previous_window = None if imported_full else previous_database_window
            update_window(
                connection,
                provider,
                window,
                job.get("calendarEvidence", {}).get(provider),
                commit=False,
                previous_window=previous_window,
                reprocess_existing_dates=(
                    bool(calendar_changed_services.get(provider))
                    or provider in prepared_calendar_refresh
                ),
                update_metrics=window_metrics,
            )
            calendar_updates[provider] = window_metrics
        metrics["calendarUpdates"] = calendar_updates
    connection.executemany("""INSERT INTO metadata(key,value) VALUES(?,?)
         ON CONFLICT(key) DO UPDATE SET value=excluded.value""",
         (("releaseID", job["releaseID"]), ("databaseVersion", job["databaseVersion"]),
          ("generatedAt", datetime.now(timezone.utc).isoformat())))
    database_window = job.get("databaseWindow")
    if database_window is not None:
        if (
            not isinstance(database_window, dict)
            or set(database_window) != {"validFrom", "validThrough"}
        ):
            raise BuildBlocked("database calendar window is malformed")
        connection.executemany("""INSERT INTO metadata(key,value) VALUES(?,?)
            ON CONFLICT(key) DO UPDATE SET value=excluded.value""",
            (("validFrom", database_window["validFrom"]),
             ("validThrough", database_window["validThrough"])))
    if job.get("releaseManifest"):
        connection.executemany("""INSERT INTO metadata(key,value) VALUES(?,?)
            ON CONFLICT(key) DO UPDATE SET value=excluded.value""",
            (("stopDataReleaseID", job["releaseID"]),
             ("stopDataManifestVersion", job["releaseManifest"]["version"])))
        if job.get("germanyWindow"):
            window = job["germanyWindow"]
            connection.executemany("""INSERT INTO metadata(key,value) VALUES(?,?)
                ON CONFLICT(key) DO UPDATE SET value=excluded.value""",
                (("validFrom", window["validFrom"]), ("validThrough", window["validThrough"])))
    metrics["after"] = database_stats(connection)
    imported_stop_time_rows = (
        prepared_incoming_rows + sum(
            int(metrics.get("providerTableChanges", {}).get(provider, {})
                .get("stop_times", {}).get("rowsChanged", 0))
            for provider in imported if provider not in prepared_delta_providers
        )
        if prepared_delta_metrics_active else owned_count(connection, imported)
    )
    metrics["rows"] = {
        "provider_stop_times_before": original_touched,
        "provider_stop_times_after_delete": after_delete,
        "provider_stop_times_after_import": imported_stop_time_rows,
        "deleted_stop_times": max(0, original_touched - after_delete)
        + sum(item.get("rowsDeleted", 0) for item in stop_times_delta_metrics.values()),
        "inserted_stop_times": imported_stop_time_rows,
        "stop_times_delta": stop_times_delta_metrics,
        "provider_table_changes": metrics.get("providerTableChanges", {}),
    }



def execute_native_candidate(
    root,
    candidate,
    job,
    operation_id,
    replacements=(),
    *,
    allow_active: bool = False,
):
    """Apply a prepared job through the journaled SQLite writer."""
    from scripts.native_incremental_transaction import (
        apply_active_update,
        apply_candidate_update,
    )

    work = job["work"]
    changes = {key for key, op in work.items() if op == Operation.SCOPED_UPDATE}
    calendar = {key for key, op in work.items() if op == Operation.CALENDAR_ONLY}
    if set(work.values()) - {Operation.REUSE, Operation.CALENDAR_ONLY, Operation.SCOPED_UPDATE}:
        raise BuildBlocked("unsupported native operation")
    if set(job["adapters"]) != changes or set(job["windows"]) != changes | calendar:
        raise BuildBlocked("incomplete native adapter or calendar closure")
    if not set(job.get("calendarAdapters", {})) <= calendar:
        raise BuildBlocked("unexpected calendar adapter")
    if not changes and not calendar:
        if replacements:
            raise BuildBlocked("NOOP cannot publish replacements")
        return {"status": "NOOP"}
    if job["releaseID"] != candidate.name:
        raise BuildBlocked("native candidate release identity mismatch")
    validate_group_operation_closure(work, source_registry(REPO))
    metrics = {"seconds": {}}
    database = candidate / DATABASE
    prepared_paths: dict[str, Path] = {}
    stop_time_delta_paths: set[Path] = set()
    persistent_delta_paths: set[Path] = set()
    delta_cache_context = None
    native_update_succeeded = False
    temporary_workspace = None
    if changes:
        preparation_workspace = job.get("preparationWorkspace")
        if preparation_workspace is None:
            temporary_workspace = tempfile.TemporaryDirectory(
                prefix="native-provider-preparation-", dir=str(candidate.parent)
            )
            preparation_workspace = temporary_workspace.name
        try:
            preparation_started = time.monotonic()
            prepared_paths = prepare_provider_datasets(job, Path(preparation_workspace))
            scoped_delta_providers = {
                provider for provider in job["adapters"]
                if job["work"].get(provider) == Operation.SCOPED_UPDATE
            }
            registry = source_registry(REPO)
            merge_groups = _atomic_merge_groups(job["adapters"], registry)
            merge_group_members = {
                provider: members
                for members in merge_groups.values()
                for provider in members
            }
            ownership_preflight_started = time.monotonic()
            shared_ownership = _validate_prepared_provider_collisions(
                database,
                prepared_paths,
                scoped_delta_providers=scoped_delta_providers,
                merge_group_members=merge_group_members,
            )
            metrics["seconds"]["ownership_preflight"] = (
                time.monotonic() - ownership_preflight_started
            )
            job["sharedOwnershipProviders"] = sorted(shared_ownership)
            job["preparedOwnershipPreflight"] = True
            unsafe = set(shared_ownership)
            for members in merge_groups.values():
                if set(members) & unsafe:
                    unsafe.update(members)
            prepared_delta_providers = scoped_delta_providers - unsafe
            for members in merge_groups.values():
                if not set(members) <= scoped_delta_providers:
                    prepared_delta_providers.difference_update(members)
            job["preparedDeltaProviders"] = sorted(prepared_delta_providers)
            metrics["preparedDeltaProviders"] = sorted(prepared_delta_providers)
            metrics["preparedSharedOwnershipProviders"] = sorted(shared_ownership)
            metrics["preparedAtomicMergeGroups"] = {
                key: list(members) for key, members in merge_groups.items()
            }

            prepared_provider_bytes = sum(
                path.stat().st_blocks * 512 for path in prepared_paths.values()
            )
            maximum_staging_bytes = int(job.get("maximumStagingBytes", 70 * GIB))
            minimum_free_bytes = int(job.get("minimumFreeBytes", MINIMUM_FREE_GIB * GIB))
            current_reserved_staging_bytes = prepared_provider_bytes
            peak_preparation_staging_bytes = prepared_provider_bytes
            stop_times_delta_started = time.monotonic()
            single_deltas: dict[str, dict] = {}
            group_deltas: dict[str, dict] = {}
            grouped_provider_ids = {
                provider
                for key, members in merge_groups.items()
                if set(members) <= prepared_delta_providers
                for provider in members
            }
            delta_work = [
                (key, tuple(members))
                for key, members in sorted(merge_groups.items())
                if set(members) <= prepared_delta_providers
            ]
            delta_work.extend(
                (provider, (provider,))
                for provider in sorted(prepared_delta_providers - grouped_provider_ids)
            )
            cached_delta_records: dict[str, dict] = {}
            delta_cache_status = "DISABLED"
            delta_cache_persist_failed = False
            delta_cache_published_count = 0
            if delta_work:
                try:
                    delta_cache_context = _native_delta_cache_context(job, delta_work)
                    if delta_cache_context is not None:
                        cached_delta_records = _read_native_delta_cache(
                            delta_cache_context, delta_work,
                        )
                        delta_cache_status = (
                            "HIT" if len(cached_delta_records) == len(delta_work) else
                            "PARTIAL" if cached_delta_records else "MISS"
                        )
                except (OSError, ValueError, TypeError) as error:
                    if delta_cache_context is not None:
                        _release_native_delta_cache_context(delta_cache_context, discard=False)
                        delta_cache_context = None
                    delta_cache_status = "SKIPPED_" + type(error).__name__
                emit_event(
                    "PROGRESS",
                    operation="native-delta-cache",
                    stage="incremental-preflight",
                    details={
                        "cacheStatus": delta_cache_status,
                        "groupCount": len(delta_work),
                    },
                )
            emit_event(
                "PROGRESS",
                operation="provider-delta-plan",
                stage="incremental-preflight",
                details={
                    "groupCount": len(delta_work),
                    "providerCount": len(prepared_delta_providers),
                    "groups": [
                        {"groupNumber": index, "groupID": key, "providers": list(members)}
                        for index, (key, members) in enumerate(delta_work, start=1)
                    ],
                    "skippedProviderCount": len(scoped_delta_providers - prepared_delta_providers),
                    "skippedProviders": sorted(scoped_delta_providers - prepared_delta_providers),
                },
            )
            for group_number, (key, members) in enumerate(delta_work, start=1):
                if key in cached_delta_records:
                    delta_record = cached_delta_records[key]
                    delta_path = Path(delta_record["path"])
                    stop_time_delta_paths.add(delta_path)
                    persistent_delta_paths.add(delta_path)
                    if len(members) == 1 and key == members[0]:
                        single_deltas[members[0]] = delta_record
                    else:
                        group_deltas[key] = delta_record
                    emit_event(
                        "PROGRESS",
                        operation="provider-delta-group",
                        stage="incremental-preflight",
                        provider_id="|".join(members),
                        details={
                            "state": "completed",
                            "cacheStatus": "HIT",
                            "groupID": key,
                            "groupNumber": group_number,
                            "groupCount": len(delta_work),
                            "rowsRead": delta_record["metrics"].get("rowsRead", 0),
                            "rowsChanged": sum(delta_record["metrics"].get(name, 0) for name in (
                                "rowsUpdated", "rowsInserted", "rowsDeleted",
                            )),
                            "deltaAllocatedBytes": delta_path.stat().st_blocks * 512,
                            "freeBytes": free_bytes(root),
                        },
                    )
                    continue

                group_started_at = time.monotonic()
                emit_event(
                    "START",
                    operation="provider-delta-group",
                    stage="incremental-preflight",
                    provider_id="|".join(members),
                    details={"groupID": key, "groupNumber": group_number,
                             "groupCount": len(delta_work), "providerScope": list(members)},
                )
                delta_path = Path(preparation_workspace) / (
                    "native-stop-times-delta-" + uuid.uuid4().hex + ".sqlite"
                )
                stop_time_delta_paths.add(delta_path)
                delta_metrics = _prepare_stop_times_delta(
                    database,
                    prepared_paths,
                    members,
                    delta_path,
                    data_root=Path(root),
                    reserved_staging_bytes=current_reserved_staging_bytes,
                    maximum_staging_bytes=maximum_staging_bytes,
                    minimum_free_bytes=minimum_free_bytes,
                    group_number=group_number,
                    group_count=len(delta_work),
                )
                delta_bytes = delta_metrics["deltaAllocatedBytes"]
                peak_preparation_staging_bytes = max(
                    peak_preparation_staging_bytes,
                    current_reserved_staging_bytes + delta_metrics["peakStagingBytes"],
                )
                current_reserved_staging_bytes += delta_bytes
                delta_record = {
                    "path": str(delta_path),
                    "identity": list(identity(delta_path)),
                    "members": list(members),
                    "metrics": delta_metrics,
                }
                group_cache_status = "DISABLED"
                if delta_cache_context is not None:
                    try:
                        cached = _publish_native_delta_cache(
                            delta_cache_context, delta_work, group_number - 1, delta_record,
                        )
                    except (OSError, ValueError, TypeError) as error:
                        cached = None
                        delta_cache_persist_failed = True
                        group_cache_status = "MISS_NOT_PERSISTED_" + type(error).__name__
                    if cached is not None:
                        delta_record = cached
                        delta_path = Path(delta_record["path"])
                        stop_time_delta_paths.add(delta_path)
                        persistent_delta_paths.add(delta_path)
                        delta_cache_published_count += 1
                        group_cache_status = "PUBLISHED"
                    else:
                        group_cache_status = "MISS_NOT_PERSISTED"
                        delta_cache_persist_failed = True
                if len(members) == 1 and key == members[0]:
                    single_deltas[members[0]] = delta_record
                else:
                    group_deltas[key] = delta_record
                emit_event(
                    "PROGRESS",
                    operation="provider-delta-group",
                    stage="incremental-preflight",
                    provider_id="|".join(members),
                    elapsed_seconds=time.monotonic() - group_started_at,
                    details={
                        "state": "completed",
                        "cacheStatus": group_cache_status,
                        "groupID": key,
                        "groupNumber": group_number,
                        "groupCount": len(delta_work),
                        "rowsRead": delta_metrics.get("rowsRead", 0),
                        "rowsChanged": sum(delta_metrics.get(name, 0) for name in (
                            "rowsUpdated", "rowsInserted", "rowsDeleted",
                        )),
                        "rowsUpdated": delta_metrics.get("rowsUpdated", 0),
                        "rowsInserted": delta_metrics.get("rowsInserted", 0),
                        "rowsDeleted": delta_metrics.get("rowsDeleted", 0),
                        "stopTimeChangedFields": delta_metrics.get("changedFields", {}),
                        "deltaAllocatedBytes": delta_metrics.get("deltaAllocatedBytes", 0),
                        "peakStagingBytes": delta_metrics.get("peakStagingBytes", 0),
                        "freeBytes": free_bytes(root),
                    },
                )
            if delta_cache_context is not None:
                cached_total = len(cached_delta_records)
                if len(delta_work) == 0 or cached_total == len(delta_work):
                    delta_cache_status = "HIT"
                elif delta_cache_persist_failed:
                    delta_cache_status = "PARTIAL_NOT_PERSISTED" if cached_total else "MISS_NOT_PERSISTED"
                else:
                    delta_cache_status = "PUBLISHED"
                emit_event(
                    "PROGRESS",
                    operation="native-delta-cache",
                    stage="incremental-preflight",
                    details={
                        "cacheStatus": delta_cache_status,
                        "cachedGroupCount": len(cached_delta_records),
                        "publishedGroupCount": delta_cache_published_count,
                        "groupCount": len(delta_work),
                    },
                )
            metrics["seconds"]["provider_data_delta_preparation"] = (
                time.monotonic() - stop_times_delta_started
            )
            metrics["preparedStopTimesDeltaCounts"] = {
                key: {
                    metric: count for metric, count in value["metrics"].items()
                    if metric not in {"structuralTables", "ownershipTables"}
                }
                for key, value in {**single_deltas, **group_deltas}.items()
            }
            metrics["preparedProviderTableDeltaCounts"] = {
                key: value["metrics"].get("structuralTables", {})
                for key, value in {**single_deltas, **group_deltas}.items()
            }
            metrics["preparedOwnershipTableDeltaCounts"] = {
                key: value["metrics"].get("ownershipTables", {})
                for key, value in {**single_deltas, **group_deltas}.items()
            }
            metrics["preparedDeltaCacheStatus"] = delta_cache_status
            job["preparedStopTimesDeltaByProvider"] = single_deltas
            job["preparedStopTimesDeltaGroups"] = group_deltas
            job["preparedMergeGroups"] = {
                key: list(members) for key, members in merge_groups.items()
            }
            prepared_allocated_bytes = sum(
                path.stat().st_blocks * 512 for path in prepared_paths.values()
            ) + sum(
                path.stat().st_blocks * 512
                for path in stop_time_delta_paths if path.exists()
            )
            available_bytes = free_bytes(root)
            if prepared_allocated_bytes > maximum_staging_bytes:
                raise BuildBlocked("prepared provider data exceeds the remaining incremental disk budget")
            if available_bytes < minimum_free_bytes + 5 * GIB:
                raise BuildBlocked("provider preparation reached the protected free-space reserve")
            job["maximumStagingBytes"] = maximum_staging_bytes - prepared_allocated_bytes
            metrics["seconds"]["provider_preparation"] = time.monotonic() - preparation_started
            metrics["prepared_provider_allocated_bytes"] = prepared_allocated_bytes
            metrics["prepared_staging_peak_bytes"] = max(
                peak_preparation_staging_bytes, prepared_allocated_bytes
            )
        except BaseException:
            persistent_paths = job.get("_persistentProviderInputPaths", set())
            temporary_cache_directories = job.get("_temporaryProviderInputCacheDirectories", [])
            for delta_path in stop_time_delta_paths:
                if delta_path in persistent_delta_paths:
                    continue
                for suffix in (
                    "", "-wal", "-shm", "-journal", ".winners.sqlite",
                    ".winners.sqlite-wal", ".winners.sqlite-shm", ".winners.sqlite-journal",
                ):
                    delta_path.with_name(delta_path.name + suffix).unlink(missing_ok=True)
            for prepared_path in prepared_paths.values():
                if str(prepared_path) in persistent_paths or any(
                    prepared_path.is_relative_to(Path(directory))
                    for directory in temporary_cache_directories
                ):
                    continue
                for suffix in ("", "-wal", "-shm", "-journal"):
                    prepared_path.with_name(prepared_path.name + suffix).unlink(missing_ok=True)
            for directory in temporary_cache_directories:
                cache_directory = Path(directory)
                if cache_directory.exists() and not cache_directory.is_symlink():
                    shutil.rmtree(cache_directory)
            if temporary_workspace is not None:
                temporary_workspace.cleanup()
            if delta_cache_context is not None:
                _release_native_delta_cache_context(delta_cache_context, discard=False)
                delta_cache_context = None
            _release_provider_input_cache_locks(job)
            raise
        job["preparedProviderDatabases"] = {
            provider: {"path": str(path), "identity": list(identity(path))}
            for provider, path in prepared_paths.items()
        }

    def apply(connection):
        expected = schema(connection)
        if not has_ownership_schema(connection) or not REQUIRED_INDEXES <= {
            name for kind, name, _, _ in expected if kind == "index"
        } or connection.execute(
            "SELECT value FROM ownership_metadata WHERE key='schemaVersion'"
        ).fetchone() != (OWNERSHIP_SCHEMA_VERSION,):
            raise BuildBlocked("native candidate ownership unavailable")
        _apply_provider_changes(connection, database, database, job, metrics, expected)
        validate_candidate(
            connection,
            expected,
            defer_sqlite_checks=True,
            provider_ids=changes | calendar,
        )

    try:
        if allow_active:
            expected_identity = job.get("baselineIdentity")
            expected_metadata = job.get("baselineManifestRecord")
            if not isinstance(expected_identity, (list, tuple)) or not isinstance(expected_metadata, dict):
                raise BuildBlocked("active native update lacks pinned baseline evidence")
            if job.get("baselineReleaseID") != candidate.name:
                raise BuildBlocked("active native update release identity changed")
            expected = {
                "databaseIdentity": list(expected_identity),
                "releaseMetadata": expected_metadata,
            }
            if job.get("legacyFreshness") is not None:
                expected["legacyFreshness"] = job["legacyFreshness"]
            journal = apply_active_update(
                root, candidate, operation_id, [], replacements,
                estimated_journal_bytes=job["estimatedJournalBytes"], apply_rows=apply,
                maximum_staging_bytes=job.get("maximumStagingBytes"),
                scoped_validation=True, metrics=metrics, reseal_evidence=job.get("resealEvidence"),
                expected_active_baseline=expected,
            )
            native_update_succeeded = True
            return {"status": "ACTIVE_UPDATED", "journal": str(journal), "metrics": metrics}

        journal = apply_candidate_update(
            root, candidate, operation_id, [], replacements,
            estimated_journal_bytes=job["estimatedJournalBytes"], apply_rows=apply,
            maximum_staging_bytes=job.get("maximumStagingBytes"),
            scoped_validation=True, metrics=metrics,
        )
        native_update_succeeded = True
        return {"status": "CANDIDATE_UPDATED", "journal": str(journal), "metrics": metrics}
    finally:
        persistent_paths = job.get("_persistentProviderInputPaths", set())
        temporary_cache_directories = job.get("_temporaryProviderInputCacheDirectories", [])
        for delta_path in stop_time_delta_paths:
            if delta_path in persistent_delta_paths:
                continue
            for suffix in (
                "", "-wal", "-shm", "-journal", ".winners.sqlite",
                ".winners.sqlite-wal", ".winners.sqlite-shm", ".winners.sqlite-journal",
            ):
                delta_path.with_name(delta_path.name + suffix).unlink(missing_ok=True)
        for prepared_path in prepared_paths.values():
            if str(prepared_path) in persistent_paths or any(
                prepared_path.is_relative_to(Path(directory))
                for directory in temporary_cache_directories
            ):
                continue
            for suffix in ("", "-wal", "-shm", "-journal"):
                prepared_path.with_name(prepared_path.name + suffix).unlink(missing_ok=True)
        for directory in temporary_cache_directories:
            cache_directory = Path(directory)
            if cache_directory.exists() and not cache_directory.is_symlink():
                shutil.rmtree(cache_directory)
        if temporary_workspace is not None:
            temporary_workspace.cleanup()
        if delta_cache_context is not None:
            _release_native_delta_cache_context(
                delta_cache_context, discard=native_update_succeeded,
            )
        _release_provider_input_cache_locks(job)


def build_database(source: Path, destination: Path, job: dict) -> dict:
    metrics = {"seconds": {}}
    with timed(metrics, "copy"):
        connection = clone_database(source, destination)
    with closing(connection):
        expected = schema(connection)
        if not has_ownership_schema(connection) or connection.execute(
            "SELECT value FROM ownership_metadata WHERE key='schemaVersion'"
        ).fetchone() != (OWNERSHIP_SCHEMA_VERSION,) or not REQUIRED_INDEXES <= {
            name for kind, name, _, _ in expected if kind == "index"
        }:
            raise BuildBlocked("baseline ownership or indexes require a full rebuild")
        if job.get("artifactOnly") is True:
            metrics["before"] = database_stats(connection)
            metrics["baseline_bytes"] = source.stat().st_size
            prepare_artifact_only_database(source, connection, job, metrics)
            metrics["after"] = database_stats(connection)
            metrics["checksums"] = {"active": record(source), "staging": record(destination)}
            with timed(metrics, "validate_reopened"):
                pin_database(destination.parent)
                with closing(open_readonly(destination)) as reopened:
                    validate_candidate(reopened, expected)
            return metrics
        _apply_provider_changes(connection, source, destination, job, metrics, expected)
        connection.commit()
    with timed(metrics, "validate_reopened"):
        pin_database(destination.parent)
        with closing(open_readonly(destination)) as reopened:
            validate_candidate(reopened, expected)
        with destination.open("rb") as stream:
            os.fsync(stream.fileno())
    metrics["candidate_bytes"] = destination.stat().st_size
    metrics["growth_bytes"] = metrics["candidate_bytes"] - metrics["baseline_bytes"]
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    metrics["peak_worker_rss_bytes"] = rss if sys.platform == "darwin" else rss * 1024
    return metrics


def track_keys(connection: sqlite3.Connection, provider: str, *, agencies: bool = True) -> None:
    connection.execute("""INSERT OR IGNORE INTO phase3_stops
        SELECT key_1 FROM provider_entities WHERE provider_id=? AND entity_type='raw_stops'""", (provider,))
    if agencies:
        connection.execute("""INSERT OR IGNORE INTO phase3_agencies
            SELECT r.agency_id FROM routes r JOIN provider_entities p ON p.key_1=r.route_id
            WHERE p.provider_id=? AND p.entity_type='routes' AND r.agency_id<>''""", (provider,))


def preparation(
    payload: dict,
    work: dict,
    baseline,
    candidate: Manifest,
    source_root: Path,
    decisions: dict | None = None,
    *, require_memberships: bool = True,
    input_failures: dict | None = None,
) -> tuple[dict, dict, dict, dict]:
    registry = source_registry(REPO)
    adapters, calendar_adapters, windows, calendar_evidence = {}, {}, {}, {}
    decisions = decisions or {}
    for provider, operation in work.items():
        try:
            if operation == Operation.REMOVE_SOURCE:
                if provider not in registry:
                    raise BuildBlocked(f"{provider}: removal ownership adapter is unknown")
                continue
            source = payload["sources"][provider]
            configured = registry.get(provider)
            if operation not in (Operation.CALENDAR_ONLY, Operation.REUSE) and not configured:
                raise BuildBlocked(f"{provider}: unknown provider requires a full rebuild")
            if operation in (Operation.CALENDAR_ONLY, Operation.SCOPED_UPDATE, Operation.ADD_SOURCE):
                if configured is None or (configured["kind"] == "external" and not configured["sqlEnabled"]):
                    raise BuildBlocked(f"{provider}: no supported SQLite adapter")
                if source.get("requiredWindow") is None:
                    raise BuildBlocked(f"{provider}: verified calendar window is required")
                windows[provider] = source["requiredWindow"]
                evidence = source.get("calendarEvidence")
                if evidence is not None:
                    calendar_evidence[provider] = evidence | {"expectedRawSHA256": candidate.sources[provider].archive.sha256}
            if operation in (Operation.CALENDAR_ONLY, Operation.SCOPED_UPDATE, Operation.ADD_SOURCE):
                from scripts.bootstrap_incremental_baseline import source_role

                configured_role, _expects_sql = source_role(provider, configured)
                capability = classify_sql_adapter(configured, configured_role)
                if capability["implementationSupported"] is not True:
                    raise BuildBlocked(
                        f"{provider}: unsupported incremental importer family "
                        f"{capability['importerFamily']}: {', '.join(capability['reasons'])}"
                    )
            if operation in (Operation.SCOPED_UPDATE, Operation.ADD_SOURCE):
                adapters[provider] = adapter_inputs(
                    provider, configured, source, source_root, candidate.sources[provider],
                    require_memberships=require_memberships,
                )
            elif operation == Operation.CALENDAR_ONLY and "calendar" in decisions.get(provider, {}).get(
                "changedDependencyGroups", (),
            ):
                if source.get("calendarEvidence") is None:
                    raise BuildBlocked(f"{provider}: verified calendar evidence is required for a calendar update")
                calendar_adapters[provider] = calendar_adapter_inputs(provider, configured, source, source_root)
        except (ValueError, FileNotFoundError, KeyError, TypeError) as error:
            if input_failures is None or operation not in {Operation.SCOPED_UPDATE, Operation.CALENDAR_ONLY, Operation.ADD_SOURCE}:
                raise
            input_failures[provider] = f"{type(error).__name__}: {error}"
            for prepared in (adapters, calendar_adapters, windows, calendar_evidence):
                prepared.pop(provider, None)
    return adapters, calendar_adapters, windows, calendar_evidence


def validate_group_operation_closure(work: dict, registry: dict) -> None:
    """Reject a worker job that omits any configured member of an atomic group."""
    removals = [provider for provider, operation in work.items()
                if operation == Operation.REMOVE_SOURCE
                and len(configured_group_members(registry, provider)) > 1]
    if removals:
        raise BuildBlocked(f"shared merge-group source removal is not supported: {','.join(sorted(removals))}")
    touched = {
        provider for provider, operation in work.items()
        if operation in {Operation.SCOPED_UPDATE, Operation.CALENDAR_ONLY, Operation.ADD_SOURCE}
    }
    checked: set[str] = set()
    for provider in touched:
        members = configured_group_members(registry, provider)
        if len(members) < 2 or provider in checked:
            continue
        checked.update(members)
        operations = {work.get(member) for member in members}
        if Operation.SCOPED_UPDATE in operations or Operation.ADD_SOURCE in operations:
            allowed = {Operation.SCOPED_UPDATE, Operation.ADD_SOURCE}
            if not all(work.get(member) in allowed for member in members):
                raise BuildBlocked(f"{provider}: structural merge-group job is incomplete")
        elif Operation.CALENDAR_ONLY in operations:
            if not all(work.get(member) == Operation.CALENDAR_ONLY for member in members):
                raise BuildBlocked(f"{provider}: calendar merge-group job is incomplete")


def sync_directory(path: Path) -> None:
    descriptor = os.open(path, os.O_RDONLY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def inspect_plan(data_root: Path, inputs: Path, *, preserved_artifact_groups: frozenset[str] = frozenset(),
                 preserved_artifact_sources: frozenset[str] = frozenset(),
                 recovered_baseline: Manifest | None = None,
                 expected_metadata_record: dict | None = None,
                 require_memberships: bool = True,
                 collect_input_failures: bool = False) -> dict:
    root = data_root.resolve(strict=True)
    pointer = root / "current-release"
    release = pointer.resolve(strict=True)
    if not pointer.is_symlink() or release.parent != (root / "releases").resolve(strict=True):
        raise BuildBlocked("active pointer does not select a unified release")
    manifest = regular_file(release, "release-metadata.json")
    manifest_record = record(manifest)
    database, baseline_identity = pin_database(release)
    release_id, inventory, baseline = load_baseline(release)
    payload = read_object(inputs)
    candidate = Manifest.parse(payload, baseline=False)
    if recovered_baseline is not None:
        if (expected_metadata_record != manifest_record or payload.get("baselineReleaseID") != release_id
                or set(recovered_baseline.sources) != inventory):
            raise BuildBlocked("verified baseline no longer matches the active metadata or inventory")
        if baseline is not None and any(
            baseline.sources[key].archive.sha256 != source.archive.sha256
            for key, source in recovered_baseline.sources.items()
        ):
            raise BuildBlocked("verified baseline source checksum changed")
        baseline = recovered_baseline
    if baseline is None and payload.get("baselineReleaseID") == release_id:
        from scripts.incremental_pipeline_orchestrator import (
            _baseline_from_published_checksums,
            baseline_compatibility,
        )

        active_release, state, status = baseline_compatibility(root, pointer, REPO)
        if active_release != release:
            raise BuildBlocked(f"active release is not incrementally compatible: {status}")
        baseline = _baseline_from_published_checksums(candidate, state)
    removal_list = payload.get("removedSources", [])
    if not isinstance(removal_list, list):
        raise BuildBlocked("invalid removal inventory")
    removals = {identifier(item, "removed source ID") for item in removal_list}
    if len(removal_list) != len(removals):
        raise BuildBlocked("duplicate removed source")
    plan = build_plan(candidate, baseline, inventory, removals,
                      preserved_artifact_groups=preserved_artifact_groups,
                      preserved_artifact_sources=preserved_artifact_sources)
    if plan["blockers"] or plan["operation"] == Operation.FULL_REBUILD:
        raise BuildBlocked("full rebuild required or input evidence incomplete: " +
                           ", ".join(plan["blockers"] + plan["fullRebuildReasons"]))
    if plan.get("artifactBlockers"):
        raise BuildBlocked("artifact-only inputs are not fully verified: " + ", ".join(plan["artifactBlockers"]))
    work = {key: decision["effectiveWork"] for key, decision in plan["sources"].items()}
    validate_group_operation_closure(work, source_registry(REPO))
    for provider, decision in plan["sources"].items():
        changes = decision.get("changedDependencies", [])
        if decision["reason"] == "structural-dependencies-changed" and changes == ["shapes"]:
            current = candidate.sources[provider].window
            previous = baseline.sources[provider].window
            if (current is None) == (previous is None):
                work[provider] = Operation.CALENDAR_ONLY if current and not previous.covers(current) else Operation.REUSE
    if collect_input_failures and require_memberships:
        raise ValueError("input failure collection is limited to archive preflight")
    input_failures = {} if collect_input_failures else None
    adapters, calendar_adapters, windows, calendar_evidence = preparation(
        payload, work, baseline, candidate, inputs.resolve().parent, plan["sources"],
        require_memberships=require_memberships, input_failures=input_failures,
    )
    if plan.get("artifactOnly") and any(value != Operation.REUSE for value in work.values()):
        raise BuildBlocked("artifact-only plan contains SQLite provider work")
    return {
        "root": root, "pointer": pointer, "release": release, "manifest": manifest,
        "manifestRecord": manifest_record, "database": database,
        "baselineIdentity": baseline_identity, "releaseID": release_id,
        "baseline": baseline, "inventory": inventory,
        "payload": payload, "candidate": candidate, "plan": plan, "work": work,
        "adapters": adapters, "calendarAdapters": calendar_adapters,
        "windows": windows, "calendarEvidence": calendar_evidence,
        "inputFailures": input_failures or {},
    }


def execute(args) -> dict:
    if os.environ.get("HALTEWECKER_INCREMENTAL_SUPERVISED") == "1":
        return _execute(args)
    with operation_context(args.data_root, args.minimum_free_gib):
        return _execute(args)


def _execute(args) -> dict:
    inspected = inspect_plan(args.data_root, args.inputs)
    budget_context = current_operation()
    if budget_context is not None:
        budget_context.account_paths(
            manifest_input_paths(inspected["payload"], args.inputs.resolve(strict=True).parent)
        )
    root = inspected["root"]
    pointer = inspected["pointer"]
    release = inspected["release"]
    manifest = inspected["manifest"]
    manifest_record = inspected["manifestRecord"]
    database = inspected["database"]
    baseline_identity = inspected["baselineIdentity"]
    release_id = inspected["releaseID"]
    payload = inspected["payload"]
    plan = inspected["plan"]
    work = inspected["work"]
    adapters = inspected["adapters"]
    calendar_adapters = inspected["calendarAdapters"]
    windows = inspected["windows"]
    calendar_evidence = inspected["calendarEvidence"]
    report = {"stage": "experimental-unified-sqlite", "baselineReleaseID": release_id,
              "plan": plan, "sqliteWork": work,
              "sqliteOperation": "ARTIFACT_ONLY_CLONE" if plan.get("artifactOnly") else plan["operation"]}

    def check_baseline():
        _, pinned = pin_database(release)
        if pointer.resolve(strict=True) != release or record(manifest) != manifest_record or pinned != baseline_identity:
            raise BuildBlocked("baseline database, manifest or pointer changed")

    check_baseline()
    artifact_only = plan.get("artifactOnly") is True
    if all(operation == Operation.REUSE for operation in work.values()) and not artifact_only:
        return report | {"status": "NOOP", "peak_disk_usage": 0}
    parent = args.output.parent.resolve(strict=True)
    output = parent / args.output.name
    if output.exists() or output.is_symlink() or output == root or root in output.parents:
        raise BuildBlocked("output must be a new detached directory outside the data root")
    if parent.stat().st_dev != root.stat().st_dev:
        raise BuildBlocked("detached output and database must be on the same filesystem")
    started_free = free_bytes(parent)
    budget = disk_plan(plan, payload.get("diskEstimates", {}), database.stat().st_size,
                       min(started_free, 100 * GIB), args.minimum_free_gib)
    if budget["status"] != "PASS":
        raise BuildBlocked(f"detached SQLite disk forecast blocked: {budget['status']}")
    if budget["additionalBytes"] > 70 * GIB:
        raise BuildBlocked("detached SQLite forecast exceeds the 70 GiB experimental ceiling")
    peak = 0

    def observe(available: int):
        nonlocal peak
        peak = max(peak, started_free - available)

    with workspace(parent, ".phase3-sqlite-") as (directory, lease):
        result = directory / "result"
        result.mkdir()
        receipt_file = result / RECEIPT
        result_path = result / DATABASE
        job = directory / "job.json"
        write_json(job, {"supervisorPID": os.getpid(), "baseline": str(database), "baselineIdentity": baseline_identity,
                         "adapters": adapters, "calendarAdapters": calendar_adapters,
                         "calendarEvidence": calendar_evidence, "windows": windows, "work": work,
                         "baselineManifestSHA256": manifest_record["sha256"], "baselineReleaseID": release_id,
                         "releaseManifest": getattr(args, "release_manifest", None),
                         "artifactOnly": artifact_only,
                         "germanyWindow": windows.get("germany"),
                         "releaseID": identifier(output.name, "candidate ID"),
                         "databaseVersion": str(uuid.uuid4()) if not artifact_only else None})
        command = [sys.executable, "-B", "-m", "scripts.incremental_unified_sqlite", "--worker", str(job)]
        status = run_guarded(command, directory, args.minimum_free_gib,
                             minimum_available_bytes=started_free - budget["additionalBytes"], observe_free=observe, pass_fds=(lease,))
        if status:
            raise BuildBlocked(f"SQLite worker failed ({status}); detached candidate discarded")
        metrics = read_object(regular_file(result, RECEIPT))
        check_baseline()
        detached, _ = pin_database(result)
        if detached.stat().st_size > budget["stagingDatabaseBytes"]:
            raise BuildBlocked("SQLite growth exceeded the candidate file estimate")
        if os.path.samefile(detached, database) or detached.stat().st_nlink != 1:
            raise BuildBlocked("detached result lost inode independence")
        peak = max(peak, sum(path.stat().st_blocks * 512 for path in (receipt_file, result_path, job)))
        observe(free_bytes(parent))
        if peak > budget["additionalBytes"] or free_bytes(parent) < budget["guardThresholdBytes"]:
            raise BuildBlocked("disk guard or measured peak exceeded after validation")
        sync_directory(result)
        output.mkdir()
        try:
            os.replace(result, output)
        except BaseException:
            output.rmdir()
            raise
    return report | {
        "status": "ARTIFACT_ONLY_SQLITE_STAGED" if artifact_only else "DETACHED_READY",
        "disk": budget, "metrics": metrics, "peak_disk_usage": peak,
    }



def worker(job_file: Path) -> None:
    directory = job_file.parent
    if not directory.name.startswith(".phase3-sqlite-") or directory.resolve(strict=True) != directory:
        raise BuildBlocked("SQLite worker requires an owned private workspace")
    job = read_object(job_file)
    source = Path(job["baseline"])
    if identity(source) != tuple(job["baselineIdentity"]):
        raise BuildBlocked("baseline changed before backup")
    os.environ["SQLITE_TMPDIR"] = str(directory)
    os.environ["TMPDIR"] = str(directory)
    target = directory / "result"
    if target.is_symlink() or not target.is_dir() or any(target.iterdir()):
        raise BuildBlocked("SQLite worker requires a new result directory")
    with supervised_worker(job["supervisorPID"]):
        metrics = build_database(source, target / DATABASE, job)
        if identity(source) != tuple(job["baselineIdentity"]):
            raise BuildBlocked("baseline changed during build")
        receipt = target / RECEIPT
        write_json(receipt, metrics | {"baselineReleaseID": job["baselineReleaseID"],
                                      "baselineManifestSHA256": job["baselineManifestSHA256"],
                                      "candidateReleaseID": job["releaseID"]})
        with receipt.open("rb") as stream:
            os.fsync(stream.fileno())


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-root", type=Path)
    parser.add_argument("--inputs", type=Path)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--minimum-free-gib", type=int, default=MINIMUM_FREE_GIB)
    parser.add_argument("--worker", type=Path, help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.worker:
        try:
            worker(args.worker)
        except (OSError, ValueError, sqlite3.Error, zipfile.BadZipFile) as error:
            print(json.dumps({"stage": "sqlite-worker", "status": "FAILED", "reason": str(error)}), file=sys.stderr)
            return 1
        return 0
    if not all((args.data_root, args.inputs, args.output)):
        parser.error("--data-root, --inputs and --output are required")

    def interrupted(_signum, _frame):
        raise BuildBlocked("detached SQLite build interrupted")

    signal.signal(signal.SIGTERM, interrupted)
    try:
        report = execute(args)
    except (OSError, ValueError, sqlite3.Error, zipfile.BadZipFile) as error:
        print(json.dumps({"stage": "experimental-unified-sqlite", "status": "BLOCKED", "reason": str(error)}))
        return 75
    print(json.dumps(report, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
