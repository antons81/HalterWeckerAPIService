"""Build one detached unified SQLite candidate from verified local inputs.

Created by Anton on 2026-11-30.
"""

from __future__ import annotations

import argparse
import ctypes
import errno
import fcntl
import hashlib
import json
import os
import resource
import signal
import sqlite3
import sys
import time
import uuid
import zipfile
from contextlib import closing, contextmanager
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

from scripts.austrian_sources import load_austrian_sources
from scripts.build_german_departure_index import gtfs_rows, populate_active_services, populate_gtfs, update_terminal_stops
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
        if record(normalized) != entry.get("files", {}).get(relative):
            raise BuildBlocked(f"{source_id}: normalized input checksum mismatch")
        pinned += [receipt_path, normalized]
    worker_fields = ("kind", "identifierPrefix", "stopPrefix", "timezone", "mode", "publicIdentifierPrefix", "agencyID")
    worker_adapter = {name: adapter[name] for name in worker_fields if name in adapter}
    worker_adapter["source"] = {
        key: adapter["source"][key] for key in ("agencyID", "routeTypes", "stopIDFromCode", "omitUntimedNonRevenueTrips")
        if key in (adapter.get("source") or {})
    }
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
) -> None:
    """Replace calendar rows owned by one provider inside the candidate transaction."""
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
             "phase3_calendar_services_old")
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

        uncovered_trip_service = connection.execute("""SELECT 1 FROM trips trip
            JOIN provider_entities owner ON owner.provider_id=? AND owner.entity_type='trips'
             AND owner.key_1=trip.trip_id
            WHERE NOT EXISTS (SELECT 1 FROM phase3_calendar_services_new incoming
                              WHERE incoming.service_id=trip.service_id) LIMIT 1""",
            (provider,),
        ).fetchone()
        if uncovered_trip_service:
            raise BuildBlocked(f"{provider}: candidate calendar does not cover every owned trip service")

        connection.execute("""DELETE FROM active_services WHERE service_id IN
            (SELECT service_id FROM phase3_calendar_services_old)""")
        connection.execute("""DELETE FROM calendar WHERE service_id IN
            (SELECT service_id FROM phase3_calendar_services_old)""")
        connection.execute("""DELETE FROM calendar_dates WHERE EXISTS (
            SELECT 1 FROM provider_entities owner JOIN phase3_calendar_services_old old
              ON old.service_id=owner.key_1
            WHERE owner.provider_id=? AND owner.entity_type='calendar_dates'
              AND owner.key_1=calendar_dates.service_id AND owner.key_2=calendar_dates.service_date)""",
            (provider,),
        )
        connection.execute("""DELETE FROM provider_entities WHERE provider_id=?
            AND entity_type IN ('calendar','calendar_dates')""", (provider,))
        connection.execute("""INSERT INTO calendar
            SELECT service_id,start_date,end_date,monday,tuesday,wednesday,thursday,friday,saturday,sunday
            FROM phase3_calendar_new""")
        connection.execute("""INSERT INTO calendar_dates
            SELECT service_id,service_date,exception_type FROM phase3_calendar_dates_new""")
        connection.execute("""INSERT INTO provider_entities(entity_type,provider_id,key_1,key_2,key_3)
            SELECT 'calendar',?,service_id,'','' FROM phase3_calendar_new""", (provider,))
        connection.execute("""INSERT INTO provider_entities(entity_type,provider_id,key_1,key_2,key_3)
            SELECT 'calendar_dates',?,service_id,service_date,CAST(exception_type AS TEXT)
            FROM phase3_calendar_dates_new""", (provider,))

        for path, expected in adapter["pinnedInputs"].items():
            if tuple(expected) != identity(Path(path)):
                raise BuildBlocked(f"{provider}: pinned calendar input changed")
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
    connection.execute(
        """DELETE FROM active_services WHERE service_id IN (
           SELECT key_1 FROM provider_entities WHERE provider_id=? AND entity_type IN ('calendar','calendar_dates'))""",
        (provider,),
    )
    requested = [dates.start + timedelta(days=offset) for offset in range((dates.end - dates.start).days + 1)]
    max_departure = connection.execute(
        """SELECT max(s.departure_seconds) FROM stop_times s WHERE s.trip_id IN (
            SELECT key_1 FROM provider_entities WHERE provider_id=? AND entity_type='trips')""",
        (provider,),
    ).fetchone()[0] or 0
    # Include overnight service and allow for the local DST transition.
    lookback = [dates.start - timedelta(days=offset) for offset in range(max_departure // 86400 + 1, 0, -1)]
    populate_active_services(connection, [*lookback, *requested], [provider], commit=False)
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


def import_provider(connection: sqlite3.Connection, provider: str, adapter: dict, workspace: Path) -> None:
    parameters = {"provider_id": provider, "identifier_prefix": adapter["identifierPrefix"],
                  "stop_id_prefix": adapter["stopPrefix"]}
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
    changed_groups = {
        configured_group_members(registry, provider)
        for provider in set(removed) | set(imported)
        if len(configured_group_members(registry, provider)) > 1
    }
    metrics["before"] = database_stats(connection)
    metrics["baseline_bytes"] = source.stat().st_size
    original_touched = owned_count(connection, removed)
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
    if not connection.in_transaction:
        connection.execute("BEGIN IMMEDIATE")
    for provider in removed:
        track_keys(connection, provider)
    with timed(metrics, "delete"):
        for provider in removed:
            delete_provider_data(connection, [provider], bounded_foreign=True)
            for (table,) in connection.execute(
                "SELECT name FROM sqlite_temp_schema WHERE type='table' AND name GLOB 'scoped_*'"
            ).fetchall():
                connection.execute(f'DROP TABLE temp."{table}"')
    after_delete = owned_count(connection, removed)
    connection.execute("""CREATE TEMP TRIGGER phase3_agency_collision BEFORE INSERT ON main.agencies
        WHEN EXISTS (SELECT 1 FROM agencies a WHERE a.agency_id=NEW.agency_id AND a.agency_name<>NEW.agency_name)
         AND EXISTS (SELECT 1 FROM routes r WHERE r.agency_id=NEW.agency_id)
        BEGIN SELECT RAISE(ABORT, 'agency ID collision with retained routes'); END""")
    with timed(metrics, "import"):
        for key, adapter in job["adapters"].items():
            import_provider(connection, key, adapter, destination.parent)
            track_keys(connection, key, agencies=False)
    provider_inputs = job.get("providerInputs", {})
    if not isinstance(provider_inputs, dict) or set(provider_inputs) - set(imported):
        raise BuildBlocked("provider input receipts do not match imported providers")
    for provider, record in sorted(provider_inputs.items()):
        if not isinstance(record, dict) or not isinstance(record.get("sha256"), str):
            raise BuildBlocked(f"{provider}: provider input receipt is invalid")
        encoded = json.dumps(record, sort_keys=True, separators=(",", ":"))
        connection.execute(
            """INSERT INTO metadata(key, value) VALUES(?, ?)
               ON CONFLICT(key) DO UPDATE SET value=excluded.value""",
            (f"providerInput:{provider}", encoded),
        )
    with timed(metrics, "derived"):
        for provider in imported:
            duplicates = connection.execute(
                """SELECT 1 FROM stop_times WHERE trip_id IN (
                    SELECT key_1 FROM provider_entities WHERE entity_type='trips' AND provider_id=?)
                    GROUP BY trip_id, stop_sequence HAVING count(*)>1 LIMIT 1""", (provider,),
            ).fetchone()
            if duplicates:
                raise BuildBlocked(f"{provider}: duplicate stop sequence in imported trip")
        if removed or imported:
            connection.execute("""UPDATE raw_stops SET canonical_stop_id=COALESCE(
                (SELECT p.stop_id FROM raw_stops p WHERE p.stop_id=raw_stops.parent_station), stop_id)
                WHERE stop_id IN (SELECT stop_id FROM phase3_stops)
                   OR parent_station IN (SELECT stop_id FROM phase3_stops)""")
            update_terminal_stops(connection, imported, commit=False)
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
        for provider, adapter in job.get("calendarAdapters", {}).items():
            import_provider_calendar(connection, provider, adapter)
        for provider, window in job["windows"].items():
            update_window(connection, provider, window, job.get("calendarEvidence", {}).get(provider),
                          commit=False)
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
    metrics["rows"] = {
        "provider_stop_times_before": original_touched,
        "provider_stop_times_after_delete": after_delete,
        "provider_stop_times_after_import": owned_count(connection, imported),
        "deleted_stop_times": max(0, original_touched - after_delete),
        "inserted_stop_times": owned_count(connection, imported),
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
        return {"status": "ACTIVE_UPDATED", "journal": str(journal), "metrics": metrics}

    journal = apply_candidate_update(
        root, candidate, operation_id, [], replacements,
        estimated_journal_bytes=job["estimatedJournalBytes"], apply_rows=apply,
        maximum_staging_bytes=job.get("maximumStagingBytes"),
        scoped_validation=True, metrics=metrics,
    )
    return {"status": "CANDIDATE_UPDATED", "journal": str(journal), "metrics": metrics}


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
