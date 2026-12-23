#!/usr/bin/env python3
"""Build city-scoped, static German GTFS departure indexes without loading stop_times into memory."""

from __future__ import annotations

import argparse
import json
import shutil
import sqlite3
import tempfile
import time
import zipfile
from collections.abc import Callable, Iterable
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

if __package__:
    from .build_stop_packages import load_gtfs_archive
    from .gtfs_csv import normalized_dict_reader
    from .gtfs_stop_metadata import display_stop_metadata
    from .pipeline_observability import emit_event
    from .static_departures_ownership import ensure_ownership_schema, register_entities
else:
    from build_stop_packages import load_gtfs_archive
    from gtfs_csv import normalized_dict_reader
    from gtfs_stop_metadata import display_stop_metadata
    from pipeline_observability import emit_event
    from static_departures_ownership import ensure_ownership_schema, register_entities


SCHEMA_VERSION = 1
DEFAULT_TIMEZONE = "Europe/Berlin"
DEFAULT_PROVIDER_ID = "germany"
TRANSFER_KEY_SEPARATOR = "\x1f"
NORWAY_TIMED_TRANSFER_OVERRIDE_REASON = "exact-identity-0-1-same-min-transfer-time"
ImportStageRunner = Callable[[str, Callable[[], object]], object]


def _run_import_stage(
    stage_runner: ImportStageRunner | None,
    stage_name: str,
    callback: Callable[[], object],
) -> object:
    if stage_runner is None:
        return callback()
    return stage_runner(stage_name, callback)


def _normalized_transfer_type(value: object, provider_id: str) -> int:
    """Normalize the GTFS empty transfer_type value to its specified value 0."""
    raw_value = str(value or "").strip()
    try:
        return int(raw_value or "0")
    except ValueError as error:
        raise ValueError(
            f"Invalid transfer numeric field for provider {provider_id}."
        ) from error


def internal_stop_id(native_stop_id: str, prefix: str = "") -> str:
    """Return the deterministic internal ID for a native GTFS stop ID."""
    value = native_stop_id.strip()
    if not value:
        return ""
    return value if not prefix or value.startswith(prefix) else f"{prefix}{value}"


def prefixed_optional_identifier(native_identifier: str, prefix: str) -> str:
    value = native_identifier.strip()
    return f"{prefix}{value}" if value else ""


def transfer_ownership_key(
    from_stop_id: str,
    to_stop_id: str,
    from_trip_id: str,
    to_trip_id: str,
    from_route_id: str,
    to_route_id: str,
) -> str:
    """Encode the GTFS transfer primary key for internal ownership metadata."""
    return TRANSFER_KEY_SEPARATOR.join(
        (
            from_stop_id,
            to_stop_id,
            from_trip_id,
            to_trip_id,
            from_route_id,
            to_route_id,
        )
    )


def gtfs_rows(archive, name: str) -> Iterable[dict[str, object]]:
    if hasattr(archive, "iter_table"):
        for row in archive.iter_table(name):
            yield {
                key: (
                    value
                    if key is None or isinstance(value, (list, dict))
                    else str(value)
                )
                for key, value in row.items()
            }
        return
    if name not in archive.namelist():
        return []
    with archive.open(name) as raw:
        yield from normalized_dict_reader((line.decode("utf-8-sig") for line in raw))


def parse_gtfs_time(value: str) -> int | None:
    """Return seconds since the service-day start; GTFS permits hours beyond 24."""
    parts = value.strip().split(":")
    if len(parts) != 3:
        return None
    try:
        hour, minute, second = (int(part) for part in parts)
    except ValueError:
        return None
    if hour < 0 or not 0 <= minute < 60 or not 0 <= second < 60:
        return None
    return hour * 3_600 + minute * 60 + second


def generated_at() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def service_window(timezone_name: str, days: int) -> list[date]:
    if days < 1:
        raise ValueError("The service window must include at least one day.")
    today = datetime.now(ZoneInfo(timezone_name)).date()
    return [today + timedelta(days=offset) for offset in range(days)]


def load_city_aliases(path: Path | None) -> dict[str, str]:
    if path is None or not path.exists():
        return {}
    payload = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(payload, dict) or not all(
        isinstance(alias, str) and isinstance(city_id, str)
        for alias, city_id in payload.items()
    ):
        raise ValueError("City ID aliases must be a JSON object of string aliases to string IDs.")
    return payload


def connect(database_path: Path) -> sqlite3.Connection:
    connection = sqlite3.connect(database_path)
    connection.executescript(
        """
        PRAGMA journal_mode=OFF;
        PRAGMA synchronous=OFF;
        PRAGMA temp_store=FILE;
        PRAGMA cache_size=-65536;

        CREATE TABLE raw_stops (
            stop_id TEXT PRIMARY KEY,
            parent_station TEXT NOT NULL,
            stop_name TEXT NOT NULL,
            platform_code TEXT NOT NULL,
            location_type INTEGER NOT NULL DEFAULT 0,
            stop_desc TEXT NOT NULL DEFAULT '',
            platform_display TEXT NOT NULL DEFAULT '',
            floor_display TEXT NOT NULL DEFAULT '',
            source_order INTEGER NOT NULL,
            canonical_stop_id TEXT
        ) WITHOUT ROWID;
        CREATE TABLE city_stops (
            city_id TEXT NOT NULL,
            stop_id TEXT NOT NULL,
            PRIMARY KEY (city_id, stop_id)
        ) WITHOUT ROWID;
        CREATE INDEX city_stops_by_stop ON city_stops(stop_id, city_id);
        CREATE TABLE routes (
            route_id TEXT PRIMARY KEY,
            short_name TEXT NOT NULL,
            long_name TEXT NOT NULL,
            route_type TEXT NOT NULL DEFAULT '',
            agency_id TEXT NOT NULL DEFAULT ''
        ) WITHOUT ROWID;
        CREATE TABLE agencies (
            agency_id TEXT PRIMARY KEY,
            agency_name TEXT NOT NULL DEFAULT ''
        ) WITHOUT ROWID;
        CREATE TABLE trips (
            trip_id TEXT PRIMARY KEY,
            service_id TEXT NOT NULL,
            route_id TEXT NOT NULL,
            headsign TEXT NOT NULL,
            direction_id TEXT NOT NULL,
            terminal_stop_id TEXT NOT NULL DEFAULT ''
        ) WITHOUT ROWID;
        CREATE INDEX trips_by_route ON trips(route_id, trip_id);
        CREATE INDEX trips_by_service ON trips(service_id);
        CREATE TABLE calendar (
            service_id TEXT PRIMARY KEY,
            start_date TEXT NOT NULL,
            end_date TEXT NOT NULL,
            monday INTEGER NOT NULL,
            tuesday INTEGER NOT NULL,
            wednesday INTEGER NOT NULL,
            thursday INTEGER NOT NULL,
            friday INTEGER NOT NULL,
            saturday INTEGER NOT NULL,
            sunday INTEGER NOT NULL
        ) WITHOUT ROWID;
        CREATE TABLE calendar_dates (
            service_id TEXT NOT NULL,
            service_date TEXT NOT NULL,
            exception_type INTEGER NOT NULL,
            PRIMARY KEY (service_id, service_date)
        ) WITHOUT ROWID;
        CREATE TABLE active_services (
            service_id TEXT NOT NULL,
            service_date TEXT NOT NULL,
            PRIMARY KEY (service_id, service_date)
        ) WITHOUT ROWID;
        CREATE TABLE stop_times (
            trip_id TEXT NOT NULL,
            raw_stop_id TEXT NOT NULL,
            arrival_time TEXT NOT NULL DEFAULT '',
            departure_time TEXT NOT NULL,
            departure_seconds INTEGER NOT NULL,
            stop_sequence INTEGER NOT NULL
        );
        CREATE INDEX stop_times_by_trip ON stop_times(trip_id, stop_sequence);
        CREATE INDEX stop_times_by_stop_departure
            ON stop_times(raw_stop_id, departure_seconds, trip_id, stop_sequence);
        """
    )
    ensure_ownership_schema(connection)
    return connection


def populate_stop_packages(connection: sqlite3.Connection, output: Path) -> set[str]:
    manifest_path = output / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    cities = manifest.get("cities")
    if not isinstance(cities, list):
        raise ValueError("Stop manifest must contain a cities array.")

    city_ids: set[str] = set()
    for city in cities:
        if not isinstance(city, dict) or not isinstance(city.get("id"), str):
            raise ValueError("Stop manifest contains an invalid city entry.")
        city_id = city["id"]
        if city_id in city_ids:
            raise ValueError(f"Conflicting canonical city ID in stop manifest: {city_id}")
        city_ids.add(city_id)
        package_path = output / str(city.get("url", ""))
        if not package_path.is_file():
            raise ValueError(f"Missing stop package for {city_id}: {package_path}")
        package = json.loads(package_path.read_text(encoding="utf-8"))
        if not isinstance(package, list):
            raise ValueError(f"Invalid stop package for {city_id}")
        connection.executemany(
            "INSERT OR IGNORE INTO city_stops(city_id, stop_id) VALUES (?, ?)",
            ((city_id, str(stop["id"])) for stop in package if isinstance(stop, dict) and stop.get("id")),
        )
    connection.commit()
    return city_ids


def populate_gtfs(
    connection: sqlite3.Connection,
    archive: zipfile.ZipFile,
    *,
    identifier_prefix: str = "",
    stop_id_prefix: str = "",
    provider_id: str = DEFAULT_PROVIDER_ID,
    stage_runner: ImportStageRunner | None = None,
    commit: bool = True,
    delta_stop_times: bool = False,
    stop_times_delta_metrics: dict[str, int] | None = None,
) -> None:
    required = {"stops.txt", "routes.txt", "trips.txt", "stop_times.txt"}
    missing = required - set(archive.namelist())
    if missing:
        raise ValueError(f"GTFS archive is missing required files: {', '.join(sorted(missing))}")

    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS transfers (
            from_stop_id TEXT NOT NULL,
            to_stop_id TEXT NOT NULL,
            from_trip_id TEXT NOT NULL DEFAULT '',
            to_trip_id TEXT NOT NULL DEFAULT '',
            from_route_id TEXT NOT NULL DEFAULT '',
            to_route_id TEXT NOT NULL DEFAULT '',
            transfer_type INTEGER NOT NULL,
            min_transfer_time INTEGER NOT NULL DEFAULT 0,
            PRIMARY KEY (
                from_stop_id, to_stop_id,
                from_trip_id, to_trip_id,
                from_route_id, to_route_id
            )
        ) WITHOUT ROWID;
        """
    )
    connection.execute("CREATE INDEX IF NOT EXISTS transfers_by_stop ON transfers(from_stop_id, to_stop_id)")
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS pathways (
            pathway_id TEXT PRIMARY KEY,
            from_stop_id TEXT NOT NULL,
            to_stop_id TEXT NOT NULL,
            pathway_mode TEXT NOT NULL,
            is_bidirectional INTEGER NOT NULL,
            length TEXT NOT NULL,
            traversal_time INTEGER NOT NULL,
            stair_count INTEGER NOT NULL,
            max_slope TEXT NOT NULL,
            min_width TEXT NOT NULL,
            signposted_as TEXT NOT NULL,
            reversed_signposted_as TEXT NOT NULL
        ) WITHOUT ROWID;
        """
    )
    transfer_columns = {
        str(row[1]) for row in connection.execute("PRAGMA table_info(transfers)")
    }
    required_transfer_columns = {
        "from_stop_id",
        "to_stop_id",
        "from_trip_id",
        "to_trip_id",
        "from_route_id",
        "to_route_id",
        "transfer_type",
        "min_transfer_time",
    }
    if not required_transfer_columns.issubset(transfer_columns):
        raise ValueError(
            "The existing transfers table has a legacy schema; "
            "a separate migration is required before importing transfers."
        )

    route_columns = {
        str(row[1]) for row in connection.execute("PRAGMA table_info(routes)")
    }
    if "route_type" not in route_columns:
        connection.execute(
            "ALTER TABLE routes ADD COLUMN route_type TEXT NOT NULL DEFAULT ''"
        )
    if "agency_id" not in route_columns:
        connection.execute(
            "ALTER TABLE routes ADD COLUMN agency_id TEXT NOT NULL DEFAULT ''"
        )

    raw_stop_columns = {
        str(row[1]) for row in connection.execute("PRAGMA table_info(raw_stops)")
    }
    for column, definition in (
        ("location_type", "INTEGER NOT NULL DEFAULT 0"),
        ("stop_desc", "TEXT NOT NULL DEFAULT ''"),
        ("platform_display", "TEXT NOT NULL DEFAULT ''"),
        ("floor_display", "TEXT NOT NULL DEFAULT ''"),
    ):
        if column not in raw_stop_columns:
            connection.execute(f"ALTER TABLE raw_stops ADD COLUMN {column} {definition}")
    connection.execute(
        "CREATE TABLE IF NOT EXISTS agencies (agency_id TEXT PRIMARY KEY, agency_name TEXT NOT NULL DEFAULT '') WITHOUT ROWID"
    )

    def import_agencies() -> int:
        rows = [
            (
                identifier_prefix + row["agency_id"].strip(),
                row.get("agency_name", "").strip(),
            )
            for row in gtfs_rows(archive, "agency.txt")
            if row.get("agency_id", "").strip()
        ]
        connection.executemany(
            "INSERT OR REPLACE INTO agencies(agency_id, agency_name) VALUES (?, ?)",
            rows,
        )
        return len(rows)

    _run_import_stage(stage_runner, "agencies", import_agencies)

    stop_ids: list[str] = []

    def import_stops() -> int:
        connection.executemany(
            """INSERT INTO raw_stops(
                stop_id, parent_station, stop_name, platform_code, location_type,
                stop_desc, platform_display, floor_display, source_order
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                (
                    internal_stop_id(row["stop_id"], stop_id_prefix),
                    internal_stop_id(row.get("parent_station", ""), stop_id_prefix),
                    row.get("stop_name", "").strip(),
                    row.get("platform_code", "").strip(),
                    int(row.get("location_type", "0") or 0)
                    if str(row.get("location_type", "0") or "0").strip().isdigit()
                    else 0,
                    row.get("stop_desc", "").strip(),
                    display_stop_metadata(
                        row.get("stop_desc", ""), row.get("platform_code", "")
                    )[0],
                    display_stop_metadata(
                        row.get("stop_desc", ""), row.get("platform_code", "")
                    )[1],
                    index,
                )
                for index, row in enumerate(gtfs_rows(archive, "stops.txt"))
                if row.get("stop_id", "").strip()
            ),
        )
        stop_ids.extend(
            internal_stop_id(row["stop_id"], stop_id_prefix)
            for row in gtfs_rows(archive, "stops.txt")
            if row.get("stop_id", "").strip()
        )
        return len(stop_ids)

    _run_import_stage(stage_runner, "stops", import_stops)
    _run_import_stage(
        stage_runner,
        "ownership:stops",
        lambda: register_entities(
            connection,
            provider_id,
            "raw_stops",
            ((stop_id,) for stop_id in stop_ids),
        ),
    )

    route_ids: list[str] = []

    def import_routes() -> int:
        connection.executemany(
            "INSERT INTO routes(route_id, short_name, long_name, route_type, agency_id) VALUES (?, ?, ?, ?, ?)",
            (
                (
                    identifier_prefix + row["route_id"].strip(),
                    row.get("route_short_name", "").strip(),
                    row.get("route_long_name", "").strip(),
                    row.get("route_type", "").strip(),
                    prefixed_optional_identifier(row.get("agency_id", ""), identifier_prefix),
                )
                for row in gtfs_rows(archive, "routes.txt") if row.get("route_id", "").strip()
            ),
        )
        route_ids.extend(
            identifier_prefix + row["route_id"].strip()
            for row in gtfs_rows(archive, "routes.txt")
            if row.get("route_id", "").strip()
        )
        return len(route_ids)

    _run_import_stage(stage_runner, "routes", import_routes)
    _run_import_stage(
        stage_runner,
        "ownership:routes",
        lambda: register_entities(
            connection,
            provider_id,
            "routes",
            ((route_id,) for route_id in route_ids),
        ),
    )

    trip_ids: list[str] = []

    def import_trips() -> int:
        connection.executemany(
            "INSERT INTO trips(trip_id, service_id, route_id, headsign, direction_id) VALUES (?, ?, ?, ?, ?)",
            (
                (identifier_prefix + row["trip_id"].strip(), identifier_prefix + row.get("service_id", "").strip(), identifier_prefix + row.get("route_id", "").strip(), row.get("trip_headsign", "").strip(), row.get("direction_id", "").strip())
                for row in gtfs_rows(archive, "trips.txt")
                if row.get("trip_id", "").strip() and row.get("service_id", "").strip()
            ),
        )
        trip_ids.extend(
            identifier_prefix + row["trip_id"].strip()
            for row in gtfs_rows(archive, "trips.txt")
            if row.get("trip_id", "").strip() and row.get("service_id", "").strip()
        )
        return len(trip_ids)

    _run_import_stage(stage_runner, "trips", import_trips)
    _run_import_stage(
        stage_runner,
        "ownership:trips",
        lambda: register_entities(
            connection,
            provider_id,
            "trips",
            ((trip_id,) for trip_id in trip_ids),
        ),
    )
    calendar_ids: list[str] = []
    if "calendar.txt" in archive.namelist():

        def import_calendar() -> int:
            connection.executemany(
                "INSERT INTO calendar VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                ((identifier_prefix + row["service_id"].strip(), row.get("start_date", "").strip(), row.get("end_date", "").strip(), int(row.get("monday", "0") or 0), int(row.get("tuesday", "0") or 0), int(row.get("wednesday", "0") or 0), int(row.get("thursday", "0") or 0), int(row.get("friday", "0") or 0), int(row.get("saturday", "0") or 0), int(row.get("sunday", "0") or 0))
                 for row in gtfs_rows(archive, "calendar.txt") if row.get("service_id", "").strip()),
            )
            calendar_ids.extend(
                identifier_prefix + row["service_id"].strip()
                for row in gtfs_rows(archive, "calendar.txt")
                if row.get("service_id", "").strip()
            )
            return len(calendar_ids)

        _run_import_stage(stage_runner, "calendar", import_calendar)
        _run_import_stage(
            stage_runner,
            "ownership:calendar",
            lambda: register_entities(
                connection,
                provider_id,
                "calendar",
                ((service_id,) for service_id in calendar_ids),
            ),
        )
    calendar_date_keys: list[tuple[str, str, str]] = []
    if "calendar_dates.txt" in archive.namelist():

        def import_calendar_dates() -> int:
            connection.executemany(
                "INSERT INTO calendar_dates VALUES (?, ?, ?)",
                ((identifier_prefix + row["service_id"].strip(), row.get("date", "").strip(), int(row.get("exception_type", "0") or 0))
                 for row in gtfs_rows(archive, "calendar_dates.txt") if row.get("service_id", "").strip() and row.get("date", "").strip()),
            )
            calendar_date_keys.extend(
                (
                    identifier_prefix + row["service_id"].strip(),
                    row.get("date", "").strip(),
                    row.get("exception_type", "0").strip(),
                )
                for row in gtfs_rows(archive, "calendar_dates.txt")
                if row.get("service_id", "").strip() and row.get("date", "").strip()
            )
            return len(calendar_date_keys)

        _run_import_stage(stage_runner, "calendar_dates", import_calendar_dates)
        _run_import_stage(
            stage_runner,
            "ownership:calendar_dates",
            lambda: register_entities(
                connection,
                provider_id,
                "calendar_dates",
                calendar_date_keys,
            ),
        )

    def import_stop_times() -> int:
        batch: list[tuple[str, str, str, str, int, int]] = []
        imported_rows = 0
        updated_rows = 0
        inserted_rows = 0
        deleted_rows = 0
        last_reported_rows = 0
        started_at = time.monotonic()
        last_reported_at = started_at
        delta_batch_size = 20_000

        if delta_stop_times:
            if not connection.execute(
                "SELECT 1 FROM sqlite_temp_schema WHERE type='table' AND name='phase3_stop_time_scope'"
            ).fetchone():
                raise ValueError("Incremental stop-time scope is unavailable.")
            connection.execute(
                """CREATE TEMP TABLE IF NOT EXISTS phase3_incoming_stop_times (
                    provider_id TEXT NOT NULL,
                    trip_id TEXT NOT NULL,
                    raw_stop_id TEXT NOT NULL,
                    arrival_time TEXT NOT NULL,
                    departure_time TEXT NOT NULL,
                    departure_seconds INTEGER NOT NULL,
                    stop_sequence INTEGER NOT NULL,
                    PRIMARY KEY(provider_id, trip_id, stop_sequence)
                ) WITHOUT ROWID"""
            )
            connection.execute(
                """CREATE TEMP TABLE IF NOT EXISTS phase3_seen_stop_time_keys (
                    provider_id TEXT NOT NULL,
                    trip_id TEXT NOT NULL,
                    stop_sequence INTEGER NOT NULL,
                    PRIMARY KEY(provider_id, trip_id, stop_sequence)
                ) WITHOUT ROWID"""
            )
            connection.execute(
                "DELETE FROM temp.phase3_seen_stop_time_keys WHERE provider_id=?", (provider_id,)
            )

        def apply_delta_batch() -> None:
            nonlocal updated_rows, inserted_rows
            if not batch:
                return
            connection.executemany(
                "INSERT INTO temp.phase3_incoming_stop_times VALUES (?, ?, ?, ?, ?, ?, ?)",
                ((provider_id, *row) for row in batch),
            )
            connection.execute(
                """INSERT INTO temp.phase3_seen_stop_time_keys(provider_id, trip_id, stop_sequence)
                   SELECT provider_id, trip_id, stop_sequence
                   FROM temp.phase3_incoming_stop_times WHERE provider_id=?""",
                (provider_id,),
            )
            updated = connection.execute(
                """UPDATE stop_times AS current
                   SET raw_stop_id=(SELECT incoming.raw_stop_id FROM temp.phase3_incoming_stop_times incoming
                                    WHERE incoming.provider_id=? AND incoming.trip_id=current.trip_id
                                      AND incoming.stop_sequence=current.stop_sequence),
                       arrival_time=(SELECT incoming.arrival_time FROM temp.phase3_incoming_stop_times incoming
                                     WHERE incoming.provider_id=? AND incoming.trip_id=current.trip_id
                                       AND incoming.stop_sequence=current.stop_sequence),
                       departure_time=(SELECT incoming.departure_time FROM temp.phase3_incoming_stop_times incoming
                                       WHERE incoming.provider_id=? AND incoming.trip_id=current.trip_id
                                         AND incoming.stop_sequence=current.stop_sequence),
                       departure_seconds=(SELECT incoming.departure_seconds FROM temp.phase3_incoming_stop_times incoming
                                          WHERE incoming.provider_id=? AND incoming.trip_id=current.trip_id
                                            AND incoming.stop_sequence=current.stop_sequence)
                   WHERE current.rowid IN (
                       SELECT existing.rowid
                       FROM temp.phase3_incoming_stop_times incoming
                       JOIN stop_times existing ON existing.trip_id=incoming.trip_id
                                                AND existing.stop_sequence=incoming.stop_sequence
                       WHERE incoming.provider_id=?
                         AND (existing.raw_stop_id IS NOT incoming.raw_stop_id
                           OR existing.arrival_time IS NOT incoming.arrival_time
                           OR existing.departure_time IS NOT incoming.departure_time
                           OR existing.departure_seconds IS NOT incoming.departure_seconds)
                   )""",
                (provider_id,) * 5,
            ).rowcount
            inserted = connection.execute(
                """INSERT INTO stop_times(
                       trip_id, raw_stop_id, arrival_time, departure_time, departure_seconds, stop_sequence
                   )
                   SELECT incoming.trip_id, incoming.raw_stop_id, incoming.arrival_time,
                          incoming.departure_time, incoming.departure_seconds, incoming.stop_sequence
                   FROM temp.phase3_incoming_stop_times incoming
                   WHERE incoming.provider_id=?
                     AND NOT EXISTS (SELECT 1 FROM stop_times current
                                     WHERE current.trip_id=incoming.trip_id
                                       AND current.stop_sequence=incoming.stop_sequence)""",
                (provider_id,),
            ).rowcount
            updated_rows += max(0, updated)
            inserted_rows += max(0, inserted)
            connection.execute(
                "DELETE FROM temp.phase3_incoming_stop_times WHERE provider_id=?", (provider_id,)
            )

        for row in gtfs_rows(archive, "stop_times.txt"):
            trip_id = row.get("trip_id", "").strip()
            raw_stop_id = row.get("stop_id", "").strip()
            arrival_time = row.get("arrival_time", "").strip()
            departure_time = row.get("departure_time", "").strip()
            departure_seconds = parse_gtfs_time(departure_time)
            if not trip_id or not raw_stop_id or departure_seconds is None:
                continue
            try:
                sequence = int(row.get("stop_sequence", "0") or 0)
            except ValueError:
                sequence = 0
            batch.append((identifier_prefix + trip_id, internal_stop_id(raw_stop_id, stop_id_prefix), arrival_time, departure_time, departure_seconds, sequence))
            if len(batch) == delta_batch_size:
                if delta_stop_times:
                    apply_delta_batch()
                else:
                    connection.executemany("INSERT INTO stop_times VALUES (?, ?, ?, ?, ?, ?)", batch)
                imported_rows += len(batch)
                batch.clear()
                now = time.monotonic()
                if imported_rows - last_reported_rows >= 250_000 or now - last_reported_at >= 45:
                    interval_seconds = max(now - last_reported_at, 0.001)
                    reported_inserted = inserted_rows if delta_stop_times else imported_rows
                    emit_event(
                        "PROGRESS",
                        operation="gtfs-stop-times-delta" if delta_stop_times else "gtfs-stop-times-import",
                        stage="incremental-import" if delta_stop_times else "gtfs-import",
                        provider_id=provider_id,
                        elapsed_seconds=now - started_at,
                        details={"rowsRead": imported_rows,
                                 "rowsChanged": reported_inserted + updated_rows,
                                 "rowsInserted": reported_inserted, "rowsUpdated": updated_rows,
                                 "rowsPerSecond": round((imported_rows - last_reported_rows) / interval_seconds, 1)},
                    )
                    last_reported_rows = imported_rows
                    last_reported_at = now
        if batch:
            if delta_stop_times:
                apply_delta_batch()
            else:
                connection.executemany("INSERT INTO stop_times VALUES (?, ?, ?, ?, ?, ?)", batch)
            imported_rows += len(batch)
        if delta_stop_times:
            deleted_rows = max(0, connection.execute(
                """DELETE FROM stop_times
                   WHERE trip_id IN (SELECT trip_id FROM temp.phase3_stop_time_scope WHERE provider_id=?)
                     AND NOT EXISTS (
                         SELECT 1 FROM temp.phase3_seen_stop_time_keys seen
                         WHERE seen.provider_id=? AND seen.trip_id=stop_times.trip_id
                           AND seen.stop_sequence=stop_times.stop_sequence
                     )""",
                (provider_id, provider_id),
            ).rowcount)
            if stop_times_delta_metrics is not None:
                stop_times_delta_metrics.update({
                    "rowsRead": imported_rows,
                    "rowsUnchanged": max(0, imported_rows - inserted_rows - updated_rows),
                    "rowsInserted": inserted_rows,
                    "rowsUpdated": updated_rows,
                    "rowsDeleted": deleted_rows,
                })
            emit_event(
                "PROGRESS", operation="gtfs-stop-times-delta", stage="incremental-import",
                provider_id=provider_id,
                elapsed_seconds=time.monotonic() - started_at,
                details={"state": "completed", "rowsRead": imported_rows,
                         "rowsUnchanged": max(0, imported_rows - inserted_rows - updated_rows),
                         "rowsInserted": inserted_rows, "rowsUpdated": updated_rows,
                         "rowsDeleted": deleted_rows,
                         "rowsPerSecond": round(imported_rows / max(time.monotonic() - started_at, 0.001), 1)},
            )
        return imported_rows

    _run_import_stage(stage_runner, "stop_times", import_stop_times)

    if "transfers.txt" in archive.namelist():
        transfer_rows: list[tuple[str, str, str, str, str, str, int, int]] = []

        def import_transfers() -> int:
            seen_transfers: dict[tuple[str, str, str, str, str, str], tuple[int, int]] = {}
            transfer_row_indices: dict[tuple[str, str, str, str, str, str], int] = {}
            for row in gtfs_rows(archive, "transfers.txt"):
                native_from_stop_id = row.get("from_stop_id", "").strip()
                native_to_stop_id = row.get("to_stop_id", "").strip()
                if not native_from_stop_id or not native_to_stop_id:
                    continue
                transfer_type = _normalized_transfer_type(
                    row.get("transfer_type", "0"), provider_id
                )
                try:
                    min_transfer_time = int(row.get("min_transfer_time", "0") or 0)
                except ValueError as error:
                    raise ValueError(
                        f"Invalid transfer numeric field for provider {provider_id}."
                    ) from error
                transfer_key = (
                    internal_stop_id(native_from_stop_id, stop_id_prefix),
                    internal_stop_id(native_to_stop_id, stop_id_prefix),
                    prefixed_optional_identifier(row.get("from_trip_id", ""), identifier_prefix),
                    prefixed_optional_identifier(row.get("to_trip_id", ""), identifier_prefix),
                    prefixed_optional_identifier(row.get("from_route_id", ""), identifier_prefix),
                    prefixed_optional_identifier(row.get("to_route_id", ""), identifier_prefix),
                )
                semantic_values = (transfer_type, min_transfer_time)
                previous_values = seen_transfers.get(transfer_key)
                if previous_values is not None:
                    if previous_values != semantic_values:
                        if (
                            provider_id == "norway"
                            and previous_values[1] == semantic_values[1]
                            and {previous_values[0], semantic_values[0]} == {0, 1}
                        ):
                            selected_values = (1, previous_values[1])
                            seen_transfers[transfer_key] = selected_values
                            transfer_rows[transfer_row_indices[transfer_key]] = (
                                *transfer_key,
                                *selected_values,
                            )
                            print(
                                "[GTFS] provider=norway "
                                f"transfer_identity={transfer_key!r} "
                                "original_values=[0,1] selected=1 "
                                f"reason={NORWAY_TIMED_TRANSFER_OVERRIDE_REASON}"
                            )
                            continue
                        raise ValueError(
                            "Conflicting duplicate GTFS transfer rows for provider "
                            f"{provider_id} and transfer key {transfer_key!r}."
                        )
                    continue
                seen_transfers[transfer_key] = semantic_values
                transfer_row_indices[transfer_key] = len(transfer_rows)
                transfer_rows.append((*transfer_key, transfer_type, min_transfer_time))
            connection.executemany(
                """
                INSERT INTO transfers(
                    from_stop_id, to_stop_id, from_trip_id, to_trip_id,
                    from_route_id, to_route_id, transfer_type, min_transfer_time
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                transfer_rows,
            )
            return len(transfer_rows)

        _run_import_stage(stage_runner, "transfers", import_transfers)
        _run_import_stage(
            stage_runner,
            "ownership:transfers",
            lambda: register_entities(
                connection,
                provider_id,
                "transfers",
                (
                    (
                        transfer_ownership_key(
                            from_stop_id,
                            to_stop_id,
                            from_trip_id,
                            to_trip_id,
                            from_route_id,
                            to_route_id,
                        ),
                    )
                    for (
                        from_stop_id,
                        to_stop_id,
                        from_trip_id,
                        to_trip_id,
                        from_route_id,
                        to_route_id,
                        _transfer_type,
                        _min_transfer_time,
                    ) in transfer_rows
                ),
            ),
        )

    if "pathways.txt" in archive.namelist():
        pathway_keys: list[tuple[str, str, str]] = []
        pathway_rows = []
        pathways_by_id = {}
        duplicate_pathway_ids = set()
        for row in gtfs_rows(archive, "pathways.txt"):
            raw_pathway_id = row.get("pathway_id", "")
            raw_from_stop_id = row.get("from_stop_id", "")
            raw_to_stop_id = row.get("to_stop_id", "")
            if not raw_pathway_id.strip() or not raw_from_stop_id.strip() or not raw_to_stop_id.strip():
                continue
            pathway_row = (
                internal_stop_id(raw_pathway_id, identifier_prefix or stop_id_prefix),
                internal_stop_id(raw_from_stop_id, stop_id_prefix),
                internal_stop_id(raw_to_stop_id, stop_id_prefix),
                row.get("pathway_mode", "").strip(),
                int(row.get("is_bidirectional", "0") or 0),
                row.get("length", "").strip(),
                int(row.get("traversal_time", "0") or 0),
                int(row.get("stair_count", "0") or 0),
                row.get("max_slope", "").strip(),
                row.get("min_width", "").strip(),
                row.get("signposted_as", "").strip(),
                row.get("reversed_signposted_as", "").strip(),
            )
            raw_identity = tuple(sorted((key, value or "") for key, value in row.items()))
            previous = pathways_by_id.get(pathway_row[0])
            if previous is not None:
                if previous[0] != raw_identity:
                    raise ValueError(
                        "Conflicting duplicate GTFS pathway row: "
                        f"provider={provider_id} pathway_id={pathway_row[0]!r}"
                    )
                duplicate_pathway_ids.add(pathway_row[0])
                continue
            pathways_by_id[pathway_row[0]] = (raw_identity, pathway_row)
            pathway_rows.append(pathway_row)

        if duplicate_pathway_ids:
            duplicate_ids = ",".join(sorted(duplicate_pathway_ids))
            print(
                "[StaticDepartures] "
                f"provider={provider_id} stage=pathways "
                f"deduplicated_identical={duplicate_ids}"
            )
        pathway_keys.extend((row[0], row[1], row[2]) for row in pathway_rows)

        def import_pathways() -> int:
            connection.executemany(
                """
                INSERT INTO pathways(
                    pathway_id, from_stop_id, to_stop_id, pathway_mode,
                    is_bidirectional, length, traversal_time, stair_count,
                    max_slope, min_width, signposted_as, reversed_signposted_as
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                pathway_rows,
            )
            return len(pathway_rows)

        _run_import_stage(stage_runner, "pathways", import_pathways)
        _run_import_stage(
            stage_runner,
            "ownership:pathways",
            lambda: register_entities(connection, provider_id, "pathways", pathway_keys),
        )
    if commit:
        connection.commit()


def _normalized_provider_ids(provider_ids: Iterable[str] | None) -> tuple[str, ...] | None:
    if provider_ids is None:
        return None
    return tuple(sorted({provider_id.strip() for provider_id in provider_ids if provider_id.strip()}))


def resolve_canonical_stops(
    connection: sqlite3.Connection,
    provider_ids: Iterable[str] | None = None,
) -> None:
    selected = _normalized_provider_ids(provider_ids)
    if selected is None:
        connection.execute("""
            UPDATE raw_stops SET canonical_stop_id = COALESCE(
                (SELECT parent.stop_id FROM raw_stops parent WHERE parent.stop_id = raw_stops.parent_station), raw_stops.stop_id
            )
        """)
    elif selected:
        placeholders = ",".join("?" for _ in selected)
        connection.execute(
            f"""
            UPDATE raw_stops SET canonical_stop_id = COALESCE(
                (SELECT parent.stop_id FROM raw_stops parent WHERE parent.stop_id = raw_stops.parent_station), raw_stops.stop_id
            )
            WHERE stop_id IN (
                SELECT key_1 FROM provider_entities
                WHERE entity_type = 'raw_stops' AND provider_id IN ({placeholders})
            )
            """,
            selected,
        )
    connection.commit()


def populate_active_services(
    connection: sqlite3.Connection,
    dates: list[date],
    provider_ids: Iterable[str] | None = None,
    *,
    commit: bool = True,
) -> int:
    day_columns = ("monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday")
    selected = _normalized_provider_ids(provider_ids)
    if selected == ():
        return 0
    inserted_rows = 0
    service_placeholders = "" if selected is None else ",".join("?" for _ in selected)
    calendar_scope = "" if selected is None else f"""
              AND service_id IN (
                  SELECT key_1 FROM provider_entities
                  WHERE entity_type = 'calendar' AND provider_id IN ({service_placeholders})
              )
    """
    calendar_dates_scope = "" if selected is None else f"""
              AND service_id IN (
                  SELECT key_1 FROM provider_entities
                  WHERE entity_type = 'calendar_dates' AND provider_id IN ({service_placeholders})
              )
    """
    for service_date in dates:
        compact_date = service_date.strftime("%Y%m%d")
        day_column = day_columns[service_date.weekday()]
        cursor = connection.execute(f"""
            INSERT OR IGNORE INTO active_services(service_id, service_date)
            SELECT service_id, ? FROM calendar
            WHERE start_date <= ? AND end_date >= ? AND {day_column} = 1
              AND NOT EXISTS (SELECT 1 FROM calendar_dates overrides WHERE overrides.service_id = calendar.service_id AND overrides.service_date = ? AND overrides.exception_type = 2)
              {calendar_scope}
        """, (compact_date, compact_date, compact_date, compact_date) + (() if selected is None else selected))
        inserted_rows += max(0, cursor.rowcount)
        cursor = connection.execute(f"""
            INSERT OR IGNORE INTO active_services(service_id, service_date)
            SELECT service_id, service_date FROM calendar_dates
            WHERE service_date = ? AND exception_type = 1
              {calendar_dates_scope}
        """, (compact_date,) + (() if selected is None else selected))
        inserted_rows += max(0, cursor.rowcount)
    if commit:
        connection.commit()
    return inserted_rows


def update_terminal_stops(
    connection: sqlite3.Connection,
    provider_ids: Iterable[str] | None = None,
    *,
    trip_ids: Iterable[str] | None = None,
    commit: bool = True,
) -> None:
    selected = _normalized_provider_ids(provider_ids)
    selected_trip_ids = (
        None if trip_ids is None
        else tuple(sorted({str(value).strip() for value in trip_ids if str(value).strip()}))
    )
    if selected == () or selected_trip_ids == ():
        return

    started = time.monotonic()
    print("[StaticDepartures] stage=terminal-stops status=started", flush=True)
    heartbeat_at = started + 60.0

    def heartbeat() -> int:
        nonlocal heartbeat_at
        now = time.monotonic()
        if now >= heartbeat_at:
            print(
                "[StaticDepartures] stage=terminal-stops status=heartbeat "
                f"elapsed={now - started:.0f}s",
                flush=True,
            )
            heartbeat_at = now + 60.0
        return 0

    connection.set_progress_handler(heartbeat, 100_000)
    trip_scope_created = False
    try:
        connection.execute("DROP TABLE IF EXISTS temp.terminal_stop_candidates")
        connection.execute("""
            CREATE TEMP TABLE terminal_stop_candidates (
                trip_id TEXT PRIMARY KEY,
                raw_stop_id TEXT NOT NULL
            ) WITHOUT ROWID
        """)

        provider_filter = ""
        provider_params: tuple[str, ...] = ()
        if selected_trip_ids is not None:
            connection.execute(
                "CREATE TEMP TABLE terminal_trip_scope "
                "(trip_id TEXT PRIMARY KEY) WITHOUT ROWID"
            )
            connection.executemany(
                "INSERT OR IGNORE INTO terminal_trip_scope VALUES (?)",
                ((trip_id,) for trip_id in selected_trip_ids),
            )
            trip_scope_created = True
            provider_filter = "WHERE st.trip_id IN (SELECT trip_id FROM terminal_trip_scope)"
        elif selected is not None:
            placeholders = ",".join("?" for _ in selected)
            provider_filter = f"""
                WHERE st.trip_id IN (
                    SELECT key_1 FROM provider_entities
                    WHERE entity_type = 'trips' AND provider_id IN ({placeholders})
                )
            """
            provider_params = selected

        connection.execute(
            f"""
            INSERT INTO terminal_stop_candidates(trip_id, raw_stop_id)
            SELECT st.trip_id, st.raw_stop_id
            FROM stop_times st
            JOIN (
                SELECT trip_id, MAX(stop_sequence) AS max_sequence
                FROM stop_times st
                {provider_filter}
                GROUP BY trip_id
            ) latest
              ON latest.trip_id = st.trip_id
             AND latest.max_sequence = st.stop_sequence
            WHERE st.rowid = (
                SELECT MAX(tie.rowid)
                FROM stop_times tie
                WHERE tie.trip_id = st.trip_id
                  AND tie.stop_sequence = st.stop_sequence
            )
            """,
            provider_params,
        )

        if selected_trip_ids is not None:
            update_params: tuple[str, ...] = ()
            update_scope = "WHERE trip_id IN (SELECT trip_id FROM terminal_trip_scope)"
        elif selected is None:
            update_params: tuple[str, ...] = ()
            update_scope = ""
        else:
            placeholders = ",".join("?" for _ in selected)
            update_scope = f"""
                WHERE trip_id IN (
                    SELECT key_1 FROM provider_entities
                    WHERE entity_type = 'trips' AND provider_id IN ({placeholders})
                )
            """
            update_params = selected

        terminal_value = "COALESCE((SELECT candidates.raw_stop_id " \
                         "FROM terminal_stop_candidates candidates " \
                         "WHERE candidates.trip_id = trips.trip_id), '')"
        if selected_trip_ids is not None:
            update_scope += f" AND terminal_stop_id IS NOT {terminal_value}"
        elif selected is None:
            update_scope = f"WHERE terminal_stop_id IS NOT {terminal_value}"
        else:
            update_scope += f" AND terminal_stop_id IS NOT {terminal_value}"

        connection.execute(
            f"UPDATE trips SET terminal_stop_id = {terminal_value} {update_scope}",
            update_params,
        )
        if commit:
            connection.commit()
    finally:
        connection.set_progress_handler(None, 0)
        if trip_scope_created:
            connection.execute("DROP TABLE IF EXISTS temp.terminal_trip_scope")
        connection.execute("DROP TABLE IF EXISTS temp.terminal_stop_candidates")

    print(
        "[StaticDepartures] stage=terminal-stops status=completed "
        f"duration={time.monotonic() - started:.2f}s",
        flush=True,
    )


def write_city_indexes(connection: sqlite3.Connection, output: Path, city_ids: set[str], timezone_name: str, dates: list[date]) -> dict[str, dict[str, object]]:
    departures_directory = output / "departures"
    departures_directory.mkdir(parents=True, exist_ok=True)
    temporary_directory = departures_directory / ".german-build"
    shutil.rmtree(temporary_directory, ignore_errors=True)
    temporary_directory.mkdir()
    timestamp = generated_at()
    valid_from, valid_through = dates[0].isoformat(), dates[-1].isoformat()
    metadata: dict[str, dict[str, object]] = {}
    query = connection.execute("""
        SELECT city_stops.city_id, raw_stops.canonical_stop_id, active_services.service_date, stop_times.departure_time,
               trips.trip_id, trips.route_id, COALESCE(NULLIF(routes.short_name, ''), NULLIF(routes.long_name, ''), trips.route_id),
               COALESCE(NULLIF(trips.headsign, ''), NULLIF(destination_stops.stop_name, ''), 'Unbekanntes Ziel'), trips.direction_id, raw_stops.platform_code
        FROM stop_times JOIN trips ON trips.trip_id = stop_times.trip_id
        JOIN active_services ON active_services.service_id = trips.service_id
        JOIN raw_stops ON raw_stops.stop_id = stop_times.raw_stop_id
        JOIN city_stops ON city_stops.stop_id = raw_stops.canonical_stop_id
        LEFT JOIN routes ON routes.route_id = trips.route_id
        LEFT JOIN raw_stops AS destination_stops ON destination_stops.stop_id = trips.terminal_stop_id
        ORDER BY city_stops.city_id, raw_stops.canonical_stop_id, active_services.service_date, stop_times.departure_seconds, trips.trip_id, stop_times.stop_sequence
    """)
    current_city: str | None = None
    current_stop: str | None = None
    handle = None
    first_stop = True
    first_departure = True
    city_stop_count = 0
    city_departure_count = 0

    def open_city(city_id: str) -> None:
        nonlocal handle, first_stop, first_departure, city_stop_count, city_departure_count
        handle = (temporary_directory / f"{city_id}.json").open("w", encoding="utf-8")
        header = {"schemaVersion": SCHEMA_VERSION, "cityID": city_id, "timezone": timezone_name, "generatedAt": timestamp, "validFrom": valid_from, "validThrough": valid_through}
        handle.write(json.dumps(header, ensure_ascii=False, separators=(",", ":"))[:-1] + ',"stops":{')
        first_stop, first_departure, city_stop_count, city_departure_count = True, True, 0, 0

    def close_stop() -> None:
        nonlocal first_departure
        if current_stop is not None and handle is not None:
            handle.write("]")
            first_departure = True

    def close_city() -> None:
        nonlocal handle
        if current_city is None or handle is None:
            return
        close_stop()
        handle.write("}}")
        handle.close()
        path = temporary_directory / f"{current_city}.json"
        if city_departure_count:
            metadata[current_city] = {"cityID": current_city, "url": f"departures/{current_city}.json", "generatedAt": timestamp, "validFrom": valid_from, "validThrough": valid_through, "stopCount": city_stop_count, "departureCount": city_departure_count}
        else:
            path.unlink(missing_ok=True)
        handle = None

    for row in query:
        city_id, stop_id, service_date, departure_time, trip_id, route_id, line, destination, direction_id, platform = row
        if city_id != current_city:
            close_city()
            current_city, current_stop = city_id, None
            open_city(city_id)
        if stop_id != current_stop:
            close_stop()
            if not first_stop:
                handle.write(",")
            handle.write(json.dumps(stop_id, ensure_ascii=False) + ":[")
            first_stop, current_stop, city_stop_count = False, stop_id, city_stop_count + 1
        if not first_departure:
            handle.write(",")
        handle.write(json.dumps({"serviceDate": f"{service_date[:4]}-{service_date[4:6]}-{service_date[6:8]}", "departureTime": departure_time, "tripID": trip_id, "routeID": route_id, "line": line, "destination": destination, "directionID": direction_id or None, "platform": platform or None}, ensure_ascii=False, separators=(",", ":")))
        first_departure = False
        city_departure_count += 1
    close_city()
    for city_id in city_ids:
        old_path, new_path = departures_directory / f"{city_id}.json", temporary_directory / f"{city_id}.json"
        if city_id in metadata:
            new_path.replace(old_path)
        else:
            old_path.unlink(missing_ok=True)
    shutil.rmtree(temporary_directory, ignore_errors=True)
    return metadata


def validate_departure_output(output: Path, aliases: dict[str, str]) -> None:
    stop_manifest = json.loads((output / "manifest.json").read_text(encoding="utf-8"))
    city_ids = [city["id"] for city in stop_manifest["cities"]]
    city_id_set = set(city_ids)
    if len(city_ids) != len(city_id_set):
        raise ValueError("Stop manifest has conflicting canonical city IDs.")
    for alias, target in aliases.items():
        if alias in city_id_set and alias != target:
            raise ValueError(f"City ID alias conflicts with a canonical city ID: {alias}")
        if target not in city_id_set:
            raise ValueError(f"City ID alias target is absent from stop manifest: {alias} -> {target}")
    payload = json.loads((output / "departures-manifest.json").read_text(encoding="utf-8"))
    entries = payload.get("cities")
    if not isinstance(entries, list):
        raise ValueError("Departures manifest must contain a cities array.")
    seen: set[str] = set()
    stop_urls = {city["id"]: city["url"] for city in stop_manifest["cities"]}
    for entry in entries:
        city_id = entry.get("cityID") if isinstance(entry, dict) else None
        if not isinstance(city_id, str) or city_id in seen or city_id not in city_id_set:
            raise ValueError(f"Invalid or conflicting departure city ID: {city_id!r}")
        seen.add(city_id)
        file_path = output / str(entry.get("url", ""))
        if not file_path.is_file() or file_path.stat().st_size == 0:
            raise ValueError(f"Missing or empty departure file for {city_id}")
        index = json.loads(file_path.read_text(encoding="utf-8"))
        if index.get("cityID") != city_id or not isinstance(index.get("stops"), dict) or not index["stops"]:
            raise ValueError(f"Invalid departure index for {city_id}")
        package = json.loads((output / stop_urls[city_id]).read_text(encoding="utf-8"))
        stop_ids = {str(stop["id"]) for stop in package if isinstance(stop, dict) and stop.get("id")}
        if not set(index["stops"]).issubset(stop_ids):
            raise ValueError(f"Departure index contains stops outside package for {city_id}")
        actual_count = sum(len(items) for items in index["stops"].values() if isinstance(items, list))
        if actual_count == 0 or actual_count != entry.get("departureCount"):
            raise ValueError(f"Invalid departure count for {city_id}")


def build_german_departure_index(archive: zipfile.ZipFile, output: Path, timezone_name: str = DEFAULT_TIMEZONE, days: int = 15, aliases: dict[str, str] | None = None) -> dict[str, dict[str, object]]:
    aliases = aliases or {}
    dates = service_window(timezone_name, days)
    with tempfile.TemporaryDirectory(prefix="haltewecker-german-departures-") as temporary:
        connection = connect(Path(temporary) / "staging.sqlite")
        try:
            city_ids = populate_stop_packages(connection, output)
            populate_gtfs(connection, archive)
            resolve_canonical_stops(connection)
            populate_active_services(connection, dates)
            update_terminal_stops(connection)
            metadata = write_city_indexes(connection, output, city_ids, timezone_name, dates)
        finally:
            connection.close()
    manifest = {"schemaVersion": SCHEMA_VERSION, "generatedAt": generated_at(), "timezone": timezone_name, "validFrom": dates[0].isoformat(), "validThrough": dates[-1].isoformat(), "cityIDAliases": aliases, "cities": sorted(metadata.values(), key=lambda item: item["cityID"])}
    (output / "departures-manifest.json").write_text(json.dumps(manifest, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    validate_departure_output(output, aliases)
    return metadata


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--gtfs-url", required=True)
    parser.add_argument("--output", required=True)
    parser.add_argument("--timezone", default=DEFAULT_TIMEZONE)
    parser.add_argument("--days", type=int, default=15)
    parser.add_argument("--city-id-aliases", default="config/city-id-aliases.json")
    args = parser.parse_args()
    with load_gtfs_archive(args.gtfs_url) as archive:
        metadata = build_german_departure_index(archive, Path(args.output), args.timezone, args.days, load_city_aliases(Path(args.city_id_aliases)))
    print(f"Built German departure indexes for {len(metadata)} cities.")


if __name__ == "__main__":
    main()
