"""Validate usable timetable evidence before replacing a GTFS cache entry.

Created by Anton on 2026-12-02.
"""
from __future__ import annotations

import csv
import io
import json
import os
import sqlite3
import tempfile
import time
import zipfile
from contextlib import ExitStack, closing, contextmanager
from datetime import date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

try:
    from .gtfs_csv import GTFSHeaderError, normalized_dict_reader
except ImportError:
    from gtfs_csv import GTFSHeaderError, normalized_dict_reader


WEEKDAYS = ("monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday")
VALIDATION_DAYS = 7
MAX_INDEX_BYTES = 1024**3
MAX_CONTROL_IDS = 500_000


class UnusableGTFS(ValueError):
    """The input cannot provide a usable timetable under the requested scope."""


@contextmanager
def _table(archive, name, columns, *, optional=False):
    if isinstance(archive, Path):
        exists = (archive / name).is_file()
    else:
        exists = name in archive.namelist()
    if not exists:
        if optional:
            yield ()
            return
        raise UnusableGTFS(f"missing table {name}")
    with ExitStack() as stack:
        raw = stack.enter_context((archive / name).open("rb") if isinstance(archive, Path) else archive.open(name))
        try:
            reader = normalized_dict_reader(stack.enter_context(io.TextIOWrapper(raw, encoding="utf-8-sig", newline="")))
            missing = set(columns) - set(reader.fieldnames)
            if missing:
                raise UnusableGTFS(f"{name} missing columns: {', '.join(sorted(missing))}")
            yield reader
        except (csv.Error, GTFSHeaderError, UnicodeDecodeError) as error:
            raise UnusableGTFS(f"{name} contains invalid CSV") from error


def _value(row, key):
    return str(row.get(key) or "").strip()


def service_date_masks(archive, days, *, periods=None):
    service = {}
    encoded = [day.strftime("%Y%m%d") for day in days]
    with _table(archive, "calendar.txt", ("service_id", "start_date", "end_date", *WEEKDAYS), optional=True) as rows:
        for row in rows:
            service_id = _value(row, "service_id")
            mask = period = 0
            start, end = _value(row, "start_date"), _value(row, "end_date")
            if not any(_value(row, weekday) == "1" for weekday in WEEKDAYS):
                continue
            for index, day in enumerate(days):
                if start <= encoded[index] <= end:
                    period |= 1 << index
                    if _value(row, WEEKDAYS[day.weekday()]) == "1":
                        mask |= 1 << index
            if periods is not None and service_id and period:
                periods[service_id] = periods.get(service_id, 0) | period
                if len(periods) > MAX_CONTROL_IDS:
                    raise UnusableGTFS("calendar period service ID budget exceeded")
            if service_id and mask:
                service[service_id] = service.get(service_id, 0) | mask
                if len(service) > MAX_CONTROL_IDS:
                    raise UnusableGTFS("calendar service ID budget exceeded")
    additions, removals = {}, {}
    day_indexes = {day: index for index, day in enumerate(encoded)}
    with _table(archive, "calendar_dates.txt", ("service_id", "date", "exception_type"), optional=True) as rows:
        for row in rows:
            index = day_indexes.get(_value(row, "date"))
            kind = _value(row, "exception_type")
            service_id = _value(row, "service_id")
            if index is None or not service_id or kind not in {"1", "2"}:
                continue
            target = additions if kind == "1" else removals
            target[service_id] = target.get(service_id, 0) | (1 << index)
            if len(additions) + len(removals) > MAX_CONTROL_IDS:
                raise UnusableGTFS("calendar exception service ID budget exceeded")
    for service_id, mask in additions.items():
        service[service_id] = service.get(service_id, 0) | mask
        if periods is not None:
            periods[service_id] = periods.get(service_id, 0) | (mask & ~removals.get(service_id, 0))
            if len(periods) > MAX_CONTROL_IDS:
                raise UnusableGTFS("calendar period service ID budget exceeded")
    return {key: mask & ~removals.get(key, 0) for key, mask in service.items()}


def _stop_rows(archive, cities, find_cities, matched):
    with _table(archive, "stops.txt", ("stop_id", "stop_name", "stop_lat", "stop_lon")) as rows:
        for row in rows:
            stop_id = _value(row, "stop_id")
            try:
                latitude, longitude = float(row["stop_lat"]), float(row["stop_lon"])
            except (TypeError, ValueError):
                continue
            if (not stop_id or not _value(row, "stop_name")
                    or not -90 <= latitude <= 90 or not -180 <= longitude <= 180):
                continue
            matches = find_cities(latitude, longitude, cities) if cities else ()
            city_ids = tuple(str(city["id"]) for city in matches)
            matched.update(city_ids)
            yield stop_id, json.dumps(city_ids), _value(row, "parent_station")


def _trip_rows(archive, routes, service, periods):
    with _table(archive, "trips.txt", ("trip_id", "route_id", "service_id")) as rows:
        for row in rows:
            trip = _value(row, "trip_id")
            if trip and _value(row, "route_id") in routes:
                service_id = _value(row, "service_id")
                yield trip, service.get(service_id, 0), periods.get(service_id, 0)


def _check_archive(archive, workspace, days, cities, find_cities, agency_id):
    agency_columns = ("agency_name", "agency_id") if agency_id else ("agency_name",)
    with _table(archive, "agency.txt", agency_columns) as rows:
        if not any(_value(row, "agency_name") and
                   (not agency_id or _value(row, "agency_id") == agency_id) for row in rows):
            raise UnusableGTFS("no matching agency rows in agency.txt")
    with _table(archive, "routes.txt", ("route_id", "route_type")) as rows:
        routes = set()
        for row in rows:
            route = _value(row, "route_id")
            if route and (not agency_id or _value(row, "agency_id") == agency_id):
                routes.add(route)
                if len(routes) > MAX_CONTROL_IDS:
                    raise UnusableGTFS("route ID budget exceeded")
    if not routes:
        raise UnusableGTFS("no routes in scope")
    periods = {}
    service = service_date_masks(archive, days, periods=periods)
    if not any(service.values()):
        raise UnusableGTFS(f"no linked scheduled stop_times: no active calendar dates for {days[0]} through {days[-1]}")

    with tempfile.TemporaryDirectory(prefix=".gtfs-check-", dir=workspace) as temp:
        index = Path(temp) / "links.sqlite"
        with closing(sqlite3.connect(index)) as database:
            database.execute("PRAGMA page_size=4096")
            database.execute("PRAGMA journal_mode=OFF")
            database.execute("PRAGMA temp_store=FILE")
            database.execute("PRAGMA cache_size=-8192")
            database.execute(f"PRAGMA max_page_count={MAX_INDEX_BYTES // 4096}")
            database.execute("CREATE TABLE stops (id TEXT PRIMARY KEY, cities TEXT, parent TEXT) WITHOUT ROWID")
            database.execute("CREATE TABLE trips (id TEXT PRIMARY KEY, days INTEGER, period INTEGER) WITHOUT ROWID")
            matched = set()
            count = database.executemany("INSERT OR IGNORE INTO stops VALUES (?, ?, ?)",
                                         _stop_rows(archive, cities, find_cities, matched)).rowcount
            if not count:
                raise UnusableGTFS("no usable rows in stops.txt")
            expected = {str(city["id"]) for city in cities}
            if expected - matched:
                raise UnusableGTFS(f"no stops in geographic scope: {', '.join(sorted(expected - matched))}")
            count = database.executemany("INSERT OR IGNORE INTO trips VALUES (?, ?, ?)",
                                         _trip_rows(archive, routes, service, periods)).rowcount
            if not count:
                raise UnusableGTFS("no linked trips in scope")

            covered = covered_period = 0
            served_cities = set()
            with _table(archive, "stop_times.txt", ("trip_id", "stop_id", "stop_sequence")) as rows:
                if not {"arrival_time", "departure_time"}.intersection(rows.fieldnames):
                    raise UnusableGTFS("stop_times.txt missing both arrival_time and departure_time")
                for row in rows:
                    trip_id, stop_id = _value(row, "trip_id"), _value(row, "stop_id")
                    if not (trip_id and stop_id and (_value(row, "arrival_time") or _value(row, "departure_time"))):
                        continue
                    linked = database.execute(
                        "SELECT trips.days, trips.period, stops.cities, stops.parent FROM trips, stops "
                        "WHERE trips.id=? AND stops.id=?", (trip_id, stop_id),
                    ).fetchone()
                    if linked is None:
                        continue
                    mask, period, city_names, parent = linked
                    # The stop package can retain a valid parent of a served platform.
                    if mask and expected - served_cities:
                        served_cities.update(json.loads(city_names))
                        seen = {stop_id}
                        while parent and parent not in seen:
                            seen.add(parent)
                            record = database.execute("SELECT cities, parent FROM stops WHERE id=?", (parent,)).fetchone()
                            if record is None:
                                break
                            city_names, parent = record
                            served_cities.update(json.loads(city_names))
                    covered |= mask
                    if mask:
                        covered_period |= period
                    if covered == (1 << len(days)) - 1 and expected <= served_cities:
                        break
            if expected - served_cities:
                raise UnusableGTFS(f"no scheduled stops in geographic scope: {', '.join(sorted(expected - served_cities))}")
            verified_dates = [day.isoformat() for i, day in enumerate(days) if covered & (1 << i)]
            if not verified_dates:
                raise UnusableGTFS(f"no linked scheduled stop_times for {days[0]} through {days[-1]}")
            coverage_dates = [day.isoformat() for i, day in enumerate(days) if covered_period & (1 << i)]
            pages = database.execute("PRAGMA page_count").fetchone()[0]
            page_size = database.execute("PRAGMA page_size").fetchone()[0]
    return {"checkedFrom": days[0].isoformat(), "checkedThrough": days[-1].isoformat(),
            "serviceDates": verified_dates, "coverageDates": coverage_dates, "scratchBytes": pages * page_size}


def validate_timetable(path, *, timezone_name, cities=(), find_cities=None, agency_id="", today=None, days=VALIDATION_DAYS):
    """Stream GTFS rows and retain only IDs in a bounded disposable scratch index."""
    started = time.monotonic()
    now = int(os.environ.get("HALTEWECKER_GTFS_VALIDATION_STARTED", str(int(time.time()))))
    today = today or datetime.fromtimestamp(now, ZoneInfo(timezone_name)).date()
    dates = [today + timedelta(days=offset) for offset in range(days)]
    configured = os.environ.get('HALTEWECKER_GTFS_VALIDATION_WORKSPACE')
    workspace = Path(configured) if configured else path.parent
    workspace.mkdir(parents=True, exist_ok=True)
    if path.is_dir():
        result = _check_archive(path, workspace, dates, cities, find_cities, agency_id)
    else:
        with zipfile.ZipFile(path) as archive:
            result = _check_archive(archive, workspace, dates, cities, find_cities, agency_id)
    result["elapsedSeconds"] = round(time.monotonic() - started, 6)
    return result


def validation_enabled():
    return os.environ.get("HALTEWECKER_GTFS_EARLY_VALIDATION") == "1"


def make_validator(source_id, *, timezone_name, cities=(), find_cities=None, agency_id="", extra=None, days=VALIDATION_DAYS):
    def validate(path):
        start = None
        check_days = days
        if os.environ.get("HALTEWECKER_UPSTREAM_VERIFICATION") == "1":
            start = date.fromisoformat(os.environ["HALTEWECKER_UPSTREAM_VALID_FROM"])
            end = date.fromisoformat(os.environ["HALTEWECKER_UPSTREAM_VALID_THROUGH"])
            check_days = (end - start).days + 1
            if not 1 <= check_days <= 31:
                raise ValueError("invalid upstream verification window")
        result = validate_timetable(path, timezone_name=timezone_name, cities=cities,
                                    find_cities=find_cities, agency_id=agency_id, days=check_days, today=start)
        if extra is not None:
            extra(path)
        print(f"[GTFSEarlyValidation] source={source_id} " + json.dumps(result, sort_keys=True), flush=True)
        return result

    return validate
