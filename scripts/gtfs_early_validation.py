"""Validate usable timetable evidence before replacing a GTFS cache entry.

Created by Anton on 2026-12-02.
"""
from __future__ import annotations

import csv
import hashlib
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


def validation_contract(timezone_name, cities=(), agency_id="", source_scope=None):
    payload = {
        "version": 1,
        "timezone": timezone_name,
        "agencyID": agency_id,
        "sourceScope": source_scope,
        "cities": cities,
    }
    encoded = json.dumps(payload, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


def validate_calendar_window(path, *, days, scheduled_service_ids):
    """Refresh rolling calendar coverage for an unchanged, previously validated feed."""
    with zipfile.ZipFile(path) as archive:
        periods, known_services, metadata = {}, set(), {}
        service_masks = service_date_masks(
            archive, days, periods=periods, calendar_metadata=metadata,
            calendar_service_ids=known_services,
        )
        feed_window = feed_info_window(archive)
        if feed_window is not None:
            first, last = feed_window
            feed_mask = sum(1 << index for index, day in enumerate(days) if first <= day <= last)
            for service_id in known_services:
                periods[service_id] = periods.get(service_id, 0) | feed_mask
            metadata["feedInfoValidFrom"] = first.strftime("%Y%m%d")
            metadata["feedInfoValidThrough"] = last.strftime("%Y%m%d")
        else:
            metadata["feedInfoValidFrom"] = None
            metadata["feedInfoValidThrough"] = None

    service_ids = set(scheduled_service_ids)
    covered = 0
    scheduled = 0
    for service_id in service_ids:
        covered |= periods.get(service_id, 0)
        scheduled |= service_masks.get(service_id, 0)
    requested = [day.isoformat() for day in days]
    coverage_dates = [day.isoformat() for index, day in enumerate(days) if covered & (1 << index)]
    service_dates = [day.isoformat() for index, day in enumerate(days) if scheduled & (1 << index)]
    uncovered_dates = sorted(set(requested) - set(coverage_dates))
    no_service_dates = sorted(set(coverage_dates) - set(service_dates))
    if len(coverage_dates) == len(requested):
        status = "confirmed-full" if service_dates else "confirmed-no-service"
    elif coverage_dates:
        status = "partial"
    else:
        lower = min(value for value in (
            metadata["calendarValidFrom"], metadata["exceptionValidFrom"],
            metadata["feedInfoValidFrom"],
        ) if value is not None) if any((metadata["calendarValidFrom"], metadata["exceptionValidFrom"],
                                       metadata["feedInfoValidFrom"])) else None
        upper = max(value for value in (
            metadata["calendarValidThrough"], metadata["exceptionValidThrough"],
            metadata["feedInfoValidThrough"],
        ) if value is not None) if any((metadata["calendarValidThrough"], metadata["exceptionValidThrough"],
                                       metadata["feedInfoValidThrough"])) else None
        status = (
            "expired" if upper is not None and upper < days[0].strftime("%Y%m%d")
            else "future" if lower is not None and lower > days[-1].strftime("%Y%m%d")
            else "unknown"
        )
    return {
        "checkedFrom": days[0].isoformat(),
        "checkedThrough": days[-1].isoformat(),
        "serviceDates": service_dates,
        "noServiceDates": no_service_dates,
        "uncoveredDates": uncovered_dates,
        "coverageDates": coverage_dates,
        "coverageStatus": status,
        "calendarSemantics": metadata["semantics"],
        "calendarMetadata": metadata,
        "scheduledServiceIDs": sorted(service_ids),
        "calendarOnlyRefresh": True,
    }


class UnusableGTFS(ValueError):
    """The input cannot provide a usable timetable under the requested scope."""


class CalendarCoverageUnproven(UnusableGTFS):
    """The input contains no calendar evidence covering the requested window."""

    def __init__(self, status, metadata, message):
        super().__init__(message)
        self.coverage_status = status
        self.calendar_metadata = metadata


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


def service_date_masks(archive, days, *, periods=None, calendar_metadata=None, calendar_service_ids=None):
    service = {}
    encoded = [day.strftime("%Y%m%d") for day in days]
    metadata = calendar_metadata if calendar_metadata is not None else {}
    calendar_present = (archive / "calendar.txt").is_file() if isinstance(archive, Path) else "calendar.txt" in archive.namelist()
    exceptions_present = (archive / "calendar_dates.txt").is_file() if isinstance(archive, Path) else "calendar_dates.txt" in archive.namelist()
    metadata.update({
        "calendarTablePresent": calendar_present,
        "calendarDatesTablePresent": exceptions_present,
        "calendarRuleCount": 0,
        "calendarExceptionCount": 0,
        "calendarValidFrom": None,
        "calendarValidThrough": None,
        "exceptionValidFrom": None,
        "exceptionValidThrough": None,
    })
    with _table(archive, "calendar.txt", ("service_id", "start_date", "end_date", *WEEKDAYS), optional=True) as rows:
        for row in rows:
            service_id = _value(row, "service_id")
            mask = period = 0
            start, end = _value(row, "start_date"), _value(row, "end_date")
            if not service_id:
                raise UnusableGTFS("calendar.txt contains an empty service_id")
            try:
                first, last = datetime.strptime(start, "%Y%m%d").date(), datetime.strptime(end, "%Y%m%d").date()
            except ValueError as error:
                raise UnusableGTFS("calendar.txt contains an invalid date") from error
            if last < first:
                raise UnusableGTFS("calendar.txt date range ends before it begins")
            weekdays = [_value(row, weekday) or "0" for weekday in WEEKDAYS]
            if any(value not in {"0", "1"} for value in weekdays):
                raise UnusableGTFS("calendar.txt contains an invalid weekday flag")
            metadata["calendarRuleCount"] += 1
            if calendar_service_ids is not None:
                calendar_service_ids.add(service_id)
            lower = metadata["calendarValidFrom"]
            upper = metadata["calendarValidThrough"]
            metadata["calendarValidFrom"] = start if lower is None else min(lower, start)
            metadata["calendarValidThrough"] = end if upper is None else max(upper, end)
            for index, day in enumerate(days):
                if start <= encoded[index] <= end:
                    period |= 1 << index
                    if weekdays[day.weekday()] == "1":
                        mask |= 1 << index
            if periods is not None and period:
                periods[service_id] = periods.get(service_id, 0) | period
                if len(periods) > MAX_CONTROL_IDS:
                    raise UnusableGTFS("calendar period service ID budget exceeded")
            if mask:
                service[service_id] = service.get(service_id, 0) | mask
                if len(service) > MAX_CONTROL_IDS:
                    raise UnusableGTFS("calendar service ID budget exceeded")
    additions, removals = {}, {}
    day_indexes = {day: index for index, day in enumerate(encoded)}
    with _table(archive, "calendar_dates.txt", ("service_id", "date", "exception_type"), optional=True) as rows:
        for row in rows:
            exception_date = _value(row, "date")
            index = day_indexes.get(_value(row, "date"))
            kind = _value(row, "exception_type")
            service_id = _value(row, "service_id")
            if not service_id:
                raise UnusableGTFS("calendar_dates.txt contains an empty service_id")
            if kind not in {"1", "2"}:
                raise UnusableGTFS("calendar_dates.txt contains an invalid exception_type")
            try:
                datetime.strptime(exception_date, "%Y%m%d").date()
            except ValueError as error:
                raise UnusableGTFS("calendar_dates.txt contains an invalid date") from error
            metadata["calendarExceptionCount"] += 1
            if calendar_service_ids is not None and kind == "1":
                calendar_service_ids.add(service_id)
            lower = metadata["exceptionValidFrom"]
            upper = metadata["exceptionValidThrough"]
            metadata["exceptionValidFrom"] = exception_date if lower is None else min(lower, exception_date)
            metadata["exceptionValidThrough"] = exception_date if upper is None else max(upper, exception_date)
            if index is None:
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
    metadata["semantics"] = (
        "EXCEPTION_ONLY" if metadata["calendarRuleCount"] == 0 and metadata["calendarExceptionCount"] > 0
        else "DATED_SCHEDULE" if metadata["calendarRuleCount"] > 0
        else "UNKNOWN"
    )
    return {key: mask & ~removals.get(key, 0) for key, mask in service.items()}


def feed_info_window(archive):
    with _table(archive, "feed_info.txt", (), optional=True) as rows:
        values = set()
        for row in rows:
            start = _value(row, "feed_start_date")
            end = _value(row, "feed_end_date")
            if not start or not end:
                continue
            try:
                first = datetime.strptime(start, "%Y%m%d").date()
                last = datetime.strptime(end, "%Y%m%d").date()
            except ValueError as error:
                raise UnusableGTFS("feed_info.txt contains an invalid validity date") from error
            if last < first:
                raise UnusableGTFS("feed_info.txt validity ends before it begins")
            values.add((first, last))
        if len(values) > 1:
            raise UnusableGTFS("feed_info.txt contains conflicting validity windows")
        return next(iter(values), None)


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
                yield trip, service_id, service.get(service_id, 0), periods.get(service_id, 0)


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
    calendar_metadata = {}
    calendar_service_ids = set()
    service = service_date_masks(
        archive, days, periods=periods, calendar_metadata=calendar_metadata,
        calendar_service_ids=calendar_service_ids,
    )
    feed_window = feed_info_window(archive)
    if feed_window is not None:
        first, last = feed_window
        feed_mask = sum(
            1 << index for index, day in enumerate(days) if first <= day <= last
        )
        if feed_mask:
            for service_id in calendar_service_ids:
                periods[service_id] = periods.get(service_id, 0) | feed_mask
        calendar_metadata["feedInfoValidFrom"] = first.strftime("%Y%m%d")
        calendar_metadata["feedInfoValidThrough"] = last.strftime("%Y%m%d")
    else:
        calendar_metadata["feedInfoValidFrom"] = None
        calendar_metadata["feedInfoValidThrough"] = None

    with tempfile.TemporaryDirectory(prefix=".gtfs-check-", dir=workspace) as temp:
        index = Path(temp) / "links.sqlite"
        with closing(sqlite3.connect(index)) as database:
            database.execute("PRAGMA page_size=4096")
            database.execute("PRAGMA journal_mode=OFF")
            database.execute("PRAGMA temp_store=FILE")
            database.execute("PRAGMA cache_size=-8192")
            database.execute(f"PRAGMA max_page_count={MAX_INDEX_BYTES // 4096}")
            database.execute("CREATE TABLE stops (id TEXT PRIMARY KEY, cities TEXT, parent TEXT) WITHOUT ROWID")
            database.execute("CREATE TABLE trips (id TEXT PRIMARY KEY, service_id TEXT, days INTEGER, period INTEGER) WITHOUT ROWID")
            matched = set()
            count = database.executemany("INSERT OR IGNORE INTO stops VALUES (?, ?, ?)",
                                         _stop_rows(archive, cities, find_cities, matched)).rowcount
            if not count:
                raise UnusableGTFS("no usable rows in stops.txt")
            expected = {str(city["id"]) for city in cities}
            if expected - matched:
                raise UnusableGTFS(f"no stops in geographic scope: {', '.join(sorted(expected - matched))}")
            count = database.executemany("INSERT OR IGNORE INTO trips VALUES (?, ?, ?, ?)",
                                         _trip_rows(archive, routes, service, periods)).rowcount
            if not count:
                raise UnusableGTFS("no linked trips in scope")

            covered = covered_period = linked_stop_time_count = 0
            scheduled_service_ids = set()
            served_cities = set()
            with _table(archive, "stop_times.txt", ("trip_id", "stop_id", "stop_sequence")) as rows:
                if not {"arrival_time", "departure_time"}.intersection(rows.fieldnames):
                    raise UnusableGTFS("stop_times.txt missing both arrival_time and departure_time")
                for row in rows:
                    trip_id, stop_id = _value(row, "trip_id"), _value(row, "stop_id")
                    if not (trip_id and stop_id and (_value(row, "arrival_time") or _value(row, "departure_time"))):
                        continue
                    linked = database.execute(
                        "SELECT trips.days, trips.period, stops.cities, stops.parent, trips.service_id FROM trips, stops "
                        "WHERE trips.id=? AND stops.id=?", (trip_id, stop_id),
                    ).fetchone()
                    if linked is None:
                        continue
                    linked_stop_time_count += 1
                    mask, period, city_names, parent, service_id = linked
                    scheduled_service_ids.add(service_id)
                    # The stop package can retain a valid parent of a served platform.
                    if period and expected - served_cities:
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
                    covered_period |= period
                    if covered == (1 << len(days)) - 1 and expected <= served_cities:
                        break
            verified_dates = [day.isoformat() for i, day in enumerate(days) if covered & (1 << i)]
            coverage_dates = [day.isoformat() for i, day in enumerate(days) if covered_period & (1 << i)]
            if linked_stop_time_count == 0:
                raise UnusableGTFS("no linked scheduled stop_times")
            if not coverage_dates:
                lower = min(
                    value for value in (calendar_metadata["calendarValidFrom"], calendar_metadata["exceptionValidFrom"])
                    if value is not None
                ) if any((calendar_metadata["calendarValidFrom"], calendar_metadata["exceptionValidFrom"])) else None
                upper = max(
                    value for value in (calendar_metadata["calendarValidThrough"], calendar_metadata["exceptionValidThrough"])
                    if value is not None
                ) if any((calendar_metadata["calendarValidThrough"], calendar_metadata["exceptionValidThrough"])) else None
                status = (
                    "expired" if upper is not None and upper < days[0].strftime("%Y%m%d")
                    else "future" if lower is not None and lower > days[-1].strftime("%Y%m%d")
                    else "unknown"
                )
                raise CalendarCoverageUnproven(
                    status, calendar_metadata,
                    f"no linked calendar coverage for the requested date range {days[0]} through {days[-1]}",
                )
            requested_dates = {day.isoformat() for day in days}
            complete_coverage = set(coverage_dates) == requested_dates
            if not verified_dates and not complete_coverage:
                raise UnusableGTFS("no linked scheduled stop_times in the requested covered period")
            if expected - served_cities:
                raise UnusableGTFS(f"no linked scheduled stops in geographic scope: {', '.join(sorted(expected - served_cities))}")
            pages = database.execute("PRAGMA page_count").fetchone()[0]
            page_size = database.execute("PRAGMA page_size").fetchone()[0]
    requested_dates = [day.isoformat() for day in days]
    covered_set = set(coverage_dates)
    service_set = set(verified_dates)
    complete_coverage = covered_set == set(requested_dates)
    if complete_coverage:
        coverage_status = "confirmed-full" if verified_dates else "confirmed-no-service"
    elif coverage_dates:
        coverage_status = "partial"
    else:
        lower = min(value for value in (
            calendar_metadata["calendarValidFrom"], calendar_metadata["exceptionValidFrom"]
        ) if value is not None) if any((calendar_metadata["calendarValidFrom"],
                                        calendar_metadata["exceptionValidFrom"])) else None
        upper = max(value for value in (
            calendar_metadata["calendarValidThrough"], calendar_metadata["exceptionValidThrough"]
        ) if value is not None) if any((calendar_metadata["calendarValidThrough"],
                                        calendar_metadata["exceptionValidThrough"])) else None
        coverage_status = (
            "expired" if upper is not None and upper < days[0].strftime("%Y%m%d")
            else "future" if lower is not None and lower > days[-1].strftime("%Y%m%d")
            else "unknown"
        )
    return {
        "checkedFrom": days[0].isoformat(), "checkedThrough": days[-1].isoformat(),
        "serviceDates": verified_dates,
        "noServiceDates": sorted(covered_set - service_set),
        "uncoveredDates": sorted(set(requested_dates) - covered_set),
        "coverageDates": coverage_dates, "coverageStatus": coverage_status,
        "calendarSemantics": calendar_metadata["semantics"],
        "calendarMetadata": calendar_metadata, "scratchBytes": pages * page_size,
        "scheduledServiceIDs": sorted(scheduled_service_ids),
    }


def validate_timetable(path, *, timezone_name, cities=(), find_cities=None, agency_id="", today=None,
                       days=VALIDATION_DAYS, source_scope=None):
    """Stream GTFS rows and retain only IDs in a bounded disposable scratch index."""
    started = time.monotonic()
    now = int(os.environ.get("HALTEWECKER_GTFS_VALIDATION_STARTED", str(int(time.time()))))
    today = today or datetime.fromtimestamp(now, ZoneInfo(timezone_name)).date()
    dates = [today + timedelta(days=offset) for offset in range(days)]
    configured = os.environ.get('HALTEWECKER_GTFS_VALIDATION_WORKSPACE')
    workspace = Path(configured) if configured else path.parent
    workspace.mkdir(parents=True, exist_ok=True)
    if path.is_dir():
        if source_scope is not None:
            raise UnusableGTFS("route-scoped validation requires a GTFS ZIP")
        result = _check_archive(path, workspace, dates, cities, find_cities, agency_id)
    else:
        with zipfile.ZipFile(path) as archive:
            if source_scope is None:
                result = _check_archive(archive, workspace, dates, cities, find_cities, agency_id)
            else:
                try:
                    from .gtfs_agency import source_scoped_archive
                except ImportError:
                    from gtfs_agency import source_scoped_archive
                try:
                    selected = source_scoped_archive(archive, source_scope)
                except ValueError as error:
                    raise UnusableGTFS(f"invalid route-scoped GTFS: {error}") from error
                with closing(selected):
                    result = _check_archive(selected, workspace, dates, cities, find_cities, agency_id)
    result["elapsedSeconds"] = round(time.monotonic() - started, 6)
    return result


def validation_enabled():
    return os.environ.get("HALTEWECKER_GTFS_EARLY_VALIDATION") == "1"


def make_validator(source_id, *, timezone_name, cities=(), find_cities=None, agency_id="", extra=None,
                   days=VALIDATION_DAYS, require_complete=False, source_scope=None):
    contract_sha = validation_contract(timezone_name, cities, agency_id, source_scope)

    def requested_window():
        start = None
        check_days = days
        if os.environ.get("HALTEWECKER_UPSTREAM_VERIFICATION") == "1":
            start = date.fromisoformat(os.environ["HALTEWECKER_UPSTREAM_VALID_FROM"])
            end = date.fromisoformat(os.environ["HALTEWECKER_UPSTREAM_VALID_THROUGH"])
            artifact_reference = os.environ.get("HALTEWECKER_UPSTREAM_ARTIFACT_REFERENCE_DATE")
            if artifact_reference:
                try:
                    from .artifact_only_operations import ADAPTERS, artifact_calendar_windows, load_artifact_source_registry
                except ImportError:
                    from artifact_only_operations import ADAPTERS, artifact_calendar_windows, load_artifact_source_registry

                registry = load_artifact_source_registry(Path(__file__).resolve().parents[1])
                config = registry.get(source_id)
                if config is not None:
                    ranges = artifact_calendar_windows(ADAPTERS[config["artifactAdapter"]], date.fromisoformat(artifact_reference))
                    if ranges is not None:
                        start, end = ranges[1]
            check_days = (end - start).days + 1
            if not 1 <= check_days <= 31:
                raise ValueError("invalid upstream verification window")
        return start, check_days

    def validate(path):
        start, check_days = requested_window()
        result = validate_timetable(path, timezone_name=timezone_name, cities=cities,
                                    find_cities=find_cities, agency_id=agency_id, days=check_days, today=start,
                                    source_scope=source_scope)
        result["validationContractSHA256"] = contract_sha
        if require_complete and result["coverageStatus"] not in ("confirmed-full", "confirmed-no-service"):
            raise CalendarCoverageUnproven(
                result["coverageStatus"], result["calendarMetadata"],
                f"calendar coverage is incomplete for {result['checkedFrom']} through {result['checkedThrough']}",
            )
        if extra is not None:
            extra(path)
        print(f"[GTFSEarlyValidation] source={source_id} " + json.dumps(result, sort_keys=True), flush=True)
        return result

    def validate_cached(path, previous):
        services = previous.get("scheduledServiceIDs") if isinstance(previous, dict) else None
        if (not isinstance(previous, dict)
                or previous.get("validationContractSHA256") != contract_sha
                or not isinstance(services, list)
                or any(not isinstance(item, str) or not item for item in services)):
            return validate(path)
        start, check_days = requested_window()
        if start is None:
            started_at = int(os.environ.get(
                "HALTEWECKER_GTFS_VALIDATION_STARTED", str(int(time.time())),
            ))
            start = datetime.fromtimestamp(
                started_at, ZoneInfo(timezone_name),
            ).date()
        days_to_check = [start + timedelta(days=offset) for offset in range(check_days)]
        result = validate_calendar_window(
            path, days=days_to_check, scheduled_service_ids=services,
        )
        result["validationContractSHA256"] = contract_sha
        if require_complete and result["coverageStatus"] not in ("confirmed-full", "confirmed-no-service"):
            raise CalendarCoverageUnproven(
                result["coverageStatus"], result["calendarMetadata"],
                f"calendar coverage is incomplete for {result['checkedFrom']} through {result['checkedThrough']}",
            )
        if extra is not None:
            extra(path)
        print(f"[GTFSEarlyValidation] source={source_id} " + json.dumps(result, sort_keys=True), flush=True)
        return result

    validate.validate_cached = validate_cached

    return validate
