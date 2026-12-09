"""Resolve Austrian calendar windows and build bounded provider imports."""

from __future__ import annotations

import csv
import io
import json
import os
import sqlite3
import tempfile
import zipfile
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Iterable, Iterator


CALENDAR_FIELDS = (
    "service_id", "monday", "tuesday", "wednesday", "thursday", "friday",
    "saturday", "sunday", "start_date", "end_date",
)
WEEKDAYS = ("monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday")


class AustrianCalendarCoverageError(ValueError):
    """The selected Austrian components do not cover every requested date."""
TABLE_KEYS = {
    "agency.txt": ("agency_id",),
    "stops.txt": ("stop_id",),
    "routes.txt": ("route_id",),
    "trips.txt": ("trip_id",),
    "calendar.txt": ("service_id",),
    "calendar_dates.txt": ("service_id", "date"),
    "stop_times.txt": ("trip_id", "stop_sequence"),
    "transfers.txt": (
        "from_stop_id", "to_stop_id", "from_trip_id", "to_trip_id", "from_route_id", "to_route_id",
    ),
    "pathways.txt": ("pathway_id",),
}
IMPORT_TABLES = (
    "agency.txt", "stops.txt", "routes.txt", "trips.txt", "calendar.txt",
    "calendar_dates.txt", "stop_times.txt", "transfers.txt", "pathways.txt",
)


def _members(archive: zipfile.ZipFile) -> dict[str, str]:
    result: dict[str, str] = {}
    for member in archive.namelist():
        if member.endswith("/") or not member.lower().endswith(".txt"):
            continue
        name = Path(member).name
        if name in result:
            raise ValueError(f"GTFS component has duplicate table basename: {name}")
        result[name] = member
    return result


def _rows(path: Path, table: str) -> Iterator[tuple[list[str], dict[str, str]]]:
    with zipfile.ZipFile(path) as archive:
        member = _members(archive).get(table)
        if member is None:
            return
        with archive.open(member) as raw, io.TextIOWrapper(raw, encoding="utf-8-sig", newline="") as text:
            reader = csv.DictReader(text)
            if not reader.fieldnames or len(reader.fieldnames) != len(set(reader.fieldnames)):
                raise ValueError(f"GTFS table has invalid headers: {table}")
            headers = list(reader.fieldnames)
            for row in reader:
                yield headers, {key: str(value or "").strip() for key, value in row.items() if key is not None}


def _headers(path: Path, table: str) -> list[str]:
    with zipfile.ZipFile(path) as archive:
        member = _members(archive).get(table)
        if member is None:
            return []
        with archive.open(member) as raw, io.TextIOWrapper(raw, encoding="utf-8-sig", newline="") as text:
            reader = csv.reader(text)
            fields = next(reader, [])
    if not fields or len(fields) != len(set(fields)):
        raise ValueError(f"GTFS table has invalid headers: {table}")
    return fields


def _parse_yyyymmdd(value: str, table: str) -> date:
    try:
        parsed = datetime.strptime(value, "%Y%m%d").date()
    except ValueError as error:
        raise ValueError(f"{table} contains an invalid date") from error
    if parsed.strftime("%Y%m%d") != value:
        raise ValueError(f"{table} contains a noncanonical date")
    return parsed


def _component_calendar(path: Path) -> tuple[list[tuple[date, date]], dict[str, dict[str, str]], dict[tuple[str, str], dict[str, str]]]:
    validity: list[tuple[date, date]] = []
    rules: dict[str, dict[str, str]] = {}
    exceptions: dict[tuple[str, str], dict[str, str]] = {}
    for _headers, row in _rows(path, "feed_info.txt"):
        first, last = row.get("feed_start_date", ""), row.get("feed_end_date", "")
        if first and last:
            start, end = _parse_yyyymmdd(first, "feed_info.txt"), _parse_yyyymmdd(last, "feed_info.txt")
            if end < start:
                raise ValueError("feed_info.txt validity ends before it begins")
            validity.append((start, end))
    if validity:
        if len(set(validity)) != 1:
            raise ValueError("feed_info.txt contains conflicting validity windows")
        validity = [validity[0]]
    for _headers, row in _rows(path, "calendar.txt"):
        service_id = row.get("service_id", "")
        if not service_id:
            raise ValueError("calendar.txt contains an empty service_id")
        first = _parse_yyyymmdd(row.get("start_date", ""), "calendar.txt")
        last = _parse_yyyymmdd(row.get("end_date", ""), "calendar.txt")
        if last < first:
            raise ValueError("calendar.txt date range ends before it begins")
        for field in WEEKDAYS:
            if row.get(field, "0") not in {"0", "1"}:
                raise ValueError(f"calendar.txt contains an invalid {field} flag")
        if service_id in rules and rules[service_id] != row:
            raise ValueError(f"calendar.txt contains conflicting service_id: {service_id}")
        rules[service_id] = row
        validity.append((first, last))
    for _headers, row in _rows(path, "calendar_dates.txt"):
        service_id, raw_date = row.get("service_id", ""), row.get("date", "")
        kind = row.get("exception_type", "")
        if not service_id or kind not in {"1", "2"}:
            raise ValueError("calendar_dates.txt contains an invalid exception")
        _parse_yyyymmdd(raw_date, "calendar_dates.txt")
        key = (service_id, raw_date)
        if key in exceptions and exceptions[key] != row:
            raise ValueError(f"calendar_dates.txt contains conflicting exception: {key}")
        exceptions[key] = row
        day = _parse_yyyymmdd(raw_date, "calendar_dates.txt")
        validity.append((day, day))
    return validity, rules, exceptions


def calendar_window_evidence(paths: Iterable[Path], start: date, end: date) -> dict[str, object]:
    """Prove each date as scheduled service, verified no-service, or uncovered."""
    components = [Path(path) for path in paths]
    if not components or end < start:
        raise ValueError("Austrian calendar window or component set is invalid")
    parsed = [_component_calendar(path) for path in components]
    covered: set[str] = set()
    active_by_date: dict[str, set[str]] = {}
    active_by_component: dict[str, dict[str, list[str]]] = {str(index): {} for index in range(len(parsed))}
    for day_offset in range((end - start).days + 1):
        day = start + timedelta(days=day_offset)
        compact = day.strftime("%Y%m%d")
        day_key = day.isoformat()
        covered_components = [
            index for index, (validity, _rules, _exceptions) in enumerate(parsed)
            if any(first <= day <= last for first, last in validity)
        ]
        for index, (_validity, _rules, exceptions) in enumerate(parsed):
            if any(exception_date == compact for _service_id, exception_date in exceptions):
                covered_components.append(index)
        covered_components = sorted(set(covered_components))
        if covered_components:
            covered.add(day_key)
        active: set[str] = set()
        if covered_components:
            # Later annual components take precedence on overlapping validity days.
            selected_index = covered_components[-1]
            _validity, rules, exceptions = parsed[selected_index]
            additions: set[str] = set()
            removals: set[str] = set()
            for (service_id, exception_date), row in exceptions.items():
                if exception_date != compact:
                    continue
                (additions if row["exception_type"] == "1" else removals).add(service_id)
            for service_id, row in rules.items():
                if row.get(WEEKDAYS[day.weekday()], "0") == "1" \
                        and _parse_yyyymmdd(row["start_date"], "calendar.txt") <= day <= _parse_yyyymmdd(row["end_date"], "calendar.txt"):
                    active.add(service_id)
            active.update(additions)
            active.difference_update(removals)
            active_by_component[str(selected_index)][day_key] = sorted(active)
        active_by_date[day_key] = active
    requested = {(start + timedelta(days=offset)).isoformat() for offset in range((end - start).days + 1)}
    uncovered = sorted(requested - covered)
    if uncovered:
        raise AustrianCalendarCoverageError(
            f"Austrian calendar coverage has gaps: {', '.join(uncovered[:8])}"
        )
    service_dates = sorted(day for day, services in active_by_date.items() if services)
    no_service = sorted(requested - set(service_dates))
    return {
        "requiredWindow": {"validFrom": start.isoformat(), "validThrough": end.isoformat()},
        "coverageDates": sorted(covered),
        "serviceDates": service_dates,
        "noServiceDates": no_service,
        "uncoveredDates": [],
        "coverageStatus": "confirmed-full" if service_dates else "confirmed-no-service",
        "calendarSemantics": "DATED_SCHEDULE",
        "activeServices": {day: sorted(services) for day, services in sorted(active_by_date.items())},
        "activeServicesByComponent": active_by_component,
        "componentOrder": [path.name for path in components],
    }


def max_stop_time_day_offset(paths: Iterable[Path]) -> int:
    maximum = 0
    for path in paths:
        for _headers, row in _rows(Path(path), "stop_times.txt"):
            for field in ("arrival_time", "departure_time"):
                value = row.get(field, "")
                if not value:
                    continue
                try:
                    hour = int(value.split(":", 1)[0])
                    minute, second = int(value[3:5]), int(value[6:8])
                except (ValueError, IndexError):
                    continue
                if hour >= 0 and 0 <= minute <= 59 and 0 <= second <= 59:
                    maximum = max(maximum, hour // 24)
    return maximum


def component_overlaps_window(path: Path, start: date, end: date) -> bool:
    if end < start:
        raise ValueError("Austrian calendar window ends before it begins")
    validity, _rules, _exceptions = _component_calendar(path)
    return any(first <= end and last >= start for first, last in validity)


def component_calendar_validity(path: Path) -> list[dict[str, str]]:
    validity, _rules, _exceptions = _component_calendar(path)
    return [
        {"validFrom": first.isoformat(), "validThrough": last.isoformat()}
        for first, last in sorted(set(validity))
    ]


def required_coverage_dates(start: date, end: date) -> list[str]:
    if end < start:
        raise ValueError("Austrian calendar window ends before it begins")
    return [(start + timedelta(days=offset)).isoformat() for offset in range((end - start).days + 1)]


def validate_austrian_component(path: Path) -> None:
    """Validate the minimum linked timetable structure needed by the importers."""
    with zipfile.ZipFile(path) as archive:
        names = set(_members(archive))
    required = {"stops.txt", "routes.txt", "trips.txt", "stop_times.txt"}
    if not required.issubset(names):
        raise ValueError(f"Austrian feed is missing required tables: {sorted(required - names)}")
    stop_ids = {row.get("stop_id", "") for _fields, row in _rows(path, "stops.txt") if row.get("stop_id")}
    routes = {row.get("route_id", "") for _fields, row in _rows(path, "routes.txt") if row.get("route_id")}
    trips = {
        row.get("trip_id", ""): row
        for _fields, row in _rows(path, "trips.txt")
        if row.get("trip_id") and row.get("service_id") and row.get("route_id")
    }
    if not stop_ids or not routes or not trips:
        raise ValueError("Austrian feed contains no usable stops, routes or trips")
    linked = 0
    referenced_stops: set[str] = set()
    for _fields, row in _rows(path, "stop_times.txt"):
        if row.get("trip_id") not in trips or not row.get("stop_id") or not row.get("stop_sequence"):
            continue
        linked += 1
        referenced_stops.add(row["stop_id"])
    if linked == 0:
        raise ValueError("Austrian feed contains no stop_times linked to trips")
    if referenced_stops - stop_ids:
        raise ValueError("Austrian stop_times reference unknown stops")
    for row in trips.values():
        if row.get("route_id") not in routes:
            raise ValueError("Austrian trips reference an unknown route")
    validity, rules, exceptions = _component_calendar(path)
    if not validity or (not rules and not exceptions):
        raise ValueError("Austrian feed has no dated calendar evidence")


def _insert_record(connection: sqlite3.Connection, table: str, row: dict[str, str]) -> None:
    keys = TABLE_KEYS[table]
    is_default_agency = keys == ("agency_id",) and not row.get("agency_id", "")
    if not is_default_agency and any(not row.get(field, "") for field in keys):
        return
    if is_default_agency:
        key = ("default-agency",)
    else:
        key = tuple(row[field] for field in keys)
    encoded_key = json.dumps(key, ensure_ascii=False, separators=(",", ":"))
    payload = json.dumps(row, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    existing = connection.execute(
        "SELECT payload FROM records WHERE table_name=? AND record_key=?", (table, encoded_key),
    ).fetchone()
    if existing is not None:
        if existing[0] != payload:
            raise ValueError(f"Austrian annual components conflict in {table} for identifier {key!r}")
        return
    connection.execute(
        "INSERT INTO records(table_name, record_key, payload) VALUES (?, ?, ?)",
        (table, encoded_key, payload),
    )


def build_window_scoped_archive(
    paths: Iterable[Path], output: Path, start: date, end: date,
) -> dict[str, object]:
    """Create a deterministic GTFS archive for active trips in a bounded window."""
    components = [Path(path) for path in paths]
    if not components:
        raise ValueError("Austrian component set is empty")
    maximum_offset = max_stop_time_day_offset(components)
    service_start = start - timedelta(days=maximum_offset)
    evidence = calendar_window_evidence(components, service_start, end)
    services_by_component = {
        int(component_index): {
            service_id
            for services in dates.values()
            for service_id in services
        }
        for component_index, dates in evidence["activeServicesByComponent"].items()
    }
    output.parent.mkdir(parents=True, exist_ok=True)
    temporary_root = Path(tempfile.mkdtemp(prefix=".austrian-window-", dir=output.parent))
    index_path = temporary_root / "records.sqlite"
    candidate = temporary_root / "filtered.zip"
    try:
        connection = sqlite3.connect(index_path)
        try:
            connection.execute("PRAGMA journal_mode=OFF")
            connection.execute("PRAGMA synchronous=OFF")
            connection.execute("PRAGMA temp_store=FILE")
            connection.execute("PRAGMA cache_size=-4096")
            connection.execute("CREATE TABLE records(table_name TEXT, record_key TEXT, payload TEXT, PRIMARY KEY(table_name, record_key)) WITHOUT ROWID")

            headers: dict[str, list[str]] = {}

            def absorb(table: str, paths_to_read: Iterable[Path], predicate=None, *, collect=True):
                for component_index, component in enumerate(paths_to_read):
                    for row_headers, row in _rows(component, table):
                        merged_headers = headers.setdefault(table, [])
                        for field in row_headers:
                            if field not in merged_headers:
                                merged_headers.append(field)
                        if predicate is None or predicate(row, component_index):
                            _insert_record(connection, table, row)
                connection.commit()
                cursor = connection.execute(
                    "SELECT payload FROM records WHERE table_name=? ORDER BY record_key", (table,),
                )
                if collect:
                    return [json.loads(payload) for (payload,) in cursor]
                return connection.execute(
                    "SELECT COUNT(*) FROM records WHERE table_name=?", (table,),
                ).fetchone()[0]

            all_stops = absorb("stops.txt", components)
            stop_ids = {row.get("stop_id", "") for row in all_stops}
            for table in ("calendar.txt", "calendar_dates.txt"):
                for component in components:
                    for field in _headers(component, table):
                        merged_headers = headers.setdefault(table, [])
                        if field not in merged_headers:
                            merged_headers.append(field)
            for component_index, component in enumerate(components):
                service_ids = services_by_component.get(component_index, set())
                for _row_headers, row in _rows(component, "calendar.txt"):
                    if row.get("service_id") in service_ids:
                        _insert_record(connection, "calendar.txt", row)
                for _row_headers, row in _rows(component, "calendar_dates.txt"):
                    if row.get("service_id") in service_ids:
                        day = _parse_yyyymmdd(row.get("date", ""), "calendar_dates.txt")
                        if service_start <= day <= end:
                            _insert_record(connection, "calendar_dates.txt", row)
            connection.commit()

            selected_trip_ids_by_component: dict[int, set[str]] = {
                index: set() for index in range(len(components))
            }

            def select_trips(row, component_index):
                if row.get("service_id") not in services_by_component.get(component_index, set()):
                    return False
                if row.get("trip_id"):
                    selected_trip_ids_by_component[component_index].add(row["trip_id"])
                return True

            trips = absorb("trips.txt", components, select_trips)
            trip_ids = {row.get("trip_id", "") for row in trips}
            route_ids = {row.get("route_id", "") for row in trips if row.get("route_id")}
            selected_services = set().union(*services_by_component.values()) if services_by_component else set()
            for service_id in selected_services:
                has_calendar = False
                for (payload,) in connection.execute(
                    "SELECT payload FROM records WHERE table_name IN ('calendar.txt','calendar_dates.txt')",
                ):
                    if json.loads(payload).get("service_id") == service_id:
                        has_calendar = True
                        break
                if not has_calendar:
                    raise ValueError(f"Austrian active service has no calendar evidence: {service_id}")

            route_ids_by_component = {
                index: {
                    row.get("route_id", "") for row in trips
                    if row.get("route_id") and row.get("trip_id") in selected_trip_ids_by_component[index]
                }
                for index in range(len(components))
            }
            routes = absorb(
                "routes.txt", components,
                lambda row, index: row.get("route_id") in route_ids_by_component[index],
            )
            available_routes = {row.get("route_id", "") for row in routes}
            missing_routes = route_ids - available_routes - {""}
            if missing_routes:
                raise ValueError(f"Austrian trips reference missing routes: {sorted(missing_routes)[:8]}")
            agency_ids = {row.get("agency_id", "") for row in routes if row.get("agency_id")}
            agency_ids_by_component = {
                index: {
                    row.get("agency_id", "") for row in routes
                    if row.get("agency_id") and row.get("route_id") in route_ids_by_component[index]
                }
                for index in range(len(components))
            }
            agencies = absorb(
                "agency.txt", components,
                lambda row, index: row.get("agency_id") in agency_ids_by_component[index]
                or not agency_ids_by_component[index],
            )
            available_agencies = {row.get("agency_id", "") for row in agencies}
            if agency_ids - available_agencies:
                raise ValueError(f"Austrian routes reference missing agencies: {sorted(agency_ids - available_agencies)[:8]}")

            stop_time_count = absorb(
                "stop_times.txt", components,
                lambda row, index: row.get("trip_id") in selected_trip_ids_by_component[index], collect=False,
            )
            if trip_ids and not stop_time_count:
                raise ValueError("Austrian active trips have no stop_times")
            referenced_stops = set()
            stop_times = (
                json.loads(payload) for (payload,) in connection.execute(
                    "SELECT payload FROM records WHERE table_name='stop_times.txt' ORDER BY record_key",
                )
            )
            for row in stop_times:
                referenced_stops.add(row.get("stop_id", ""))
            if referenced_stops - stop_ids:
                raise ValueError(f"Austrian stop_times reference missing stops: {sorted(referenced_stops - stop_ids)[:8]}")
            if len(stop_ids) != len(all_stops):
                raise ValueError("Austrian stops contain duplicate or empty IDs")

            transfers = absorb(
                "transfers.txt", components,
                lambda row, _index: row.get("from_stop_id") in stop_ids and row.get("to_stop_id") in stop_ids
                and (not row.get("from_route_id") or row.get("from_route_id") in route_ids)
                and (not row.get("to_route_id") or row.get("to_route_id") in route_ids)
                and (not row.get("from_trip_id") or row.get("from_trip_id") in trip_ids)
                and (not row.get("to_trip_id") or row.get("to_trip_id") in trip_ids),
            )
            pathways = absorb(
                "pathways.txt", components,
                lambda row, _index: row.get("from_stop_id") in stop_ids and row.get("to_stop_id") in stop_ids,
            )

            selected = {
                "agency.txt": agencies, "stops.txt": all_stops, "routes.txt": routes,
                "trips.txt": trips,
                "calendar.txt": [json.loads(payload) for (payload,) in connection.execute(
                    "SELECT payload FROM records WHERE table_name='calendar.txt' ORDER BY record_key",
                )],
                "calendar_dates.txt": [json.loads(payload) for (payload,) in connection.execute(
                    "SELECT payload FROM records WHERE table_name='calendar_dates.txt' ORDER BY record_key",
                )],
                "stop_times.txt": (
                    json.loads(payload) for (payload,) in connection.execute(
                        "SELECT payload FROM records WHERE table_name='stop_times.txt' ORDER BY record_key",
                    )
                ), "transfers.txt": transfers, "pathways.txt": pathways,
            }
            with zipfile.ZipFile(candidate, "w", compression=zipfile.ZIP_DEFLATED, allowZip64=True) as archive:
                for table in IMPORT_TABLES:
                    fields = headers.get(table, [])
                    if table in {"stops.txt", "routes.txt", "trips.txt", "stop_times.txt"} and not fields:
                        raise ValueError(f"Austrian component set is missing required table {table}")
                    if not fields:
                        continue
                    member = zipfile.ZipInfo(table, date_time=(1980, 1, 1, 0, 0, 0))
                    member.compress_type = zipfile.ZIP_DEFLATED
                    with archive.open(member, "w") as raw, io.TextIOWrapper(raw, encoding="utf-8", newline="") as text:
                        writer = csv.DictWriter(text, fieldnames=fields, extrasaction="ignore", lineterminator="\n")
                        writer.writeheader()
                        writer.writerows(selected[table])
            if len(evidence["serviceDates"]) + len(evidence["noServiceDates"]) != (end - service_start).days + 1:
                raise ValueError("Austrian service-date evidence is incomplete")
        finally:
            connection.close()
        os.replace(candidate, output)
    finally:
        import shutil

        shutil.rmtree(temporary_root)
    return evidence | {
        "requestedWindow": {"validFrom": start.isoformat(), "validThrough": end.isoformat()},
        "serviceWindowStart": service_start.isoformat(),
        "maximumStopTimeDayOffset": maximum_offset,
        "selectedServiceCount": len(selected_services),
        "selectedTripCount": len(trip_ids),
        "selectedStopTimeCount": stop_time_count,
        "componentCount": len(components),
    }
