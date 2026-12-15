"""Resolve Austrian calendar windows and build bounded provider imports."""

from __future__ import annotations

import csv
import hashlib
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
OPERATOR_ASSIGNMENTS = "haltewecker_trip_operators.txt"
OPERATOR_FIELDS = ("trip_id", "from_date", "through_date", "agency_id", "agency_name")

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


def _columns(path: Path, table: str, fields: tuple[str, ...]) -> Iterator[tuple[str, ...]]:
    """Stream selected columns without allocating a dictionary for each stop time."""
    with zipfile.ZipFile(path) as archive:
        member = _members(archive).get(table)
        if member is None:
            return
        with archive.open(member) as raw, io.TextIOWrapper(raw, encoding="utf-8-sig", newline="") as text:
            reader = csv.reader(text)
            headers = next(reader, [])
            if not headers or len(headers) != len(set(headers)):
                raise ValueError(f"GTFS table has invalid headers: {table}")
            indices = [headers.index(field) if field in headers else -1 for field in fields]
            for row in reader:
                if row:
                    yield tuple(row[index].strip() if 0 <= index < len(row) else "" for index in indices)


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
        for times in _columns(Path(path), "stop_times.txt", ("arrival_time", "departure_time")):
            for value in times:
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


def select_effective_austrian_components(
    paths: Iterable[Path], window_start: date, window_through: date,
) -> tuple[list[Path], int]:
    """Keep only components that supply effective calendar coverage for the window."""
    components = [Path(path) for path in paths]
    if not components or window_through < window_start:
        raise ValueError("Austrian component window or component set is invalid")

    component_offsets = [max_stop_time_day_offset([component]) for component in components]
    maximum_offset = max(component_offsets)
    while True:
        service_start = window_start - timedelta(days=maximum_offset)
        evidence = calendar_window_evidence(components, service_start, window_through)
        selected_by_component = evidence["activeServicesByComponent"]
        selected_indices = {
            int(index)
            for index, selected_dates in selected_by_component.items()
            if selected_dates
        }
        if not selected_indices:
            raise AustrianCalendarCoverageError(
                "Austrian calendar window has no component supplying its dates"
            )

        selected = [component for index, component in enumerate(components) if index in selected_indices]
        selected_offsets = [offset for index, offset in enumerate(component_offsets) if index in selected_indices]
        selected_offset = max(selected_offsets)
        if len(selected) == len(components) and selected_offset == maximum_offset:
            return selected, maximum_offset

        components = selected
        component_offsets = selected_offsets
        maximum_offset = selected_offset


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
    for trip_id, stop_id, sequence in _columns(path, "stop_times.txt", ("trip_id", "stop_id", "stop_sequence")):
        if trip_id not in trips or not stop_id or not sequence:
            continue
        linked += 1
        referenced_stops.add(stop_id)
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


def _merge_annual_identity_row(
    table: str, previous: dict[str, str], incoming: dict[str, str],
) -> tuple[dict[str, str] | None, str, list[str]]:
    changed = sorted(
        field for field in set(previous) | set(incoming)
        if previous.get(field, "") != incoming.get(field, "")
    )
    if table == "stops.txt":
        display_fields = {"stop_name", "stop_desc", "tts_stop_name", "stop_url"}
        tariff_fields = {"zone_id"}
        coordinate_fields = {"stop_lat", "stop_lon"}
        stable_fields = {
            "stop_code", "location_type", "parent_station", "level_id",
            "wheelchair_boarding", "vehicle_type",
        }
        coordinates = (previous.get("stop_lat", ""), previous.get("stop_lon", ""))
        incoming_coordinates = (incoming.get("stop_lat", ""), incoming.get("stop_lon", ""))
        try:
            latitude, longitude = float(coordinates[0]), float(coordinates[1])
            incoming_latitude, incoming_longitude = map(float, incoming_coordinates)
        except (TypeError, ValueError):
            return None, "", changed
        if not (
            -90 <= latitude <= 90 and -180 <= longitude <= 180
            and -90 <= incoming_latitude <= 90 and -180 <= incoming_longitude <= 180
        ):
            return None, "", changed
        parent_enrichment = (
            "parent_station" in changed
            and not previous.get("parent_station", "")
            and bool(incoming.get("parent_station"))
            and incoming.get("location_type", "") in {"0", ""}
            and incoming.get("parent_station") != incoming.get("stop_id")
        )
        platform_enrichment = (
            "platform_code" in changed
            and not previous.get("platform_code", "")
            and bool(incoming.get("platform_code", ""))
        )
        allowed_enrichments = set()
        if parent_enrichment:
            allowed_enrichments.add("parent_station")
        if platform_enrichment:
            allowed_enrichments.add("platform_code")
        stable_changes = set(changed) - allowed_enrichments - coordinate_fields
        if any(field in stable_fields for field in stable_changes):
            return None, "", changed
        if stable_changes <= display_fields | tariff_fields:
            resolved = dict(incoming)
            previous_zone = previous.get("zone_id", "")
            incoming_zone = incoming.get("zone_id", "")
            if previous_zone and incoming_zone and previous_zone != incoming_zone:
                # Fare-zone assignments are not consumed by timetable or geometry importers.
                # Preserve raw component provenance and avoid claiming either value is timeless.
                resolved["zone_id"] = ""
            else:
                resolved["zone_id"] = previous_zone or incoming_zone
            if coordinate_fields & set(changed):
                # The stop ID remains the public identity; use the newer component's valid location.
                # Annual callers provide components in chronological order.
                parts = ["location-update"]
                if parent_enrichment:
                    parts.append("parent-enrichment")
                if platform_enrichment:
                    parts.append("platform-enrichment")
                if stable_changes & display_fields:
                    parts.append("display-metadata")
                if stable_changes & tariff_fields:
                    parts.append("tariff-metadata")
                resolution = "stop-" + "-and-".join(parts)
            elif platform_enrichment:
                parts = ["platform-enrichment"]
                if parent_enrichment:
                    parts.append("parent-enrichment")
                if stable_changes & display_fields:
                    parts.append("display-metadata")
                if stable_changes & tariff_fields:
                    parts.append("tariff-metadata")
                resolution = "stop-" + "-and-".join(parts)
            elif parent_enrichment:
                if stable_changes <= display_fields:
                    resolution = "stop-parent-enrichment-and-display-metadata"
                elif stable_changes <= tariff_fields:
                    resolution = "stop-parent-enrichment-and-tariff-metadata"
                else:
                    resolution = "stop-parent-enrichment-and-display-and-tariff-metadata"
            elif stable_changes <= display_fields:
                resolution = "stop-display-metadata"
            elif stable_changes <= tariff_fields:
                resolution = "stop-tariff-metadata"
            else:
                resolution = "stop-display-and-tariff-metadata"
            return resolved, resolution, changed
    elif table == "routes.txt":
        display_fields = {
            "route_short_name", "route_long_name", "route_desc", "route_url",
            "route_color", "route_text_color", "route_sort_order",
        }
        if set(changed) <= display_fields:
            return incoming, "route-display-metadata", changed
    elif table == "agency.txt":
        display_fields = {"agency_name", "agency_url", "agency_lang", "agency_phone", "agency_email", "agency_fare_url"}
        if set(changed) <= display_fields:
            return incoming, "agency-contact-metadata", changed
    elif table == "trips.txt":
        ignored_fields = {"service_id", "block_id", "_rollover_sources", "_rollover_component"}
        previous_identity = {key: value for key, value in previous.items() if key not in ignored_fields}
        incoming_identity = {key: value for key, value in incoming.items() if key not in ignored_fields}
        if previous_identity == incoming_identity:
            sources = []
            for value in (previous.get("_rollover_sources", ""), incoming.get("_rollover_sources", "")):
                try:
                    decoded = json.loads(value) if value else []
                except (TypeError, json.JSONDecodeError):
                    return None, "", changed
                if not isinstance(decoded, list):
                    return None, "", changed
                sources.extend(decoded)
            unique_sources = {
                (int(source[0]), str(source[1]))
                for source in sources
                if isinstance(source, list) and len(source) == 2
            }
            if not unique_sources:
                return None, "", changed
            trip_id = incoming.get("trip_id", "")
            merged = dict(incoming)
            merged["service_id"] = "__hw_trip_" + hashlib.sha256(trip_id.encode("utf-8")).hexdigest()
            merged["_rollover_sources"] = json.dumps(
                [[index, service_id] for index, service_id in sorted(unique_sources)],
                separators=(",", ":"),
            )
            merged["_rollover_component"] = str(max(index for index, _service_id in unique_sources))
            return merged, "identical-trip-across-components", changed
    elif table == "transfers.txt":
        if set(changed) <= {"service_id"}:
            return incoming, "unused-transfer-service-metadata", changed
    return None, "", changed


def _insert_record(
    connection: sqlite3.Connection,
    table: str,
    row: dict[str, str],
    *,
    component_index: int | None = None,
    identity_resolutions: list[dict[str, object]] | None = None,
) -> None:
    keys = TABLE_KEYS[table]
    is_default_agency = keys == ("agency_id",) and not row.get("agency_id", "")
    required_keys = keys[:2] if table == "transfers.txt" else keys
    if not is_default_agency and any(not row.get(field, "") for field in required_keys):
        return
    if is_default_agency:
        key = ("default-agency",)
    else:
        key = tuple(row.get(field, "") for field in keys)
    encoded_key = json.dumps(key, ensure_ascii=False, separators=(",", ":"))
    payload = json.dumps(row, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    existing = connection.execute(
        "SELECT payload FROM records WHERE table_name=? AND record_key=?", (table, encoded_key),
    ).fetchone()
    if existing is not None:
        if existing[0] != payload:
            previous = json.loads(existing[0])
            merged, resolution, changed_fields = _merge_annual_identity_row(table, previous, row)
            if merged is None:
                raise ValueError(f"Austrian annual components conflict in {table} for identifier {key!r}")
            merged_payload = json.dumps(merged, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
            connection.execute(
                "UPDATE records SET payload=? WHERE table_name=? AND record_key=?",
                (merged_payload, table, encoded_key),
            )
            if identity_resolutions is not None:
                identity_resolutions.append({
                    "table": table,
                    "keyFingerprint": hashlib.sha256(encoded_key.encode("utf-8")).hexdigest()[:16],
                    "resolution": resolution,
                    "changedFields": changed_fields,
                    "componentIndex": component_index,
                })
        return
    connection.execute(
        "INSERT INTO records(table_name, record_key, payload) VALUES (?, ?, ?)",
        (table, encoded_key, payload),
    )


def build_window_scoped_archive(
    paths: Iterable[Path], output: Path, start: date, end: date,
    *, catalog_stop_ids: set[str] | None = None,
    catalog_evidence: dict[str, object] | None = None,
) -> dict[str, object]:
    """Create a deterministic GTFS archive for active trips in a bounded window.

    Annual components must be supplied in chronological order so updated stop
    location metadata comes from the newest verified component.
    """
    components = [Path(path) for path in paths]
    if not components:
        raise ValueError("Austrian component set is empty")
    verified_catalog_stop_ids = {str(stop_id) for stop_id in (catalog_stop_ids or set()) if str(stop_id)}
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
    service_components: dict[str, set[int]] = {}
    raw_service_ids: set[str] = set()
    for component_index, component in enumerate(components):
        for table in ("calendar.txt", "calendar_dates.txt", "trips.txt"):
            for _row_headers, row in _rows(component, table):
                service_id = row.get("service_id", "")
                if service_id:
                    raw_service_ids.add(service_id)
                if table == "trips.txt" and service_id in services_by_component.get(component_index, set()):
                    service_components.setdefault(service_id, set()).add(component_index)
    service_id_map: dict[tuple[int, str], str] = {}
    for service_id, indexes in service_components.items():
        for component_index in indexes:
            output_service_id = service_id
            if len(indexes) > 1:
                digest = hashlib.sha256(service_id.encode("utf-8")).hexdigest()
                output_service_id = f"__hw_component_{component_index}_{digest}"
                if output_service_id in raw_service_ids:
                    raise ValueError("Austrian generated service identifier collides with an upstream identifier")
            service_id_map[(component_index, service_id)] = output_service_id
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
            identity_resolutions: list[dict[str, object]] = []

            def absorb(table: str, paths_to_read: Iterable[Path], predicate=None, *, collect=True):
                for component_index, component in enumerate(paths_to_read):
                    for row_headers, row in _rows(component, table):
                        merged_headers = headers.setdefault(table, [])
                        for field in row_headers:
                            if field not in merged_headers:
                                merged_headers.append(field)
                        if predicate is None or predicate(row, component_index):
                            _insert_record(
                                connection, table, row, component_index=component_index,
                                identity_resolutions=identity_resolutions,
                            )
                connection.commit()
                cursor = connection.execute(
                    "SELECT payload FROM records WHERE table_name=? ORDER BY record_key", (table,),
                )
                if collect:
                    return [json.loads(payload) for (payload,) in cursor]
                return connection.execute(
                    "SELECT COUNT(*) FROM records WHERE table_name=?", (table,),
                ).fetchone()[0]

            for table in ("calendar.txt", "calendar_dates.txt"):
                for component in components:
                    for field in _headers(component, table):
                        merged_headers = headers.setdefault(table, [])
                        if field not in merged_headers:
                            merged_headers.append(field)

            selected_trip_ids_by_component: dict[int, set[str]] = {
                index: set() for index in range(len(components))
            }

            def select_trips(row, component_index):
                raw_service_id = row.get("service_id", "")
                if raw_service_id not in services_by_component.get(component_index, set()):
                    return False
                trip_id = row.get("trip_id", "")
                if trip_id:
                    selected_trip_ids_by_component[component_index].add(trip_id)
                row["_rollover_sources"] = json.dumps([[component_index, raw_service_id]], separators=(",", ":"))
                row["_rollover_component"] = str(component_index)
                row["service_id"] = service_id_map[(component_index, raw_service_id)]
                return True

            trips = absorb("trips.txt", components, select_trips)
            trip_ids = {row.get("trip_id", "") for row in trips}
            route_ids = {row.get("route_id", "") for row in trips if row.get("route_id")}
            trip_service_sources: dict[str, set[tuple[int, str]]] = {}
            for row in trips:
                output_service_id = row.get("service_id", "")
                try:
                    sources = json.loads(row.get("_rollover_sources", "[]"))
                except json.JSONDecodeError as error:
                    raise ValueError("Austrian trip has invalid source-service evidence") from error
                normalized_sources = {
                    (int(source[0]), str(source[1]))
                    for source in sources
                    if isinstance(source, list) and len(source) == 2
                }
                if not output_service_id or not normalized_sources:
                    raise ValueError("Austrian selected trip has no service provenance")
                trip_service_sources.setdefault(output_service_id, set()).update(normalized_sources)
            selected_services = set(trip_service_sources)
            generated_trip_services = {
                service_id for service_id in selected_services if service_id.startswith("__hw_trip_")
            }
            if generated_trip_services & raw_service_ids:
                raise ValueError("Austrian generated trip service identifier collides with an upstream identifier")

            active_dates_by_service: dict[str, set[str]] = {service_id: set() for service_id in selected_services}
            active_by_component = evidence["activeServicesByComponent"]
            for output_service_id, sources in trip_service_sources.items():
                for component_index, raw_service_id in sources:
                    component_dates = active_by_component.get(str(component_index), {})
                    for day, active_services in component_dates.items():
                        if raw_service_id in active_services:
                            active_dates_by_service[output_service_id].add(day)
            if any(not dates for dates in active_dates_by_service.values()):
                raise ValueError("Austrian selected trip has no active calendar dates in its source component")
            calendar_rows = []
            calendar_date_rows = []
            for service_id in sorted(selected_services):
                row = {field: "" for field in headers.get("calendar.txt", [])}
                row.update({
                    "service_id": service_id,
                    **{field: "0" for field in WEEKDAYS},
                    "start_date": service_start.strftime("%Y%m%d"),
                    "end_date": end.strftime("%Y%m%d"),
                })
                calendar_rows.append(row)
                calendar_date_rows.extend(
                    {"service_id": service_id, "date": day.replace("-", ""), "exception_type": "1"}
                    for day in sorted(active_dates_by_service[service_id])
                )
            service_mapping = sorted(
                (component_index, raw_service_id, output_service_id)
                for output_service_id, sources in trip_service_sources.items()
                for component_index, raw_service_id in sources
            )
            calendar_resolution = {
                "schemaVersion": 1,
                "strategy": "exact-active-date-materialization",
                "window": {"validFrom": service_start.isoformat(), "validThrough": end.isoformat()},
                "serviceCount": len(selected_services),
                "serviceDateCount": sum(len(days) for days in active_dates_by_service.values()),
                "componentScopedServiceCount": sum(
                    1 for (component_index, raw_service_id), output_service_id in service_id_map.items()
                    if output_service_id != raw_service_id
                ),
                "sharedTripServiceCount": sum(service_id.startswith("__hw_trip_") for service_id in selected_services),
                "mappingSHA256": hashlib.sha256(json.dumps(
                    service_mapping, ensure_ascii=False, separators=(",", ":"),
                ).encode("utf-8")).hexdigest(),
                "serviceMappings": [
                    {
                        "componentIndex": component_index,
                        "sourceServiceID": raw_service_id,
                        "outputServiceID": output_service_id,
                    }
                    for component_index, raw_service_id, output_service_id in service_mapping
                ],
            }

            route_ids_by_component = {
                index: {
                    row.get("route_id", "") for row in trips
                    if row.get("route_id") and row.get("trip_id") in selected_trip_ids_by_component[index]
                }
                for index in range(len(components))
            }
            route_operators = {}
            agency_ids_by_component = {index: set() for index in range(len(components))}

            def select_routes(row, index):
                route_id = row.get("route_id", "")
                if route_id not in route_ids_by_component[index]:
                    return False
                agency_id = row.get("agency_id", "")
                key = (index, route_id)
                if key in route_operators and route_operators[key] != agency_id:
                    raise ValueError(f"Austrian component has multiple operators for route {route_id!r}")
                route_operators[key] = agency_id
                agency_ids_by_component[index].add(agency_id)
                # Compare route identity independently of its operator.
                row["agency_id"] = ""
                return True

            headers["routes.txt"] = ["agency_id"]
            routes = absorb("routes.txt", components, select_routes)
            if set(route_operators) != {
                (index, route_id) for index, ids in route_ids_by_component.items() for route_id in ids
            }:
                raise ValueError("Austrian trips reference missing routes in their component")

            component_agencies = {}

            def select_agencies(row, index):
                agency_id = row.get("agency_id", "")
                if agency_id not in agency_ids_by_component[index]:
                    return False
                key = (index, agency_id)
                if key in component_agencies and component_agencies[key] != row:
                    raise ValueError(f"Austrian component has conflicting agency {agency_id!r}")
                component_agencies[key] = dict(row)
                return True

            agencies = absorb("agency.txt", components, select_agencies)
            agencies_by_id = {row.get("agency_id", ""): row for row in agencies}
            operators_by_route = {}
            for (index, route_id), agency_id in route_operators.items():
                agency = component_agencies.get((index, agency_id))
                if agency_id and agency is None:
                    raise ValueError(f"Austrian route {route_id!r} references a missing agency {agency_id!r}")
                operator = (agency_id, (agency or {}).get("agency_name", ""))
                operators_by_route.setdefault(route_id, set()).add(operator)
            operator_sensitive = set()
            for row in routes:
                route_id = row["route_id"]
                operators = operators_by_route[route_id]
                if len(operators) == 1:
                    agency_id, agency_name = next(iter(operators))
                    if (agencies_by_id.get(agency_id) or {}).get("agency_name", "") == agency_name:
                        row["agency_id"] = agency_id
                        continue
                operator_sensitive.add(route_id)

            operator_assignments = []
            active_days_by_component_service = {}
            if operator_sensitive:
                for index, dates in active_by_component.items():
                    for day, active_services in dates.items():
                        for service_id in active_services:
                            active_days_by_component_service.setdefault((int(index), service_id), []).append(day)
            for trip in trips:
                route_id = trip["route_id"]
                if route_id not in operator_sensitive:
                    continue
                trip_id = trip["trip_id"]
                by_date = {}
                for index, raw_service_id in json.loads(trip["_rollover_sources"]):
                    agency_id = route_operators[(index, route_id)]
                    agency = component_agencies.get((index, agency_id), {})
                    operator = (agency_id, agency.get("agency_name", ""))
                    for day in active_days_by_component_service.get((index, raw_service_id), ()):
                        if day in by_date and by_date[day] != operator:
                            raise ValueError(f"Austrian trip {trip_id!r} has conflicting operators on {day}")
                        by_date[day] = operator
                previous = None
                previous_day = None
                if set(by_date) != active_dates_by_service[trip["service_id"]]:
                    raise ValueError(f"Austrian trip {trip_id!r} has incomplete operator coverage")
                for day, (agency_id, agency_name) in sorted(by_date.items()):
                    current = date.fromisoformat(day)
                    encoded = current.strftime("%Y%m%d")
                    if (previous is not None
                            and previous["agency_id"] == agency_id and previous["agency_name"] == agency_name
                            and current == previous_day + timedelta(days=1)):
                        previous["through_date"] = encoded
                    else:
                        previous = dict(zip(OPERATOR_FIELDS, (trip_id, encoded, encoded, agency_id, agency_name)))
                        operator_assignments.append(previous)
                    previous_day = current

            referenced_stops_by_component: dict[int, set[str]] = {
                index: set() for index in range(len(components))
            }
            catalog_stops_seen: set[str] = set()

            shared_trip_indexes = {}
            for index, ids in selected_trip_ids_by_component.items():
                for trip_id in ids:
                    shared_trip_indexes.setdefault(trip_id, []).append(index)
            shared_trip_indexes = {key: value for key, value in shared_trip_indexes.items() if len(value) > 1}
            shared_trip_sequences = {}

            def select_stop_times(row, component_index):
                if row.get("trip_id") not in selected_trip_ids_by_component[component_index]:
                    return False
                if row.get("stop_id"):
                    referenced_stops_by_component[component_index].add(row["stop_id"])
                trip_id = row["trip_id"]
                if trip_id in shared_trip_indexes:
                    shared_trip_sequences.setdefault((trip_id, component_index), set()).add(row.get("stop_sequence", ""))
                return True

            stop_time_count = absorb("stop_times.txt", components, select_stop_times, collect=False)
            for trip_id, indexes in shared_trip_indexes.items():
                first = shared_trip_sequences.get((trip_id, indexes[0]), set())
                if not first or "" in first or any(
                    shared_trip_sequences.get((trip_id, index), set()) != first for index in indexes[1:]
                ):
                    raise ValueError(f"Austrian annual trip {trip_id!r} has different stop sequences")
            if trip_ids and not stop_time_count:
                raise ValueError("Austrian active trips have no stop_times")
            referenced_stops = set().union(*referenced_stops_by_component.values())
            parent_sources = {}

            def select_stops(row, index):
                stop_id = row.get("stop_id", "")
                is_catalog_stop = stop_id in verified_catalog_stop_ids
                if is_catalog_stop:
                    catalog_stops_seen.add(stop_id)
                if stop_id not in referenced_stops_by_component[index] and not is_catalog_stop:
                    return False
                parent = row.get("parent_station", "")
                if parent:
                    parent_sources.setdefault(stop_id, set()).add((index, parent))
                return True

            all_stops = absorb("stops.txt", components, select_stops)
            missing_catalog_stops = verified_catalog_stop_ids - catalog_stops_seen
            if missing_catalog_stops:
                raise ValueError(
                    "Austrian verified stop catalog references IDs absent from its source components: "
                    + ", ".join(sorted(missing_catalog_stops)[:8])
                )
            enriched = {
                item["keyFingerprint"] for item in identity_resolutions
                if "parent_station" in item.get("changedFields", [])
                and item["resolution"].startswith("stop-parent-enrichment")
            }
            def fingerprint_stop(stop_id):
                encoded = json.dumps((stop_id,), ensure_ascii=False, separators=(",", ":"))
                return hashlib.sha256(encoded.encode("utf-8")).hexdigest()[:16]

            # Stations can be absent from stop_times even when platforms refer to them.
            additional_parents = set().union(*parent_sources.values())
            required_parents = set()
            for stop in all_stops:
                if fingerprint_stop(stop["stop_id"]) not in enriched:
                    continue
                parent_id = stop["parent_station"]
                for index, referenced_parent in parent_sources[stop["stop_id"]]:
                    if referenced_parent != parent_id:
                        raise ValueError(f"Austrian stop {stop['stop_id']!r} has conflicting parents")
                    required_parents.add((index, parent_id))
            parents_seen = set()

            def select_parents(row, index):
                key = (index, row.get("stop_id", ""))
                if key not in additional_parents:
                    return False
                if row.get("location_type") != "1" or row.get("parent_station"):
                    if key in required_parents:
                        raise ValueError(f"Invalid Austrian parent station {key[1]!r}")
                    return False
                if key in parents_seen:
                    raise ValueError(f"Duplicate Austrian parent station {key[1]!r}")
                parents_seen.add(key)
                return True

            if additional_parents:
                all_stops = absorb("stops.txt", components, select_parents)
            if not required_parents <= parents_seen:
                raise ValueError("Austrian parent station enrichment references a missing station")
            stop_ids = {row.get("stop_id", "") for row in all_stops}
            stop_times = (
                json.loads(payload) for (payload,) in connection.execute(
                    "SELECT payload FROM records WHERE table_name='stop_times.txt' ORDER BY record_key",
                )
            )
            for row in stop_times:
                if not row.get("stop_id"):
                    raise ValueError("Austrian active stop_times contain an empty stop_id")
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

            if operator_assignments:
                headers[OPERATOR_ASSIGNMENTS] = list(OPERATOR_FIELDS)
            selected = {
                OPERATOR_ASSIGNMENTS: operator_assignments,
                "agency.txt": agencies, "stops.txt": all_stops, "routes.txt": routes,
                "trips.txt": trips,
                "calendar.txt": calendar_rows,
                "calendar_dates.txt": calendar_date_rows,
                "stop_times.txt": (
                    json.loads(payload) for (payload,) in connection.execute(
                        "SELECT payload FROM records WHERE table_name='stop_times.txt' ORDER BY record_key",
                    )
                ), "transfers.txt": transfers, "pathways.txt": pathways,
            }
            with zipfile.ZipFile(candidate, "w", compression=zipfile.ZIP_DEFLATED, allowZip64=True) as archive:
                for table in (*IMPORT_TABLES, OPERATOR_ASSIGNMENTS):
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
    resolution_summary: dict[str, dict[str, object]] = {}
    for table in sorted({str(item["table"]) for item in identity_resolutions}):
        entries = [item for item in identity_resolutions if item["table"] == table]
        field_counts: dict[str, int] = {}
        resolution_counts: dict[str, int] = {}
        for item in entries:
            resolution = str(item["resolution"])
            resolution_counts[resolution] = resolution_counts.get(resolution, 0) + 1
            for field in item["changedFields"]:
                field_counts[field] = field_counts.get(field, 0) + 1
        resolution_summary[table] = {
            "count": len(entries),
            "fieldChanges": dict(sorted(field_counts.items())),
            "byResolution": dict(sorted(resolution_counts.items())),
            "samples": entries[:5],
        }
    identity_resolution = {
        "schemaVersion": 1,
        "resolvedConflictCount": len(identity_resolutions),
        "byTable": resolution_summary,
        "evidenceSHA256": hashlib.sha256(json.dumps(
            sorted(identity_resolutions, key=lambda item: (str(item["table"]), str(item["keyFingerprint"]))),
            ensure_ascii=False, sort_keys=True, separators=(",", ":"),
        ).encode("utf-8")).hexdigest(),
    }
    return evidence | {
        "requestedWindow": {"validFrom": start.isoformat(), "validThrough": end.isoformat()},
        "serviceWindowStart": service_start.isoformat(),
        "maximumStopTimeDayOffset": maximum_offset,
        "selectedServiceCount": len(selected_services),
        "selectedTripCount": len(trip_ids),
        "selectedStopTimeCount": stop_time_count,
        "componentCount": len(components),
        "calendarResolution": calendar_resolution,
        "identityResolution": identity_resolution,
        "operatorAssignments": {
            "routes": len(operator_sensitive), "intervals": len(operator_assignments),
        },
        "stopCatalog": {
            **(catalog_evidence or {}),
            "selectedStopCount": len(verified_catalog_stop_ids),
            "selectedStopIDsSHA256": hashlib.sha256(json.dumps(
                sorted(verified_catalog_stop_ids), ensure_ascii=False, separators=(",", ":"),
            ).encode("utf-8")).hexdigest(),
        },
    }
