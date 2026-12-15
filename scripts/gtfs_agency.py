"""Read-only agency scoping for multi-agency GTFS archives."""

from __future__ import annotations

import csv
import io
import os
import tempfile
import zipfile
from pathlib import Path

try:
    from .gtfs_csv import normalized_dict_reader
except ImportError:
    from gtfs_csv import normalized_dict_reader


_FILTERED_TABLES = {
    "agency.txt",
    "routes.txt",
    "trips.txt",
    "stops.txt",
    "stop_times.txt",
    "calendar.txt",
    "calendar_dates.txt",
    "frequencies.txt",
    "transfers.txt",
    "pathways.txt",
    "shapes.txt",
    "fare_rules.txt",
}


def _rows(archive: zipfile.ZipFile, name: str) -> list[dict[str, str]]:
    if name not in archive.namelist():
        return []
    with archive.open(name) as source:
        text = io.TextIOWrapper(source, encoding="utf-8-sig")
        return list(normalized_dict_reader(text))


def _write_rows(archive: zipfile.ZipFile, name: str, rows: list[dict[str, str]]) -> bytes:
    if not rows:
        return b""
    output = io.StringIO(newline="")
    writer = csv.DictWriter(output, fieldnames=list(rows[0]), lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    return output.getvalue().encode("utf-8")


class AgencyScopedArchive:
    """ZipFile-compatible filtered archive that owns its temporary file."""

    def __init__(self, original: zipfile.ZipFile, agency_id: str) -> None:
        self._original = original
        self._temporary_path: Path | None = None
        self._archive = self._build(agency_id)

    def _build(self, agency_id: str) -> zipfile.ZipFile:
        agency_rows = _rows(self._original, "agency.txt")
        route_rows = _rows(self._original, "routes.txt")
        if not agency_rows or not route_rows:
            raise ValueError("Agency filtering requires agency.txt and routes.txt")
        selected_routes = {
            str(row.get("route_id", "")).strip()
            for row in route_rows
            if str(row.get("agency_id", "")).strip() == agency_id
            and str(row.get("route_id", "")).strip()
        }
        if not selected_routes:
            raise ValueError(f"GTFS agency_id {agency_id!r} has no routes")

        trip_rows = [
            row for row in _rows(self._original, "trips.txt")
            if str(row.get("route_id", "")).strip() in selected_routes
        ]
        selected_trips = {
            str(row.get("trip_id", "")).strip()
            for row in trip_rows
            if str(row.get("trip_id", "")).strip()
        }
        stop_time_rows = [
            row for row in _rows(self._original, "stop_times.txt")
            if str(row.get("trip_id", "")).strip() in selected_trips
        ]
        selected_stops = {
            str(row.get("stop_id", "")).strip()
            for row in stop_time_rows
            if str(row.get("stop_id", "")).strip()
        }
        all_stop_rows = _rows(self._original, "stops.txt")
        stop_by_id = {
            str(row.get("stop_id", "")).strip(): row
            for row in all_stop_rows
            if str(row.get("stop_id", "")).strip()
        }
        pending = list(selected_stops)
        while pending:
            stop_id = pending.pop()
            parent_id = str(stop_by_id.get(stop_id, {}).get("parent_station", "")).strip()
            if parent_id and parent_id not in selected_stops:
                selected_stops.add(parent_id)
                pending.append(parent_id)
        selected_services = {
            str(row.get("service_id", "")).strip()
            for row in trip_rows
            if str(row.get("service_id", "")).strip()
        }
        selected_shapes = {
            str(row.get("shape_id", "")).strip()
            for row in trip_rows
            if str(row.get("shape_id", "")).strip()
        }
        selected_agency = [
            row for row in agency_rows
            if str(row.get("agency_id", "")).strip() == agency_id
        ]

        def filter_rows(name: str, rows: list[dict[str, str]]) -> list[dict[str, str]]:
            if name == "agency.txt":
                return selected_agency
            if name == "routes.txt":
                return [row for row in rows if row.get("route_id", "").strip() in selected_routes]
            if name == "trips.txt":
                return [row for row in rows if row.get("trip_id", "").strip() in selected_trips]
            if name == "stops.txt":
                return [row for row in rows if row.get("stop_id", "").strip() in selected_stops]
            if name == "stop_times.txt":
                return [row for row in rows if row.get("trip_id", "").strip() in selected_trips]
            if name in {"calendar.txt", "calendar_dates.txt"}:
                return [row for row in rows if row.get("service_id", "").strip() in selected_services]
            if name == "frequencies.txt":
                return [row for row in rows if row.get("trip_id", "").strip() in selected_trips]
            if name == "transfers.txt":
                return [row for row in rows if row.get("from_stop_id", "").strip() in selected_stops and row.get("to_stop_id", "").strip() in selected_stops]
            if name == "pathways.txt":
                return [row for row in rows if row.get("from_stop_id", "").strip() in selected_stops and row.get("to_stop_id", "").strip() in selected_stops]
            if name == "shapes.txt":
                return [row for row in rows if row.get("shape_id", "").strip() in selected_shapes]
            if name == "fare_rules.txt":
                return [row for row in rows if row.get("route_id", "").strip() in selected_routes]
            return rows

        fd, path = tempfile.mkstemp(prefix="haltewecker-agency-", suffix=".zip")
        os.close(fd)
        self._temporary_path = Path(path)
        with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_DEFLATED) as output:
            for name in self._original.namelist():
                basename = Path(name).name
                if basename in _FILTERED_TABLES:
                    rows = filter_rows(basename, _rows(self._original, name))
                    if rows:
                        output.writestr(name, _write_rows(output, basename, rows))
                else:
                    output.writestr(name, self._original.read(name))
        return zipfile.ZipFile(path)

    def namelist(self) -> list[str]:
        return self._archive.namelist()

    def open(self, name: str):
        return self._archive.open(name)

    def close(self) -> None:
        self._archive.close()
        self._original.close()
        if self._temporary_path is not None:
            self._temporary_path.unlink(missing_ok=True)
            self._temporary_path = None


def agency_scoped_archive(archive: zipfile.ZipFile, agency_id: object | None):
    value = str(agency_id or "").strip()
    return AgencyScopedArchive(archive, value) if value else archive


def _stream_rows(archive, name):
    with archive.open(name) as raw, io.TextIOWrapper(raw, encoding="utf-8-sig", newline="") as text:
        yield from normalized_dict_reader(text)


class RouteScopedArchive:
    """Filter a shared feed by route type and optionally use its public stop codes."""

    def __init__(self, original, route_types, stop_id_from_code=False, omit_non_revenue=False):
        self._original = original
        self._file = None
        self._archive = None
        try:
            self._archive = self._build(set(route_types), stop_id_from_code, omit_non_revenue)
        except BaseException:
            self.close()
            raise

    def _build(self, route_types, stop_id_from_code, omit_non_revenue):
        archive = self._original
        names = set(archive.namelist())
        supported = _FILTERED_TABLES | {"fare_attributes.txt", "feed_info.txt"}
        if not route_types or not route_types <= {"0", "1", "2", "3", "4", "5", "6", "7", "11", "12"}:
            raise ValueError("Invalid GTFS route type selection")
        if names - supported:
            raise ValueError(f"Unsupported route-scoped GTFS tables: {sorted(names - supported)}")
        routes = {r["route_id"] for r in _stream_rows(archive, "routes.txt")
                  if r.get("route_type") in route_types}
        if not routes or "" in routes:
            raise ValueError("Route type selection has no valid routes")
        trips, services, shapes = set(), set(), set()
        non_revenue = set()
        for row in _stream_rows(archive, "trips.txt"):
            if row["route_id"] in routes:
                trip = row["trip_id"]
                if not trip or trip in trips:
                    raise ValueError("Missing or duplicate selected GTFS trip ID")
                trips.add(trip)
                if row.get("trip_headsign", "").strip().casefold() == "not in service":
                    non_revenue.add(trip)
                services.add(row["service_id"])
                if row.get("shape_id"):
                    shapes.add(row["shape_id"])
        if not trips:
            raise ValueError("Route type selection has no trips")
        stops, timed_trips = set(), set()
        for row in _stream_rows(archive, "stop_times.txt"):
            if row["trip_id"] in trips:
                timed_trips.add(row["trip_id"])
                stops.add(row["stop_id"])
        untimed = trips - timed_trips
        if untimed:
            if not omit_non_revenue or untimed - non_revenue:
                raise ValueError(f"Selected trips lack stop times: {sorted(untimed - non_revenue)[:10]}")
            for name in ("frequencies.txt", "transfers.txt"):
                if name in names:
                    for row in _stream_rows(archive, name):
                        if any(row.get(field) in untimed for field in ("trip_id", "from_trip_id", "to_trip_id")):
                            raise ValueError("Non-revenue trip is referenced by another GTFS table")
            trips.difference_update(untimed)
            print(f"[GTFSRouteScope] omittedNonRevenueTrips={sorted(untimed)}", flush=True)
        stop_rows = {}
        stop_codes = {}
        used_codes = set()
        for row in _stream_rows(archive, "stops.txt"):
            stop_id = row["stop_id"]
            if not stop_id or stop_id in stop_rows:
                raise ValueError("Missing or duplicate GTFS stop ID")
            stop_rows[stop_id] = row
            if stop_id_from_code:
                code = row.get("stop_code", "")
                if not code or code in used_codes:
                    raise ValueError("Missing or ambiguous GTFS stop code")
                used_codes.add(code)
                stop_codes[stop_id] = code
        pending = list(stops)
        while pending:
            stop_id = pending.pop()
            if stop_id not in stop_rows:
                raise ValueError(f"Selected trip references unknown stop {stop_id!r}")
            parent = stop_rows[stop_id].get("parent_station", "")
            if parent and parent not in stops:
                stops.add(parent)
                pending.append(parent)

        def mapped(value):
            if not value or not stop_id_from_code:
                return value
            if value not in stop_codes:
                raise ValueError(f"Unknown GTFS stop reference {value!r}")
            return stop_codes[value]

        def selected(name, row):
            if name == "routes.txt":
                return row["route_id"] in routes
            if name == "trips.txt":
                return row["trip_id"] in trips
            if name == "stop_times.txt":
                return row["trip_id"] in trips
            if name == "stops.txt":
                return row["stop_id"] in stops
            if name in {"calendar.txt", "calendar_dates.txt"}:
                return row["service_id"] in services
            if name == "shapes.txt":
                return row["shape_id"] in shapes
            if name == "frequencies.txt":
                return row["trip_id"] in trips
            if name in {"transfers.txt", "pathways.txt"}:
                return (row.get("from_stop_id") in stops and row.get("to_stop_id") in stops
                        and (not row.get("from_trip_id") or row["from_trip_id"] in trips)
                        and (not row.get("to_trip_id") or row["to_trip_id"] in trips)
                        and (not row.get("from_route_id") or row["from_route_id"] in routes)
                        and (not row.get("to_route_id") or row["to_route_id"] in routes))
            if name == "fare_rules.txt":
                return not row.get("route_id") or row["route_id"] in routes
            return True

        # An anonymous file is reclaimed by the OS even if the worker is killed.
        self._file = tempfile.TemporaryFile(prefix="haltewecker-route-scope-", suffix=".zip")
        with zipfile.ZipFile(self._file, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=1) as output:
            for name in sorted(names):
                with archive.open(name) as raw, io.TextIOWrapper(raw, encoding="utf-8-sig", newline="") as text:
                    reader = normalized_dict_reader(text)
                    with output.open(name, "w", force_zip64=True) as binary:
                        with io.TextIOWrapper(binary, encoding="utf-8", newline="") as dest:
                            writer = csv.DictWriter(dest, fieldnames=reader.fieldnames, lineterminator="\n")
                            writer.writeheader()
                            for row in reader:
                                if not selected(name, row):
                                    continue
                                if stop_id_from_code:
                                    for field in ("stop_id", "parent_station", "from_stop_id", "to_stop_id"):
                                        if field in row:
                                            row[field] = mapped(row[field])
                                writer.writerow(row)
        self._file.seek(0)
        return zipfile.ZipFile(self._file)

    def namelist(self):
        return self._archive.namelist()

    def open(self, name):
        return self._archive.open(name)

    def close(self):
        if self._archive is not None:
            self._archive.close()
        self._original.close()
        if self._file is not None:
            self._file.close()
            self._file = None


def source_scoped_archive(archive, source):
    """Apply the same source selection to full and incremental importers."""
    source = source or {}
    route_types = source.get("routeTypes")
    if route_types is not None:
        if source.get("agencyID") or not isinstance(route_types, list) or not all(
                isinstance(value, str) for value in route_types):
            archive.close()
            raise ValueError("Invalid combined GTFS source selection")
        return RouteScopedArchive(archive, route_types, source.get("stopIDFromCode") is True,
                                  source.get("omitUntimedNonRevenueTrips") is True)
    return agency_scoped_archive(archive, source.get("agencyID"))
