"""Read-only evidence for independently published RouteRecall GTFS geometry."""

from __future__ import annotations

import argparse
import csv
import hashlib
import heapq
import io
import json
import math
import os
import re
import sqlite3
import tempfile
import zipfile
from collections import Counter
from contextlib import ExitStack, closing
from pathlib import Path
from urllib.parse import quote, urlencode

from scripts.artifact_provenance import file_artifact_provenance
from scripts.disk_budget import (
    GIB, MAX_INCREMENTAL_ADDITIONAL_BYTES, MINIMUM_FREE_GIB, current_operation,
    free_bytes, guard_threshold_bytes, operation_context,
)
from scripts.incremental_workspace import workspace

GEOMETRY_EVIDENCE_SCHEMA_VERSION = 2
INDEX_SCHEMA_VERSIONS = {"1", "2"}
FINGERPRINT_CHUNK_ROWS = 100_000
MAX_LAST_WINS_KEYS = 100_000
MAX_TEMPORARY_BYTES = MAX_INCREMENTAL_ADDITIONAL_BYTES
MINIMUM_FREE_BYTES = MINIMUM_FREE_GIB * GIB
GEOMETRY_TABLE_COLUMNS = {
    "agency.txt": ("agency_id", "agency_name"),
    "routes.txt": ("route_id", "agency_id", "route_short_name", "route_long_name", "route_type"),
    "stops.txt": (
        "stop_id", "stop_name", "stop_lat", "stop_lon", "location_type", "parent_station", "platform_code",
    ),
    "trips.txt": ("route_id", "direction_id", "trip_headsign", "shape_id"),
    "stop_times.txt": ("stop_sequence", "stop_id"),
    "shapes.txt": ("shape_id", "shape_pt_lat", "shape_pt_lon", "shape_pt_sequence"),
}
RUNTIME_TABLE_COLUMNS = {
    "trips.txt": ("trip_id", "service_id"),
    "calendar.txt": (
        "service_id", "monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday",
        "start_date", "end_date",
    ),
    "calendar_dates.txt": ("service_id", "date", "exception_type"),
    "feed_info.txt": ("feed_version", "feed_start_date", "feed_end_date"),
}
SCHEDULE_TABLE_COLUMNS = {
    "stop_times.txt": ("trip_id", "stop_sequence", "arrival_time", "departure_time"),
}
MAPPING_TABLE_COLUMNS = {
    "trips.txt": ("trip_id", "route_id", "direction_id", "trip_headsign", "shape_id"),
    "stop_times.txt": ("trip_id", "stop_sequence", "stop_id"),
}
KNOWN_PROVIDER_CONFIG_FIELDS = frozenset({
    "providerID", "enabled", "priority", "sourceURL", "regions", "coverageDescription",
    "coverageBounds", "licenseID", "attribution", "updatePolicy",
    "learningGeometryDefaults", "confirmedTerminalComplexes", "busRouteTypes",
    "maximumStopDistanceMeters", "maximumTerminalDistanceMeters", "coordinateScale",
})
IMPORTER_PROFILE_FIELDS = frozenset({
    "busRouteTypes", "maximumStopDistanceMeters", "maximumTerminalDistanceMeters", "coordinateScale",
})


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _json_sha256(value: object) -> str:
    return hashlib.sha256(json.dumps(
        value, ensure_ascii=False, sort_keys=True, separators=(",", ":"),
    ).encode("utf-8")).hexdigest()


def _normalize_gtfs_date(value: object) -> str:
    raw = str(value or "").strip()
    return raw if len(raw) == 8 and raw.isdigit() else ""


def file_identity(path: Path) -> tuple[Path, int, int, int, int, int]:
    resolved = path.resolve(strict=True)
    stat = resolved.stat()
    return resolved, stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns


def member(archive: zipfile.ZipFile, table: str) -> zipfile.ZipInfo:
    matches = [
        item for item in archive.infolist()
        if not item.is_dir() and Path(item.filename).as_posix() == table
    ]
    if len(matches) != 1:
        raise ValueError(f"{table} must identify exactly one root GTFS member")
    return matches[0]


def member_hash(archive: zipfile.ZipFile, table: str) -> str:
    with archive.open(member(archive, table)) as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


class _HashingReader(io.RawIOBase):
    """Hash decompressed member bytes while a CSV parser consumes the stream."""

    def __init__(self, source, digest) -> None:
        self.source = source
        self.digest = digest

    def readable(self) -> bool:
        return True

    def readinto(self, buffer) -> int:
        chunk = self.source.read(len(buffer))
        if not chunk:
            return 0
        self.digest.update(chunk)
        buffer[:len(chunk)] = chunk
        return len(chunk)

    def close(self) -> None:
        if not self.closed:
            self.source.close()
        super().close()


class _ProjectionAccumulator:
    """Build stable multiset digests and verify unique keys with bounded memory."""

    def __init__(self, table: str, name: str, columns: tuple[str, ...], root: Path, metrics: dict) -> None:
        self.table = table
        self.name = name
        self.columns = columns
        self.root = root
        self.metrics = metrics
        self.buffer: list[bytes] = []
        self.chunks: list[Path] = []
        self.unique_buffer: list[bytes] = []
        self.unique_chunks: list[Path] = []
        self.row_count = 0
        self.prefix = hashlib.sha256(f"{table}/{name}".encode()).hexdigest()[:20]

    def add(self, values: tuple[object, ...], unique_key: tuple[str, ...] | None = None) -> None:
        if unique_key is not None:
            self.unique_buffer.append(json.dumps(
                unique_key, ensure_ascii=False, separators=(",", ":"),
            ).encode("utf-8"))
            if len(self.unique_buffer) >= FINGERPRINT_CHUNK_ROWS:
                self._flush_unique_keys()
        payload = json.dumps(values, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        self.buffer.append(hashlib.sha256(payload).digest())
        self.row_count += 1
        if len(self.buffer) >= FINGERPRINT_CHUNK_ROWS:
            self._flush()

    def _flush(self) -> None:
        if not self.buffer:
            return
        size = len(self.buffer) * 32
        _check_temporary_budget(self.root, self.metrics, size)
        self.buffer.sort()
        chunk = self.root / f"{self.prefix}-{len(self.chunks)}.bin"
        with chunk.open("xb") as output:
            output.writelines(self.buffer)
        self.chunks.append(chunk)
        self.buffer.clear()

    def _flush_unique_keys(self) -> None:
        if not self.unique_buffer:
            return
        size = sum(8 + len(value) for value in self.unique_buffer)
        _check_temporary_budget(self.root, self.metrics, size)
        self.unique_buffer.sort()
        chunk = self.root / f"{self.prefix}-keys-{len(self.unique_chunks)}.bin"
        with chunk.open("xb") as output:
            for value in self.unique_buffer:
                output.write(len(value).to_bytes(8, "big"))
                output.write(value)
        self.unique_chunks.append(chunk)
        self.unique_buffer.clear()

    def _assert_unique_keys(self) -> None:
        self._flush_unique_keys()
        previous: bytes | None = None
        for value in heapq.merge(*(_iter_unique_key_chunk(path) for path in self.unique_chunks)):
            if previous is not None and value == previous:
                raise ValueError(f"{self.table} contains an order-sensitive duplicate key")
            previous = value

    def finish(self) -> dict:
        self._flush()
        digest = hashlib.sha256(json.dumps({
            "schemaVersion": GEOMETRY_EVIDENCE_SCHEMA_VERSION,
            "table": self.table,
            "columns": self.columns,
            "rows": self.row_count,
        }, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8"))
        for row_digest in heapq.merge(*(_iter_digest_chunks(path) for path in self.chunks)):
            digest.update(row_digest)
        for chunk in self.chunks:
            self.metrics["temporaryBytes"] -= chunk.stat().st_size
            chunk.unlink(missing_ok=True)
        try:
            self._assert_unique_keys()
        finally:
            for chunk in self.unique_chunks:
                if chunk.exists():
                    self.metrics["temporaryBytes"] -= chunk.stat().st_size
                    chunk.unlink(missing_ok=True)
        return {"sha256": digest.hexdigest(), "rowCount": self.row_count}


def _iter_unique_key_chunk(path: Path):
    with path.open("rb") as source:
        while True:
            size_bytes = source.read(8)
            if not size_bytes:
                return
            if len(size_bytes) != 8:
                raise ValueError("geometry fingerprint unique-key chunk is truncated")
            size = int.from_bytes(size_bytes, "big")
            value = source.read(size)
            if len(value) != size:
                raise ValueError("geometry fingerprint unique-key record is truncated")
            yield value


def _fingerprint_member_projections(
    archive: zipfile.ZipFile,
    table: str,
    projections: dict[str, dict],
    temporary_root: Path,
    *,
    required: bool,
    metrics: dict,
    on_row=None,
) -> dict:
    """Scan one member and model reviewed importer-level last-row-wins tables."""
    try:
        info = member(archive, table)
    except ValueError:
        if required:
            raise
        return {
            name: {
                "sha256": _json_sha256({"table": table, "columns": spec["columns"], "rows": 0}),
                "rowCount": 0,
            }
            for name, spec in projections.items()
        } | {"rawSHA256": None}

    accumulators = {
        name: _ProjectionAccumulator(table, name, tuple(spec["columns"]), temporary_root, metrics)
        for name, spec in projections.items()
        if spec.get("lastWinsUniqueKey") is None
    }
    last_wins_rows: dict[str, dict[str, tuple[object, ...]]] = {
        name: {} for name, spec in projections.items()
        if spec.get("lastWinsUniqueKey") is not None
    }
    last_wins_row_counts = {name: 0 for name in last_wins_rows}
    raw_digest = hashlib.sha256()
    with archive.open(info) as binary:
        raw = _HashingReader(binary, raw_digest)
        with io.TextIOWrapper(io.BufferedReader(raw), encoding="utf-8-sig", newline="") as text:
            reader = csv.DictReader(text)
            fields = set(reader.fieldnames or ())
            required_fields = set().union(*(
                set(spec.get("requiredColumns", spec["columns"])) for spec in projections.values()
            ))
            if not required_fields <= fields:
                raise ValueError(f"{table} lacks importer dependency columns")
            for row in reader:
                if on_row is not None:
                    on_row(row)
                for name, spec in projections.items():
                    selector = spec.get("selector")
                    if selector is not None and not selector(row):
                        continue
                    normalize = spec.get("normalize")
                    values = normalize(row) if normalize is not None else tuple(
                        row.get(column).strip() if isinstance(row.get(column), str) else None
                        for column in spec["columns"]
                    )
                    last_wins_key_builder = spec.get("lastWinsUniqueKey")
                    if last_wins_key_builder is not None:
                        key = str(last_wins_key_builder(row) or "").strip()
                        if not key:
                            raise ValueError(f"{table} contains an empty importer key")
                        target = last_wins_rows[name]
                        if key not in target and len(target) >= MAX_LAST_WINS_KEYS:
                            raise ValueError(f"{table} exceeds the bounded last-wins key limit")
                        target[key] = tuple(values)
                        last_wins_row_counts[name] += 1
                    else:
                        key_builder = spec.get("uniqueKey")
                        unique_key = key_builder(row) if key_builder is not None else None
                        accumulators[name].add(tuple(values), unique_key)

    result = {name: accumulator.finish() for name, accumulator in accumulators.items()}
    for name, rows in last_wins_rows.items():
        duplicate_row_count = last_wins_row_counts[name] - len(rows)
        digest = hashlib.sha256(json.dumps({
            "schemaVersion": GEOMETRY_EVIDENCE_SCHEMA_VERSION,
            "table": table,
            "projection": name,
            "columns": tuple(projections[name]["columns"]),
            "rows": len(rows),
            "duplicateRows": duplicate_row_count,
            "duplicateResolution": "last-row-wins",
        }, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8"))
        for key in sorted(rows):
            payload = json.dumps((key, rows[key]), ensure_ascii=False, separators=(",", ":")).encode("utf-8")
            digest.update(hashlib.sha256(payload).digest())
        result[name] = {
            "sha256": digest.hexdigest(),
            "rowCount": len(rows),
            "duplicateRowCount": duplicate_row_count,
        }
    result["rawSHA256"] = raw_digest.hexdigest()
    return result


def _check_temporary_budget(root: Path, metrics: dict | None, requested: int) -> None:
    written = metrics.get("temporaryBytes", 0) if metrics is not None else 0
    if written + requested > MAX_TEMPORARY_BYTES:
        raise ValueError("geometry fingerprint temporary disk budget exceeds 70 GiB")
    available = free_bytes(root)
    session = current_operation()
    if session is not None:
        session.observe(available)
        projected = session.peak_additional_bytes + requested
        if projected > session.effective_budget:
            raise ValueError("geometry fingerprint exceeds the shared incremental disk budget")
        reserve = session.runtime_stop_threshold
    else:
        reserve = guard_threshold_bytes(MINIMUM_FREE_GIB)
    if available - requested < reserve:
        raise ValueError("geometry fingerprint would cross the 25 GiB free-space reserve")
    if metrics is not None:
        metrics["temporaryBytes"] = written + requested
        metrics["peakTemporaryBytes"] = max(metrics.get("peakTemporaryBytes", 0), metrics["temporaryBytes"])


def _iter_digest_chunks(path: Path):
    with path.open("rb") as source:
        while value := source.read(32):
            if len(value) != 32:
                raise ValueError("geometry fingerprint chunk is truncated")
            yield value


def _geometry_fingerprints(
    archive_path: Path,
    *,
    provider_config: dict,
    importer_fingerprint: str,
    temporary_root: Path | None = None,
) -> dict:
    """Fingerprint actual RouteRecall importer inputs and runtime selection separately."""
    if not re.fullmatch(r"[a-f0-9]{64}", importer_fingerprint):
        raise ValueError("an exact RouteRecall importer fingerprint is required")
    if not isinstance(provider_config, dict) or not provider_config.get("providerID"):
        raise ValueError("geometry provider configuration is required")
    unknown_config = set(provider_config) - KNOWN_PROVIDER_CONFIG_FIELDS
    if unknown_config:
        raise ValueError("unverified RouteRecall geometry configuration fields: "
                         + ", ".join(sorted(unknown_config)))
    bus_types = provider_config.get("busRouteTypes", [3])
    if not isinstance(bus_types, list) or any(type(value) is not int for value in bus_types):
        raise ValueError("busRouteTypes must be an integer array")

    geometry_profile = {
        "providerID": provider_config["providerID"],
        "busRouteTypes": sorted(set(bus_types)),
        "busRouteTypeRange": [700, 799],
        "maximumStopDistanceMeters": provider_config.get("maximumStopDistanceMeters", 150.0),
        "maximumTerminalDistanceMeters": provider_config.get("maximumTerminalDistanceMeters", 250.0),
        "coordinateScale": provider_config.get("coordinateScale", 1_000_000),
        "routeRecallImporterFingerprint": importer_fingerprint,
    }
    runtime_profile = {
        key: provider_config.get(key)
        for key in (
            "providerID", "enabled", "priority", "sourceURL", "regions", "coverageBounds",
            "licenseID", "attribution", "learningGeometryDefaults", "confirmedTerminalComplexes",
        )
    }

    parent = Path(temporary_root) if temporary_root is not None else Path(tempfile.gettempdir())
    if not parent.is_dir():
        raise ValueError("temporary root must already exist")
    stack = ExitStack()
    root, _lease = stack.enter_context(workspace(parent, "haltewecker-geometry-fingerprint-"))
    metrics = {"temporaryBytes": 0, "peakTemporaryBytes": 0}
    try:
        with zipfile.ZipFile(archive_path) as source:
            names = [item.filename for item in source.infolist() if not item.is_dir()]
            dependency_tables = set(GEOMETRY_TABLE_COLUMNS) | set(RUNTIME_TABLE_COLUMNS) | set(SCHEDULE_TABLE_COLUMNS)
            duplicates = sorted(name for name, count in Counter(names).items() if count > 1)
            nested = any(Path(name).name in dependency_tables and name != Path(name).name for name in names)
            if duplicates or nested:
                raise ValueError("nested or duplicate importer table members are unsupported")

            selected_route_ids: set[str] = set()
            route_types = set(bus_types)

            def imported_route(row: dict) -> bool:
                route_id = (row.get("route_id") or "").strip()
                try:
                    route_type = int((row.get("route_type") or "").strip())
                except ValueError:
                    return False
                included = bool(route_id and (route_type in route_types or 700 <= route_type <= 799))
                if included:
                    selected_route_ids.add(route_id)
                return included

            routes = _fingerprint_member_projections(
                source,
                "routes.txt",
                {
                    "importedRoutes": {
                        "columns": ("route_id", "agency_id", "route_short_name", "route_long_name", "route_type"),
                        "requiredColumns": ("route_id", "route_type"),
                        "selector": imported_route,
                        "lastWinsUniqueKey": lambda row: (row.get("route_id") or "").strip(),
                        "normalize": lambda row: (
                            (row.get("route_id") or "").strip(),
                            (row.get("agency_id") or "").strip() or None,
                            (row.get("route_short_name") or "").strip(),
                            (row.get("route_long_name") or "").strip() or None,
                            int((row.get("route_type") or "").strip()),
                        ),
                    },
                },
                root,
                required=True,
                metrics=metrics,
            )

            selected_trip_ids: set[str] = set()
            selected_shape_ids: set[str] = set()

            def imported_trip(row: dict) -> bool:
                trip_id = (row.get("trip_id") or "").strip()
                route_id = (row.get("route_id") or "").strip()
                service_id = (row.get("service_id") or "").strip()
                included = bool(trip_id and service_id and route_id in selected_route_ids)
                if included:
                    selected_trip_ids.add(trip_id)
                    shape_id = (row.get("shape_id") or "").strip()
                    if shape_id:
                        selected_shape_ids.add(shape_id)
                return included

            def trip_geometry_values(row: dict) -> tuple[object, ...]:
                return (
                    (row.get("route_id") or "").strip(),
                    (row.get("direction_id") or "").strip() or None,
                    (row.get("trip_headsign") or "").strip() or None,
                    (row.get("shape_id") or "").strip() or None,
                )

            trip_common = {
                "requiredColumns": ("trip_id", "route_id", "service_id"),
                "selector": imported_trip,
            }
            trips = _fingerprint_member_projections(
                source,
                "trips.txt",
                {
                    "geometryTrips": trip_common | {
                        "columns": ("route_id", "direction_id", "trip_headsign", "shape_id"),
                        "uniqueKey": lambda row: ((row.get("trip_id") or "").strip(),),
                        "normalize": trip_geometry_values,
                    },
                    "patternMapping": trip_common | {
                        "columns": ("trip_id", "route_id", "direction_id", "trip_headsign", "shape_id"),
                        "normalize": lambda row: ((row.get("trip_id") or "").strip(), *trip_geometry_values(row)),
                    },
                    "serviceMapping": trip_common | {
                        "columns": ("trip_id", "service_id"),
                        "normalize": lambda row: (
                            (row.get("trip_id") or "").strip(), (row.get("service_id") or "").strip(),
                        ),
                    },
                },
                root,
                required=True,
                metrics=metrics,
            )

            def imported_stop_time(row: dict) -> bool:
                if (row.get("trip_id") or "").strip() not in selected_trip_ids:
                    return False
                if not (row.get("stop_id") or "").strip():
                    return False
                try:
                    int(row.get("stop_sequence") or "")
                except ValueError:
                    return False
                return True

            def stop_sequence(row: dict) -> int:
                return int(row.get("stop_sequence") or "")

            stop_times = _fingerprint_member_projections(
                source,
                "stop_times.txt",
                {
                    "orderedStops": {
                        "columns": ("stop_sequence", "stop_id"),
                        "requiredColumns": ("trip_id", "stop_id", "stop_sequence"),
                        "selector": imported_stop_time,
                        "uniqueKey": lambda row: (
                            (row.get("trip_id") or "").strip(), str(stop_sequence(row)),
                        ),
                        "normalize": lambda row: (stop_sequence(row), (row.get("stop_id") or "").strip()),
                    },
                    "tripStopMapping": {
                        "columns": ("trip_id", "stop_sequence", "stop_id"),
                        "requiredColumns": ("trip_id", "stop_id", "stop_sequence"),
                        "selector": imported_stop_time,
                        "normalize": lambda row: (
                            (row.get("trip_id") or "").strip(), stop_sequence(row),
                            (row.get("stop_id") or "").strip(),
                        ),
                    },
                    "departureTimes": {
                        "columns": ("trip_id", "stop_sequence", "arrival_time", "departure_time"),
                        "requiredColumns": ("trip_id", "stop_id", "stop_sequence"),
                        "selector": imported_stop_time,
                        "normalize": lambda row: (
                            (row.get("trip_id") or "").strip(), stop_sequence(row),
                            row.get("arrival_time"), row.get("departure_time"),
                        ),
                    },
                },
                root,
                required=True,
                metrics=metrics,
            )

            def imported_stop_values(row: dict) -> tuple[object, ...]:
                try:
                    latitude = float(row.get("stop_lat") or "")
                    longitude = float(row.get("stop_lon") or "")
                    if not (
                        math.isfinite(latitude) and math.isfinite(longitude)
                        and -90 <= latitude <= 90 and -180 <= longitude <= 180
                    ):
                        latitude = longitude = None
                except ValueError:
                    latitude = longitude = None
                raw_location_type = (row.get("location_type") or "").strip()
                try:
                    location_type = int(raw_location_type) if raw_location_type else 0
                except ValueError:
                    location_type = None
                if location_type is not None and location_type not in {0, 1, 2, 3, 4}:
                    location_type = None
                return (
                    (row.get("stop_id") or "").strip(),
                    (row.get("stop_name") or "").strip(),
                    latitude,
                    longitude,
                    location_type,
                    (row.get("parent_station") or "").strip() or None,
                    (row.get("platform_code") or "").strip() or None,
                )

            def imported_stop_error(row: dict) -> tuple[str, str] | None:
                raw_location_type = (row.get("location_type") or "").strip()
                if not raw_location_type:
                    return None
                try:
                    location_type = int(raw_location_type)
                except ValueError:
                    return (row.get("stop_id") or "").strip(), "location_type is not an integer"
                if location_type not in {0, 1, 2, 3, 4}:
                    return (row.get("stop_id") or "").strip(), "location_type is outside the GTFS enum"
                return None

            stops = _fingerprint_member_projections(
                source,
                "stops.txt",
                {
                    "importedStops": {
                        "columns": (
                            "stop_id", "stop_name", "stop_lat", "stop_lon", "location_type",
                            "parent_station", "platform_code",
                        ),
                        "requiredColumns": ("stop_id",),
                        "selector": lambda row: bool((row.get("stop_id") or "").strip()),
                        "uniqueKey": lambda row: ((row.get("stop_id") or "").strip(),),
                        "normalize": imported_stop_values,
                    },
                    "importErrors": {
                        "columns": ("object_id", "reason"),
                        "requiredColumns": ("stop_id",),
                        "selector": lambda row: imported_stop_error(row) is not None,
                        "normalize": lambda row: imported_stop_error(row),
                    },
                },
                root,
                required=True,
                metrics=metrics,
            )

            def imported_shape_values(row: dict) -> tuple[object, ...]:
                try:
                    sequence = int(row.get("shape_pt_sequence") or "")
                    latitude = float(row.get("shape_pt_lat") or "")
                    longitude = float(row.get("shape_pt_lon") or "")
                except ValueError as error:
                    raise ValueError("referenced shape has an invalid coordinate or sequence") from error
                if not (
                    math.isfinite(latitude) and math.isfinite(longitude)
                    and -90 <= latitude <= 90 and -180 <= longitude <= 180
                ):
                    raise ValueError("referenced shape coordinate is outside WGS84")
                return (row.get("shape_id") or "").strip(), sequence, latitude, longitude

            shapes = _fingerprint_member_projections(
                source,
                "shapes.txt",
                {
                    "referencedShapes": {
                        "columns": ("shape_id", "shape_pt_lat", "shape_pt_lon", "shape_pt_sequence"),
                        "requiredColumns": ("shape_id", "shape_pt_lat", "shape_pt_lon", "shape_pt_sequence"),
                        "selector": lambda row: (row.get("shape_id") or "").strip() in selected_shape_ids,
                        "uniqueKey": lambda row: (
                            (row.get("shape_id") or "").strip(),
                            str(int(row.get("shape_pt_sequence") or "")),
                        ),
                        "normalize": imported_shape_values,
                    },
                },
                root,
                required=False,
                metrics=metrics,
            )

            agencies = _fingerprint_member_projections(
                source,
                "agency.txt",
                {
                    "importedAgencies": {
                        "columns": ("agency_id", "agency_name"),
                        "requiredColumns": ("agency_id",),
                        "selector": lambda row: bool((row.get("agency_id") or "").strip()),
                        "uniqueKey": lambda row: ((row.get("agency_id") or "").strip(),),
                        "normalize": lambda row: (
                            (row.get("agency_id") or "").strip(), (row.get("agency_name") or "").strip(),
                        ),
                    },
                },
                root,
                required=False,
                metrics=metrics,
            )

            calendar = _fingerprint_member_projections(
                source,
                "calendar.txt",
                {
                    "weeklyCalendar": {
                        "columns": (
                            "service_id", "monday", "tuesday", "wednesday", "thursday",
                            "friday", "saturday", "sunday", "start_date", "end_date",
                        ),
                        "requiredColumns": ("service_id",),
                        "selector": lambda row: bool((row.get("service_id") or "").strip()),
                        "uniqueKey": lambda row: ((row.get("service_id") or "").strip(),),
                        "normalize": lambda row: (
                            (row.get("service_id") or "").strip(),
                            *tuple(int(row.get(day) or 0) for day in (
                                "monday", "tuesday", "wednesday", "thursday",
                                "friday", "saturday", "sunday",
                            )),
                            _normalize_gtfs_date(row.get("start_date")),
                            _normalize_gtfs_date(row.get("end_date")),
                        ),
                    },
                },
                root,
                required=False,
                metrics=metrics,
            )
            calendar_dates = _fingerprint_member_projections(
                source,
                "calendar_dates.txt",
                {
                    "exceptions": {
                        "columns": ("service_id", "date", "exception_type"),
                        "requiredColumns": ("service_id", "date", "exception_type"),
                        "selector": lambda row: bool(
                            (row.get("service_id") or "").strip()
                            and _normalize_gtfs_date(row.get("date"))
                        ),
                        "uniqueKey": lambda row: (
                            (row.get("service_id") or "").strip(),
                            _normalize_gtfs_date(row.get("date")),
                        ),
                        "normalize": lambda row: (
                            (row.get("service_id") or "").strip(),
                            _normalize_gtfs_date(row.get("date")),
                            int(row.get("exception_type") or 0),
                        ),
                    },
                },
                root,
                required=False,
                metrics=metrics,
            )
            feed_info_rows: list[dict] = []

            def collect_feed_info(row: dict) -> None:
                if feed_info_rows:
                    raise ValueError("feed_info.txt has multiple rows; importer metadata is order-sensitive")
                feed_info_rows.append({
                    "feedVersion": (row.get("feed_version") or "").strip() or None,
                    "feedStartDate": _normalize_gtfs_date(row.get("feed_start_date")) or None,
                    "feedEndDate": _normalize_gtfs_date(row.get("feed_end_date")) or None,
                })

            feed_info = _fingerprint_member_projections(
                source,
                "feed_info.txt",
                {
                    "feedMetadata": {
                        "columns": ("feed_version", "feed_start_date", "feed_end_date"),
                        "requiredColumns": (),
                        "selector": None,
                        "normalize": lambda row: (
                            (row.get("feed_version") or "").strip(),
                            _normalize_gtfs_date(row.get("feed_start_date")),
                            _normalize_gtfs_date(row.get("feed_end_date")),
                        ),
                    },
                },
                root,
                required=False,
                metrics=metrics,
                on_row=collect_feed_info,
            )

            member_sha = {
                table: result["rawSHA256"]
                for table, result in (
                    ("routes.txt", routes), ("trips.txt", trips),
                    ("stop_times.txt", stop_times), ("stops.txt", stops),
                    ("shapes.txt", shapes), ("agency.txt", agencies),
                    ("calendar.txt", calendar), ("calendar_dates.txt", calendar_dates),
                    ("feed_info.txt", feed_info),
                )
                if result["rawSHA256"] is not None
            }
            member_records = []
            for info in source.infolist():
                if info.is_dir():
                    continue
                member_hash = member_sha.get(info.filename)
                if member_hash is None:
                    with source.open(info) as member_stream:
                        member_hash = hashlib.file_digest(member_stream, "sha256").hexdigest()
                member_records.append({"name": info.filename, "size": info.file_size, "sha256": member_hash})
            member_content_fingerprint = _json_sha256(sorted(
                member_records, key=lambda row: (row["name"], row["sha256"]),
            ))

        archive_sha = file_artifact_provenance(archive_path)[0]
        feed_metadata = feed_info_rows[0] if feed_info_rows else {}
        runtime_metadata = {
            "feedVersion": feed_metadata.get("feedVersion") or archive_sha[:16],
            "feedStartDate": feed_metadata.get("feedStartDate"),
            "feedEndDate": feed_metadata.get("feedEndDate"),
        }
        geometry_inputs = {
            "agency": agencies["importedAgencies"]["sha256"],
            "routes": routes["importedRoutes"]["sha256"],
            "stops": stops["importedStops"]["sha256"],
            "stopImportErrors": stops["importErrors"]["sha256"],
            "trips": trips["geometryTrips"]["sha256"],
            "stopTimes": stop_times["orderedStops"]["sha256"],
            "shapes": shapes["referencedShapes"]["sha256"],
        }
        geometry_input = {
            "schemaVersion": GEOMETRY_EVIDENCE_SCHEMA_VERSION,
            "profile": geometry_profile,
            "inputs": geometry_inputs,
        }
        pattern_mapping_fingerprint = _json_sha256({
            "tripToGeometry": trips["patternMapping"]["sha256"],
            "orderedTripStops": stop_times["tripStopMapping"]["sha256"],
        })
        calendar_fingerprint = _json_sha256({
            "tripToService": trips["serviceMapping"]["sha256"],
            "weeklyCalendar": calendar["weeklyCalendar"]["sha256"],
            "calendarExceptions": calendar_dates["exceptions"]["sha256"],
        })
        return {
            "schemaVersion": GEOMETRY_EVIDENCE_SCHEMA_VERSION,
            "status": "verified",
            "archiveSHA256": archive_sha,
            "geometryFingerprint": _json_sha256(geometry_input),
            "geometryInputs": geometry_inputs,
            "patternMappingFingerprint": pattern_mapping_fingerprint,
            "mappingFingerprint": pattern_mapping_fingerprint,
            "calendarFingerprint": calendar_fingerprint,
            "runtimeSelectionFingerprint": calendar_fingerprint,
            "runtimeMetadataFingerprint": _json_sha256(runtime_metadata),
            "scheduleFingerprint": stop_times["departureTimes"]["sha256"],
            "memberSHA256": member_sha,
            "memberContentFingerprint": member_content_fingerprint,
            "configurationFingerprint": _json_sha256(geometry_profile),
            "runtimeConfigurationFingerprint": _json_sha256(runtime_profile),
            "importerFingerprint": importer_fingerprint,
            "rowCounts": {
                "selectedRoutes": routes["importedRoutes"]["rowCount"],
                "selectedTrips": len(selected_trip_ids),
                "selectedShapes": len(selected_shape_ids),
                "referencedShapePoints": shapes["referencedShapes"]["rowCount"],
                "importedStops": stops["importedStops"]["rowCount"],
                "importedStopTimeRows": stop_times["orderedStops"]["rowCount"],
                "peakTemporaryBytes": metrics["peakTemporaryBytes"],
            },
            "ignoredForGeometry": [
                "calendar.txt", "calendar_dates.txt", "trip service_id",
                "stop_times arrival_time/departure_time", "ZIP packaging",
            ],
        }
    finally:
        stack.close()


def geometry_fingerprints(
    archive_path: Path,
    *,
    provider_config: dict,
    importer_fingerprint: str,
    temporary_root: Path | None = None,
) -> dict:
    session = current_operation()
    if temporary_root is None and session is None and os.environ.get("HALTEWECKER_INCREMENTAL_SUPERVISED") != "1":
        parent = Path(archive_path).resolve(strict=True).parent
        with operation_context(parent):
            return _geometry_fingerprints(
                archive_path,
                provider_config=provider_config,
                importer_fingerprint=importer_fingerprint,
                temporary_root=parent,
            )
    parent = Path(temporary_root) if temporary_root is not None else (
        session.root if session is not None else Path(tempfile.gettempdir())
    )
    if session is not None or os.environ.get("HALTEWECKER_INCREMENTAL_SUPERVISED") == "1":
        return _geometry_fingerprints(
            archive_path,
            provider_config=provider_config,
            importer_fingerprint=importer_fingerprint,
            temporary_root=parent,
        )
    with operation_context(parent):
        return _geometry_fingerprints(
            archive_path,
            provider_config=provider_config,
            importer_fingerprint=importer_fingerprint,
            temporary_root=parent,
        )

def _artifact_manifest(path: Path) -> dict | None:
    resolved = path.resolve(strict=True)
    manifest_path = resolved.parent / "manifest.json"
    if not manifest_path.is_file() or manifest_path.is_symlink():
        return None
    payload = json.loads(manifest_path.read_text(encoding="utf-8"))
    if (payload.get("status") != "complete"
            or payload.get("providerID") != payload.get("importSummary", {}).get("provider_id")
            or payload.get("databaseSizeBytes") != resolved.stat().st_size
            or payload.get("databaseSHA256") != _sha256_file(resolved)):
        raise ValueError("geometry artifact manifest does not seal the mounted SQLite")
    return payload


def inspect_index(path: Path, provider_id: str) -> dict:
    identity = file_identity(path)
    resolved = identity[0]
    if not resolved.is_file() or any(Path(str(resolved) + suffix).exists() for suffix in ("-wal", "-journal")):
        raise ValueError("geometry must be a sealed SQLite file")
    with closing(sqlite3.connect(resolved.as_uri() + "?mode=ro&immutable=1", uri=True)) as db:
        if db.execute("PRAGMA quick_check").fetchall() != [("ok",)]:
            raise ValueError("geometry SQLite integrity check failed")
        metadata = dict(db.execute("SELECT key,value FROM feed_metadata"))
        for key in ("archiveSHA256", "shapesFileSHA256"):
            if not re.fullmatch(r"[a-f0-9]{64}", metadata.get(key, "")):
                raise ValueError(f"geometry is missing current {key} evidence")
        if metadata.get("providerID") != provider_id:
            raise ValueError("geometry provider identity mismatch")
        if metadata.get("schemaVersion") not in INDEX_SCHEMA_VERSIONS:
            raise ValueError("unsupported RouteRecall geometry schema")

        valid = 0
        for encoded, checksum, points in db.execute(
            "SELECT encoded_coordinates,checksum,point_count FROM shapes WHERE is_valid=1"
        ):
            if not isinstance(encoded, bytes) or points < 2 or hashlib.sha256(encoded).hexdigest() != checksum:
                raise ValueError("geometry contains an invalid shape checksum")
            valid += 1
        inconsistent = db.execute("""
            SELECT 1
            FROM route_patterns AS p
            LEFT JOIN shapes AS s ON s.shape_id=p.shape_id AND s.is_valid=1
            LEFT JOIN routes AS r ON r.route_id=p.route_id
            WHERE p.validation_status='validated' AND (
                s.shape_id IS NULL OR r.route_id IS NULL OR p.stop_count < 2
                OR p.stop_count != (SELECT COUNT(*) FROM pattern_stops WHERE pattern_id=p.pattern_id)
                OR NOT EXISTS (
                    SELECT 1 FROM pattern_trips AS pt JOIN trips AS t USING(trip_id)
                    WHERE pt.pattern_id=p.pattern_id AND t.route_id=p.route_id
                      AND t.direction_id IS p.direction_id AND t.shape_id=p.shape_id
                )
            ) LIMIT 1
        """).fetchone()
        if inconsistent or not db.execute(
            "SELECT 1 FROM route_patterns WHERE validation_status='validated' LIMIT 1"
        ).fetchone():
            raise ValueError("no coherent validated route patterns")
    if file_identity(path) != identity:
        raise ValueError("geometry pointer changed during verification")
    artifact_manifest = _artifact_manifest(resolved)
    summary = artifact_manifest.get("importSummary", {}) if artifact_manifest else {}
    geometry_evidence = summary.get("geometryEvidence") if isinstance(summary, dict) else None
    if not isinstance(geometry_evidence, dict):
        geometry_evidence = {}
    return {
        "providerID": metadata["providerID"],
        "schemaVersion": metadata["schemaVersion"],
        "archiveSHA256": metadata["archiveSHA256"],
        "shapesFileSHA256": metadata["shapesFileSHA256"],
        "artifactDatabaseSHA256": artifact_manifest.get("databaseSHA256") if artifact_manifest else None,
        "artifactSealVerified": artifact_manifest is not None,
        "geometryEvidence": geometry_evidence,
    }


def _evidence_diff(reference: dict, candidate: dict) -> tuple[str, list[str]]:
    changed = []
    if reference["configurationFingerprint"] != candidate["configurationFingerprint"]:
        changed.append("geometry-configuration-or-importer")
    if reference["geometryFingerprint"] != candidate["geometryFingerprint"]:
        changed.extend(
            "geometry:" + key
            for key in set(reference["geometryInputs"]) | set(candidate["geometryInputs"])
            if reference["geometryInputs"].get(key) != candidate["geometryInputs"].get(key)
        )
    if reference["mappingFingerprint"] != candidate["mappingFingerprint"]:
        changed.append("trip-to-pattern-or-ordered-stop-mapping")
    if reference["calendarFingerprint"] != candidate["calendarFingerprint"]:
        changed.append("service-calendar-or-exceptions")
    if reference["runtimeMetadataFingerprint"] != candidate["runtimeMetadataFingerprint"]:
        changed.append("feed-version-or-validity-metadata")
    if reference["runtimeConfigurationFingerprint"] != candidate["runtimeConfigurationFingerprint"]:
        changed.append("provider-runtime-configuration")
    if reference["scheduleFingerprint"] != candidate["scheduleFingerprint"]:
        changed.append("departure-times")

    if any(value.startswith("geometry:") for value in changed):
        return "STRUCTURE_CHANGED", sorted(changed)
    if "geometry-configuration-or-importer" in changed or "trip-to-pattern-or-ordered-stop-mapping" in changed:
        return "STRUCTURE_CHANGED", sorted(changed)
    if "service-calendar-or-exceptions" in changed:
        return "CALENDAR_ONLY", sorted(changed)
    if "feed-version-or-validity-metadata" in changed or "provider-runtime-configuration" in changed:
        return "METADATA_ONLY", sorted(changed)
    if "departure-times" in changed:
        return "SCHEDULE_CHANGED", sorted(changed)
    if reference["archiveSHA256"] == candidate["archiveSHA256"]:
        return "SEMANTICALLY_UNCHANGED", []
    if reference["memberContentFingerprint"] == candidate["memberContentFingerprint"]:
        return "ZIP_REPACK_ONLY", []
    return "SEMANTICALLY_UNCHANGED", []


def compare(
    path: Path,
    reference_zip: Path,
    candidate_zip: Path,
    *,
    provider_id: str,
    reference_namespace: str,
    candidate_namespace: str,
    provider_config: dict | None = None,
    importer_fingerprint: str | None = None,
) -> dict:
    """Compare geometry-relevant input semantics, index provenance and current runtime mapping."""
    result = {
        "providerID": provider_id,
        "status": "UNVERIFIED",
        "classification": "UNVERIFIED",
        "sqliteOperation": "UNCHANGED_BY_GEOMETRY",
        "geometryOperation": "UNVERIFIED",
        "runtimeIndexOperation": "UNVERIFIED",
        "candidateReadiness": "BLOCKED",
        "copiesCreated": 0,
        "geometryReuseAllowed": False,
        "indexReuseAllowed": False,
    }
    try:
        index_identity = file_identity(path)
        index = inspect_index(path, provider_id)
        result["index"] = index
        old_identity, new_identity = file_identity(reference_zip), file_identity(candidate_zip)
        reference_sha = file_artifact_provenance(reference_zip)[0]
        candidate_sha = reference_sha if old_identity == new_identity else file_artifact_provenance(candidate_zip)[0]
        result["referenceArchiveSHA256"] = reference_sha
        result["candidateArchiveSHA256"] = candidate_sha
        if reference_sha != index["archiveSHA256"]:
            raise ValueError("reference ZIP does not match the mounted index provenance")
        if not reference_namespace or not candidate_namespace:
            raise ValueError("explicit namespace evidence is required")
        if reference_namespace != candidate_namespace:
            return result | {
                "status": "MAPPING_CHANGED", "classification": "MAPPING_CHANGED",
                "changedDependencies": ["namespace"], "geometryOperation": "REBUILD_DETACHED",
                "runtimeIndexOperation": "REBUILD_DETACHED_INDEX",
                "candidateReadiness": "BLOCKED_NAMESPACE_CHANGE",
            }
        if provider_config is None or importer_fingerprint is None:
            raise ValueError("geometry registry and exact importer fingerprint are required")
        reference = geometry_fingerprints(
            reference_zip, provider_config=provider_config,
            importer_fingerprint=importer_fingerprint,
        )
        candidate = reference if old_identity == new_identity else geometry_fingerprints(
            candidate_zip, provider_config=provider_config,
            importer_fingerprint=importer_fingerprint,
        )
        if reference["memberSHA256"].get("shapes.txt") != index["shapesFileSHA256"]:
            raise ValueError("reference shapes.txt does not match mounted index provenance")
        candidate_shapes_sha = candidate["memberSHA256"].get("shapes.txt")
        if file_identity(reference_zip) != old_identity or file_identity(candidate_zip) != new_identity:
            raise ValueError("geometry ZIP changed during verification")
        if file_identity(path) != index_identity:
            raise ValueError("mounted geometry changed while checking the input ZIPs")

        classification, changed = _evidence_diff(reference, candidate)
        result.update({
            "status": "VERIFIED",
            "classification": classification,
            "changedDependencies": changed,
            "referenceFingerprints": reference,
            "candidateFingerprints": candidate,
            "candidateShapesSHA256": candidate_shapes_sha,
            "indexIdentity": (str(index_identity[0]), *index_identity[1:]),
            "scope": "routeRecall-gtfs-shapes-importer-dependencies",
            "requiresConsumerProbe": True,
        })
        sealed_evidence = index.get("geometryEvidence", {})
        sealed_runtime_fingerprint = sealed_evidence.get("runtimeConfigurationFingerprint")
        if (isinstance(sealed_runtime_fingerprint, str)
                and sealed_runtime_fingerprint != candidate["runtimeConfigurationFingerprint"]):
            changed = sorted(set(changed) | {"provider-runtime-configuration"})
            if classification in {"SEMANTICALLY_UNCHANGED", "ZIP_REPACK_ONLY"}:
                classification = "METADATA_ONLY"
            result["classification"] = classification
            result["changedDependencies"] = changed
        trusted_geometry = bool(
            index.get("artifactSealVerified")
            and sealed_evidence.get("schemaVersion") == GEOMETRY_EVIDENCE_SCHEMA_VERSION
            and sealed_evidence.get("geometryFingerprint") == reference["geometryFingerprint"]
            and sealed_evidence.get("mappingFingerprint") == reference["mappingFingerprint"]
            and sealed_evidence.get("configurationFingerprint") == reference["configurationFingerprint"]
            and sealed_evidence.get("importerFingerprint") == importer_fingerprint
            and sealed_evidence.get("archiveSHA256") == reference_sha
            and sealed_evidence.get("shapesFileSHA256") == index["shapesFileSHA256"]
        )
        trusted_runtime = bool(
            trusted_geometry
            and sealed_evidence.get("calendarFingerprint") == reference["calendarFingerprint"]
            and sealed_evidence.get("runtimeMetadataFingerprint") == reference["runtimeMetadataFingerprint"]
            and sealed_evidence.get("runtimeConfigurationFingerprint") == reference["runtimeConfigurationFingerprint"]
        )
        if not trusted_geometry:
            result["status"] = "UNVERIFIED"
        geometry_inputs_match = (
            reference["geometryFingerprint"] == candidate["geometryFingerprint"]
            and reference["mappingFingerprint"] == candidate["mappingFingerprint"]
            and reference["configurationFingerprint"] == candidate["configurationFingerprint"]
        )
        geometry_reusable = trusted_geometry and geometry_inputs_match
        candidate_runtime_matches = (
            reference["calendarFingerprint"] == candidate["calendarFingerprint"]
            and reference["runtimeMetadataFingerprint"] == candidate["runtimeMetadataFingerprint"]
            and reference["runtimeConfigurationFingerprint"] == candidate["runtimeConfigurationFingerprint"]
        )
        candidate_has_geometry = candidate["rowCounts"]["referencedShapePoints"] > 0
        if not candidate_has_geometry:
            non_shape_geometry_inputs_match = all(
                reference["geometryInputs"].get(key) == candidate["geometryInputs"].get(key)
                for key in set(reference["geometryInputs"]) | set(candidate["geometryInputs"])
                if key != "shapes"
            )
            preserved_index_matches = bool(
                trusted_geometry
                and trusted_runtime
                and reference["rowCounts"]["referencedShapePoints"] > 0
                and non_shape_geometry_inputs_match
                and reference["mappingFingerprint"] == candidate["mappingFingerprint"]
                and reference["configurationFingerprint"] == candidate["configurationFingerprint"]
                and candidate_runtime_matches
            )
            if preserved_index_matches:
                result.update({
                    "status": "PRESERVED_COMPATIBLE",
                    "classification": "GEOMETRY_UNAVAILABLE",
                    "changedDependencies": ["candidate-shapes-unavailable"],
                    "geometryReuseAllowed": True,
                    "indexReuseAllowed": True,
                    "geometryOperation": "PRESERVE_CURRENT",
                    "runtimeIndexOperation": "PRESERVE_CURRENT",
                    "candidateReadiness": "REQUIRES_CONSUMER_PREFLIGHT",
                    "indexCompatibility": "PRESERVED_COMPATIBLE",
                    "reason": "candidate has no referenced shapes; the sealed current geometry and all non-shape mappings remain unchanged",
                })
            else:
                result.update({
                    "status": "PRESERVED_UNVERIFIED",
                    "classification": "GEOMETRY_UNAVAILABLE",
                    "changedDependencies": ["candidate-shapes-unavailable"],
                    "geometryReuseAllowed": False,
                    "indexReuseAllowed": False,
                    "geometryOperation": "PRESERVE_CURRENT",
                    "runtimeIndexOperation": "PRESERVE_CURRENT",
                    "candidateReadiness": "BLOCKED_GEOMETRY_UNAVAILABLE",
                    "indexCompatibility": "UNVERIFIED",
                    "reason": "candidate has no referenced shape points and the mounted index cannot be proven compatible with its route and stop mappings",
                })
            return result
        reusable = geometry_reusable and trusted_runtime and candidate_runtime_matches
        result["geometryReuseAllowed"] = geometry_reusable
        result["indexReuseAllowed"] = reusable
        if geometry_reusable:
            result["geometryOperation"] = "REUSE_CURRENT"
        else:
            result["geometryOperation"] = "REBUILD_DETACHED"
        if reusable:
            result["runtimeIndexOperation"] = "REUSE_CURRENT"
            result["candidateReadiness"] = "REQUIRES_CONSUMER_PREFLIGHT"
            result["indexCompatibility"] = "COMPATIBLE"
        elif geometry_reusable:
            result["runtimeIndexOperation"] = "REFRESH_DETACHED_INDEX"
            result["candidateReadiness"] = "BLOCKED_RUNTIME_INDEX_REFRESH"
            result["indexCompatibility"] = "GEOMETRY_COMPATIBLE_RUNTIME_STALE"
        elif trusted_geometry:
            result["runtimeIndexOperation"] = "REBUILD_DETACHED_INDEX"
            result["candidateReadiness"] = "BLOCKED_GEOMETRY_REBUILD"
            result["indexCompatibility"] = "INCOMPATIBLE"
        else:
            result["runtimeIndexOperation"] = "REBUILD_DETACHED_INDEX"
            result["candidateReadiness"] = "BLOCKED_UNVERIFIED_BASELINE"
            result["indexCompatibility"] = "UNVERIFIED"
            result["reason"] = "mounted index lacks sealed importer dependency fingerprints"
        if classification == "ZIP_REPACK_ONLY" and candidate_sha != reference_sha:
            result["reason"] = "archive packaging changed while uncompressed member content remained identical"
        elif classification in {"CALENDAR_ONLY", "SCHEDULE_CHANGED", "METADATA_ONLY"}:
            result["reason"] = "runtime or departure evidence changed outside geometry dependencies"
    except (OSError, ValueError, sqlite3.Error, zipfile.BadZipFile, csv.Error, RuntimeError) as error:
        result["reason"] = str(error)
    return result


def configured_provider_ids(registry: dict) -> tuple[str, ...]:
    if not isinstance(registry, dict) or not isinstance(registry.get("providers"), list):
        raise ValueError("geometry registry must contain a providers array")
    enabled = []
    seen = set()
    for row in registry["providers"]:
        if not isinstance(row, dict) or not isinstance(row.get("providerID"), str):
            raise ValueError("geometry registry provider record is invalid")
        provider_id = row["providerID"]
        if provider_id in seen:
            raise ValueError("geometry registry provider IDs are duplicated")
        seen.add(provider_id)
        if row.get("enabled") is True:
            if not isinstance(row.get("sourceURL"), str) or not row["sourceURL"].strip():
                raise ValueError(f"enabled geometry provider lacks sourceURL: {provider_id}")
            enabled.append(provider_id)
    if not enabled:
        raise ValueError("geometry registry has no enabled providers")
    return tuple(sorted(enabled))


def _load_contract_registry(contract: dict) -> tuple[dict, str]:
    registry_path = contract.get("registryPath")
    if not isinstance(registry_path, str) or not registry_path:
        raise ValueError("geometry contract requires the existing RouteRecall registry path")
    path = Path(registry_path)
    raw = path.read_bytes()
    checksum = hashlib.sha256(raw).hexdigest()
    if contract.get("registrySHA256") != checksum:
        raise ValueError("geometry registry checksum differs from the evidence contract")
    registry = json.loads(raw)
    if not isinstance(registry, dict) or type(registry.get("schemaVersion")) is not int:
        raise ValueError("geometry registry schema is invalid")
    return registry, checksum


def _source_checksum(verified_candidate, binding: dict) -> str | None:
    source_id = binding.get("sourceID")
    component_id = binding.get("componentID")
    source = verified_candidate.sources.get(source_id)
    if source is None or source.archive.status == "unavailable":
        return None
    if component_id is None:
        return source.archive.sha256
    component = source.components.get(component_id)
    return component.sha256 if component is not None else None


def planner_evidence(contract: dict, verified_candidate) -> dict:
    """Evaluate registry-derived geometry operations independently from unified SQLite."""
    try:
        registry, registry_sha = _load_contract_registry(contract)
        expected = set(configured_provider_ids(registry))
        providers = contract.get("providers")
        if not isinstance(providers, dict) or set(providers) != expected:
            raise ValueError("geometry contract must cover exactly the enabled registry providers")
        registry_by_id = {row["providerID"]: row for row in registry["providers"]}
    except (OSError, ValueError, json.JSONDecodeError) as error:
        return {
            "registryVerified": False,
            "registrySHA256": None,
            "providers": {},
            "mountReuseAllowed": False,
            "sqliteOperation": "UNCHANGED_BY_GEOMETRY",
            "geometryOperation": "UNVERIFIED",
            "runtimeIndexOperation": "UNVERIFIED",
            "candidateReadiness": "BLOCKED",
            "reason": str(error),
        }

    results = {}
    for provider_id in sorted(expected):
        item = providers[provider_id]
        if not isinstance(item, dict):
            results[provider_id] = {
                "status": "UNVERIFIED", "classification": "UNVERIFIED",
                "geometryOperation": "UNVERIFIED", "candidateReadiness": "BLOCKED",
                "reason": "provider contract is invalid",
            }
            continue
        binding = item.get("upstreamBinding", {})
        if not isinstance(binding, dict) or not binding.get("sourceID"):
            results[provider_id] = {
                "status": "UNVERIFIED", "classification": "UNVERIFIED",
                "geometryOperation": "UNVERIFIED", "candidateReadiness": "BLOCKED",
                "reason": "upstream source binding is missing",
            }
            continue
        try:
            importer_profile = item.get("importerProfile", {})
            if not isinstance(importer_profile, dict):
                raise ValueError("importerProfile must be an object")
            unknown_profile = set(importer_profile) - IMPORTER_PROFILE_FIELDS
            if unknown_profile:
                raise ValueError("unverified RouteRecall importer profile fields: "
                                 + ", ".join(sorted(unknown_profile)))
            result = compare(
                Path(item["index"]), Path(item["referenceZIP"]), Path(item["candidateZIP"]),
                provider_id=provider_id,
                reference_namespace=item.get("referenceNamespace", ""),
                candidate_namespace=item.get("candidateNamespace", ""),
                provider_config=registry_by_id[provider_id] | importer_profile,
                importer_fingerprint=item.get("importerFingerprint"),
            )
            candidate_sha = _source_checksum(verified_candidate, binding)
            if candidate_sha is None or candidate_sha != result.get("candidateArchiveSHA256"):
                result.update(
                    status="UNVERIFIED", classification="UNVERIFIED", indexReuseAllowed=False,
                    geometryReuseAllowed=False, geometryOperation="UNVERIFIED",
                    runtimeIndexOperation="UNVERIFIED", candidateReadiness="BLOCKED",
                    reason="candidate geometry archive is not bound to verified upstream manifest evidence",
                )
            result["upstreamBinding"] = binding
            results[provider_id] = result
        except (KeyError, OSError, TypeError, ValueError) as error:
            results[provider_id] = {
                "status": "UNVERIFIED", "classification": "UNVERIFIED",
                "geometryReuseAllowed": False, "geometryOperation": "UNVERIFIED",
                "runtimeIndexOperation": "UNVERIFIED", "candidateReadiness": "BLOCKED",
                "indexReuseAllowed": False, "upstreamBinding": binding,
                "reason": f"provider evidence invalid ({type(error).__name__})",
            }

    all_reusable = bool(results) and all(item.get("indexReuseAllowed") is True for item in results.values())
    all_preserved = bool(results) and all(
        item.get("status") == "PRESERVED_COMPATIBLE" for item in results.values()
    )
    all_proven = bool(results) and all(
        item.get("status") not in {"UNVERIFIED", "PRESERVED_UNVERIFIED"}
        for item in results.values()
    )
    geometry_reusable = bool(results) and all(item.get("geometryReuseAllowed") is True for item in results.values())
    geometry_operations = {item.get("geometryOperation", "UNVERIFIED") for item in results.values()}
    runtime_operations = {item.get("runtimeIndexOperation", "UNVERIFIED") for item in results.values()}
    geometry_operation = "PRESERVE_CURRENT" if all_preserved else "NOOP" if geometry_reusable else (
        "REBUILD_DETACHED" if "REBUILD_DETACHED" in geometry_operations else
        "PRESERVE_CURRENT" if "PRESERVE_CURRENT" in geometry_operations else "UNVERIFIED"
    )
    runtime_index_operation = "PRESERVE_CURRENT" if all_preserved else "NOOP" if all_reusable else (
        "REBUILD_DETACHED_INDEX" if "REBUILD_DETACHED_INDEX" in runtime_operations else
        "REFRESH_DETACHED_INDEX" if "REFRESH_DETACHED_INDEX" in runtime_operations else
        "PRESERVE_CURRENT" if "PRESERVE_CURRENT" in runtime_operations else "UNVERIFIED"
    )
    candidate_readiness = (
        "REQUIRES_CONSUMER_PREFLIGHT" if all_reusable else
        "BLOCKED_GEOMETRY_UNAVAILABLE"
        if any(item.get("candidateReadiness") == "BLOCKED_GEOMETRY_UNAVAILABLE" for item in results.values()) else
        "BLOCKED_UNVERIFIED_GEOMETRY" if not all_proven else "BLOCKED_INDEX_UPDATE"
    )
    return {
        "registryVerified": True,
        "registrySHA256": registry_sha,
        "providers": results,
        "mountReuseAllowed": all_reusable,
        "sqliteOperation": "UNCHANGED_BY_GEOMETRY",
        "geometryOperation": geometry_operation,
        "runtimeIndexOperation": runtime_index_operation,
        "candidateReadiness": candidate_readiness,
        "detachedBuildPlan": {
            "mode": "existing-RouteRecall-GTFS-geometry-index",
            "activate": False,
            "unifiedSQLiteOperation": "UNCHANGED_BY_GEOMETRY",
            "providers": sorted(key for key, value in results.items()
                                 if value.get("runtimeIndexOperation") not in {"REUSE_CURRENT", "PRESERVE_CURRENT"}),
        },
        "allProvidersClassified": all_proven,
    }


def pin_mounted_indexes(root: Path, provider_ids: tuple[str, ...] | list[str]) -> dict[str, tuple[str, int, int, int, int, int]]:
    pinned = {}
    for provider_id in sorted(set(provider_ids)):
        identity = file_identity(root / provider_id / "current/geometry.sqlite")
        if not identity[0].is_relative_to(root.resolve(strict=True)):
            raise ValueError(f"{provider_id}: geometry escapes the read-only mount")
        pinned[provider_id] = (str(identity[0]), *identity[1:])
    return pinned


def probe_consumer(get, root: str, expectations: list[dict], provider_ids=None) -> list[dict]:
    """Fail if a real consumer falls back or changes its pinned route and geometry."""
    expected_ids = set(provider_ids or ()) or {probe.get("providerID") for probe in expectations}
    observed_ids = {probe.get("providerID") for probe in expectations}
    if not expected_ids or observed_ids != expected_ids:
        raise ValueError("geometry probes must cover every enabled registry provider exactly")
    results = []
    for probe in expectations:
        city, line = probe["city"], probe["line"]
        route_id, pattern_id = probe["routeID"], probe["patternID"]
        escaped_route = quote(route_id, safe="")
        escaped_pattern = quote(pattern_id, safe="")
        search = get(root + "/v1/lines/search?" + urlencode({"city": city, "line": line}))
        if not any(item["id"] == route_id for item in search["lines"]):
            raise ValueError(f"{city}/{line}: expected route missing from search")
        detail = get(f"{root}/v1/lines/{escaped_route}")["line"]
        if detail["id"] != route_id or not any(row["id"] == pattern_id for row in detail["patterns"]):
            raise ValueError(f"{city}/{line}: expected pattern missing from route details")
        pattern = get(f"{root}/v1/lines/{escaped_route}/patterns/{escaped_pattern}?" + urlencode({"city": city}))["pattern"]
        response = get(f"{root}/v2/lines/{escaped_route}/geometry?" + urlencode({
            "city": city, "pattern": pattern_id, "date": probe["date"],
        }))
        selected = next((row for row in response["patterns"] if row["id"] == pattern_id), {})
        metadata = selected.get("geometryMetadata", {})
        points = selected.get("geometry", [])
        coordinates_sha = hashlib.sha256(json.dumps(points, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        expected_stops = probe["stopIDs"]
        if (
            not isinstance(expected_stops, list) or len(expected_stops) < 2
            or [stop["id"] for stop in pattern["stops"]] != expected_stops
            or [stop["id"] for stop in selected.get("stops", [])] != expected_stops
            or selected.get("direction") != probe["direction"]
            or selected.get("geometrySource") != "gtfsShapes"
            or metadata.get("providerID") != probe["providerID"]
            or metadata.get("shapeID") != probe["shapeID"]
            or len(points) < 2 or coordinates_sha != probe["coordinatesSHA256"]
        ):
            raise ValueError(f"{city}/{line}: route direction, stop order or selected external shape changed")
        results.append({"providerID": probe["providerID"], "routeID": route_id, "patternID": pattern_id,
                        "shapeID": probe["shapeID"], "pointCount": len(points)})
    return results


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--index", required=True, type=Path)
    parser.add_argument("--reference-zip", required=True, type=Path)
    parser.add_argument("--candidate-zip", required=True, type=Path)
    parser.add_argument("--provider", required=True)
    parser.add_argument("--provider-config", required=True, type=Path)
    parser.add_argument("--importer-fingerprint", required=True)
    parser.add_argument("--reference-namespace", required=True)
    parser.add_argument("--candidate-namespace", required=True)
    args = parser.parse_args()
    config = json.loads(args.provider_config.read_text(encoding="utf-8"))
    evidence = compare(
        args.index, args.reference_zip, args.candidate_zip, provider_id=args.provider,
        reference_namespace=args.reference_namespace, candidate_namespace=args.candidate_namespace,
        provider_config=config, importer_fingerprint=args.importer_fingerprint,
    )
    print(json.dumps(evidence, sort_keys=True))
    raise SystemExit(0 if evidence.get("indexReuseAllowed") else 75)


if __name__ == "__main__":
    main()
