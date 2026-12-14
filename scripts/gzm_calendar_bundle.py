#!/usr/bin/env python3
"""Compile checked GZM calendar slices into a single GTFS schedule.

Created by Anton on 2026-12-14.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import io
import json
import tempfile
import zipfile
from datetime import date, timedelta
from itertools import chain
from pathlib import Path

from austrian_rollover import calendar_window_evidence
from gtfs_early_validation import service_date_masks
from gtfs_source_cache import validate_gtfs_archive
from prepare_gtfs_artifacts import merge_gtfs_feed_bundle


TABLES = {
    "agency.txt", "fare_attributes.txt", "routes.txt", "shapes.txt",
    "stops.txt", "stop_times.txt", "trips.txt",
}
# The current GZM consumers read the standard GTFS tables. Extensions remain
# available in the original hashed ZIPs and are not rewritten as public GTFS.
SOURCE_ONLY_TABLES = {
    "communities_ext.txt", "contracts_ext.txt", "operators_ext.txt", "routes_ext.txt",
    "service_ext.txt", "stops_attributes_ext.txt", "stops_ext.txt",
    "stop_vehicle_type_ext.txt", "trips_ext.txt", "trip_order_ext.txt", "vehicles_ext.txt",
}
CALENDAR_TABLES = {"calendar.txt", "calendar_dates.txt", "feed_info.txt"}
ROUTE_DISPLAY_FIELDS = {"route_long_name", "route_desc", "route_color", "route_text_color"}
SECONDS_PER_DAY = 86400


def _read_rows(archive, name):
    with archive.open(name) as stream:
        reader = csv.DictReader(io.TextIOWrapper(stream, encoding="utf-8-sig", newline=""))
        fields = reader.fieldnames or []
        if not fields or len(fields) != len(set(fields)):
            raise ValueError(f"{name} has invalid headers")
        for row in reader:
            if None in row or None in row.values():
                raise ValueError(f"{name} has an invalid row")
            yield fields, row


def _write_rows(archive, name, fields, rows):
    with archive.open(name, "w", force_zip64=True) as stream:
        with io.TextIOWrapper(stream, encoding="utf-8", newline="") as text:
            writer = csv.DictWriter(text, fieldnames=fields, lineterminator="\n")
            writer.writeheader()
            writer.writerows(rows)


def _row_digest(row):
    return int.from_bytes(hashlib.sha256(
        json.dumps(row, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode(),
    ).digest(), "big")


def _stop_time_seconds(value):
    hours, minutes, seconds = map(int, value.split(":"))
    if hours < 0 or not 0 <= minutes < 60 or not 0 <= seconds < 60:
        raise ValueError(f"invalid GTFS time {value!r}")
    return (hours * 60 + minutes) * 60 + seconds


def _read_component_trips(archive, selected_dates, trip_dates, trip_identity, window_start):
    masks = service_date_masks(archive, selected_dates)
    offsets = {}
    if any(day < window_start for day in selected_dates):
        for _, row in _read_rows(archive, "stop_times.txt"):
            times = [_stop_time_seconds(row[key]) for key in ("arrival_time", "departure_time") if row[key]]
            if times:
                trip_id = row["trip_id"]
                offsets[trip_id] = max(offsets.get(trip_id, 0), max(times) // SECONDS_PER_DAY)
    retained = set()
    all_trips = set()
    for _, row in _read_rows(archive, "trips.txt"):
        trip_id = row["trip_id"]
        if not trip_id or trip_id in all_trips:
            raise ValueError(f"missing or duplicate GZM trip_id {trip_id!r}")
        all_trips.add(trip_id)
        mask = masks.get(row["service_id"], 0)
        days = {day for index, day in enumerate(selected_dates)
                if mask & (1 << index) and day + timedelta(days=offsets.get(trip_id, 0)) >= window_start}
        if not days:
            continue
        retained.add(trip_id)
        identity = {key: value for key, value in row.items() if key != "service_id"}
        if trip_identity.setdefault(trip_id, identity) != identity:
            raise ValueError(f"GZM trip identity differs across dates: {trip_id}")
        trip_dates.setdefault(trip_id, set()).update(days)
    return retained, all_trips


def _check_stop_times(archive, retained, all_trips, signatures, known_stops):
    component_signatures = {}
    seen = set()
    offset = 0
    overnight = 0
    for _, row in _read_rows(archive, "stop_times.txt"):
        trip = row["trip_id"]
        if trip not in all_trips:
            raise ValueError(f"GZM stop_time references missing trip {trip}")
        for key in ("arrival_time", "departure_time"):
            if row[key]:
                seconds = _stop_time_seconds(row[key])
                offset = max(offset, seconds // SECONDS_PER_DAY)
                if key == "departure_time" and trip in retained and seconds >= SECONDS_PER_DAY:
                    overnight += 1
        if trip not in retained:
            continue
        key = (trip, int(row["stop_sequence"]))
        if key in seen or row["stop_id"] not in known_stops:
            raise ValueError(f"duplicate stop sequence or missing GZM stop: {key}")
        seen.add(key)
        count, digest = component_signatures.get(trip, (0, 0))
        component_signatures[trip] = (count + 1, digest + _row_digest(row))
    if set(component_signatures) != retained:
        raise ValueError("GZM has an active trip without stop_times")
    for trip, signature in component_signatures.items():
        if signatures.setdefault(trip, signature) != signature:
            raise ValueError(f"GZM trip stop sequence or times differ across dates: {trip}")
    return offset, overnight


def _calendar_plan(paths, window_start, through, service_start):
    plan = calendar_window_evidence(paths, service_start, through)
    dates_by_component = [
        [date.fromisoformat(day) for day, services in dates.items() if services]
        for dates in plan["activeServicesByComponent"].values()
    ]
    if any(not dates for dates in dates_by_component):
        raise ValueError("GZM component list includes a redundant or non-serving archive")
    served = set(plan["serviceDates"])
    if any(
        (window_start + timedelta(days=index)).isoformat() not in served
        for index in range((through - window_start).days + 1)
    ):
        raise ValueError("GZM requested date has no verified scheduled service")
    return dates_by_component


def build_gzm_calendar_bundle(paths, output, window_start, through, *, service_start=None):
    """Preserve trip and network IDs, deriving only service IDs from actual dates.

    Pass components in order of increasing precedence for overlapping dates.
    """
    service_start = service_start or window_start
    if not service_start <= window_start <= through or (through - service_start).days > 31:
        raise ValueError("invalid GZM calendar window")
    paths = [Path(path) for path in paths]
    output = Path(output)
    if len(paths) < 2 or output.resolve() in {path.resolve() for path in paths}:
        raise ValueError("GZM bundle requires multiple components and a separate output")
    dates_by_component = _calendar_plan(paths, window_start, through, service_start)
    trip_dates, trip_identity, signatures, routes = {}, {}, {}, {}
    component_evidence, selections = [], []
    maximum_offset = overnight_rows = 0
    for path, dates in zip(paths, dates_by_component, strict=True):
        digest, size = validate_gtfs_archive(path)
        with zipfile.ZipFile(path) as archive:
            names = archive.namelist()
            if len(names) != len(set(names)) or set(names) - TABLES - CALENDAR_TABLES - SOURCE_ONLY_TABLES:
                raise ValueError("GZM archive has an unsupported table or duplicate ZIP member")
            retained, all_trips = _read_component_trips(archive, dates, trip_dates, trip_identity, window_start)
            stop_rows = [row for _, row in _read_rows(archive, "stops.txt")]
            known_stops = {row["stop_id"] for row in stop_rows}
            if len(known_stops) != len(stop_rows) or "" in known_stops or any(
                row.get("parent_station") and row["parent_station"] not in known_stops
                for row in stop_rows
            ):
                raise ValueError("GZM stops contain duplicate IDs or missing parent stations")
            if "shapes.txt" in names:
                shape_ids = {row["shape_id"] for _, row in _read_rows(archive, "shapes.txt")}
            else:
                shape_ids = set()
            if any(shape and shape not in shape_ids
                   for shape in (trip_identity[trip].get("shape_id") for trip in retained)):
                raise ValueError("GZM active trip references a missing shape")
            offset, overnight = _check_stop_times(archive, retained, all_trips, signatures, known_stops)
            maximum_offset = max(maximum_offset, offset)
            overnight_rows += overnight
            component_routes = set()
            used_routes = {trip_identity[trip]["route_id"] for trip in retained}
            used_shapes = {trip_identity[trip].get("shape_id") for trip in retained}
            predecessor = dates[-1] < window_start
            for _, row in _read_rows(archive, "routes.txt"):
                key = row["route_id"]
                if predecessor and key not in used_routes:
                    continue
                component_routes.add(key)
                identity = {key: value for key, value in row.items() if key not in ROUTE_DISPLAY_FIELDS}
                if key in routes and routes[key][0] != identity:
                    raise ValueError(f"GZM route identity differs across dates: {key}")
                # Prefer the earliest published day over a prior overnight component.
                publication_date = next((day for day in dates if day >= window_start), None)
                precedence = (publication_date is None, publication_date or dates[0])
                if key not in routes or precedence < routes[key][1]:
                    routes[key] = (identity, precedence, row)
            if any(trip_identity[trip]["route_id"] not in component_routes for trip in retained):
                raise ValueError("GZM active trip references a missing route")
            component_evidence.append({
                "sha256": digest, "size": size, "serviceDates": [day.isoformat() for day in dates],
                "sourceOnlyTables": sorted(set(names) & SOURCE_ONLY_TABLES),
            })
            selections.append((retained, used_routes if predecessor else None, used_shapes if predecessor else None))
    if service_start > window_start - timedelta(days=maximum_offset):
        raise ValueError("GZM bundle lacks the prior service dates needed for overnight trips")

    service_patterns, assigned = {}, {}
    for trip, days in trip_dates.items():
        pattern = tuple(day.strftime("%Y%m%d") for day in sorted(days))
        key = "gzm-days-" + hashlib.sha256(",".join(pattern).encode("ascii")).hexdigest()
        service_patterns[key] = pattern
        assigned[trip] = key
    exceptions = [
        {"service_id": key, "date": day, "exception_type": "1"}
        for key, dates in sorted(service_patterns.items()) for day in dates
    ]
    output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=".gzm-merge-", dir=output.parent) as temp:
        parts = []
        for index, (path, selection) in enumerate(zip(paths, selections, strict=True)):
            retained, filtered_routes, filtered_shapes = selection
            part = Path(temp) / f"{index}.zip"
            with zipfile.ZipFile(path) as source, zipfile.ZipFile(part, "w", zipfile.ZIP_DEFLATED) as dest:
                for name in sorted(set(source.namelist()) & TABLES):
                    if name == "trips.txt":
                        rows = ((fields, row | {"service_id": assigned[row["trip_id"]]})
                                for fields, row in _read_rows(source, name) if row["trip_id"] in retained)
                    elif name == "stop_times.txt":
                        rows = ((fields, row) for fields, row in _read_rows(source, name)
                                if row["trip_id"] in retained)
                    elif name == "routes.txt":
                        rows = ((fields, routes[row["route_id"]][2]) for fields, row in _read_rows(source, name)
                                if filtered_routes is None or row["route_id"] in filtered_routes)
                    elif name == "shapes.txt" and filtered_shapes is not None:
                        rows = ((fields, row) for fields, row in _read_rows(source, name)
                                if row["shape_id"] in filtered_shapes)
                    else:
                        with source.open(name) as reader, dest.open(name, "w", force_zip64=True) as writer:
                            for block in iter(lambda: reader.read(1024 * 1024), b""):
                                writer.write(block)
                        continue
                    first = next(rows, None)
                    if first is not None:
                        fields, first_row = first
                        _write_rows(dest, name, fields, chain((first_row,), (row for _, row in rows)))
                _write_rows(dest, "calendar_dates.txt", ("service_id", "date", "exception_type"), exceptions)
            parts.append(part)
        merge_gtfs_feed_bundle(parts, output)
    return {
        "window": [window_start.isoformat(), through.isoformat()],
        "serviceStart": service_start.isoformat(), "components": component_evidence,
        "tripCount": len(trip_dates), "stopTimeCount": sum(count for count, _ in signatures.values()),
        "servicePatterns": len(service_patterns), "overnightStopTimeRows": overnight_rows,
        "maximumDayOffset": maximum_offset,
    }


def resolve_bundle(cache, source, catalog, start, through, validator):
    """Resolve dated components using bounded cache slots and verify their union."""
    from urllib.parse import urlsplit
    from dynamic_resource_resolver import DynamicResourceError, resolve_gtfs_resource
    from gtfs_early_validation import UnusableGTFS
    from artifact_provenance import immutable_file_path
    from pipeline_observability import OperationMonitor

    key = source["id"]
    first = start - timedelta(days=1)
    days = [first + timedelta(days=i) for i in range((through-first).days+1)]
    wanted = set(days)
    components = []
    resources = []

    def collect(resource):
        if urlsplit(resource.url).scheme != "https" or urlsplit(resource.url).netloc != urlsplit(catalog).netloc:
            raise UnusableGTFS("unexpected GZM catalog origin")
        resources.append(resource)
        return False

    try:
        resolve_gtfs_resource(source, accept=collect)
    except DynamicResourceError:
        if not resources:
            raise

    def include(path, digest):
        with zipfile.ZipFile(path) as archive:
            masks = service_date_masks(archive, days)
        served = {day for i, day in enumerate(days) if any(mask & (1 << i) for mask in masks.values())}
        if served & wanted:
            pinned = immutable_file_path(path, digest)
            if pinned.is_symlink() or not pinned.samefile(path):
                raise UnusableGTFS("GZM component alias mismatch")
            components.append((pinned, digest))
            wanted.difference_update(served)

    state = cache.state(key) or {}
    previous = cache.root / key / "current.zip"
    predecessor = key + "-previous"
    # Preserve the last verified overnight input before rotating bounded slots.
    inputs = (state.get("sourceVersion") or {}).get("inputs", [])
    for index in range(24):
        slot = f"{key}-part-{index}"
        prior = cache.state(slot) or {}
        if prior.get("sha256") not in inputs:
            continue
        path = cache.root / slot / "current.zip"
        if not path.is_file() or path.is_symlink():
            continue
        with zipfile.ZipFile(path) as archive:
            if not any(service_date_masks(archive, [first]).values()):
                continue
        digest, size = validate_gtfs_archive(path)
        if digest == prior["sha256"] and size == prior.get("size"):
            cache.resolve(predecessor, str(path), source_version={"sha256": digest})
            break

    for index, resource in enumerate(resources):
        item = cache.resolve(
            f"{key}-part-{index}", resource.url,
            source_version={"dynamicVersion": resource.version},
            allow_stale=False, metadata_probe=False,
        )
        include(item.path, item.state["sha256"])
        print(f"[GTFSCache] source={key} component={index} status={item.status} reason={item.reason}", flush=True)
        if not wanted:
            break

    if wanted == {first}:
        if previous.is_file() and not (state.get("sourceVersion") or {}).get("bundle"):
            digest, size = validate_gtfs_archive(previous)
            if digest == state.get("sha256") and size == state.get("size"):
                cache.resolve(predecessor, str(previous), source_version={"sha256": digest})
        old = cache.state(predecessor) or {}
        path = cache.root / predecessor / "current.zip"
        if path.is_file():
            digest, size = validate_gtfs_archive(path)
            if digest == old.get("sha256") and size == old.get("size"):
                include(path, digest)
    if wanted:
        raise UnusableGTFS(f"GZM calendar window missing {sorted(wanted)}")
    components.reverse()
    version = {"bundle": 1, "from": first.isoformat(), "through": through.isoformat(),
               "inputs": [digest for _, digest in components]}
    if state.get("sourceVersion") == version and previous.is_file():
        digest, size = validate_gtfs_archive(previous, validator=validator)
        if digest == state.get("sha256") and size == state.get("size"):
            from gtfs_source_cache import ArtifactResult
            print(f"[GTFSCache] source={key} stage=bundle status=REUSED", flush=True)
            return ArtifactResult(key, previous, "unchanged", "verified bundle", state)
    with tempfile.TemporaryDirectory(dir=cache.root, prefix=".gzm-") as directory:
        output = Path(directory) / "bundle.zip"
        paths = [path for path, _ in components]
        if len(paths) == 1:
            output = paths[0]
        else:
            with OperationMonitor("calendar-bundle", stage="early-gtfs-validation", provider_id=key,
                                  interval_seconds=45):
                report = build_gzm_calendar_bundle(paths, output, start, through, service_start=first)
            if [entry["sha256"] for entry in report["components"]] != version["inputs"]:
                raise UnusableGTFS("GZM input changed while merging")
            print(f"[GTFSCache] source={key} stage=bundle status=REBUILT trips={report['tripCount']} stopTimes={report['stopTimeCount']}", flush=True)
        return cache.resolve(key, str(output), state_url=catalog, source_version=version,
                             validator=validator, force_download=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--from", dest="window_start", required=True, type=date.fromisoformat)
    parser.add_argument("--through", required=True, type=date.fromisoformat)
    parser.add_argument("--service-start", type=date.fromisoformat)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("components", nargs="+", type=Path)
    args = parser.parse_args()
    print(json.dumps(build_gzm_calendar_bundle(
        args.components, args.output, args.window_start, args.through,
        service_start=args.service_start,
    ), sort_keys=True))


if __name__ == "__main__":
    main()
