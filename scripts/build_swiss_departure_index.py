#!/usr/bin/env python3
"""Build per-stop Swiss GTFS Static indexes consumed by the Worker."""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import shutil
import zipfile
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

if __package__:
    from .build_stop_packages import load_gtfs_archive, record_input_provenance
    from .gtfs_csv import normalized_dict_reader
else:
    from build_stop_packages import load_gtfs_archive, record_input_provenance
    from gtfs_csv import normalized_dict_reader


def rows(archive: zipfile.ZipFile, name: str):
    with archive.open(name) as raw:
        yield from normalized_dict_reader((line.decode("utf-8-sig") for line in raw))


def distance_meters(a_lat, a_lon, b_lat, b_lon):
    radius = 6_371_000
    d_lat = math.radians(b_lat - a_lat)
    d_lon = math.radians(b_lon - a_lon)
    value = math.sin(d_lat / 2) ** 2 + math.cos(math.radians(a_lat)) * math.cos(math.radians(b_lat)) * math.sin(d_lon / 2) ** 2
    return 2 * radius * math.asin(math.sqrt(value))


def filename(stop_id: str) -> str:
    return hashlib.sha256(stop_id.encode("utf-8")).hexdigest() + ".json"


def stop_payload_matches(previous_path: Path, payload: dict) -> bool:
    """Return whether a prior stop file has the same data apart from fetch time."""
    if (previous_path.parent.is_symlink() or previous_path.is_symlink()
            or not previous_path.is_file()):
        return False
    try:
        previous = json.loads(previous_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        return False
    if not isinstance(previous, dict):
        return False
    previous_feed = previous.get("staticFeed")
    current_feed = payload.get("staticFeed")
    if not isinstance(previous_feed, dict) or not isinstance(current_feed, dict):
        return False
    previous = {**previous, "staticFeed": {**previous_feed}}
    current = {**payload, "staticFeed": {**current_feed}}
    previous["staticFeed"].pop("fetchedAt", None)
    current["staticFeed"].pop("fetchedAt", None)
    return previous == current


def service_active(service: dict | None, date: str) -> bool:
    if not service:
        return False
    if date in service["exceptions"]:
        return service["exceptions"][date] == 1
    if not service["startDate"] <= date <= service["endDate"]:
        return False
    return bool(service["weekdays"][datetime.strptime(date, "%Y%m%d").weekday()])


def stop_time_targets(all_stops: dict[str, dict[str, str]], selected: dict[str, dict[str, str]]):
    """Map each source stop_id to the selected Swiss output stops that consume it."""
    members_by_parent: dict[str, list[str]] = defaultdict(list)
    for stop_id, stop in all_stops.items():
        parent_station = (stop.get("parent_station") or "").strip()
        if parent_station:
            members_by_parent[parent_station].append(stop_id)

    targets: dict[str, list[str]] = defaultdict(list)
    for output_stop_id, stop in selected.items():
        parent_station = (stop.get("parent_station") or "").strip()
        platform_code = (stop.get("platform_code") or "").strip()
        source_stop_ids = (
            members_by_parent.get(parent_station, [output_stop_id])
            if parent_station and not platform_code
            else [output_stop_id]
        )
        for source_stop_id in source_stop_ids:
            targets[source_stop_id].append(output_stop_id)
    return targets


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--gtfs-url", required=True)
    parser.add_argument("--cities", default="config/swiss-cities.json")
    parser.add_argument("--output", default="docs/data/swiss-static")
    parser.add_argument("--reuse-from")
    args = parser.parse_args()

    output = Path(args.output)
    reuse_from = Path(args.reuse_from) if args.reuse_from else None
    if reuse_from is not None and (reuse_from.is_symlink() or not reuse_from.is_dir()):
        parser.error("--reuse-from must be an existing regular directory")
    shutil.rmtree(output, ignore_errors=True)
    (output / "stops").mkdir(parents=True)
    cities = json.loads(Path(args.cities).read_text())
    with load_gtfs_archive(args.gtfs_url) as archive:
            feed_info = next(rows(archive, "feed_info.txt"), {}) if "feed_info.txt" in archive.namelist() else {}
            all_stops = {row["stop_id"]: row for row in rows(archive, "stops.txt") if row.get("stop_id")}
            selected = {}
            for stop_id, stop in all_stops.items():
                try:
                    latitude, longitude = float(stop["stop_lat"]), float(stop["stop_lon"])
                except (KeyError, TypeError, ValueError):
                    continue
                if any(distance_meters(latitude, longitude, city["latitude"], city["longitude"]) <= city["radiusMeters"] for city in cities):
                    selected[stop_id] = stop
            routes = {row["route_id"]: row for row in rows(archive, "routes.txt")}
            trips = {row["trip_id"]: row for row in rows(archive, "trips.txt")}
            calendar = {row["service_id"]: {"startDate": row["start_date"], "endDate": row["end_date"], "weekdays": [int(row[day]) for day in ("monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday")], "exceptions": {}} for row in rows(archive, "calendar.txt")}
            for row in rows(archive, "calendar_dates.txt"):
                calendar.setdefault(row["service_id"], {"startDate": "00000000", "endDate": "99999999", "weekdays": [0] * 7, "exceptions": {}})["exceptions"][row["date"]] = int(row["exception_type"])
            departure_dates = [
                (datetime.now(ZoneInfo("Europe/Zurich")).date() + timedelta(days=offset)).strftime("%Y%m%d")
                for offset in (-1, 0, 1)
            ]
            departures = defaultdict(list)
            coverage_by_stop = defaultdict(set)
            coverage_by_service = {
                service_id: {
                    day for day in departure_dates
                    if (service["startDate"] <= day <= service["endDate"] and any(service["weekdays"]))
                    or service["exceptions"].get(day) == 1
                }
                for service_id, service in calendar.items()
            }
            targets = stop_time_targets(all_stops, selected)
            relevant_trips = set()
            for row in rows(archive, "stop_times.txt"):
                stop_id = row.get("stop_id")
                if stop_id not in targets or not row.get("departure_time"):
                    continue
                trip = trips.get(row["trip_id"])
                if not trip:
                    continue
                route = routes.get(trip.get("route_id"), {})
                relevant_trips.add(row["trip_id"])
                service_id = trip.get("service_id")
                service = calendar.get(service_id)
                coverage = coverage_by_service.get(service_id)
                if coverage:
                    for output_stop_id in targets[stop_id]:
                        coverage_by_stop[output_stop_id].update(coverage)
                for service_date in departure_dates:
                    if service_active(service, service_date):
                        item = {"tripId": row["trip_id"], "routeId": trip.get("route_id", ""), "line": route.get("route_short_name") or route.get("route_long_name") or trip.get("route_id", ""), "destination": trip.get("trip_headsign") or "", "departureTime": row["departure_time"], "serviceDate": service_date, "transportType": transport_type(route.get("route_type"))}
                        for output_stop_id in targets[stop_id]:
                            departures[output_stop_id].append(item.copy())
            terminals = {}
            for row in rows(archive, "stop_times.txt"):
                if row.get("trip_id") in relevant_trips:
                    terminals[row["trip_id"]] = row.get("stop_id", "")
            generated = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
            manifest = {"schemaVersion": 1, "generatedAt": generated, "stopCount": len(selected), "stops": {}}
            reused_stop_files = 0
            written_stop_files = 0
            for stop_id, stop in selected.items():
                items = departures.get(stop_id, [])
                for item in items:
                    if not item["destination"]:
                        item["destination"] = all_stops.get(terminals.get(item["tripId"]), {}).get("stop_name") or "Unbekanntes Ziel"
                payload = {"staticFeed": {"version": feed_info.get("feed_version") or feed_info.get("feed_start_date"), "fetchedAt": generated}, "timezone": "Europe/Zurich", "stop": {"id": stop_id, "name": stop.get("stop_name", ""), "platform": stop.get("platform_code") or None}, "departures": items}
                name = filename(stop_id)
                previous_path = reuse_from / "stops" / name if reuse_from is not None else None
                if previous_path is not None and stop_payload_matches(previous_path, payload):
                    reused_stop_files += 1
                else:
                    (output / "stops" / name).write_text(
                        json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
                    )
                    written_stop_files += 1
                manifest["stops"][stop_id] = name
            (output / "manifest.json").write_text(json.dumps(manifest, ensure_ascii=False, separators=(",", ":")))
            print(
                f"[SwissStatic] stop-files total={len(selected)} reused={reused_stop_files} "
                f"written={written_stop_files}"
            )

            # Also generate city-level compact index for iOS client (like Netherlands pattern)
            city_output = output.parent / "departures"
            city_output.mkdir(parents=True, exist_ok=True)
            for city in cities:
                city_id = city["id"]
                city_lat = city["latitude"]
                city_lon = city["longitude"]
                city_radius = city["radiusMeters"]
                city_stops: dict[str, list[dict]] = {}
                covered_dates = set()
                for stop_id, stop in selected.items():
                    try:
                        lat, lon = float(stop["stop_lat"]), float(stop["stop_lon"])
                    except (KeyError, TypeError, ValueError):
                        continue
                    if distance_meters(lat, lon, city_lat, city_lon) <= city_radius:
                        covered_dates.update(coverage_by_stop.get(stop_id, ()))
                        items = departures.get(stop_id, [])
                        if items:
                            stop_key = stop_id.split(":")[-1] if ":" in stop_id else stop_id
                            city_stops[stop_key] = [
                                {"t": d["tripId"], "r": d["routeId"], "h": d["destination"] or d["line"],
                                 "d": trips.get(d["tripId"], {}).get("direction_id", "0"),
                                 "p": d["departureTime"]}
                                for d in items
                            ]
                payload = {"generatedAt": generated, "stops": city_stops, "coveredDates": sorted(
                    datetime.strptime(day, "%Y%m%d").date().isoformat() for day in covered_dates
                )}
                (city_output / f"{city_id}.json").write_text(
                    json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
                )

            record_input_provenance(output.parent, "swiss", args.gtfs_url, archive)


def transport_type(route_type: str | None):
    try:
        value = int(route_type or "")
    except ValueError:
        return None

    if value == 0 or 900 <= value < 1_000:
        return "tram"
    if value == 1 or 400 <= value < 500:
        return "subway"
    if value == 2 or 100 <= value < 200:
        return "train"
    if value == 3 or 700 <= value < 800:
        return "bus"
    if value == 4 or 1_000 <= value < 1_100:
        return "ferry"
    return None


if __name__ == "__main__":
    main()
