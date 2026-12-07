"""Read-only consumer gates and exact-container recovery for release activation."""

from __future__ import annotations

import argparse
import json
import subprocess
from pathlib import Path


ROUTE_PROBE = '''
import json
import os
import sys
from pathlib import Path
from urllib.parse import quote, urlencode
from urllib.request import urlopen
root = "http://127.0.0.1:8091/routerecall/v1"
pointer = None
expected_release = None
if sys.argv[1:] == ["--shared-release"]:
    pointer = Path(os.environ["ROUTERECALL_RELEASE_POINTER"])
    expected_release = pointer.resolve(strict=True)
for city, line in (("berlin", "100"), ("wuppertal", "635")):
    with urlopen(root + "/lines/search?" + urlencode(dict(city=city, line=line)), timeout=15) as response:
        if response.status != 200:
            raise RuntimeError("Germany search did not return HTTP 200")
        payload = json.load(response)
    selected = next(item for item in payload["lines"]
                    if item.get("providerID") == "germany" and item.get("patterns"))
    if expected_release is not None and selected.get("releaseID") != expected_release.name:
        raise RuntimeError("RouteRecall search is serving a stale or unexpected transit release")
    pattern = selected["patterns"][0]["id"]
    path = "/lines/" + quote(selected["id"], safe="") + "/patterns/" + quote(pattern, safe="")
    with urlopen(root + path + "?" + urlencode(dict(city=city)), timeout=15) as response:
        if response.status != 200:
            raise RuntimeError("Germany pattern did not return HTTP 200")
        payload = json.load(response)
        if not payload["pattern"].get("stops"):
            raise RuntimeError("Germany pattern has no stops")
        if expected_release is not None and payload.get("line", {}).get("releaseID") != expected_release.name:
            raise RuntimeError("RouteRecall pattern is serving a stale or unexpected transit release")
if pointer is not None and pointer.resolve(strict=True) != expected_release:
    raise RuntimeError("Active transit release changed during RouteRecall readiness")
'''


ROUTE_CAPABILITY_PROBE = '''
import os
import sys
import types

try:
    import routerecall_api as api
    import routerecall_transit_revalidation as transit
except Exception:
    print("unknown")
    raise SystemExit(0)

pool_type = getattr(transit, "TransitReleaseRepositoryPool", None)
if pool_type is None or getattr(api, "TransitReleaseRepositoryPool", None) is None:
    print("unsupported")
    raise SystemExit(0)
if getattr(api, "TransitReleaseRepositoryPool") is not pool_type:
    print("unknown")
    raise SystemExit(0)

create_code = getattr(getattr(api, "create_server", None), "__code__", None)
serve_code = getattr(getattr(api, "serve", None), "__code__", None)
handler = getattr(api, "RouteRecallHandler", None)
get_code = getattr(getattr(handler, "do_GET", None), "__code__", None)
repository_code = getattr(getattr(pool_type, "repository", None), "__code__", None)
create_defaults = getattr(getattr(api, "create_server", None), "__kwdefaults__", None)
expected_pointer = os.environ.get("ROUTERECALL_RELEASE_POINTER")
current_pointer = getattr(api, "CURRENT_RELEASE_POINTER", None)
if any(code is None for code in (create_code, serve_code, get_code, repository_code)) \
        or not isinstance(create_defaults, dict) or not expected_pointer or current_pointer is None:
    print("unknown")
    raise SystemExit(0)

def contains_constant(code, expected):
    pending = [code]
    while pending:
        value = pending.pop()
        if value == expected:
            return True
        if isinstance(value, types.CodeType):
            pending.extend(value.co_consts)
        elif isinstance(value, (tuple, frozenset)):
            pending.extend(value)
    return False

supported = (
    str(current_pointer) == expected_pointer
    and "create_server" in serve_code.co_names
    and str(create_defaults.get("release_pointer")) == expected_pointer
    and "release_pointer" in create_code.co_varnames
    and "TransitReleaseRepositoryPool" in create_code.co_names
    and contains_constant(create_code, "repository_pool")
    and "getattr" in get_code.co_names
    and "repository" in get_code.co_names
    and contains_constant(get_code, "repository_pool")
    and {"pointer", "resolve"}.issubset(repository_code.co_names)
    and contains_constant(repository_code, "departures.sqlite")
    and contains_constant(repository_code, "stop-data")
)
print("supported" if supported else "unknown")
'''


LEGACY_SMOKE_EXPECTATION = '''
from datetime import datetime, timedelta
import time
from zoneinfo import ZoneInfo
from static_departures_api import Database
from gtfs_board_window import BOARD_EPOCH_SQL, board_predicate

def local_calendar_day_window(timezone_name, local_date=None):
    zone = ZoneInfo(timezone_name)
    day = local_date or datetime.now(zone).date()
    start = datetime.combine(day, datetime.min.time(), zone)
    end = datetime.combine(day + timedelta(days=1), datetime.min.time(), zone)
    return start, end

def smoke_expectation(database_path, city, stop, limit=3, required_lines=()):
    database = Database(database_path)
    try:
        mode, timezone_name, _, _ = database.city_departure_mode(city)
        start, end = local_calendar_day_window(timezone_name)
        prewarm_started = time.monotonic()
        connection = database._connection()
        if mode == "exact-stop-with-parent-fallback":
            stop_ids = database._query_stop_ids(city, stop)
            stop_column = "s.raw_stop_id"
        else:
            stop_ids = database._canonical_stop_candidates(city, stop)
            stop_column = "rs.canonical_stop_id"
        scheduled = False
        scheduled_line_epochs = {}
        if stop_ids:
            ownership_predicate = database._provider_stop_ownership_predicate("rs", "t")
            ownership_clause = "AND " + ownership_predicate if ownership_predicate else ""
            ownership_parameters = (city,) if ownership_predicate else ()
            time_predicate, time_parameters = board_predicate(
                connection,
                timezone_name,
                start,
                end - timedelta(microseconds=1),
            )
            placeholders = ",".join("?" for _ in stop_ids)
            stop_predicate = f"{stop_column} IN ({placeholders})"
            scheduled = connection.execute(
                "SELECT 1 FROM stop_times s "
                "JOIN raw_stops rs ON rs.stop_id=s.raw_stop_id "
                "JOIN trips t ON t.trip_id=s.trip_id "
                "JOIN active_services a ON a.service_id=t.service_id "
                "WHERE " + stop_predicate + " " + ownership_clause + " AND " + time_predicate + " LIMIT 1",
                (*stop_ids, *ownership_parameters, *time_parameters),
            ).fetchone() is not None
            if required_lines:
                line_expression = "COALESCE(NULLIF(r.short_name,''),NULLIF(r.long_name,''),t.route_id)"
                line_placeholders = ",".join("?" for _ in required_lines)
                rows = connection.execute(
                    f"SELECT {line_expression}, MIN({BOARD_EPOCH_SQL}) "
                    "FROM stop_times s "
                    "JOIN raw_stops rs ON rs.stop_id=s.raw_stop_id "
                    "JOIN trips t ON t.trip_id=s.trip_id "
                    "JOIN active_services a ON a.service_id=t.service_id "
                    "LEFT JOIN routes r ON r.route_id=t.route_id "
                    "WHERE " + stop_predicate + " " + ownership_clause +
                    f" AND {line_expression} IN ({line_placeholders}) AND " + time_predicate +
                    f" GROUP BY {line_expression}",
                    (*stop_ids, *ownership_parameters, *required_lines, *time_parameters),
                ).fetchall()
                scheduled_line_epochs = {
                    str(line): float(epoch)
                    for line, epoch in rows
                    if line is not None and epoch is not None
                }
        # Use the runtime board query itself to resolve parent stops and provider ownership,
        # and to warm the exact SQLite access path before the timed HTTP readiness request.
        database.board(
            city,
            stop,
            limit,
            start,
            end - timedelta(microseconds=1),
        )
        for departure_epoch in scheduled_line_epochs.values():
            route_start = datetime.fromtimestamp(departure_epoch - 15, ZoneInfo(timezone_name))
            route_end = datetime.fromtimestamp(departure_epoch + 15, ZoneInfo(timezone_name))
            database.board(city, stop, 100, route_start, route_end)
        prewarm_seconds = time.monotonic() - prewarm_started
        return start, end, timezone_name, scheduled, prewarm_seconds, scheduled_line_epochs
    finally:
        if database.connection is not None:
            database.connection.close()
'''


STATIC_PROBE = LEGACY_SMOKE_EXPECTATION + '''
import json, os, sys, time
from urllib.parse import urlencode
from urllib.request import urlopen
root = "http://127.0.0.1:8080"
def get(path):
    with urlopen(root + path, timeout=15) as response:
        if response.status != 200:
            raise RuntimeError("HalteWecker endpoint did not return HTTP 200")
        return json.load(response)
expected, raw_providers = sys.argv[1:]
purpose = os.environ.get("HALTEWECKER_READINESS_PURPOSE", "candidate")
if purpose not in {"candidate", "baseline", "rollback"}:
    raise RuntimeError("invalid readiness purpose")
require_vienna_schedule = purpose == "candidate"
providers = tuple(raw_providers.split(","))
providers = tuple(value for value in providers if value)
configured_providers = tuple(
    value for value in os.environ.get("HALTEWECKER_STATIC_DEPARTURES_PROVIDER_IDS", "").split(",") if value
)
if configured_providers != providers:
    raise RuntimeError("runtime provider contract mismatch")
metadata = get("/static-departures/health").get("database", {})
if metadata.get("releaseID") != expected:
    raise RuntimeError("runtime release mismatch")
runtime_mode = os.environ.get("HALTEWECKER_EXPECTED_RUNTIME_MODE", "legacy")
if runtime_mode == "legacy" and os.environ.get("HALTEWECKER_STATIC_DEPARTURES_SHADOW_RUNTIME", "0").strip().lower() in {"1", "true", "yes", "on"}:
    raise RuntimeError("legacy runtime unexpectedly enables provider shadow queries")
if runtime_mode == "legacy" and os.environ.get("DEPARTURES_DATABASE", "") != "/data/current-release/departures.sqlite":
    raise RuntimeError("legacy runtime is not reading the active shared departures SQLite")
if runtime_mode == "hybrid":
    if metadata.get("runtimeMode") != "hybrid" or metadata.get("fallbackReleaseID") != expected:
        raise RuntimeError("rollback runtime has no validated full fallback database")
elif metadata.get("runtimeMode") in {"provider", "hybrid"} or metadata.get("fallbackReleaseID"):
    raise RuntimeError("runtime is not using the shared departures database")
elif metadata.get("fallbackProfile") == "hybrid-only":
    raise RuntimeError("runtime departures database omits provider schedules")
for city in ("duisburg", "dusseldorf"):
    payload = get("/static-stop-data/stops/" + city + ".json")
    if not isinstance(payload, list) or not payload:
        raise RuntimeError("empty stop package: " + city)
get("/static-stop-data/transit-radar-cities.json")
for city, stop in (
    ("wien", "at:49:1876:0:1"),
    ("wien", "at:49:1320:5"),
    ("helsinki", "fi-hsl:1040401"),
):
    required_lines = ("U1", "U3") if city == "wien" and stop == "at:49:1320:5" else ()
    start, end, zone, scheduled, sql_prewarm_seconds, scheduled_lines = smoke_expectation(
        os.environ.get("DEPARTURES_DATABASE", "/data/departures-current.sqlite"),
        city, stop, 3, required_lines)
    if require_vienna_schedule and city == "wien" and not scheduled:
        raise RuntimeError("missing required Vienna departures: " + stop)
    missing_lines = set(required_lines) - set(scheduled_lines)
    if require_vienna_schedule and missing_lines:
        raise RuntimeError("missing required Vienna scheduled lines: " + ",".join(sorted(missing_lines)))
    if not require_vienna_schedule and city == "wien" and (not scheduled or missing_lines):
        # Existing timetable gaps must not prevent replacement or restoration.
        # HTTP, release identity and SQL/API agreement remain mandatory below.
        print("[Readiness] purpose=%s city=wien stop=%s status=WARN scheduled=%s missing_lines=%s" % (
            purpose, stop, scheduled, ",".join(sorted(missing_lines)) or "none"))
    if required_lines:
        print("[Readiness] city=wien scheduled_lines=%s" % (",".join(sorted(scheduled_lines)) or "none"))
    request_end = end - timedelta(microseconds=1)
    http_started = time.monotonic()
    payload = get("/static-departures/board?" + urlencode(dict(
        cityID=city, stopID=stop, limit=3,
        **{"from": start.isoformat(), "to": request_end.isoformat()})))
    http_seconds = time.monotonic() - http_started
    departures = payload.get("departures")
    if not isinstance(departures, list) or (scheduled and not departures):
        raise RuntimeError("empty departures response: " + city + "/" + stop)
    from static_departures_api import departure_datetime
    epochs = [departure_datetime(row, zone).timestamp() for row in departures]
    if epochs != sorted(epochs) or any(not start.timestamp() <= value < end.timestamp() for value in epochs):
        raise RuntimeError("invalid departure times: " + city + "/" + stop)
    lines = [str(row.get("line") or "") for row in departures]
    print("[Readiness] city=%s stop=%s sql_prewarm_seconds=%.3f http_seconds=%.3f scheduled=%s departures=%d lines=%s" % (
        city, stop, sql_prewarm_seconds, http_seconds, scheduled, len(departures), ",".join(lines)))
    for line, departure_epoch in scheduled_lines.items():
        route_start = datetime.fromtimestamp(departure_epoch - 15, ZoneInfo(zone))
        route_end = datetime.fromtimestamp(departure_epoch + 15, ZoneInfo(zone))
        route_payload = get("/static-departures/board?" + urlencode(dict(
            cityID="wien", stopID="at:49:1320:5", limit=100,
            **{"from": route_start.isoformat(), "to": route_end.isoformat()})))
        route_departures = route_payload.get("departures")
        if not isinstance(route_departures, list):
            raise RuntimeError("invalid scheduled Wien line board: " + line)
        from static_departures_api import departure_datetime
        matching = [row for row in route_departures
                    if str(row.get("line") or "") == line
                    and abs(departure_datetime(row, zone).timestamp() - departure_epoch) <= 1]
        if not matching:
            raise RuntimeError("scheduled Wien line is missing from API board: " + line)
        print("[Readiness] city=wien line=%s scheduled=True api_match=True" % line)
'''


def docker(*arguments: str) -> str:
    return subprocess.check_output(["docker", *arguments], text=True)


def route_capability(container: str) -> str:
    command = [
        "docker", "exec", "-e", "PYTHONDONTWRITEBYTECODE=1", container,
        "python3", "-c", ROUTE_CAPABILITY_PROBE,
    ]
    try:
        result = subprocess.run(command, capture_output=True, check=False, text=True)
    except (OSError, subprocess.SubprocessError):
        return "unknown"
    if result.returncode != 0:
        return "unknown"
    capability = result.stdout.strip()
    return capability if capability in {"supported", "unsupported", "unknown"} else "unknown"


def container_state(container: str) -> dict:
    return json.loads(docker("inspect", container))[0]


def require_identity(container: str, expected_image: str, expected_id: str) -> None:
    state = container_state(container)
    if state["Image"] != expected_image or state["Id"] != expected_id:
        raise RuntimeError("RouteRecall container/image changed during release activation")


def check_route(container: str, image: str, identifier: str) -> None:
    require_identity(container, image, identifier)
    docker("exec", container, "python3", "-c", ROUTE_PROBE)
    require_identity(container, image, identifier)


def check_shared_route(container: str, image: str, identifier: str) -> None:
    state = container_state(container)
    if state["Image"] != image or state["Id"] != identifier:
        raise RuntimeError("RouteRecall container/image changed during shared SQLite activation")
    environment = dict(
        value.split("=", 1)
        for value in state.get("Config", {}).get("Env", [])
        if "=" in value
    )
    if environment.get("ROUTERECALL_PROVIDER_RUNTIME") != "0":
        raise RuntimeError("RouteRecall still has provider-shard runtime enabled")
    if environment.get("ROUTERECALL_DATABASE") != "/data/haltewecker/current-release/departures.sqlite":
        raise RuntimeError("RouteRecall is not configured for the shared departures SQLite")
    if environment.get("ROUTERECALL_RELEASE_POINTER") != "/data/haltewecker/current-release":
        raise RuntimeError("RouteRecall release pointer is not the shared release pointer")
    docker("exec", container, "python3", "-c", ROUTE_PROBE, "--shared-release")
    require_identity(container, image, identifier)


def reload_route(container: str, image: str, identifier: str) -> None:
    require_identity(container, image, identifier)
    docker("restart", container)
    require_identity(container, image, identifier)


def stop_data_root(release_root: str) -> Path:
    root = Path(release_root).resolve(strict=True)
    release_manifest = root / "release.json"
    if release_manifest.is_file():
        payload = json.loads(release_manifest.read_text(encoding="utf-8"))
        entry = payload["stopData"]
        relative = entry.get("path", "stop-data") if isinstance(entry, dict) else entry
    else:
        metadata_path = root / "release-metadata.json"
        if not metadata_path.is_file():
            raise RuntimeError(f"release metadata is missing: {root}")
        metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
        if metadata.get("releaseID") != root.name:
            raise RuntimeError(f"release metadata ID does not match directory: {root}")
        relative = "stop-data"
    return (root / str(relative or "stop-data")).resolve(strict=True)


def restore_route(container: str, image: str, identifier: str, *, reload: bool = False) -> None:
    """Restore only the captured container; never build, pull or substitute an image."""
    previous = container_state(identifier)
    if previous["Image"] != image:
        raise RuntimeError("original RouteRecall container is unavailable; operator recovery required")
    try:
        current = container_state(container)
    except subprocess.CalledProcessError:
        # A replacement may have removed the name, but not the captured container.
        docker("rename", identifier, container)
        docker("start", container)
        require_identity(container, image, identifier)
        return
    if current["Id"] == identifier:
        if reload:
            reload_route(container, image, identifier)
        elif not current.get("State", {}).get("Running", True):
            docker("start", container)
        require_identity(container, image, identifier)
        return
    failed_name = container + "-failed-activation-" + current["Id"][:12]
    docker("stop", "--time", "10", container)
    docker("rename", container, failed_name)
    docker("rename", identifier, container)
    docker("start", container)
    require_identity(container, image, identifier)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "consumer",
        choices=("route", "shared-route", "haltewecker", "restore-route", "reload-route", "route-capability", "stop-data-root"),
    )
    parser.add_argument("--container", default="")
    parser.add_argument("--image", default="")
    parser.add_argument("--container-id", default="")
    parser.add_argument("--release-id", default="")
    parser.add_argument("--providers", default="")
    parser.add_argument("--runtime-mode", choices=("legacy", "hybrid"), default="legacy")
    parser.add_argument("--purpose", choices=("candidate", "baseline", "rollback"), default="candidate")
    parser.add_argument("--release-root", default="")
    parser.add_argument("--reload", action="store_true")
    args = parser.parse_args()
    if args.consumer == "stop-data-root":
        if not args.release_root:
            parser.error("--release-root is required")
        print(stop_data_root(args.release_root))
        return
    if not args.container:
        parser.error("--container is required")
    if args.consumer == "route-capability":
        print(route_capability(args.container))
    elif args.consumer == "route":
        check_route(args.container, args.image, args.container_id)
    elif args.consumer == "shared-route":
        check_shared_route(args.container, args.image, args.container_id)
    elif args.consumer == "restore-route":
        restore_route(args.container, args.image, args.container_id, reload=args.reload)
    elif args.consumer == "reload-route":
        reload_route(args.container, args.image, args.container_id)
    else:
        print(docker("exec", "-e", f"HALTEWECKER_EXPECTED_RUNTIME_MODE={args.runtime_mode}",
                     "-e", f"HALTEWECKER_READINESS_PURPOSE={args.purpose}", args.container, "python3", "-c", STATIC_PROBE, args.release_id, args.providers))


if __name__ == "__main__":
    main()
