"""Read-only coverage contract for every published city before activation.

Created by Anton on 2026-10-10.
"""

from __future__ import annotations

import json
import sqlite3
from contextlib import closing
from datetime import date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

from scripts.artifact_provenance import artifact_provenance
from scripts.build_stop_packages import nl_city_ids
from scripts.external_gtfs import load_external_cities, load_external_gtfs_sources
from scripts.release_integrity import unavailable_sources
from scripts.release_state import verify_candidate_stop_data
from scripts.static_departures_fallback import FALLBACK_PROFILE, excluded_fallback_providers
from services.static_departures_runtime import load_release_manifest
from services.gtfs_board_window import service_day_epoch
from services.vbb_overlay_provider import VBBOverlayProviderAdapter


class CityCoverageError(ValueError):
    """A release has invalid city coverage or cannot route its published stops."""


def read_object(path: Path) -> dict:
    payload = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(payload, dict):
        raise CityCoverageError(f"invalid JSON object: {path}")
    return payload


def release_payload(release: Path) -> dict:
    path = release / "release.json"
    if not path.is_file():
        path = release / "release-metadata.json"
    return read_object(path)


def stop_data_root(release: Path) -> Path:
    payload = release_payload(release)
    entry = payload.get("stopData", {})
    relative = entry.get("path", "stop-data") if isinstance(entry, dict) else entry
    return (release / str(relative)).resolve(strict=True)


def city_manifest(root: Path) -> dict[str, dict]:
    rows = read_object(root / "manifest.json").get("cities")
    if not isinstance(rows, list) or not rows:
        raise CityCoverageError("supported city manifest is empty")
    cities = {str(row["id"]): row for row in rows if isinstance(row, dict) and row.get("id")}
    if len(cities) != len(rows):
        raise CityCoverageError("supported city manifest contains duplicate or invalid IDs")
    return cities


def _package_cities(repository: Path) -> set[str]:
    sources = load_external_gtfs_sources(repository / "config/external-gtfs-sources.json")
    cities = {str(city["id"]) for source in sources
              if source.get("importIntoStaticDepartures") is not True
              for city in load_external_cities(source, repository)}
    cities.update(str(city["id"]) for city in json.loads((repository / "config/swiss-cities.json").read_text()))
    cities.update(nl_city_ids(json.loads((repository / "config/cities.json").read_text())))
    return cities


def package_generation(payload: dict) -> str:
    generated = str(payload.get("generatedAt", ""))
    if len(generated) == 8 and generated.isdigit():
        return datetime.strptime(generated, "%Y%m%d").date().isoformat()
    try:
        instant = datetime.fromisoformat(generated.replace("Z", "+00:00"))
        if instant.tzinfo is not None:
            instant = instant.astimezone(ZoneInfo(str(payload.get("timezone") or "Europe/Berlin")))
        return instant.date().isoformat()
    except ValueError:
        return ""


def scheduled_stop(
    connection, city: str, prefixes: tuple[str, ...], *,
    catalog: str = "city_stops", temporal: str = "", today: date,
    exact: bool = False, through: date | None = None,
    provider_id: str | None = None, stop_id: str | None = None, timezone_name: str = "Europe/Berlin",
) -> str | None:
    """Find one scheduled public stop with indexed lookups, including namespaces."""
    stop_column = "stop_id" if exact else "canonical_stop_id"
    raw_matches = " OR ".join(f"rs.{stop_column}=?||cs.stop_id" for _ in prefixes)
    provider_filter = " AND cs.provider_id=?" if provider_id is not None else ""
    ownership_filter = ""
    if provider_id is not None:
        try:
            connection.execute("SELECT 1 FROM provider_entities LIMIT 0")
            connection.execute(f"SELECT 1 FROM {catalog} LIMIT 0")
        except sqlite3.OperationalError as error:
            raise CityCoverageError(
                f"provider ownership metadata is missing for schedule probe: {provider_id}"
            ) from error
        ownership_filter = """
            AND EXISTS (
                SELECT 1
                FROM provider_entities AS stop_owner
                JOIN provider_entities AS trip_owner
                  ON trip_owner.provider_id=stop_owner.provider_id
                 AND trip_owner.entity_type='trips'
                 AND trip_owner.key_1=t.trip_id
                WHERE stop_owner.provider_id=?
                  AND stop_owner.entity_type='raw_stops'
                  AND stop_owner.key_1=rs.stop_id
            )
        """
    if through is not None:
        zone = ZoneInfo(timezone_name)
        lower = datetime.combine(today, datetime.min.time(), zone).timestamp()
        upper = datetime.combine(through + timedelta(days=1), datetime.min.time(), zone).timestamp()
        connection.create_function("coverage_service_epoch", 1,
                                   lambda day: service_day_epoch(str(day), timezone_name),
                                   deterministic=True)
        calendar_filter = "coverage_service_epoch(a.service_date) + st.departure_seconds >= ? AND coverage_service_epoch(a.service_date) + st.departure_seconds < ?"
        bounds = (lower, upper)
    else:
        calendar_filter = "a.service_date>=?"
        bounds = (today.strftime("%Y%m%d"),)
    stop_filter = " AND cs.stop_id=?" if stop_id is not None else ""
    parameters = (
        city,
        *((provider_id,) if provider_id is not None else ()),
        *((stop_id,) if stop_id is not None else ()),
        *prefixes,
        *bounds,
        *((provider_id,) if provider_id is not None else ()),
    )
    row = connection.execute(
        f"""SELECT cs.stop_id FROM {catalog} AS cs WHERE cs.city_id=?{provider_filter}{stop_filter} AND EXISTS (
            SELECT 1 FROM raw_stops AS rs WHERE ({raw_matches}) AND EXISTS (
                SELECT 1 FROM stop_times AS st JOIN trips AS t ON t.trip_id=st.trip_id
                WHERE st.raw_stop_id=rs.stop_id AND EXISTS (
                    SELECT 1 FROM {temporal}active_services AS a WHERE a.service_id=t.service_id AND {calendar_filter}
                ){ownership_filter}
            )
        ) ORDER BY cs.stop_id LIMIT 1""", parameters,
    ).fetchone()
    return str(row[0]) if row else None


def validate_city_coverage(
    release: Path,
    runtime: tuple[str, ...],
    repository: Path,
    *,
    reference: Path | None = None,
    validation_date: date | None = None,
    require_current_schedules: bool = False,
) -> dict:
    release = release.resolve(strict=True)
    today = validation_date or datetime.now(ZoneInfo("Europe/Berlin")).date()
    stop_root = stop_data_root(release)
    release_manifest_path = release / "release.json"
    full_database_candidate = not release_manifest_path.is_file()
    payload = release_payload(release)
    stop_manifest = read_object(stop_root / "manifest.json")
    if full_database_candidate and runtime:
        raise CityCoverageError("full SQLite candidate must not depend on provider runtime shards")
    cities = city_manifest(stop_root)
    if stop_manifest.get("releaseID") != payload.get("releaseID"):
        raise CityCoverageError("candidate stop-data generation does not match releaseID")
    database = release / "departures.sqlite"
    if not database.is_file():
        label = "full departures database" if full_database_candidate else "complete fallback database"
        raise CityCoverageError(f"{label} is missing")
    fallback_reference = payload.get("fallbackDatabase")
    if reference is not None and not full_database_candidate and not isinstance(fallback_reference, dict):
        raise CityCoverageError("candidate has no pinned fallback database reference")
    digest = None
    size = database.stat().st_size
    if fallback_reference is not None:
        if fallback_reference.get("path") != "departures.sqlite" or fallback_reference.get("size") != size:
            raise CityCoverageError("fallback database identity/size does not match candidate")
        if isinstance(fallback_reference.get("fileIdentity"), dict):
            from scripts.transaction_file_seal import TransactionFileSeal

            actual_identity = TransactionFileSeal.capture_identity(database).record(database)
            if fallback_reference.get("fileIdentity") != actual_identity.get("fileIdentity"):
                raise CityCoverageError("fallback database file identity does not match candidate")
        else:
            digest, size = artifact_provenance(database)
            if fallback_reference.get("sha256") != digest:
                raise CityCoverageError("fallback database hash does not match candidate")
    package_cities = _package_cities(repository)
    sealed_package_check = full_database_candidate and reference is not None
    dutch_cities = set()
    if sealed_package_check and package_cities & cities.keys():
        if stop_root != release / "stop-data":
            raise CityCoverageError("sealed candidate must use the canonical stop-data directory")
        dutch_cities = set(
            nl_city_ids(json.loads((repository / "config/cities.json").read_text(encoding="utf-8")))
        )
        verify_candidate_stop_data(release)
    manifest = None if full_database_candidate else load_release_manifest(release, provider_ids=runtime)
    common_database = database if full_database_candidate else manifest.common_database_path
    checks = []
    package_checks = []
    smoke_checks = []
    package_count = 0
    with closing(sqlite3.connect(database.resolve().as_uri() + "?mode=ro", uri=True)) as legacy, \
         closing(sqlite3.connect(common_database.resolve().as_uri() + "?mode=ro", uri=True)) as common:
        metadata = dict(legacy.execute("SELECT key,value FROM metadata"))
        excluded = set()
        compact_fallback = metadata.get("fallbackProfile") == FALLBACK_PROFILE
        if require_current_schedules and compact_fallback:
            raise CityCoverageError(
                "candidate departures database omits providers served only by shard runtime"
            )
        if full_database_candidate and metadata.get("fallbackProfile") == FALLBACK_PROFILE:
            raise CityCoverageError("full SQLite candidate is marked as a shard-only fallback")
        if compact_fallback:
            try:
                shard_ids = json.loads(metadata.get("shardProviderIDs", "[]"))
                excluded_ids = json.loads(metadata.get("excludedProviderIDs", "[]"))
                expected = set(excluded_fallback_providers(repository, runtime))
                if not isinstance(shard_ids, list) or set(shard_ids) != set(runtime) or not isinstance(excluded_ids, list) or set(excluded_ids) != expected:
                    raise ValueError("provider set mismatch")
                excluded = expected
            except (ValueError, TypeError) as error:
                raise CityCoverageError("compact fallback provider contract mismatch") from error
        if metadata.get("releaseID") != payload.get("releaseID") or metadata.get("stopDataReleaseID") != stop_manifest.get("releaseID") or metadata.get("stopDataManifestVersion") != stop_manifest.get("version"):
            raise CityCoverageError("fallback database generation does not match candidate")
        start, end = metadata.get("validFrom", ""), metadata.get("validThrough", "")
        if not start or not end:
            raise CityCoverageError("fallback schedule coverage bounds are missing")
        try:
            fallback_start = date.fromisoformat(start)
            fallback_end = date.fromisoformat(end)
        except ValueError as error:
            raise CityCoverageError("fallback schedule coverage bounds are invalid") from error
        if fallback_start > fallback_end:
            raise CityCoverageError("fallback schedule coverage bounds are reversed")
        if require_current_schedules and not (
            fallback_start <= today and fallback_end >= today + timedelta(days=1)
        ):
            raise CityCoverageError("fallback schedule does not cover today and tomorrow")
        registry = load_external_gtfs_sources(repository / "config/external-gtfs-sources.json")
        skipped = unavailable_sources(registry, stop_manifest.get("skippedSources", {}))
        excluded.update(skipped)
        required_modes = {(str(source["id"]), str(city["id"]))
                          for source in registry
                          if source.get("importIntoStaticDepartures") is True and str(source["id"]) not in excluded
                          for city in load_external_cities(source, repository) if str(city["id"]) in cities}
        actual_modes = {(str(row[0]), str(row[1])) for row in legacy.execute("SELECT provider_id,city_id FROM provider_city_modes")}
        if any(provider in skipped for provider, _city in actual_modes):
            raise CityCoverageError("fallback database contains mappings for unavailable providers")
        if not required_modes <= actual_modes:
            raise CityCoverageError("fallback database lost configured city/provider mappings: " + repr(sorted(required_modes - actual_modes)))
        for city, entry in sorted(cities.items()):
            path = (stop_root / str(entry.get("url", ""))).resolve(strict=True)
            if not path.is_relative_to(stop_root):
                raise CityCoverageError(f"stop package escapes candidate: {city}")
            stops = json.loads(path.read_text(encoding="utf-8"))
            ids = {str(item["id"]) for item in stops if isinstance(item, dict) and item.get("id")} if isinstance(stops, list) else set()
            if not ids or len(ids) != len(stops) or entry.get("stopCount", len(stops)) != len(stops):
                raise CityCoverageError(f"empty or incomplete candidate stop package: {city}")
            providers = {str(row[0]) for row in common.execute("SELECT provider_id FROM provider_city_modes WHERE city_id=?", (city,))}
            # Full-import candidates must be verified against the one shared
            # SQLite, even when the release also publishes provider shards for
            # RouteRecall. Shards are consulted only for legacy hybrid rollback.
            shard = compact_fallback and bool(providers) and providers <= set(runtime)
            sqlite_routed = full_database_candidate and bool(providers)
            if city in package_cities and not shard and not sqlite_routed:
                departures = read_object(stop_root / "departures" / f"{city}.json")
                if not isinstance(departures.get("stops"), dict) or not any(
                    isinstance(rows, list) and rows for rows in departures["stops"].values()
                ) and require_current_schedules:
                    raise CityCoverageError(f"package-only city has no schedule: {city}")
                if sealed_package_check and city in dutch_cities:
                    witnessed_dates = {
                        row.get("serviceDate")
                        for rows in departures["stops"].values() if isinstance(rows, list)
                        for row in rows if isinstance(row, dict) and row.get("p")
                        and isinstance(row.get("serviceDate"), str)
                    }
                    required_dates = {today.isoformat(), (today + timedelta(days=1)).isoformat()}
                    if not required_dates <= witnessed_dates:
                        raise CityCoverageError(f"Dutch package has no scheduled service for today and tomorrow: {city}")
                if not sealed_package_check and package_generation(departures) != stop_manifest.get("version"):
                    raise CityCoverageError(f"package-only city schedule belongs to a different generation: {city}")
                package_checks.append({"cityID": city, "stopCount": len(departures["stops"])})
                package_count += 1
                continue
            if VBBOverlayProviderAdapter.handles_city(city):
                adapter = VBBOverlayProviderAdapter(stop_root)
                instant = datetime.now(ZoneInfo("Europe/Berlin"))
                if validation_date is not None:
                    instant = datetime.combine(today, datetime.min.time(), ZoneInfo("Europe/Berlin"))
                until = instant + timedelta(days=1)
                try:
                    # Prefer the known public/native mapping, then inspect other public stops.
                    ordered = (["476861"] if "476861" in ids else []) + sorted(ids - {"476861"})
                    if require_current_schedules:
                        probe = next((stop for stop in ordered if adapter.board(city, stop, 1, instant, until)), None)
                        if not probe:
                            raise CityCoverageError("Berlin overlay has no scheduled public stop")
                        tomorrow_start = datetime.combine(
                            today + timedelta(days=1), datetime.min.time(), ZoneInfo("Europe/Berlin")
                        )
                        tomorrow_end = datetime.combine(
                            today + timedelta(days=2), datetime.min.time(), ZoneInfo("Europe/Berlin")
                        )
                        # Tomorrow's service may use a different stop or operate
                        # outside an arbitrary six-hour interval.
                        if not any(adapter.board(city, stop, 1, tomorrow_start, tomorrow_end)
                                   for stop in ordered):
                            raise CityCoverageError("Berlin overlay has no scheduled departures tomorrow")
                    else:
                        probe = ordered[0] if ordered else None
                finally:
                    adapter.close()
                checks.append({"cityID": city, "stopID": probe, "hasSchedule": require_current_schedules, "backend": "vbb-overlay", "from": instant.isoformat(), "to": until.isoformat()})
                continue
            connection = common if shard else legacy
            table = "provider_city_stops" if shard else "city_stops"
            routed = {str(row[0]) for row in connection.execute(f"SELECT stop_id FROM {table} WHERE city_id=?", (city,))}
            if not ids <= routed:
                raise CityCoverageError(f"candidate cannot route {len(ids - routed)} published stops: {city}")
            probe = None
            fixed_stops = {"wien": ("at:49:1876:0:1", "at:49:1320:5"),
                           "helsinki": ("fi-hsl:1040401",)}.get(city, ())
            smoke_expected = {stop: False for stop in fixed_stops}

            def select_scheduled(connection, prefixes, *, provider_id, catalog=None, **kwargs):
                for stop in fixed_stops:
                    smoke_expected[stop] |= bool(scheduled_stop(
                        connection, city, prefixes, stop_id=stop,
                        catalog=catalog or "provider_city_stops",
                        provider_id=provider_id, **kwargs))
                return scheduled_stop(
                    connection, city, prefixes,
                    catalog=catalog or "provider_city_stops",
                    provider_id=provider_id, **kwargs,
                )

            timezone = "Europe/Berlin"
            if shard:
                for provider in sorted(providers):
                    refs = manifest.providers[provider]
                    if not refs.temporal.valid_from or not refs.temporal.valid_through:
                        raise CityCoverageError(f"provider schedule coverage bounds are missing: {provider}")
                    try:
                        provider_start = date.fromisoformat(refs.temporal.valid_from)
                        provider_end = date.fromisoformat(refs.temporal.valid_through)
                    except ValueError as error:
                        raise CityCoverageError(f"provider schedule coverage bounds are invalid: {provider}") from error
                    if provider_start > provider_end:
                        raise CityCoverageError(f"provider schedule coverage bounds are reversed: {provider}")
                    if require_current_schedules and not (
                        provider_start <= today and provider_end >= today + timedelta(days=1)
                    ):
                        raise CityCoverageError(f"provider schedule does not cover today and tomorrow: {provider}")
                    with closing(sqlite3.connect(refs.structural.database_path.resolve().as_uri() + "?mode=ro", uri=True)) as structural:
                        structural.execute("ATTACH DATABASE ? AS calendar", (refs.temporal.database_path.resolve().as_uri() + "?mode=ro",))
                        structural.execute("ATTACH DATABASE ? AS catalog", (manifest.common_database_path.resolve().as_uri() + "?mode=ro",))
                        mode = common.execute("SELECT timezone,stop_id_prefix,mode FROM provider_city_modes WHERE city_id=? AND provider_id=?", (city, provider)).fetchone()
                        timezone = str(mode[0])
                        if require_current_schedules:
                            probe = select_scheduled(
                                structural,
                                tuple(dict.fromkeys(("", str(mode[1])))),
                                catalog="catalog.provider_city_stops",
                                temporal="calendar.",
                                today=today,
                                through=fallback_end,
                                timezone_name=timezone,
                                provider_id=provider,
                                exact=mode[2] == "exact-stop-with-parent-fallback",
                            )
                        else:
                            probe = sorted(ids)[0] if ids else None
                        if probe:
                            break
            else:
                modes = legacy.execute(
                    "SELECT provider_id,timezone,stop_id_prefix,mode "
                    "FROM provider_city_modes WHERE city_id=? ORDER BY provider_id",
                    (city,),
                ).fetchall()
                if require_current_schedules:
                    for provider, provider_timezone, prefix, mode in modes:
                        timezone = str(provider_timezone)
                        probe = select_scheduled(
                            legacy,
                            tuple(dict.fromkeys(("", str(prefix)))),
                            today=today,
                            through=fallback_end,
                            timezone_name=timezone,
                            exact=mode == "exact-stop-with-parent-fallback",
                            provider_id=str(provider),
                        )
                        if probe:
                            break
                else:
                    probe = sorted(ids)[0] if ids else None
            smoke_checks.extend({"cityID": city, "stopID": stop, "hasSchedule": expected}
                                for stop, expected in smoke_expected.items())
            checks.append({"cityID": city, "stopID": probe or sorted(ids)[0], "hasSchedule": bool(probe) and require_current_schedules, "timezone": timezone, "backend": "shard" if shard else ("sqlite" if full_database_candidate else "fallback"), "from": today.isoformat() + "T00:00:00", "to": end + "T23:59:59"})
    cities_with_unavailable_providers = {
        str(city["id"]) for source in registry if str(source["id"]) in skipped
        for city in load_external_cities(source, repository)
    }
    return {"status": "PASS", "releaseID": payload["releaseID"], "supportedCities": len(cities), "citiesWithUnavailableProviders": sorted(cities_with_unavailable_providers), "apiCities": len(checks), "packageCities": package_count, "scheduleFreshnessRequired": require_current_schedules, "databaseMode": "full-sqlite" if full_database_candidate else "hybrid-fallback", "checks": checks, "packageChecks": package_checks, "smokeChecks": smoke_checks, "fallbackDatabaseVersion": metadata["databaseVersion"], "fallbackSHA256": digest}


def require_preserved_schedules(candidate: dict, rollback: dict) -> None:
    candidate_checks = {row["cityID"]: row for row in candidate["checks"]}
    lost = {
        row["cityID"]
        for row in rollback["checks"]
        if row["hasSchedule"]
        and row["cityID"] in candidate_checks
        and not candidate_checks[row["cityID"]]["hasSchedule"]
    }
    if lost:
        raise CityCoverageError(
            "candidate lost schedules for retained cities: " + ", ".join(sorted(lost))
        )
