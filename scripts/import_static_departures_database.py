#!/usr/bin/env python3
"""Import German GTFS into an isolated, query-oriented SQLite snapshot."""

from __future__ import annotations

try:
    from .austrian_artifacts import resolve_austrian_artifact_components, resolve_austrian_artifacts
    from .austrian_rollover import OPERATOR_ASSIGNMENTS, build_window_scoped_archive
except ImportError:
    from austrian_artifacts import resolve_austrian_artifact_components, resolve_austrian_artifacts
    from austrian_rollover import OPERATOR_ASSIGNMENTS, build_window_scoped_archive

import argparse
import hashlib
import json
import os
import sqlite3
import stat
import sys
import tempfile
import time
import uuid
import zipfile
from contextlib import nullcontext
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from types import MappingProxyType

if __package__:
    from .build_german_departure_index import (
        DEFAULT_TIMEZONE, connect, load_city_aliases,
        ImportStageRunner, populate_active_services, populate_gtfs, resolve_canonical_stops,
        service_window, update_terminal_stops,
    )
    from .build_stop_packages import load_cities, load_gtfs_archive, nl_city_ids
    from .artifact_provenance import artifact_provenance, file_artifact_provenance
    from .austrian_sources import DEFAULT_REGISTRY, load_austrian_sources, public_stop_id
    from .gtfs_agency import agency_scoped_archive, source_scoped_archive

    from .normalized_provider_artifact import (
        NormalizedArtifactError,
        load_existing_for_raw_sha,
        provider_enabled as normalized_artifact_provider_enabled,
        static_departures_feature_enabled,
    )
    from .static_provider_artifact import (
        feature_enabled as static_provider_artifact_feature_enabled,
        load_or_build_static_provider_artifacts,
    )

    from .external_gtfs import (
        authenticated_external_request,
        external_city_ids,
        load_external_cities,
        load_external_gtfs_sources,
        parse_external_gtfs_url_args,
        validate_external_gtfs_source,
    )
    from .static_departures_ownership import (
        ensure_provider_entity_lookup_index,
        has_ownership_schema,
        rebuild_city_departure_modes,
        rebuild_city_stops,
        register_city_mode,
        register_city_stops,
    )
    from .pipeline_observability import OperationMonitor
else:
    from build_german_departure_index import (
        DEFAULT_TIMEZONE, connect, load_city_aliases,
        ImportStageRunner, populate_active_services, populate_gtfs, resolve_canonical_stops,
        service_window, update_terminal_stops,
    )
    from build_stop_packages import load_cities, load_gtfs_archive, nl_city_ids
    from artifact_provenance import artifact_provenance, file_artifact_provenance
    from austrian_sources import DEFAULT_REGISTRY, load_austrian_sources, public_stop_id
    from gtfs_agency import agency_scoped_archive, source_scoped_archive

    from normalized_provider_artifact import (
        NormalizedArtifactError,
        load_existing_for_raw_sha,
        provider_enabled as normalized_artifact_provider_enabled,
        static_departures_feature_enabled,
    )
    from static_provider_artifact import (
        feature_enabled as static_provider_artifact_feature_enabled,
        load_or_build_static_provider_artifacts,
    )

    from external_gtfs import (
        authenticated_external_request,
        external_city_ids,
        load_external_cities,
        load_external_gtfs_sources,
        parse_external_gtfs_url_args,
        validate_external_gtfs_source,
    )
    from static_departures_ownership import (
        ensure_provider_entity_lookup_index,
        has_ownership_schema,
        rebuild_city_departure_modes,
        rebuild_city_stops,
        register_city_mode,
        register_city_stops,
    )
    from pipeline_observability import OperationMonitor


REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
if str(REPOSITORY_ROOT) not in sys.path:
    sys.path.insert(0, str(REPOSITORY_ROOT))
from scripts.static_departures_fallback import FALLBACK_PROFILE, excluded_fallback_providers


def _record_austrian_rollover_evidence(
    manifest_path: Path,
    evidence_by_source: Mapping[str, dict[str, object]],
) -> None:
    manifest_path = Path(manifest_path)
    try:
        mode = manifest_path.lstat().st_mode
    except FileNotFoundError as error:
        raise ValueError("Austrian artifact manifest disappeared before rollover evidence commit") from error
    if not stat.S_ISREG(mode):
        raise ValueError("Austrian artifact manifest must be a regular file")

    def unique_fields(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError(f"Austrian artifact manifest contains duplicate field {key!r}")
            result[key] = value
        return result

    payload = json.loads(manifest_path.read_text(encoding="utf-8"), object_pairs_hook=unique_fields)
    entries = payload.get("sources") if isinstance(payload, dict) else None
    if not isinstance(entries, list):
        raise ValueError("Austrian artifact manifest has no sources array")
    indexed = {}
    for entry in entries:
        source_id = entry.get("source") if isinstance(entry, dict) else None
        if not isinstance(source_id, str) or source_id in indexed:
            raise ValueError("Austrian artifact manifest contains an invalid or duplicate source")
        indexed[source_id] = entry
    if set(evidence_by_source) - set(indexed):
        raise ValueError("Austrian rollover evidence references a missing source")

    changed = False
    for source_id, evidence in evidence_by_source.items():
        entry = indexed[source_id]
        existing = entry.get("rolloverPreparationEvidence")
        if existing is not None and existing != evidence:
            raise ValueError(f"Conflicting Austrian rollover preparation evidence for {source_id}")
        if existing is None:
            entry["rolloverPreparationEvidence"] = evidence
            changed = True
    if not changed:
        return

    encoded = json.dumps(payload, ensure_ascii=False, indent=2) + "\n"
    descriptor, temporary_name = tempfile.mkstemp(prefix=".austrian-artifacts-", dir=manifest_path.parent)
    temporary_path = Path(temporary_name)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8") as stream:
            os.fchmod(stream.fileno(), stat.S_IMODE(mode))
            stream.write(encoded)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary_path, manifest_path)
        directory_descriptor = os.open(manifest_path.parent, os.O_RDONLY)
        try:
            os.fsync(directory_descriptor)
        finally:
            os.close(directory_descriptor)
    finally:
        temporary_path.unlink(missing_ok=True)


@dataclass(frozen=True)
class CityScopedStopIDPrefixes:
    prefixes_by_city: Mapping[str, Mapping[str, str]]
    _authoritative_city_ids: frozenset[str] = field(
        default_factory=frozenset,
        init=False,
        repr=False,
    )

    @classmethod
    def from_authoritative_provider_cities(
        cls,
        source_cities_by_provider: Mapping[str, list[dict[str, object]]],
        stop_id_prefixes: Mapping[str, str],
    ) -> "CityScopedStopIDPrefixes":
        prefixes_by_city: dict[str, dict[str, str]] = {}
        for provider_id in sorted(source_cities_by_provider):
            if provider_id not in stop_id_prefixes:
                raise ValueError(
                    f"Missing stop ID prefix for authoritative provider {provider_id}"
                )
            for city in source_cities_by_provider[provider_id]:
                city_id = city.get("id")
                if not isinstance(city_id, str) or not city_id:
                    raise ValueError(
                        f"Invalid city ID for authoritative provider {provider_id}"
                    )
                prefixes_by_city.setdefault(city_id, {})[provider_id] = str(
                    stop_id_prefixes[provider_id]
                )

        immutable_prefixes_by_city = MappingProxyType(
            {
                city_id: MappingProxyType(dict(provider_prefixes))
                for city_id, provider_prefixes in prefixes_by_city.items()
            }
        )
        result = cls(immutable_prefixes_by_city)
        object.__setattr__(
            result,
            "_authoritative_city_ids",
            frozenset(immutable_prefixes_by_city),
        )
        return result

    def authoritative_prefixes_for_city(
        self, city_id: str
    ) -> Mapping[str, str] | None:
        if city_id not in self._authoritative_city_ids:
            return None
        return self.prefixes_by_city.get(city_id)


def timed_stage(source: str, stage: str, callback):
    started = time.monotonic()
    provider_id = source.split(":", 1)[1] if source.startswith("austria:") else (
        source if source not in {"all", "external", "austria", "germany"} else None
    )
    print(
        f"[StaticDepartures] source={source} stage={stage} status=started",
        flush=True,
    )
    try:
        with OperationMonitor(
            f"static-departures:{stage}",
            stage="static-departures-import",
            provider_id=provider_id,
        ):
            result = callback()
    except Exception:
        print(
            f"[StaticDepartures] source={source} stage={stage} status=failed "
            f"duration={time.monotonic() - started:.2f}s",
            flush=True,
        )
        raise
    print(
        f"[StaticDepartures] source={source} stage={stage} status=completed "
        f"duration={time.monotonic() - started:.2f}s",
        flush=True,
    )
    return result


def _external_window_timezone(
    sources_path: Path,
    url_by_provider: dict[str, str],
) -> str:
    """Pick the service-window timezone for an external import.

    Prefers the configured timezone of the sole external provider; falls back
    to the default Europe/Berlin window timezone otherwise.
    """
    sources = load_external_gtfs_sources(sources_path)
    if len(url_by_provider) == 1:
        provider_id = next(iter(url_by_provider))
        for source in sources:
            if str(source.get("id")) == provider_id:
                timezone_name = source.get("timezone")
                if isinstance(timezone_name, str) and timezone_name.strip():
                    return timezone_name.strip()
    return DEFAULT_TIMEZONE


def configured_external_city_ids(cities_path: Path, swiss_cities_path: Path) -> set[str]:
    cities = load_cities(cities_path)
    excluded = nl_city_ids(cities)
    excluded.update(
        str(city["id"])
        for city in cities
        if city.get("packageMode") in {"austrian", "external"}
    )
    if swiss_cities_path.exists():
        excluded.update(str(city["id"]) for city in load_cities(swiss_cities_path))
    external_sources_path = REPOSITORY_ROOT / "config" / "external-gtfs-sources.json"
    if external_sources_path.exists():
        excluded.update(
            external_city_ids(
                load_external_gtfs_sources(external_sources_path),
                REPOSITORY_ROOT,
            )
        )
    return excluded


def populate_city_memberships(
    connection: sqlite3.Connection,
    stop_data: Path,
    included_city_ids: set[str] | None = None,
    excluded_city_ids: set[str] | None = None,
    provider_id: str | None = None,
) -> set[str]:
    manifest_path = stop_data / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    cities = manifest.get("cities")
    if not isinstance(cities, list):
        raise ValueError("Stop manifest must contain a cities array.")

    city_ids: set[str] = set()
    for city in cities:
        if not isinstance(city, dict) or not isinstance(city.get("id"), str):
            raise ValueError("Stop manifest contains an invalid city entry.")
        city_id = city["id"]
        if included_city_ids is not None and city_id not in included_city_ids:
            continue
        if excluded_city_ids and city_id in excluded_city_ids:
            continue
        if city_id in city_ids:
            raise ValueError(f"Conflicting canonical city ID in stop manifest: {city_id}")
        package_path = stop_data / str(city.get("url", ""))
        if not package_path.is_file():
            raise ValueError(f"Missing stop package for {city_id}: {package_path}")
        package = json.loads(package_path.read_text(encoding="utf-8"))
        if not isinstance(package, list):
            raise ValueError(f"Invalid stop package for {city_id}")
        memberships: list[tuple[str, str]] = []
        stop_ids: set[str] = set()
        for stop in package:
            if not isinstance(stop, dict) or not stop.get("id"):
                continue
            stop_ids.add(str(stop["id"]))
            stop_ids.update(str(alias) for alias in stop.get("sourceStopIDs", []) if alias)
        memberships.extend((city_id, stop_id) for stop_id in sorted(stop_ids))
        connection.executemany(
            "INSERT OR IGNORE INTO city_stops(city_id, stop_id) VALUES (?, ?)",
            memberships,
        )
        if provider_id is not None:
            register_city_stops(connection, provider_id, memberships)
        city_ids.add(city_id)
    connection.commit()
    return city_ids


def populate_german_city_memberships(
    connection: sqlite3.Connection,
    stop_data: Path,
    excluded_city_ids: set[str],
    provider_id: str = "germany",
    included_city_ids: set[str] | None = None,
) -> set[str]:
    return populate_city_memberships(
        connection,
        stop_data,
        included_city_ids=included_city_ids,
        excluded_city_ids=excluded_city_ids,
        provider_id=provider_id,
    )


def _supplemental_stop_provider(
    connection: sqlite3.Connection,
    city_id: str,
    stop: dict[str, object],
    prefix_by_provider: dict[str, str],
) -> str | None:
    """Resolve explicit ownership for an official catalog-only stop."""
    provider_id = str(stop.get("staticDepartureProviderID", "") or "").strip()
    if not provider_id:
        return None
    configured = provider_id in prefix_by_provider or connection.execute(
        """
        SELECT 1
        FROM provider_city_modes
        WHERE provider_id=? AND city_id=?
        """,
        (provider_id, city_id),
    ).fetchone() is not None
    if not configured:
        raise ValueError(
            f"Supplemental stop {city_id}/{stop.get('id')} "
            f"references unconfigured provider {provider_id}"
        )
    return provider_id


def populate_provider_city_memberships(
    connection: sqlite3.Connection,
    stop_data: Path,
    included_city_ids: set[str],
    stop_id_prefix_by_provider: dict[str, str] | None = None,
    indexed_ownership_lookup: bool = False,
    catalog_only_city_ids: set[str] | None = None,
    city_scoped_prefixes: CityScopedStopIDPrefixes | None = None,
) -> set[str]:
    """Map package memberships to the providers that own their GTFS stop IDs.

    City-scoped prefixes are used only for cities explicitly proven complete;
    all other cities retain the global provider-prefix fallback.
    """
    manifest = json.loads((stop_data / "manifest.json").read_text(encoding="utf-8"))
    cities = manifest.get("cities")
    if not isinstance(cities, list):
        raise ValueError("Stop manifest must contain a cities array.")
    if not has_ownership_schema(connection):
        return populate_city_memberships(
            connection,
            stop_data,
            included_city_ids=included_city_ids,
        )
    if indexed_ownership_lookup:
        return _populate_provider_city_memberships_indexed(
            connection,
            stop_data,
            included_city_ids,
            stop_id_prefix_by_provider,
            catalog_only_city_ids or set(),
            city_scoped_prefixes,
        )

    target_provider_ids = (
        frozenset(str(provider_id) for provider_id in stop_id_prefix_by_provider)
        if stop_id_prefix_by_provider is not None
        else None
    )

    city_ids: set[str] = set()
    for city in cities:
        if not isinstance(city, dict) or not isinstance(city.get("id"), str):
            raise ValueError("Stop manifest contains an invalid city entry.")
        city_id = str(city["id"])
        if city_id not in included_city_ids:
            continue
        package_path = stop_data / str(city.get("url", ""))
        package = json.loads(package_path.read_text(encoding="utf-8"))
        if not isinstance(package, list):
            raise ValueError(f"Invalid stop package for {city_id}")
        complete_prefix_by_provider = (
            city_scoped_prefixes.authoritative_prefixes_for_city(city_id)
            if city_scoped_prefixes is not None
            else None
        )
        prefix_by_provider = (
            dict(complete_prefix_by_provider)
            if complete_prefix_by_provider
            else dict(stop_id_prefix_by_provider or {})
        )
        candidate_prefix_by_provider = dict(prefix_by_provider)
        if not complete_prefix_by_provider:
            for provider_id, prefix in connection.execute(
                "SELECT provider_id, stop_id_prefix FROM provider_city_modes"
            ):
                candidate_prefix_by_provider.setdefault(str(provider_id), str(prefix))
        provider_local_scope = (
            target_provider_ids is not None
            and target_provider_ids < frozenset(candidate_prefix_by_provider)
        )
        for provider_id, prefix in connection.execute(
            "SELECT provider_id, stop_id_prefix FROM provider_city_modes WHERE city_id=?",
            (city_id,),
        ):
            prefix_by_provider.setdefault(str(provider_id), str(prefix))
        package_stop_ids: set[str] = set()
        owned_ids: dict[str, set[str]] = {}
        for stop in package:
            if not isinstance(stop, dict) or not stop.get("id"):
                continue
            stop_ids = {str(stop["id"])}
            stop_ids.update(str(alias) for alias in stop.get("sourceStopIDs", []) if alias)
            package_stop_ids.update(stop_ids)
            candidate_stop_ids = set(stop_ids)
            for prefix in prefix_by_provider.values():
                if prefix:
                    candidate_stop_ids.update(f"{prefix}{stop_id}" for stop_id in stop_ids)
            placeholders = ",".join("?" for _ in candidate_stop_ids)
            rows = connection.execute(
                """
                SELECT provider_id, key_1
                FROM provider_entities
                WHERE entity_type = 'raw_stops'
                  AND key_1 IN (%s)
                """ % placeholders,
                tuple(sorted(candidate_stop_ids)),
            )
            owners = [(str(provider), str(stop_id)) for provider, stop_id in rows]
            preferred_owners = [
                (provider, stop_id)
                for provider, stop_id in owners
                if prefix_by_provider.get(provider)
                and stop_id in {
                    f"{prefix_by_provider[provider]}{public_stop_id}"
                    for public_stop_id in stop_ids
                }
            ]
            if preferred_owners:
                owners = preferred_owners
            if provider_local_scope and len({provider for provider, _ in owners}) > 1:
                raise ValueError(
                    f"Ambiguous provider ownership for package stop "
                    f"{city_id}/{stop.get('id')}"
                )
            if target_provider_ids is not None:
                owners = [
                    owner
                    for owner in owners
                    if owner[0] in target_provider_ids
                ]
            if not owners:
                foreign_prefixed = {
                    provider_id
                    for provider_id, prefix in candidate_prefix_by_provider.items()
                    if target_provider_ids is not None
                    and provider_id not in target_provider_ids
                    and prefix
                    and any(str(stop_id).startswith(prefix) for stop_id in stop_ids)
                }
                if foreign_prefixed:
                    continue
                catalog_provider = _supplemental_stop_provider(
                    connection,
                    city_id,
                    stop,
                    prefix_by_provider,
                )
                if catalog_provider:
                    if (
                        target_provider_ids is not None
                        and catalog_provider not in target_provider_ids
                    ):
                        continue
                    owned_ids.setdefault(catalog_provider, set()).add(
                        str(stop["id"])
                    )
                    continue
                raise ValueError(
                    f"Could not resolve provider ownership for package stop "
                    f"{city_id}/{stop.get('id')}"
                )
            for provider, stop_id in owners:
                owned_ids.setdefault(provider, set()).add(stop_id)
            unresolved_public_id = str(stop["id"]) not in {stop_id for _, stop_id in owners}
            if unresolved_public_id:
                for provider, _ in owners:
                    owned_ids.setdefault(provider, set()).add(str(stop["id"]))

        memberships = [(city_id, stop_id) for stop_id in sorted(package_stop_ids)]
        connection.executemany(
            "INSERT OR IGNORE INTO city_stops(city_id, stop_id) VALUES (?, ?)",
            memberships,
        )
        for provider, stop_ids in owned_ids.items():
            register_city_stops(
                connection,
                provider,
                ((city_id, stop_id) for stop_id in sorted(stop_ids)),
            )
        city_ids.add(city_id)
    connection.commit()
    return city_ids


def _populate_provider_city_memberships_indexed(
    connection: sqlite3.Connection,
    stop_data: Path,
    included_city_ids: set[str],
    stop_id_prefix_by_provider: dict[str, str] | None,
    catalog_only_city_ids: set[str],
    city_scoped_prefixes: CityScopedStopIDPrefixes | None = None,
) -> set[str]:
    """Resolve scoped package ownership through one indexed TEMP set."""
    target_provider_ids = (
        frozenset(str(provider_id) for provider_id in stop_id_prefix_by_provider)
        if stop_id_prefix_by_provider is not None
        else None
    )
    manifest = json.loads((stop_data / "manifest.json").read_text(encoding="utf-8"))
    cities = manifest.get("cities")
    if not isinstance(cities, list):
        raise ValueError("Stop manifest must contain a cities array.")

    city_packages: list[
        tuple[
            str,
            list[dict[str, object]],
            dict[str, str],
            dict[str, str],
            bool,
        ]
    ] = []
    candidate_stop_ids: set[str] = set()
    for city in cities:
        if not isinstance(city, dict) or not isinstance(city.get("id"), str):
            raise ValueError("Stop manifest contains an invalid city entry.")
        city_id = str(city["id"])
        if city_id not in included_city_ids:
            continue
        package_path = stop_data / str(city.get("url", ""))
        package = json.loads(package_path.read_text(encoding="utf-8"))
        if not isinstance(package, list):
            raise ValueError(f"Invalid stop package for {city_id}")
        complete_prefix_by_provider = (
            city_scoped_prefixes.authoritative_prefixes_for_city(city_id)
            if city_scoped_prefixes is not None
            else None
        )
        prefix_by_provider = (
            dict(complete_prefix_by_provider)
            if complete_prefix_by_provider
            else dict(stop_id_prefix_by_provider or {})
        )
        candidate_prefix_by_provider = (
            dict(complete_prefix_by_provider)
            if complete_prefix_by_provider
            else dict(prefix_by_provider)
        )
        for provider_id, prefix in connection.execute(
            "SELECT provider_id, stop_id_prefix FROM provider_city_modes WHERE city_id=?",
            (city_id,),
        ):
            prefix_by_provider.setdefault(str(provider_id), str(prefix))
            candidate_prefix_by_provider.setdefault(str(provider_id), str(prefix))
        provider_local_scope = (
            target_provider_ids is not None
            and target_provider_ids < frozenset(candidate_prefix_by_provider)
        )
        typed_package = [stop for stop in package if isinstance(stop, dict)]
        catalog_only = city_id in catalog_only_city_ids or city.get("catalogOnly") is True
        city_packages.append(
            (
                city_id,
                typed_package,
                prefix_by_provider,
                candidate_prefix_by_provider,
                catalog_only,
            )
        )
        for stop in typed_package:
            if not stop.get("id"):
                continue
            stop_ids = {str(stop["id"])}
            stop_ids.update(str(alias) for alias in stop.get("sourceStopIDs", []) if alias)
            candidate_stop_ids.update(stop_ids)
            for prefix in candidate_prefix_by_provider.values():
                if prefix:
                    candidate_stop_ids.update(f"{prefix}{stop_id}" for stop_id in stop_ids)

    global_candidate_stop_ids: set[str] = set(candidate_stop_ids)
    for (
        _city_id,
        package,
        prefix_by_provider,
        _candidate_prefixes,
        _catalog_only,
    ) in city_packages:
        for stop in package:
            if not stop.get("id"):
                continue
            stop_ids = {str(stop["id"])}
            stop_ids.update(str(alias) for alias in stop.get("sourceStopIDs", []) if alias)
            for stop_id in stop_ids:
                global_candidate_stop_ids.add(stop_id)
                global_candidate_stop_ids.update(
                    f"{prefix}{stop_id}"
                    for prefix in prefix_by_provider.values()
                    if prefix
                )

    connection.execute(
        "DROP TABLE IF EXISTS temp.scoped_membership_candidate_stop_ids"
    )
    connection.execute(
        "DROP TABLE IF EXISTS temp.scoped_membership_stop_owners"
    )
    try:
        ensure_provider_entity_lookup_index(connection)
        connection.executescript(
            """
            CREATE TEMP TABLE scoped_membership_candidate_stop_ids(
                stop_id TEXT PRIMARY KEY
            ) WITHOUT ROWID;
            CREATE TEMP TABLE scoped_membership_stop_owners(
                stop_id TEXT NOT NULL,
                provider_id TEXT NOT NULL,
                PRIMARY KEY(stop_id, provider_id)
            ) WITHOUT ROWID;
            """
        )
        connection.executemany(
            "INSERT INTO scoped_membership_candidate_stop_ids(stop_id) VALUES (?)",
            ((stop_id,) for stop_id in sorted(candidate_stop_ids)),
        )
        connection.execute(
            """
            INSERT INTO scoped_membership_stop_owners(stop_id, provider_id)
            SELECT entities.key_1, entities.provider_id
            FROM provider_entities AS entities
            WHERE entities.entity_type = 'raw_stops'
              AND entities.key_1 IN (
                  SELECT stop_id FROM scoped_membership_candidate_stop_ids
              )
            """
        )
        owners_by_stop: dict[str, list[tuple[str, str]]] = {}
        def load_owners() -> None:
            owners_by_stop.clear()
            for stop_id, provider_id in connection.execute(
                "SELECT stop_id, provider_id FROM scoped_membership_stop_owners"
            ):
                owners_by_stop.setdefault(str(stop_id), []).append(
                    (str(provider_id), str(stop_id))
                )

        load_owners()
        additional_global_candidates = global_candidate_stop_ids - candidate_stop_ids
        if additional_global_candidates:
            connection.executemany(
                "INSERT OR IGNORE INTO scoped_membership_candidate_stop_ids(stop_id) VALUES (?)",
                ((stop_id,) for stop_id in sorted(additional_global_candidates)),
            )
            connection.execute(
                """
                INSERT OR IGNORE INTO scoped_membership_stop_owners(stop_id, provider_id)
                SELECT entities.key_1, entities.provider_id
                FROM provider_entities AS entities
                WHERE entities.entity_type = 'raw_stops'
                  AND entities.key_1 IN (
                      SELECT stop_id FROM scoped_membership_candidate_stop_ids
                  )
                """
            )
            load_owners()
    finally:
        connection.execute(
            "DROP TABLE IF EXISTS temp.scoped_membership_stop_owners"
        )
        connection.execute(
            "DROP TABLE IF EXISTS temp.scoped_membership_candidate_stop_ids"
        )

    city_ids: set[str] = set()
    for (
        city_id,
        package,
        prefix_by_provider,
        candidate_prefix_by_provider,
        catalog_only,
    ) in city_packages:
        package_stop_ids: set[str] = set()
        owned_ids: dict[str, set[str]] = {}
        for stop in package:
            if not stop.get("id"):
                continue
            stop_ids = {str(stop["id"])}
            stop_ids.update(str(alias) for alias in stop.get("sourceStopIDs", []) if alias)
            package_stop_ids.update(stop_ids)
            candidate_ids = set(stop_ids)
            for prefix in prefix_by_provider.values():
                if prefix:
                    candidate_ids.update(f"{prefix}{stop_id}" for stop_id in stop_ids)
            owners = [
                owner
                for candidate_id in sorted(candidate_ids)
                for owner in owners_by_stop.get(candidate_id, ())
            ]
            owners = sorted(set(owners))
            preferred_owners = [
                (provider, stop_id)
                for provider, stop_id in owners
                if prefix_by_provider.get(provider)
                and stop_id in {
                    f"{prefix_by_provider[provider]}{public_stop_id}"
                    for public_stop_id in stop_ids
                }
            ]
            if preferred_owners:
                owners = preferred_owners
            if provider_local_scope and len({provider for provider, _ in owners}) > 1:
                raise ValueError(
                    f"Ambiguous provider ownership for package stop "
                    f"{city_id}/{stop.get('id')}"
                )
            if target_provider_ids is not None:
                owners = [
                    owner
                    for owner in owners
                    if owner[0] in target_provider_ids
                ]
            if not owners:
                foreign_prefixed = {
                    provider_id
                    for provider_id, prefix in candidate_prefix_by_provider.items()
                    if target_provider_ids is not None
                    and provider_id not in target_provider_ids
                    and prefix
                    and any(str(stop_id).startswith(prefix) for stop_id in stop_ids)
                }
                if foreign_prefixed:
                    continue
                if catalog_only:
                    continue
                catalog_provider = _supplemental_stop_provider(
                    connection,
                    city_id,
                    stop,
                    prefix_by_provider,
                )
                if catalog_provider:
                    if (
                        target_provider_ids is not None
                        and catalog_provider not in target_provider_ids
                    ):
                        continue
                    owned_ids.setdefault(catalog_provider, set()).add(
                        str(stop["id"])
                    )
                    continue
                raise ValueError(
                    f"Could not resolve provider ownership for package stop "
                    f"{city_id}/{stop.get('id')}"
                )
            for provider, stop_id in owners:
                owned_ids.setdefault(provider, set()).add(stop_id)
            unresolved_public_id = str(stop["id"]) not in {
                stop_id for _, stop_id in owners
            }
            if unresolved_public_id:
                for provider, _ in owners:
                    owned_ids.setdefault(provider, set()).add(str(stop["id"]))

        memberships = [(city_id, stop_id) for stop_id in sorted(package_stop_ids)]
        connection.executemany(
            "INSERT OR IGNORE INTO city_stops(city_id, stop_id) VALUES (?, ?)",
            memberships,
        )
        for provider, stop_ids in owned_ids.items():
            register_city_stops(
                connection,
                provider,
                ((city_id, stop_id) for stop_id in sorted(stop_ids)),
            )
        city_ids.add(city_id)
    connection.commit()
    return city_ids


def configured_austrian_static_city_ids(cities_path: Path) -> set[str]:
    return {
        str(city["id"])
        for city in load_cities(cities_path)
        if city.get("packageMode") == "austrian"
        and city.get("staticDepartures") is True
    }


def import_austrian_operator_assignments(
    connection: sqlite3.Connection, archive: zipfile.ZipFile, prefix: str,
) -> None:
    if OPERATOR_ASSIGNMENTS not in archive.namelist():
        return
    connection.execute("""CREATE TABLE IF NOT EXISTS schedule_operators (
        operator_key TEXT PRIMARY KEY, agency_id TEXT NOT NULL, agency_name TEXT NOT NULL
    ) WITHOUT ROWID""")
    connection.execute("""CREATE TABLE IF NOT EXISTS trip_operator_assignments (
        trip_id TEXT NOT NULL REFERENCES trips(trip_id),
        from_date TEXT NOT NULL, through_date TEXT NOT NULL,
        operator_key TEXT NOT NULL REFERENCES schedule_operators(operator_key),
        PRIMARY KEY (trip_id, from_date), CHECK (from_date <= through_date)
    ) WITHOUT ROWID""")
    from csv import DictReader
    from io import TextIOWrapper

    with archive.open(OPERATOR_ASSIGNMENTS) as raw, TextIOWrapper(raw, encoding="utf-8", newline="") as stream:
        for row in DictReader(stream):
            trip_id = prefix + row["trip_id"]
            if connection.execute("SELECT 1 FROM trips WHERE trip_id=?", (trip_id,)).fetchone() is None:
                raise ValueError(f"Unknown Austrian operator assignment trip {trip_id!r}")
            agency_id = prefix + row["agency_id"] if row["agency_id"] else ""
            operator = agency_id, row["agency_name"]
            key = hashlib.sha256(json.dumps(operator, ensure_ascii=False).encode()).hexdigest()
            connection.execute("INSERT OR IGNORE INTO schedule_operators VALUES (?,?,?)", (key, *operator))
            connection.execute("INSERT INTO trip_operator_assignments VALUES (?,?,?,?)", (
                trip_id, row["from_date"], row["through_date"], key,
            ))


def _austrian_catalog_stop_evidence(
    stop_data: Path,
    source: Mapping[str, object],
) -> tuple[set[str], dict[str, object]]:
    """Resolve provider-owned stop IDs from the already-built city packages."""
    manifest_path = stop_data / "manifest.json"
    if not manifest_path.is_file():
        return set(), {"status": "unavailable", "reason": "stop-data-manifest-missing"}

    manifest_bytes = manifest_path.read_bytes()
    manifest = json.loads(manifest_bytes.decode("utf-8"))
    cities = manifest.get("cities")
    if not isinstance(cities, list):
        raise ValueError("Austrian stop catalog manifest has no cities array")

    source_city_ids = {str(city) for city in source.get("cities", [])}
    entries: dict[str, dict[str, object]] = {}
    for city in cities:
        if not isinstance(city, dict) or not isinstance(city.get("id"), str):
            raise ValueError("Austrian stop catalog manifest contains an invalid city")
        city_id = str(city["id"])
        if city_id in source_city_ids:
            if city_id in entries:
                raise ValueError(f"Austrian stop catalog has duplicate city {city_id}")
            entries[city_id] = city

    missing_cities = source_city_ids - set(entries)
    if missing_cities:
        raise ValueError(
            "Austrian stop catalog is missing configured cities: "
            + ", ".join(sorted(missing_cities))
        )

    prefix = str(source.get("identifierPrefix", ""))
    preserve_ids = bool(source.get("preserveStopIDs", False))
    stop_ids: set[str] = set()
    package_hashes: dict[str, str] = {}
    for city_id in sorted(source_city_ids):
        entry = entries[city_id]
        relative_path = Path(str(entry.get("url", "")))
        package_path = (stop_data / relative_path).resolve()
        root = stop_data.resolve()
        if not relative_path.parts or package_path == root or root not in package_path.parents:
            raise ValueError(f"Austrian stop catalog package path escapes its root for {city_id}")
        package_bytes = package_path.read_bytes()
        package = json.loads(package_bytes.decode("utf-8"))
        if not isinstance(package, list):
            raise ValueError(f"Austrian stop catalog package is invalid for {city_id}")
        package_hashes[city_id] = hashlib.sha256(package_bytes).hexdigest()
        city_source_ids: set[str] = set()
        for stop in package:
            if not isinstance(stop, dict):
                raise ValueError(f"Austrian stop catalog contains an invalid stop in {city_id}")
            raw_ids = stop.get("sourceStopIDs")
            public_ids = raw_ids if isinstance(raw_ids, list) else [stop.get("id", "")]
            for value in public_ids:
                public_id = str(value or "").strip()
                if not public_id:
                    continue
                if preserve_ids:
                    city_source_ids.add(public_id)
                elif public_id.startswith(prefix):
                    city_source_ids.add(public_id[len(prefix):])
        if not city_source_ids:
            raise ValueError(f"Austrian stop catalog has no IDs for provider city {city_id}")
        stop_ids.update(city_source_ids)

    encoded_ids = json.dumps(sorted(stop_ids), ensure_ascii=False, separators=(",", ":"))
    return stop_ids, {
        "schemaVersion": 1,
        "status": "verified",
        "providerID": str(source.get("id", "")),
        "cityIDs": sorted(source_city_ids),
        "manifestSHA256": hashlib.sha256(manifest_bytes).hexdigest(),
        "packageSHA256ByCity": package_hashes,
        "sourceStopIDCount": len(stop_ids),
        "sourceStopIDsSHA256": hashlib.sha256(encoded_ids.encode("utf-8")).hexdigest(),
    }


def import_austrian_gtfs(
    connection: sqlite3.Connection,
    stop_data: Path,
    cities_path: Path,
    gtfs_dir: Path,
    registry_path: Path,
    artifacts_manifest: Path | None = None,
    window_start: date | None = None,
    window_through: date | None = None,
    workspace: Path | None = None,
) -> set[str]:
    registry = load_austrian_sources(registry_path)
    inputs = resolve_austrian_artifact_components(registry, gtfs_dir, artifacts_manifest)
    manifest_entries: dict[str, dict[str, object]] = {}
    rollover_receipts: dict[str, dict[str, object]] = {}
    generator_fingerprints = {
        "importer": file_artifact_provenance(Path(__file__))[0],
        "rolloverBuilder": file_artifact_provenance(Path(__file__).with_name("austrian_rollover.py"))[0],
    }
    if artifacts_manifest is not None:
        manifest_payload = json.loads(Path(artifacts_manifest).read_text(encoding="utf-8"))
        manifest_entries = {
            str(entry["source"]): entry for entry in manifest_payload["sources"]
        }
    if (window_start is None) != (window_through is None):
        raise ValueError("Austrian import requires both window_start and window_through")
    if window_start is not None and window_through < window_start:
        raise ValueError("Austrian import window ends before it begins")
    expected_city_ids = configured_austrian_static_city_ids(cities_path)
    imported_city_ids: set[str] = set()
    service_window_start = window_start
    for source in registry:
        source_id = str(source["id"])
        component_paths = inputs[source_id]
        if window_start is None:
            if len(component_paths) != 1:
                raise ValueError(
                    f"Austrian source {source_id} has annual components but no explicit database window"
                )
            with load_gtfs_archive(str(component_paths[0])) as archive:
                stop_prefix = "" if source.get("preserveStopIDs", False) else str(source["identifierPrefix"])
                timed_stage(
                    f"austria:{source_id}", "populate_gtfs",
                    lambda: populate_gtfs(
                        connection, archive,
                        identifier_prefix=str(source["identifierPrefix"]),
                        stop_id_prefix=stop_prefix, provider_id=source_id,
                    ),
                )
        else:
            import_root = workspace or gtfs_dir
            import_root.mkdir(parents=True, exist_ok=True)
            with tempfile.TemporaryDirectory(prefix=f".austrian-import-{source_id}-", dir=import_root) as temporary:
                filtered = Path(temporary) / f"{source_id}-window.zip"
                catalog_stop_ids, catalog_evidence = _austrian_catalog_stop_evidence(
                    stop_data, source,
                )
                evidence = timed_stage(
                    f"austria:{source_id}", "window-scope",
                    lambda: build_window_scoped_archive(
                        component_paths, filtered, window_start, window_through,
                        catalog_stop_ids=catalog_stop_ids,
                        catalog_evidence=catalog_evidence,
                    ),
                )
                if artifacts_manifest is not None:
                    source_entry = manifest_entries.get(source_id)
                    if source_entry is None:
                        raise ValueError(f"Austrian artifact manifest is missing source {source_id}")
                    source_components = source_entry.get("componentSources")
                    if not isinstance(source_components, list) or not source_components:
                        source_components = [source_entry]
                    source_components = sorted(source_components, key=lambda item: int(item["year"]))
                    if len(source_components) != len(component_paths):
                        raise ValueError(f"Austrian component provenance count changed for {source_id}")
                    input_components = []
                    for component_path, component_record in zip(component_paths, source_components):
                        digest, size = file_artifact_provenance(component_path)
                        if digest != component_record.get("sha256") or size != component_record.get("size"):
                            raise ValueError(f"Austrian component provenance changed for {source_id}")
                        input_components.append({
                            "componentID": str(component_record.get("componentID", component_record["year"])),
                            "year": int(component_record["year"]),
                            "sha256": digest,
                            "size": size,
                        })
                    prepared_digest, prepared_size = file_artifact_provenance(filtered)
                    rollover_receipts[source_id] = {
                        "schemaVersion": 1,
                        "generatorFingerprints": generator_fingerprints,
                        "providerConfigurationSHA256": hashlib.sha256(json.dumps(
                            source, ensure_ascii=False, sort_keys=True, separators=(",", ":"),
                        ).encode("utf-8")).hexdigest(),
                        "requestedWindow": evidence["requestedWindow"],
                        "serviceWindowStart": evidence["serviceWindowStart"],
                        "inputComponents": input_components,
                        "preparedArchive": {"sha256": prepared_digest, "size": prepared_size},
                        "calendarResolution": evidence["calendarResolution"],
                        "identityResolution": evidence["identityResolution"],
                        "operatorAssignments": evidence["operatorAssignments"],
                        "stopCatalog": evidence["stopCatalog"],
                    }
                component_start = date.fromisoformat(str(evidence["serviceWindowStart"]))
                service_window_start = min(service_window_start, component_start)
                with load_gtfs_archive(str(filtered)) as archive:
                    stop_prefix = "" if source.get("preserveStopIDs", False) else str(source["identifierPrefix"])
                    timed_stage(
                        f"austria:{source_id}", "populate_gtfs",
                        lambda: populate_gtfs(
                            connection, archive,
                            identifier_prefix=str(source["identifierPrefix"]),
                            stop_id_prefix=stop_prefix, provider_id=source_id, commit=False,
                        ),
                    )
                    import_austrian_operator_assignments(connection, archive, str(source["identifierPrefix"]))
                    connection.commit()
        imported_city_ids.update(str(city) for city in source["cities"])
    if window_start is not None and service_window_start is not None and service_window_start < window_start:
        overnight_dates = [
            service_window_start + timedelta(days=offset)
            for offset in range((window_start - service_window_start).days)
        ]
        timed_stage(
            "austria", "overnight-active-services",
            lambda: populate_active_services(
                connection, overnight_dates,
                provider_ids={str(source["id"]) for source in registry}, commit=False,
            ),
        )
    if imported_city_ids != expected_city_ids:
        raise ValueError(
            "Austrian registry/city configuration mismatch: "
            f"registry={sorted(imported_city_ids)} configured={sorted(expected_city_ids)}"
        )
    imported_city_ids = timed_stage(
        "austria",
        "provider-city-memberships",
        lambda: populate_provider_city_memberships(
            connection,
            stop_data,
            included_city_ids=expected_city_ids,
            indexed_ownership_lookup=True,
        ),
    )
    for source in registry:
        source_id = str(source["id"])
        for city_id in source["cities"]:
            if city_id in expected_city_ids:
                register_city_mode(
                    connection,
                    source_id,
                    str(city_id),
                    "exact-stop-with-parent-fallback",
                    "Europe/Vienna",
                )
    if artifacts_manifest is not None and rollover_receipts:
        _record_austrian_rollover_evidence(Path(artifacts_manifest), rollover_receipts)
    return imported_city_ids


def validate(connection: sqlite3.Connection) -> None:
    required = ("raw_stops", "city_stops", "city_aliases", "routes", "trips", "stop_times", "active_services")
    tables = {row[0] for row in connection.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    if not set(required).issubset(tables):
        raise ValueError("Static departures database is incomplete.")
    if connection.execute("SELECT COUNT(*) FROM city_stops").fetchone()[0] == 0:
        raise ValueError("Static departures database contains no city stop memberships.")
    if connection.execute("SELECT COUNT(*) FROM active_services").fetchone()[0] == 0:
        raise ValueError("Static departures database contains no active services.")


def stop_data_metadata(stop_data: Path) -> tuple[str, str]:
    manifest = json.loads((stop_data / "manifest.json").read_text(encoding="utf-8"))
    release_id = str(manifest.get("releaseID", "")).strip()
    manifest_version = str(manifest.get("version", "")).strip()
    return release_id, manifest_version


def populate_city_aliases(
    connection: sqlite3.Connection,
    aliases: dict[str, str],
    city_ids: set[str]
) -> None:
    for alias, target in aliases.items():
        if alias in city_ids and alias != target:
            raise ValueError(f"City ID alias conflicts with a canonical city ID: {alias}")
        if target not in city_ids:
            raise ValueError(f"City ID alias target is absent from German city memberships: {alias} -> {target}")
    connection.executemany(
        "INSERT INTO city_aliases(alias_city_id, canonical_city_id) VALUES (?, ?)",
        sorted(aliases.items())
    )
    connection.commit()


def add_external_gtfs(
    connection: sqlite3.Connection,
    stop_data: Path,
    url_by_provider: dict[str, str],
    *,
    repository_root: Path,
    sources_path: Path,
    dates: list[date],
    populate_memberships: bool = True,
    environ: dict[str, str] | None = None,
    scoped: bool = False,
    stage_runner: ImportStageRunner | None = None,
) -> set[str]:
    """Augment an existing static departures database with external GTFS feeds.

    External cities (e.g. stockholm) are exposed as canonical stop IDs, so the
    board/lines queries resolve package parent stops to their child platforms
    via raw_stops.canonical_stop_id. Per-city modes are written to
    city_departure_modes with the source timezone. Returns the imported city IDs.
    """
    # Older releases may predate the route index. Ensure incremental and
    # provider-scoped rebuilds do not carry that performance regression forward.
    connection.execute("CREATE INDEX IF NOT EXISTS trips_by_route ON trips(route_id, trip_id)")
    connection.execute(
        "CREATE INDEX IF NOT EXISTS stop_times_by_stop_departure "
        "ON stop_times(raw_stop_id, departure_seconds, trip_id, stop_sequence)"
    )
    connection.execute(
        "CREATE INDEX IF NOT EXISTS raw_stops_by_canonical "
        "ON raw_stops(canonical_stop_id, stop_id)"
    )
    sources = load_external_gtfs_sources(sources_path)
    sources_by_id = {str(source["id"]): source for source in sources}
    unknown = sorted(set(url_by_provider) - set(sources_by_id))
    if unknown:
        raise ValueError(f"Unknown external GTFS sources: {', '.join(unknown)}")

    imported_city_ids: set[str] = set()
    catalog_only_city_ids: set[str] = set()
    source_stop_id_prefixes = {
        source_id: str(source.get("staticStopIDPrefix", (
            str(source.get("namespace", "")).strip()
            or str(source["identifierPrefix"])
        )))
        for source_id, source in sources_by_id.items()
        if source_id in url_by_provider
    }
    source_cities_by_provider: dict[str, list[dict[str, object]]] = {}
    for source_id in sorted(url_by_provider):
        provider_started = time.monotonic()
        source = sources_by_id[source_id]
        validate_external_gtfs_source(source, repository_root)
        cities = load_external_cities(source, repository_root)
        source_cities_by_provider[source_id] = cities
        catalog_only_city_ids.update(
            str(city["id"])
            for city in cities
            if city.get("catalogOnly") is True
        )
        request_url, headers = authenticated_external_request(
            source_id,
            url_by_provider[source_id],
            environ=environ if environ is not None else os.environ,
        )
        provider_stage_runner = None
        if stage_runner is not None:
            provider_stage_runner = lambda stage, callback, source_id=source_id: stage_runner(
                f"{source_id}:{stage}", callback
            )
        import_kwargs = {
            "identifier_prefix": str(source["identifierPrefix"]),
            "stop_id_prefix": str(source.get("staticStopIDPrefix", (
                str(source.get("namespace", "")).strip()
                or str(source["identifierPrefix"])
            ))),
            "provider_id": source_id,
            "stage_runner": provider_stage_runner,
        }
        persistent_enabled = (
            static_departures_feature_enabled(environ)
            and source.get("routeTypes") is None
            and normalized_artifact_provider_enabled(source_id, repository_root)
        )
        if persistent_enabled:
            input_started = time.monotonic()
            print(
                f"[StaticDepartures] source={source_id} stage=static-provider-input "
                "input=normalized status=started",
                flush=True,
            )
            context = None
            try:
                input_path = Path(request_url)
                if not input_path.is_file():
                    raise NormalizedArtifactError(
                        "persistent normalized input requires a local validated GTFS artifact"
                    )
                raw_sha, _raw_size = artifact_provenance(input_path)
                context, artifact_use = load_existing_for_raw_sha(
                    repository_root=repository_root,
                    provider_id=source_id,
                    raw_artifact_sha256=raw_sha,
                    gtfs_cache_root=None,
                    environ=environ,
                )
                print(
                    f"[StaticDepartures] source={source_id} stage=static-provider-input "
                    f"input=normalized status=HIT semanticKey={artifact_use.semantic_key[:12]} "
                    f"rawSHA={raw_sha[:12]} duration={time.monotonic() - input_started:.4f}s",
                    flush=True,
                )
                if static_provider_artifact_feature_enabled(environ):
                    static_artifacts = load_or_build_static_provider_artifacts(
                        normalized_context=context,
                        normalized_artifact=artifact_use,
                        repository_root=repository_root,
                        provider_id=source_id,
                        source=source,
                        cities=cities,
                        stop_data=stop_data,
                        dates=dates,
                        environ=environ,
                    )
                    print(
                        f"[StaticDepartures] source={source_id} "
                        "stage=static-provider-assembly status=NOT-APPLIED "
                        "reason=single-main-sqlite-requires-materialization "
                        f"structuralKey={static_artifacts.structural.artifact_key[:12]} "
                        f"temporalKey={static_artifacts.temporal.artifact_key[:12]}",
                        flush=True,
                    )
                timed_stage(
                    f"external:{source_id}",
                    "populate_gtfs",
                    lambda: populate_gtfs(connection, context, **import_kwargs),
                )
            except Exception as error:
                print(
                    f"[StaticDepartures] source={source_id} stage=static-provider-input "
                    f"input=normalized status=INVALID reason={type(error).__name__}:{error} "
                    f"duration={time.monotonic() - input_started:.4f}s",
                    flush=True,
                )
                raise
            finally:
                if context is not None:
                    context.close()
        else:
            input_started = time.monotonic()
            print(
                f"[StaticDepartures] source={source_id} stage=static-provider-input "
                "input=zip status=started",
                flush=True,
            )
            raw_archive = load_gtfs_archive(request_url, headers=headers)
            archive = (source_scoped_archive(raw_archive, source) if source.get("routeTypes") is not None
                       else agency_scoped_archive(raw_archive, source.get("agencyID")))
            try:
                print(
                    f"[StaticDepartures] source={source_id} stage=static-provider-input "
                    f"input=zip status=completed duration={time.monotonic() - input_started:.4f}s",
                    flush=True,
                )
                timed_stage(
                    f"external:{source_id}",
                    "populate_gtfs",
                    lambda: populate_gtfs(connection, archive, **import_kwargs),
                )
            finally:
                archive.close()
        imported_city_ids.update(str(city["id"]) for city in cities)
        print(
            f"[StaticDepartures] source={source_id} stage=static-provider-total "
            f"status=completed duration={time.monotonic() - provider_started:.4f}s",
            flush=True,
        )

    if not imported_city_ids:
        return imported_city_ids

    city_scoped_prefixes = CityScopedStopIDPrefixes.from_authoritative_provider_cities(
        source_cities_by_provider,
        source_stop_id_prefixes,
    )

    provider_scope = (source_id for source_id in url_by_provider) if scoped else None
    if stage_runner is None:
        timed_stage(
            "external",
            "canonical-stops",
            lambda: resolve_canonical_stops(connection, provider_ids=provider_scope),
        )
    else:
        stage_runner(
            "canonical-stops",
            lambda: resolve_canonical_stops(connection, provider_ids=provider_scope),
        )
    if populate_memberships:
        if stage_runner is None:
            timed_stage(
                "external",
                "provider-city-memberships",
                lambda: populate_provider_city_memberships(
                    connection,
                    stop_data,
                    included_city_ids=imported_city_ids,
                    stop_id_prefix_by_provider=source_stop_id_prefixes,
                    indexed_ownership_lookup=True,
                    catalog_only_city_ids=catalog_only_city_ids,
                    city_scoped_prefixes=city_scoped_prefixes,
                ),
            )
        else:
            stage_runner(
                "provider-city-memberships",
                lambda: populate_provider_city_memberships(
                    connection,
                    stop_data,
                    included_city_ids=imported_city_ids,
                    stop_id_prefix_by_provider=source_stop_id_prefixes,
                    indexed_ownership_lookup=True,
                    catalog_only_city_ids=catalog_only_city_ids,
                    city_scoped_prefixes=city_scoped_prefixes,
                ),
            )
    provider_scope = tuple(url_by_provider) if scoped else None
    if stage_runner is None:
        timed_stage(
            "external",
            "active-services",
            lambda: populate_active_services(connection, dates, provider_ids=provider_scope),
        )
        timed_stage(
            "external",
            "terminal-stops",
            lambda: update_terminal_stops(connection, provider_ids=provider_scope),
        )
    else:
        stage_runner(
            "active-services",
            lambda: populate_active_services(connection, dates, provider_ids=provider_scope),
        )
        stage_runner(
            "terminal-stops",
            lambda: update_terminal_stops(connection, provider_ids=provider_scope),
        )

    if "stop_id_prefix" not in {
        row[1] for row in connection.execute("PRAGMA table_info(city_departure_modes)")
    }:
        connection.execute(
            "ALTER TABLE city_departure_modes ADD COLUMN stop_id_prefix TEXT NOT NULL DEFAULT ''"
        )
    if "identifier_prefix" not in {
        row[1] for row in connection.execute("PRAGMA table_info(city_departure_modes)")
    }:
        connection.execute(
            "ALTER TABLE city_departure_modes ADD COLUMN identifier_prefix TEXT NOT NULL DEFAULT ''"
        )
    source_ids_by_city: dict[str, list[str]] = {}
    for source_id in url_by_provider:
        source = sources_by_id[source_id]
        for city in load_external_cities(source, repository_root):
            source_ids_by_city.setdefault(str(city["id"]), []).append(source_id)

    def departure_mode(source: dict[str, object]) -> str:
        mode = str(source.get("staticDepartureMode", "canonical")).strip() or "canonical"
        if mode not in {"canonical", "exact-stop-with-parent-fallback"}:
            raise ValueError(f"Unsupported staticDepartureMode for {source.get('id')}: {mode}")
        return mode

    def register_modes() -> int:
        connection.executemany(
            "INSERT OR IGNORE INTO city_departure_modes(city_id, mode, timezone, stop_id_prefix, identifier_prefix) VALUES (?, ?, ?, ?, ?)",
            (
                (
                    city_id,
                    departure_mode(sources_by_id[source_ids_by_city[city_id][0]]),
                    str(sources_by_id[source_ids_by_city[city_id][0]]["timezone"]),
                    (
                        str(sources_by_id[source_ids_by_city[city_id][0]].get("staticStopIDPrefix", (
                            str(sources_by_id[source_ids_by_city[city_id][0]].get("namespace", "")).strip()
                            or str(sources_by_id[source_ids_by_city[city_id][0]]["identifierPrefix"])
                        )))
                        if len(source_ids_by_city[city_id]) == 1
                        and not str(sources_by_id[source_ids_by_city[city_id][0]].get("namespace", "")).strip()
                        else ""
                    ),
                    (
                        str(sources_by_id[source_ids_by_city[city_id][0]].get("staticIdentifierPrefix", ""))
                        if len(source_ids_by_city[city_id]) == 1
                        and not str(sources_by_id[source_ids_by_city[city_id][0]].get("namespace", "")).strip()
                        else ""
                    ),
                )
                for city_id in sorted(imported_city_ids)
            ),
        )
        for city_id in sorted(imported_city_ids):
            for source_id in source_ids_by_city[city_id]:
                source = sources_by_id[source_id]
                register_city_mode(
                    connection,
                    source_id,
                    city_id,
                    departure_mode(source),
                    str(source["timezone"]),
                    str(source.get("staticStopIDPrefix", (
                        str(source.get("namespace", "")).strip()
                        or str(source["identifierPrefix"])
                    ))),
                    str(source.get("staticIdentifierPrefix", "")),
                )
        return len(imported_city_ids)

    if stage_runner is None:
        register_modes()
    else:
        stage_runner("memberships:modes", register_modes)
    connection.commit()
    return imported_city_ids


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--gtfs-url", default="")
    parser.add_argument("--austrian-gtfs", default="")
    parser.add_argument("--austrian-gtfs-dir", default="")
    parser.add_argument("--austrian-artifacts", default="")
    parser.add_argument("--austrian-sources", default=str(DEFAULT_REGISTRY))
    parser.add_argument("--stop-data", required=True, help="Read-only current stop dataset")
    parser.add_argument("--next", default="", help="Fresh database output path (required unless --add-external).")
    parser.add_argument("--release-id", default="", help="Release identity stored in database metadata.")
    parser.add_argument("--days", type=int, default=15)
    parser.add_argument("--austrian-window-start", default="")
    parser.add_argument("--austrian-window-through", default="")
    parser.add_argument("--cities", default=str(REPOSITORY_ROOT / "config" / "cities.json"))
    parser.add_argument("--swiss-cities", default=str(REPOSITORY_ROOT / "config" / "swiss-cities.json"))
    parser.add_argument("--city-id-aliases", default=str(REPOSITORY_ROOT / "config" / "city-id-aliases.json"))
    parser.add_argument("--add-external", action="store_true",
                        help="Augment --db with --external-gtfs-url feeds instead of building a fresh database.")
    parser.add_argument("--db", default="",
                        help="Existing database to augment with --add-external.")
    parser.add_argument("--external-gtfs-url", action="append", default=[],
                        help="External feed providerID=URL (repeatable).")
    parser.add_argument("--timezone", default="",
                        help="Service-window timezone for active services (default: first external source timezone, else Europe/Berlin).")
    parser.add_argument("--external-sources", default=str(REPOSITORY_ROOT / "config" / "external-gtfs-sources.json"))
    parser.add_argument("--shard-provider-ids", default="",
                        help="Build hybrid fallback only; omit feeds fully served by these validated shards.")
    args = parser.parse_args()
    url_by_provider = parse_external_gtfs_url_args(args.external_gtfs_url)
    shard_providers = tuple(dict.fromkeys(value.strip() for value in args.shard_provider_ids.split(",") if value.strip()))
    if args.add_external and shard_providers:
        raise ValueError("Hybrid fallback must be built as an isolated fresh database.")
    excluded = excluded_fallback_providers(REPOSITORY_ROOT, shard_providers, sources_path=Path(args.external_sources)) if shard_providers else ()
    url_by_provider = {provider: url for provider, url in url_by_provider.items() if provider not in excluded}
    next_path = Path(args.next)
    if not args.add_external:
        next_path.parent.mkdir(parents=True, exist_ok=True)
        next_path.unlink(missing_ok=True)
    stop_data_release_id, stop_data_manifest_version = stop_data_metadata(Path(args.stop_data))
    has_austrian_window = bool(args.austrian_window_start or args.austrian_window_through)
    if has_austrian_window and not (args.austrian_window_start and args.austrian_window_through):
        raise ValueError("Both explicit Austrian window boundaries are required")
    if has_austrian_window:
        austrian_window_start = date.fromisoformat(args.austrian_window_start)
        austrian_window_through = date.fromisoformat(args.austrian_window_through)
        requested_days = (austrian_window_through - austrian_window_start).days + 1
        if requested_days != args.days:
            raise ValueError("Explicit Austrian window length does not match --days")
        dates = [austrian_window_start + timedelta(days=offset) for offset in range(requested_days)]
    else:
        dates = service_window(DEFAULT_TIMEZONE, args.days)
        austrian_window_start, austrian_window_through = dates[0], dates[-1]
    if austrian_window_through < austrian_window_start:
        raise ValueError("Austrian database window ends before it begins")

    if args.add_external:
        if not url_by_provider:
            raise ValueError("--add-external requires at least one --external-gtfs-url.")
        database_path = Path(args.db)
        if not database_path.is_file():
            raise ValueError(f"Existing database does not exist: {database_path}")
        timezone_name = args.timezone.strip() or _external_window_timezone(
            Path(args.external_sources), url_by_provider
        )
        dates = service_window(timezone_name, args.days)
        connection = sqlite3.connect(database_path)
        connection.executescript("PRAGMA journal_mode=OFF; PRAGMA synchronous=OFF;")
        try:
            imported = timed_stage("external", "populate_gtfs", lambda: add_external_gtfs(
                connection,
                Path(args.stop_data),
                url_by_provider,
                repository_root=REPOSITORY_ROOT,
                sources_path=Path(args.external_sources),
                dates=dates,
            ))
            version = str(uuid.uuid4())
            connection.executemany(
                "INSERT INTO metadata(key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (
                    ("databaseVersion", version),
                    ("releaseID", args.release_id.strip()),
                    ("stopDataReleaseID", stop_data_release_id),
                    ("stopDataManifestVersion", stop_data_manifest_version),
                    ("generatedAt", datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")),
                    ("validFrom", dates[0].isoformat()),
                    ("validThrough", dates[-1].isoformat()),
                    ("timezone", timezone_name),
                ),
            )
            validate(connection)
            connection.commit()
        finally:
            connection.close()
        print(json.dumps({"databaseVersion": version, "externalCityCount": len(imported)}, separators=(",", ":")))
        return

    if not args.gtfs_url.strip() and "germany" not in excluded:
        raise ValueError("--gtfs-url is required unless --add-external is used.")
    if not args.next.strip():
        raise ValueError("--next is required unless --add-external is used.")
    archive_context = nullcontext(None) if "germany" in excluded else load_gtfs_archive(args.gtfs_url)
    with archive_context as archive:
        connection = connect(next_path)
        try:
            imported_external_city_ids: set[str] = set()
            if archive is not None:
                timed_stage("germany", "populate_gtfs", lambda: populate_gtfs(connection, archive))
            austrian_city_ids = configured_austrian_static_city_ids(Path(args.cities))
            if args.austrian_gtfs_dir:
                austrian_city_ids = import_austrian_gtfs(
                    connection,
                    Path(args.stop_data),
                    Path(args.cities),
                    Path(args.austrian_gtfs_dir),
                    Path(args.austrian_sources),
                    Path(args.austrian_artifacts) if args.austrian_artifacts else None,
                    austrian_window_start,
                    austrian_window_through,
                    next_path.parent,
                )
            elif args.austrian_gtfs:
                with load_gtfs_archive(args.austrian_gtfs) as austrian_archive:
                    timed_stage(
                        "austria:vor",
                        "populate_gtfs",
                        lambda: populate_gtfs(
                            connection,
                            austrian_archive,
                            identifier_prefix="vor:",
                            provider_id="vor",
                        ),
                    )
            timed_stage("all", "canonical-stops", lambda: resolve_canonical_stops(connection))
            city_ids = set() if archive is None else timed_stage("all", "city-memberships", lambda: populate_german_city_memberships(
                connection, Path(args.stop_data), configured_external_city_ids(Path(args.cities), Path(args.swiss_cities))
            ))
            if austrian_city_ids:
                if not args.austrian_gtfs and not args.austrian_gtfs_dir:
                    raise ValueError("Austrian static departure cities require an Austrian GTFS source.")
                if not args.austrian_gtfs_dir:
                    city_ids.update(populate_city_memberships(
                        connection,
                        Path(args.stop_data),
                        included_city_ids=austrian_city_ids,
                        provider_id="vor",
                    ))
                else:
                    city_ids.update(austrian_city_ids)
            timed_stage("all", "active-services", lambda: populate_active_services(connection, dates))
            timed_stage("all", "terminal-stops", lambda: update_terminal_stops(connection))
            connection.executescript("""
                CREATE TABLE city_aliases (
                    alias_city_id TEXT PRIMARY KEY,
                    canonical_city_id TEXT NOT NULL
                ) WITHOUT ROWID;
                CREATE INDEX raw_stops_by_canonical ON raw_stops(canonical_stop_id, stop_id);
                CREATE INDEX stop_times_by_stop ON stop_times(raw_stop_id, trip_id, departure_seconds);
                CREATE INDEX IF NOT EXISTS stop_times_by_stop_departure
                    ON stop_times(raw_stop_id, departure_seconds, trip_id, stop_sequence);
                CREATE TABLE metadata (key TEXT PRIMARY KEY, value TEXT NOT NULL) WITHOUT ROWID;
                CREATE TABLE city_departure_modes (
                    city_id TEXT PRIMARY KEY,
                    mode TEXT NOT NULL,
                    timezone TEXT NOT NULL,
                    stop_id_prefix TEXT NOT NULL DEFAULT '',
                    identifier_prefix TEXT NOT NULL DEFAULT ''
                ) WITHOUT ROWID;
            """)
            connection.executemany(
                "INSERT INTO city_departure_modes(city_id, mode, timezone) VALUES (?, 'exact-stop-with-parent-fallback', 'Europe/Vienna')",
                ((city_id,) for city_id in sorted(austrian_city_ids)),
            )
            for city_id in sorted(austrian_city_ids):
                register_city_mode(
                    connection,
                    "vor",
                    city_id,
                    "exact-stop-with-parent-fallback",
                    "Europe/Vienna",
                )
            aliases = load_city_aliases(Path(args.city_id_aliases))
            if archive is None:
                aliases = {alias: target for alias, target in aliases.items() if target in city_ids}
            populate_city_aliases(connection, aliases, city_ids)
            version = str(uuid.uuid4())
            connection.executemany("INSERT INTO metadata VALUES (?, ?)", (
                ("schemaVersion", "1"), ("databaseVersion", version),
                ("releaseID", args.release_id.strip()),
                ("stopDataReleaseID", stop_data_release_id),
                ("stopDataManifestVersion", stop_data_manifest_version),
                ("generatedAt", datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")),
                ("validFrom", dates[0].isoformat()), ("validThrough", dates[-1].isoformat()),
                ("timezone", DEFAULT_TIMEZONE),
            ))
            if shard_providers:
                connection.executemany("INSERT INTO metadata VALUES (?, ?)", (
                    ("fallbackProfile", FALLBACK_PROFILE),
                    ("shardProviderIDs", json.dumps(sorted(shard_providers))),
                    ("excludedProviderIDs", json.dumps(excluded)),
                ))
            if url_by_provider:
                external_timezone = _external_window_timezone(
                    Path(args.external_sources), url_by_provider
                )
                external_dates = service_window(external_timezone, args.days)
                imported_external_city_ids = timed_stage("external", "populate_gtfs", lambda: add_external_gtfs(
                    connection,
                    Path(args.stop_data),
                    url_by_provider,
                    repository_root=REPOSITORY_ROOT,
                    sources_path=Path(args.external_sources),
                    dates=external_dates,
                ))
                city_ids.update(imported_external_city_ids)
            rebuild_city_stops(connection)
            rebuild_city_departure_modes(connection)
            timed_stage("all", "validation", lambda: validate(connection))
            connection.commit()
        finally:
            connection.close()
    print(json.dumps({"databaseVersion": version, "cityCount": len(city_ids)}, separators=(",", ":")))


if __name__ == "__main__":
    main()
