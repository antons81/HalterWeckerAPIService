"""Record evidence from a completed canonical full-SQLite build.

Created by Anton on 2026-11-30.
"""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import tempfile
import zipfile
from contextlib import closing
from datetime import date, timedelta
from pathlib import Path

from scripts.artifact_provenance import artifact_provenance, canonical_content_provenance, stop_data_artifact_provenance
from scripts.incremental_build_planner import DEPENDENCIES, Manifest, read_object
from scripts.incremental_unified_sqlite import assert_sealed, open_readonly, schema, source_registry
from scripts.static_departures_ownership import OWNERSHIP_SCHEMA_VERSION, has_ownership_schema
from scripts.normalized_provider_artifact import (
    SEMANTIC_FINGERPRINT_SCHEMA_VERSION,
    combine_semantic_fingerprints,
    fingerprint_gtfs_directory,
    unverified_semantic_fingerprints,
)
from scripts.gtfs_source_cache import validate_gtfs_archive
from scripts.disk_budget import free_bytes, guard_threshold_bytes
from scripts.validate_release_consistency import validate_release

IMPORTER = ("import_static_departures_database.py", "build_german_departure_index.py",
            "static_departures_ownership.py", "gtfs_agency.py", "gtfs_csv.py")
GENERATORS = ("build_stop_packages.py", "external_gtfs.py", "external_staging.py",
              "build_swiss_departure_index.py", "prepare_gtfs_artifacts.py",
              "prepare_custom_gtfs_artifacts.py", "download_austrian_gtfs.py")


# These inputs are consumed by package generators or a separate departure index.
# They are not adapters that insert trips into the shared SQLite database.
NON_SQL_SOURCE_ROLES = {
    "kyiv:supplemental-stop-catalog": "supplemental-stop-catalog",
    "kyiv-systems": "supplemental-transit-systems",
    "netherlands": "stop-package-gtfs",
    "rnv": "stop-package-gtfs",
    "swiss": "separate-departure-index-gtfs",
    "vbb": "stop-package-gtfs",
}


def source_role(source_id, config):
    if source_id in NON_SQL_SOURCE_ROLES:
        return NON_SQL_SOURCE_ROLES[source_id], False
    if config.get("kind") == "external":
        if config["sqlEnabled"]:
            return "external", True
        return "external-package-gtfs", False
    return config.get("kind", "unclassified"), True


def digest(value, label):
    return canonical_content_provenance(value, identity=label)[0]


def fingerprints(paths, root):
    return {name: artifact_provenance(root / name)[0] for name in sorted(paths)}


def source_dependencies(config, repository, generator_hashes, importer_hashes, schema_hash, *, source_id=None):
    configured = config.get("source", {})
    city_file = configured.get("cities")
    city_hash = artifact_provenance(repository / city_file)[0] if city_file else None
    groups = {
        "config": [config, city_hash],
        "namespace": [config.get("identifierPrefix"), config.get("stopPrefix"),
                      config.get("preserveNativeIDs")],
        "ownership": [OWNERSHIP_SCHEMA_VERSION, config.get("kind")],
        "stops": [city_hash, generator_hashes],
        "shapes": [generator_hashes, config.get("mergeGroup") or configured.get("mergeGroup")],
        "indexes": [schema_hash, importer_hashes],
        "calendar": [config.get("timezone"), importer_hashes],
    }
    if source_id == "kyiv-systems":
        groups["config"].append(artifact_provenance(repository / "config/kyiv-systems-resources.json")[0])
        groups["stops"].append(artifact_provenance(repository / "scripts/kyiv_open_data.py")[0])
    return {name: digest(groups[name], name) for name in DEPENDENCIES}


def accepted_records(release):
    records = {}
    for name in ("gtfs-artifacts.json", "custom-gtfs-artifacts.json", "austrian-artifacts.json"):
        path = release / name
        if not path.is_file():
            continue
        manifest = read_object(path)
        for key in ("sources", "external", "supplemental"):
            entries = manifest.get(key, {})
            if isinstance(entries, list):
                entries = {entry["source"]: entry for entry in entries}
            for source, entry in entries.items():
                old = records.get(source, {})
                if old and old.get("sha256") != entry.get("sha256"):
                    raise ValueError(f"conflicting accepted digests for {source}")
                combined = old | entry
                if "preserved-stale" in (old.get("status"), entry.get("status")):
                    combined["status"] = "preserved-stale"
                records[source] = combined
    return records


def witness_dates(connection, source):
    rows = connection.execute("""
        SELECT DISTINCT a.service_date
        FROM provider_entities AS owned
        JOIN active_services AS a ON a.service_id=owned.key_1
        WHERE owned.provider_id=? AND owned.entity_type IN ('calendar','calendar_dates')
        AND EXISTS (
          SELECT 1 FROM trips AS t WHERE t.service_id=a.service_id
          AND EXISTS(SELECT 1 FROM provider_entities AS p WHERE p.provider_id=owned.provider_id
                     AND p.entity_type='trips' AND p.key_1=t.trip_id)
          AND EXISTS(SELECT 1 FROM stop_times AS st WHERE st.trip_id=t.trip_id)
        )
        ORDER BY a.service_date
    """, (source,))
    return [date.fromisoformat(row[0]).isoformat() for row in rows]


def contiguous_window(dates):
    if not dates:
        return None
    last = first = date.fromisoformat(dates[-1])
    for day in reversed(dates[:-1]):
        previous = date.fromisoformat(day)
        if first - previous != timedelta(days=1):
            break
        first = previous
    return {"validFrom": first.isoformat(), "validThrough": last.isoformat()}


def published_window(connection, source, metadata, service_dates):
    """Distinguish the validity of published rules from days with departures."""
    if not service_dates or not metadata.get("validFrom") or not metadata.get("validThrough"):
        return contiguous_window(service_dates)
    lower = date.fromisoformat(metadata["validFrom"])
    upper = date.fromisoformat(metadata["validThrough"])
    if lower > upper:
        raise ValueError("invalid published SQLite calendar window")

    ranges = connection.execute("""
        WITH owned_services AS (
            SELECT DISTINCT key_1 AS service_id
            FROM provider_entities
            WHERE provider_id=? AND entity_type IN ('calendar', 'calendar_dates')
        )
        SELECT c.start_date, c.end_date
        FROM owned_services AS owned JOIN calendar AS c USING (service_id)
        WHERE (c.monday OR c.tuesday OR c.wednesday OR c.thursday OR c.friday OR c.saturday OR c.sunday)
          AND EXISTS (
            SELECT 1 FROM trips AS t
            JOIN provider_entities AS trip_owner ON trip_owner.key_1=t.trip_id
            WHERE t.service_id=c.service_id AND trip_owner.provider_id=?
              AND trip_owner.entity_type='trips'
              AND EXISTS (SELECT 1 FROM stop_times AS st WHERE st.trip_id=t.trip_id)
        )
    """, (source, source))
    # Materialized dates include calendar_dates additions and exclude cancellations.
    # A range covers off-days too, but isolated exception dates prove only themselves.
    dates = [day for day in map(date.fromisoformat, service_dates) if lower <= day <= upper]
    if not dates:
        return None
    intervals = [(day, day) for day in dates]
    for start, end in ranges:
        first = max(lower, date.fromisoformat(start))
        last = min(upper, date.fromisoformat(end))
        if first <= last:
            intervals.append((first, last))

    merged = []
    for first, last in sorted(intervals):
        if merged and (first - merged[-1][1]).days <= 1:
            merged[-1] = (merged[-1][0], max(last, merged[-1][1]))
        else:
            merged.append((first, last))
    latest_service = dates[-1]
    for first, last in reversed(merged):
        if first <= latest_service <= last:
            return {"validFrom": first.isoformat(), "validThrough": last.isoformat()}
    return None


def archive_fields(entry):
    fields = {"sha256": entry["sha256"],
              "status": "preserved-stale" if entry.get("status") == "preserved-stale" else "verified"}
    for key in ("etag", "lastModified"):
        value = entry.get(key)
        if isinstance(value, str) and value.strip() and value.strip().lower() != "none":
            fields[key] = value
    return fields


def _published_input_path(entry, source_id, release):
    candidates = []
    for field in ("path", "immutablePath"):
        value = entry.get(field)
        if isinstance(value, str) and value.strip():
            path = Path(value)
            candidates.append(path if path.is_absolute() else release / path)
    candidates.append(release / "source-bundles" / f"{source_id}.zip")
    for candidate in candidates:
        if candidate.is_file() or candidate.is_dir():
            return candidate
    return None


def _fingerprint_published_input(entry, source_id, release):
    """Fingerprint only an input whose recorded digest still matches its bytes."""
    path = _published_input_path(entry, source_id, release)
    expected_sha = entry.get("sha256")
    expected_size = entry.get("size")
    if path is None or not isinstance(expected_sha, str):
        return None
    with tempfile.TemporaryDirectory(prefix=".semantic-fingerprint-", dir=release) as scratch:
        temporary_root = Path(scratch)
        temporary_budget = max(0, free_bytes(release) - guard_threshold_bytes(20))
        if path.is_dir():
            observed_sha, observed_size = artifact_provenance(path)
            if observed_sha != expected_sha or (isinstance(expected_size, int) and observed_size != expected_size):
                return None
            semantic = fingerprint_gtfs_directory(
                path, raw_artifact_sha256=observed_sha, temporary_root=temporary_root,
                maximum_temporary_bytes=temporary_budget,
            )
        else:
            observed_sha, observed_size, semantic = validate_gtfs_archive(
                path, include_semantic_fingerprints=True,
                semantic_temporary_root=temporary_root,
                max_semantic_temporary_bytes=temporary_budget,
            )
            if observed_sha != expected_sha or (isinstance(expected_size, int) and observed_size != expected_size):
                return None
    return observed_sha, observed_size, semantic


def source_semantic_evidence(source_id, entry, observed, config, dependencies, release):
    expected_sha = entry.get("sha256")
    dependency_fingerprint = digest(dependencies, "semantic-provider-dependencies")
    try:
        primary = _fingerprint_published_input(observed, source_id, release)
        if primary is None:
            return unverified_semantic_fingerprints(
                expected_sha, dependencies,
                "published raw input is missing or does not match its provenance",
            )
        components = {}
        raw_components = observed.get("componentSources", [])
        expected_components = set(config.get("components", []))
        component_ids = {item.get("componentID") for item in raw_components if isinstance(item, dict)}
        if component_ids != expected_components or len(raw_components) != len(expected_components):
            if expected_components or raw_components:
                return unverified_semantic_fingerprints(
                    expected_sha, dependencies,
                    "composite input components are missing or differ from configuration",
                )
        else:
            for item in raw_components:
                component_id = item["componentID"]
                result = _fingerprint_published_input(item, f"{source_id}-{component_id}", release)
                if result is None:
                    return unverified_semantic_fingerprints(
                        expected_sha, dependencies,
                        "a composite input component is missing or fails provenance verification",
                    )
                component_sha, component_size, component_semantic = result
                components[component_id] = component_semantic | {
                    "rawZipSHA256": component_sha,
                    "size": component_size,
                }
        semantic = combine_semantic_fingerprints(
            primary[2], components,
            provider_dependencies_fingerprint=dependency_fingerprint,
        )
        if semantic.get("status") != "verified":
            semantic["status"] = "unverified"
        return semantic
    except (OSError, ValueError, KeyError, TypeError, zipfile.BadZipFile):
        return unverified_semantic_fingerprints(
            expected_sha, dependencies,
            "published input could not be fingerprinted and verified",
        )


def make_evidence(release, repository, metadata):
    from scripts.artifact_reuse_evidence import generator_receipt
    from scripts.scoped_provider_operations import (
        configured_group_members,
        group_ownership_evidence,
        ownership_evidence,
        scoped_operation_evidence,
    )

    raw = accepted_records(release)
    provenance = dict(metadata.get("sourceArtifacts", {}))
    for key, value in metadata.get("inputProvenance", {}).items():
        if key in provenance and provenance[key]["sha256"] != value["sha256"]:
            raise ValueError(f"conflicting release provenance for {key}")
        provenance[key] = value
    registry = source_registry(repository)
    generator_hashes = fingerprints(GENERATORS, repository / "scripts")
    importer_hashes = fingerprints(IMPORTER, repository / "scripts")
    assets = {}
    for name in ("stop-data", "gtfs-artifacts.json", "custom-gtfs-artifacts.json",
                 "austrian-artifacts.json", "external-artifacts", "source-bundles"):
        path = release / name
        if path.is_file() or (path.is_dir() and any(item.is_file() for item in path.rglob("*"))):
            checksum, size = (stop_data_artifact_provenance(path) if name == "stop-data"
                              else artifact_provenance(path))
            assets[name] = {"sha256": checksum, "size": size}
    if not {"stop-data", "gtfs-artifacts.json"} <= assets.keys():
        raise ValueError("missing mandatory release artifacts")
    sources = {}
    group_ownership_results = {}
    database = release / "departures.sqlite"
    assert_sealed(database)
    database_checksum, database_size = artifact_provenance(database)
    assets["departures.sqlite"] = {"sha256": database_checksum, "size": database_size}
    with closing(open_readonly(database)) as connection:
        schema_hash = digest(schema(connection), "sqlite-schema")
        state = dict(connection.execute("SELECT key,value FROM metadata"))
        ownership = has_ownership_schema(connection) and connection.execute(
            "SELECT value FROM ownership_metadata WHERE key='schemaVersion'"
        ).fetchone() == (OWNERSHIP_SCHEMA_VERSION,)
        for key, entry in sorted(provenance.items()):
            observed = raw.get(key, {})
            if observed and observed["sha256"] != entry["sha256"]:
                raise ValueError(f"accepted digest differs from release provenance for {key}")
            config = registry.get(key, {})
            role, expects_sql_trips = source_role(key, config)
            group_members = configured_group_members(registry, key)
            grouped = len(group_members) > 1
            group_active_members = tuple(sorted(
                member for member in group_members if member in provenance
            )) if grouped else ()
            has_trip_rows = bool(ownership and connection.execute(
                "SELECT 1 FROM provider_entities WHERE provider_id=? AND entity_type='trips' LIMIT 1",
                (key,),
            ).fetchone())
            if grouped and has_trip_rows:
                ownership_members = tuple(member for member in group_members if connection.execute(
                    "SELECT 1 FROM provider_entities WHERE provider_id=? LIMIT 1", (member,),
                ).fetchone())
                ownership_result = group_ownership_results.get(ownership_members)
                if ownership_result is None:
                    ownership_result = group_ownership_evidence(connection, ownership_members)
                    group_ownership_results[ownership_members] = ownership_result
            elif has_trip_rows:
                ownership_result = ownership_evidence(connection, key)
            else:
                ownership_result = {
                    "verified": False, "reasons": ["provider-trip-ownership-missing"],
                    "entityCounts": {}, "cities": [],
                }
            owned = bool(ownership_result.get("verified"))
            dates = witness_dates(connection, key) if owned else []
            window = published_window(connection, key, state, dates)
            components = {}
            for item in observed.get("componentSources", []):
                component = item["componentID"]
                if component in components:
                    raise ValueError(f"duplicate component for {key}")
                components[component] = archive_fields(item)
            configured = config.get("source", {})
            dependencies = source_dependencies(
                config, repository, generator_hashes, importer_hashes, schema_hash, source_id=key,
            )
            receipt = generator_receipt(release, key)
            scope_evidence = scoped_operation_evidence(
                connection,
                key,
                config,
                role,
                published_window=window,
                generator_input_sha256=receipt.get("sha256"),
                accepted_input_sha256=entry["sha256"],
                stop_data_sealed="stop-data" in assets,
                dependency_fingerprints=dependencies,
                stop_data_sha256=assets.get("stop-data", {}).get("sha256"),
                group_members=group_members if grouped else None,
                group_active_members=group_active_members if grouped else None,
                verified_group_ownership=ownership_result if grouped else None,
            ) if has_trip_rows else {
                "schemaVersion": 1,
                "importerFamily": config.get("kind", "unclassified"),
                "implementationSupported": False,
                "localEquivalenceVerified": False,
                "productionEvidenceVerified": False,
                "supported": False,
                "ownership": ownership_result,
                "calendarWindowVerified": window is not None,
                "generatorInputSHA256": receipt.get("sha256"),
                "acceptedInputSHA256": entry["sha256"],
                "dependencyFingerprints": dependencies,
                "stopDataSealed": "stop-data" in assets,
                "stopDataSHA256": assets.get("stop-data", {}).get("sha256"),
                "mergeGroupMembers": list(group_members) if grouped else [],
                "mergeGroupActiveMembers": list(group_active_members) if grouped else [],
                "mergeGroupOwnershipMembers": [],
                "mergeGroupOwnershipVerified": False if grouped else None,
                "blockers": ["provider-trip-ownership-missing"],
            }
            scope = bool(scope_evidence["supported"])
            calendar_output_verified = bool(
                expects_sql_trips and scope_evidence["supported"] and owned and window
                and receipt.get("sha256") == entry["sha256"]
                and "stop-data" in assets
            )
            limitations = []
            if not owned:
                limitations.append(
                    "no-provider-trip-ownership-witness" if expects_sql_trips
                    else "non-sql-source-artifact-and-coverage-witness-required"
                )
            elif not window:
                limitations.append("no-contiguous-published-calendar-witness")
            if not scope:
                limitations.extend(scope_evidence["blockers"])
            if expects_sql_trips and not calendar_output_verified:
                limitations.append("calendar-only-output-dependency-unverified")
            raw_input = entry | observed
            semantic_evidence = source_semantic_evidence(
                key, {"sha256": entry["sha256"]} | observed,
                raw_input, config, dependencies, release,
            )
            sources[key] = archive_fields(observed | {"sha256": entry["sha256"]}) | {
                "components": components,
                "semanticFingerprints": semantic_evidence,
                "dependencies": dependencies,
                "publishedWindow": window,
                "publishedServiceDates": dates,
                "timezone": config.get("timezone"),
                "namespace": {"identifierPrefix": config.get("identifierPrefix"), "stopPrefix": config.get("stopPrefix")},
                "mergeGroup": config.get("mergeGroup"),
                "mergeGroupMembers": list(group_members) if grouped else [],
                "mergeGroupActiveMembers": list(group_active_members) if grouped else [],
                "mergeGroupOwnershipMembers": ownership_result.get("members", []) if grouped else [],
                "sqlOwnershipWitness": owned,
                "sourceRole": role,
                "expectsSqlTripOwnership": expects_sql_trips,
                "scopedOperationEvidence": scope_evidence,
                "calendarOnlyEvidence": {
                    "supported": calendar_output_verified,
                    "generatorInputSHA256": receipt.get("sha256"),
                    "acceptedInputSHA256": entry["sha256"],
                    "publishedWindow": window,
                    "stopDataSHA256": assets.get("stop-data", {}).get("sha256"),
                },
                "operations": (
                    ["REUSE"] if (expects_sql_trips and window) or key == "kyiv:supplemental-stop-catalog" else []
                ) + (["CALENDAR_ONLY"] if calendar_output_verified else [])
                + (["SCOPED_UPDATE"] if scope else []),
                "limitations": limitations,
            }

    from scripts.artifact_reuse_evidence import OUTPUTS

    for source_id in OUTPUTS.keys() & sources.keys():
        entry = sources[source_id]
        receipt = generator_receipt(release, source_id)
        entry["publishedOutputEvidence"] = {
            "seal": "stop-data",
            "generatorInputSHA256": receipt.get("sha256"),
        }
    for source_id, entry in sources.items():
        if entry.get("expectsSqlTripOwnership"):
            entry["publishedOutputEvidence"] = {
                "seal": "stop-data",
                "generatorInputSHA256": generator_receipt(release, source_id).get("sha256"),
                "scopedCapability": entry["scopedOperationEvidence"]["supported"],
                "mergeGroupMembers": entry.get("mergeGroupMembers", []),
                "mergeGroupActiveMembers": entry.get("mergeGroupActiveMembers", []),
                "mergeGroupOwnershipMembers": entry.get("mergeGroupOwnershipMembers", []),
                "mergeGroupOwnershipVerified": entry["scopedOperationEvidence"].get(
                    "mergeGroupOwnershipVerified"
                ),
            }
        if source_id == "kyiv-systems":
            from scripts.kyiv_open_data import recurring_schedule_fingerprint, validate_kyiv_systems_artifact

            path = release / "stop-data/transit/kyiv-systems.json"
            payload = validate_kyiv_systems_artifact(path)
            if payload["source"]["contentDigest"] != entry["sha256"]:
                raise ValueError("published Kyiv systems input fingerprint mismatch")
            configuration = read_object(repository / "config/kyiv-systems-resources.json")
            entry["publishedOutputEvidence"].update({
                "generatorInputSHA256": payload["source"]["contentDigest"],
                "calendarSemantics": "RECURRING_SCHEDULE",
                "scheduleFingerprint": recurring_schedule_fingerprint(path, configuration),
            })

    skipped_sources = metadata.get("skippedSources", {})
    if not isinstance(skipped_sources, dict):
        raise ValueError("release skipped-source evidence is invalid")

    result = {
        "schemaVersion": 1,
        "semanticFingerprintSchemaVersion": SEMANTIC_FINGERPRINT_SCHEMA_VERSION,
        "skippedSources": skipped_sources,
        "importerFingerprint": digest(importer_hashes, "importer"),
        "databaseSchemaFingerprint": schema_hash,
        "sharedInputsFingerprint": digest({
            "generators": generator_hashes,
            "sharedConfig": fingerprints(("cities.json", "swiss-cities.json", "city-id-aliases.json"), repository / "config"),
        }, "shared-inputs"),
        "ownershipVerified": ownership,
        "sources": sources, "artifactDigests": assets, "generatorFingerprints": generator_hashes,
        "importerFiles": importer_hashes, "databaseSchemaVersion": state.get("schemaVersion"),
        "databaseWindow": {key: state.get(key) for key in ("validFrom", "validThrough", "timezone")},
        "externalGeometryEvidence": "not-captured-by-full-sqlite-build",
    }
    Manifest.parse(result, baseline=True)
    return result


def bootstrap(release, repository):
    validate_release(release)
    path = release / "release-metadata.json"
    metadata = read_object(path)
    if "incrementalBuild" in metadata:
        raise ValueError("incremental baseline already exists")
    evidence = make_evidence(release, repository, metadata)
    metadata["incrementalBuild"] = evidence
    with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", prefix=".incremental-baseline-",
                                     dir=release, delete=False) as stream:
        temporary = Path(stream.name)
        try:
            os.fchmod(stream.fileno(), path.stat().st_mode & 0o777)
            json.dump(metadata, stream, sort_keys=True, indent=2)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
            os.replace(temporary, path)
        finally:
            temporary.unlink(missing_ok=True)
    validate_release(release)
    return evidence


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--release", type=Path, required=True)
    parser.add_argument("--repository", type=Path, required=True)
    args = parser.parse_args()
    bootstrap(args.release.resolve(strict=True), args.repository.resolve(strict=True))


if __name__ == "__main__":
    main()
