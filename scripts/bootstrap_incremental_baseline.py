"""Record evidence from a completed canonical full-SQLite build.

Created by Anton on 2026-11-30.
"""
from __future__ import annotations

import argparse
import json
import os
import re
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
from scripts.disk_budget import MINIMUM_FREE_GIB, free_bytes, guard_threshold_bytes
from scripts.incremental_workspace import workspace
from scripts.validate_release_consistency import validate_release
from scripts.pipeline_observability import OperationMonitor, ProgressReporter, emit_event
from scripts.artifact_only_operations import (
    adapter_for_source,
    configured_artifact_sources,
    json_artifact_semantic_fingerprints,
    output_inventory,
    output_paths_for_source,
    validate_rnv_dependency_evidence,
    source_dependency_fingerprint,
)

IMPORTER = ("import_static_departures_database.py", "build_german_departure_index.py",
            "static_departures_ownership.py", "gtfs_agency.py", "gtfs_csv.py")
SQL_GENERATORS = ("static_departures_coverage.py", "incremental_unified_sqlite.py",
                  "scoped_provider_operations.py")
GENERATORS = ("build_stop_packages.py", "external_gtfs.py", "external_staging.py",
              "build_swiss_departure_index.py", "prepare_gtfs_artifacts.py",
              "prepare_custom_gtfs_artifacts.py", "download_austrian_gtfs.py")
SEMANTIC_FINGERPRINT_FIELDS = (
    "memberSetFingerprint", "contentFingerprint", "structureFingerprint",
    "scheduleFingerprint", "calendarFingerprint", "geometryFingerprint",
    "metadataFingerprint", "providerSpecificFingerprint",
)


def source_role(source_id, config):
    artifact_adapter = adapter_for_source(source_id, config)
    if artifact_adapter is not None and config.get("kind") == "artifact":
        return artifact_adapter.role, False
    if config.get("kind") == "external":
        if config["sqlEnabled"]:
            return "external", True
        return "external-package-gtfs", False
    return config.get("kind", "unclassified"), True


def digest(value, label):
    return canonical_content_provenance(value, identity=label)[0]


def fingerprints(paths, root):
    return {name: artifact_provenance(root / name)[0] for name in sorted(paths)}


def source_dependencies(
    config, repository, generator_hashes, importer_hashes, schema_hash, *,
    source_id=None, city_hash_cache=None,
):
    configured = config.get("source", {})
    city_file = configured.get("cities")
    city_hash = None
    if city_file:
        city_path = (repository / city_file).resolve()
        if city_hash_cache is not None and city_path in city_hash_cache:
            city_hash = city_hash_cache[city_path]
        else:
            city_hash = artifact_provenance(city_path)[0]
            if city_hash_cache is not None:
                city_hash_cache[city_path] = city_hash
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
    adapter = adapter_for_source(source_id or "", config)
    if adapter is not None:
        groups["config"].append(source_dependency_fingerprint(adapter.adapter_id, repository, config))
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
        WITH owned_services AS MATERIALIZED (
          SELECT DISTINCT owned.key_1 AS service_id
          FROM provider_entities AS owned
          WHERE owned.provider_id=? AND owned.entity_type IN ('calendar','calendar_dates')
          AND EXISTS (
            SELECT 1 FROM trips AS t WHERE t.service_id=owned.key_1
            AND EXISTS(SELECT 1 FROM provider_entities AS p WHERE p.provider_id=owned.provider_id
                       AND p.entity_type='trips' AND p.key_1=t.trip_id)
            AND EXISTS(SELECT 1 FROM stop_times AS st WHERE st.trip_id=t.trip_id)
          )
        )
        SELECT DISTINCT active.service_date
        FROM owned_services AS owned
        JOIN active_services AS active ON active.service_id=owned.service_id
        ORDER BY active.service_date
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
    workspace_parent = _semantic_workspace_parent(release)
    with workspace(workspace_parent, ".semantic-fingerprint-") as (temporary_root, _lease):
        temporary_budget = max(
            0,
            free_bytes(temporary_root) - guard_threshold_bytes(MINIMUM_FREE_GIB),
        )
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


def _semantic_workspace_parent(release: Path) -> Path:
    """Keep large fingerprint spill files outside published release trees."""
    release = release.resolve(strict=True)
    for ancestor in (release.parent, *release.parent.parents):
        candidate = ancestor / "temp"
        if not candidate.is_dir() or candidate.is_symlink():
            continue
        resolved = candidate.resolve(strict=True)
        if release not in resolved.parents and resolved != release:
            return resolved
    return release


def _cached_semantic_fingerprints(entry, expected_sha, expected_size):
    value = entry.get("semanticFingerprints")
    if not isinstance(value, dict):
        return None
    if (
        value.get("schemaVersion") != SEMANTIC_FINGERPRINT_SCHEMA_VERSION
        or value.get("status") != "verified"
        or not isinstance(expected_sha, str)
        or re.fullmatch(r"[0-9a-f]{64}", expected_sha) is None
        or value.get("rawZipSHA256") != expected_sha
        or type(expected_size) is not int
        or expected_size <= 0
        or entry.get("size") != expected_size
        or value.get("unsupportedDependencies") != []
    ):
        return None
    if any(
        not isinstance(value.get(field), str)
        or re.fullmatch(r"[0-9a-f]{64}", value[field]) is None
        for field in SEMANTIC_FINGERPRINT_FIELDS
    ):
        return None
    return {key: value[key] for key in ("schemaVersion", "status", *SEMANTIC_FINGERPRINT_FIELDS,
                                         "unsupportedDependencies", "rawZipSHA256")}


def source_semantic_evidence(
    source_id, entry, observed, config, dependencies, release, *, reuse_cached=False,
):
    expected_sha = entry.get("sha256")
    dependency_fingerprint = digest(dependencies, "semantic-provider-dependencies")
    try:
        adapter = adapter_for_source(source_id, config)
        if adapter is not None and adapter.adapter_id in {
            "kyiv-systems", "kyiv-supplemental-stop-catalog",
        }:
            source_config = config.get("source", config)
            relative = (
                "stop-data/transit/kyiv-systems.json"
                if adapter.adapter_id == "kyiv-systems"
                else str(source_config.get("inputFile", ""))
            )
            path = release / relative
            if not relative or not path.is_file() or path.is_symlink():
                return unverified_semantic_fingerprints(
                    expected_sha, dependencies, "published JSON artifact input is missing or unsafe",
                )
            raw_sha, _ = artifact_provenance(path)
            payload = read_object(path) if adapter.adapter_id == "kyiv-systems" else json.loads(
                path.read_text(encoding="utf-8"),
            )
            if adapter.adapter_id == "kyiv-systems":
                from scripts.kyiv_open_data import validate_kyiv_systems_artifact

                payload = validate_kyiv_systems_artifact(path)
                content_sha = payload["source"]["contentDigest"]
            else:
                from scripts.external_gtfs import validate_kyiv_supplemental_catalog

                validate_kyiv_supplemental_catalog(payload, source_config)
                identity = ":".join(str(source_config.get(key, ""))
                                    for key in ("resourceID", "downloadURL"))
                content_sha = canonical_content_provenance(payload, identity=identity)[0]
            if expected_sha != content_sha:
                return unverified_semantic_fingerprints(
                    expected_sha, dependencies, "published JSON artifact content differs from provenance",
                )
            return json_artifact_semantic_fingerprints(
                source_id=source_id, adapter_id=adapter.adapter_id, payload=payload,
                source_config=source_config, raw_sha256=raw_sha,
                content_sha256=content_sha, dependencies=dependencies,
            )
        expected_size = entry.get("size")
        cached_primary = (
            _cached_semantic_fingerprints(observed, expected_sha, expected_size)
            if observed.get("size") == expected_size
            else None
        )
        emit_event(
            "PROGRESS",
            operation="bootstrap-semantic-fingerprints",
            stage="baseline-bootstrap",
            release_id=release.name,
            provider_id=source_id,
            details={
                "cacheStatus": "verified-hit" if cached_primary is not None else "unverified-miss",
                "state": (
                    "reusing" if cached_primary is not None else
                    "not-recomputed" if reuse_cached else "recomputing"
                ),
            },
        )
        if cached_primary is not None:
            primary_semantic = cached_primary
        elif reuse_cached:
            return unverified_semantic_fingerprints(
                expected_sha, dependencies,
                "verified semantic fingerprints were not produced by an earlier stage",
            )
        else:
            primary = _fingerprint_published_input(observed, source_id, release)
            if primary is None:
                return unverified_semantic_fingerprints(
                    expected_sha, dependencies,
                    "published raw input is missing or does not match its provenance",
                )
            primary_semantic = primary[2]
        components = {}
        raw_components = observed.get("componentSources", [])
        expected_components = set(config.get("components", []))
        component_ids = {item.get("componentID") for item in raw_components if isinstance(item, dict)}
        if config.get("kind") == "austria":
            valid_annual_inventory = (
                isinstance(raw_components, list) and bool(raw_components)
                and len(component_ids) == len(raw_components)
                and all(isinstance(item, dict) and isinstance(item.get("componentID"), str)
                        and item["componentID"].isdigit() and len(item["componentID"]) == 4
                        and str(item.get("year")) == item["componentID"] for item in raw_components)
            )
            expected_components = component_ids if valid_annual_inventory else set()
        if component_ids != expected_components or len(raw_components) != len(expected_components):
            if expected_components or raw_components:
                return unverified_semantic_fingerprints(
                    expected_sha, dependencies,
                    "composite input components are missing or differ from configuration",
                )
        else:
            for item in raw_components:
                component_id = item["componentID"]
                component_sha = item.get("sha256")
                component_size = item.get("size")
                component_semantic = _cached_semantic_fingerprints(
                    item, component_sha, component_size,
                )
                if component_semantic is None and not reuse_cached:
                    result = _fingerprint_published_input(
                        item, f"{source_id}-{component_id}", release,
                    )
                    if result is not None:
                        component_sha, component_size, component_semantic = result
                if (
                    component_semantic is None
                    or component_sha != item.get("sha256")
                    or component_size != item.get("size")
                ):
                    return unverified_semantic_fingerprints(
                        expected_sha, dependencies,
                        "a composite input component has no reusable verified semantic evidence",
                    )
                components[component_id] = component_semantic | {
                    "rawZipSHA256": component_sha,
                    "size": component_size,
                }
        semantic = combine_semantic_fingerprints(
            primary_semantic, components,
            provider_dependencies_fingerprint=dependency_fingerprint,
        )
        if source_id == "rnv":
            provenance_path = release / "stop-data/provenance/input-artifacts.json"
            receipt = read_object(provenance_path).get("sources", {}).get("rnv", {})
            rnv_evidence = receipt.get("rnvDependencyEvidence")
            if validate_rnv_dependency_evidence(rnv_evidence):
                semantic["rnvDependencyFingerprint"] = rnv_evidence["fingerprint"]
                semantic["rnvDependencyEvidence"] = rnv_evidence
                semantic["providerSpecificFingerprint"] = digest({
                    "base": semantic.get("providerSpecificFingerprint"),
                    "rnvDependencyFingerprint": rnv_evidence["fingerprint"],
                }, "rnv-provider-dependencies")
            else:
                semantic["status"] = "unverified"
                semantic["unsupportedDependencies"] = sorted(set(
                    semantic.get("unsupportedDependencies", [])
                ) | {"BKG municipality/gateway dependency receipt missing or invalid"})
        if semantic.get("status") != "verified":
            semantic["status"] = "unverified"
        emit_event(
            "PROGRESS",
            operation="bootstrap-semantic-fingerprints",
            stage="baseline-bootstrap",
            release_id=release.name,
            provider_id=source_id,
            details={
                "cacheStatus": "verified-hit" if cached_primary is not None else "unverified-miss",
                "result": semantic["status"],
                "state": "completed",
            },
        )
        return semantic
    except (OSError, ValueError, KeyError, TypeError, zipfile.BadZipFile):
        return unverified_semantic_fingerprints(
            expected_sha, dependencies,
            "published input could not be fingerprinted and verified",
        )


def _database_window(state):
    valid_from = state.get("validFrom")
    valid_through = state.get("validThrough")
    if not isinstance(valid_from, str) or not isinstance(valid_through, str):
        return None
    try:
        lower = date.fromisoformat(valid_from)
        upper = date.fromisoformat(valid_through)
    except ValueError:
        return None
    if lower > upper:
        return None
    return {"validFrom": lower.isoformat(), "validThrough": upper.isoformat()}


def make_evidence(
    release, repository, metadata, *, verified_candidate_integrity=None,
    reuse_cached_semantics=False, database_seal=None, provider_ids=None,
):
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
    skipped_sources = metadata.get("skippedSources", {})
    if not isinstance(skipped_sources, dict):
        raise ValueError("release skipped-source evidence is invalid")
    if provider_ids is None:
        selected_provider_ids = None
    else:
        selected_provider_ids = set(provider_ids)
        unknown_provider_ids = selected_provider_ids - provenance.keys() - skipped_sources.keys()
        if unknown_provider_ids:
            raise ValueError(
                "incremental capability selection names unknown release sources: "
                + ", ".join(sorted(unknown_provider_ids))
            )
    registry = source_registry(repository)
    registry.update(configured_artifact_sources(repository, registry))
    generator_hashes = fingerprints(GENERATORS, repository / "scripts")
    sql_generator_hashes = fingerprints(SQL_GENERATORS, repository / "scripts")
    importer_hashes = fingerprints(IMPORTER, repository / "scripts")
    assets = {}
    verified_files = (
        verified_candidate_integrity.get("files", {})
        if isinstance(verified_candidate_integrity, dict)
        else {}
    )
    for name in ("stop-data", "gtfs-artifacts.json", "custom-gtfs-artifacts.json",
                 "austrian-artifacts.json", "external-artifacts"):
        path = release / name
        has_checkpoint = name in verified_files
        if path.is_file() or (
            path.is_dir()
            and (name == "stop-data" or has_checkpoint or any(item.is_file() for item in path.rglob("*")))
        ):
            checkpoint = verified_files.get(name)
            if name == "stop-data":
                tree_identity = checkpoint.get("treeIdentity") if isinstance(checkpoint, dict) else None
                size = checkpoint.get("size") if isinstance(checkpoint, dict) else None
                if not isinstance(tree_identity, str):
                    from scripts.release_state import _validate_integrity_tree

                    measured_size: list[int] = []
                    tree_identity = _validate_integrity_tree(path, total_size_out=measured_size)
                    size = measured_size[0]
                if (not re.fullmatch(r"[0-9a-f]{64}", tree_identity)
                        or type(size) is not int or size <= 0):
                    raise ValueError("stop-data checkpoint identity is invalid")
                assets[name] = {"treeIdentity": tree_identity, "size": size}
                emit_event(
                    "PROGRESS",
                    operation="bootstrap-artifact-checkpoint",
                    stage="baseline-bootstrap",
                    release_id=release.name,
                    details={
                        "artifact": name,
                        "cacheStatus": "verified-checkpoint-hit",
                        "processedBytes": 0,
                        "totalBytes": size,
                        "percent": 100.0,
                    },
                )
                continue
            if (
                isinstance(checkpoint, dict)
                and isinstance(checkpoint.get("sha256"), str)
                and re.fullmatch(r"[0-9a-f]{64}", checkpoint["sha256"])
                and isinstance(checkpoint.get("size"), int)
                and not isinstance(checkpoint.get("size"), bool)
                and checkpoint["size"] > 0
            ):
                checksum, size = checkpoint["sha256"], checkpoint["size"]
                emit_event(
                    "PROGRESS",
                    operation="bootstrap-artifact-hash",
                    stage="baseline-bootstrap",
                    release_id=release.name,
                    details={
                        "artifact": name,
                        "cacheStatus": "verified-checkpoint-hit",
                        "processedBytes": size,
                        "totalBytes": size,
                        "percent": 100.0,
                    },
                )
            else:
                progress = ProgressReporter(
                    "bootstrap-artifact-hash",
                    stage="baseline-bootstrap",
                    release_id=release.name,
                    artifact=name,
                )
                checksum, size = artifact_provenance(path, progress=progress)
            assets[name] = {"sha256": checksum, "size": size}
    if not {"stop-data", "gtfs-artifacts.json"} <= assets.keys():
        raise ValueError("missing mandatory release artifacts")
    sources = {}
    group_ownership_results = {}
    city_hash_cache = {}
    database = release / "departures.sqlite"
    assert_sealed(database)
    if database_seal is None:
        from scripts.transaction_file_seal import TransactionFileSeal

        database_seal = TransactionFileSeal.capture_identity(database)
    if database_seal is not None:
        database_record = database_seal.record(database)
        emit_event(
            "PROGRESS",
            operation="bootstrap-database-seal",
            stage="baseline-bootstrap",
            release_id=release.name,
            details={
                "artifact": "departures.sqlite",
                "cacheStatus": "immutable-file-identity",
                "processedBytes": 0,
                "totalBytes": database_record["size"],
                "percent": 100.0,
            },
        )
    assets["departures.sqlite"] = database_record
    with closing(open_readonly(database)) as connection:
        schema_hash = digest(schema(connection), "sqlite-schema")
        state = dict(connection.execute("SELECT key,value FROM metadata"))
        ownership = has_ownership_schema(connection) and connection.execute(
            "SELECT value FROM ownership_metadata WHERE key='schemaVersion'"
        ).fetchone() == (OWNERSHIP_SCHEMA_VERSION,)
        provider_trip_rows: dict[str, bool] = {}

        def has_provider_trip_rows(provider_id: str) -> bool:
            if provider_id not in provider_trip_rows:
                provider_trip_rows[provider_id] = bool(
                    ownership and connection.execute(
                        "SELECT 1 FROM provider_entities "
                        "WHERE provider_id=? AND entity_type='trips' LIMIT 1",
                        (provider_id,),
                    ).fetchone()
                )
            return provider_trip_rows[provider_id]

        for key, entry in sorted(provenance.items()):
            provider_index = len(sources) + 1
            emit_event(
                "PROGRESS",
                operation="bootstrap-providers",
                stage="baseline-bootstrap",
                release_id=release.name,
                provider_id=key,
                details={
                    "providerIndex": provider_index,
                    "providerCount": len(provenance),
                    "state": "running",
                },
            )
            observed = raw.get(key, {})
            if observed and observed["sha256"] != entry["sha256"]:
                raise ValueError(f"accepted digest differs from release provenance for {key}")
            config = registry.get(key, {})
            role, expects_sql_trips = source_role(key, config)
            detailed_capability = selected_provider_ids is None or key in selected_provider_ids
            group_members = configured_group_members(registry, key)
            grouped = len(group_members) > 1
            group_active_members = tuple(sorted(
                member for member in group_members if member in provenance
            )) if grouped else ()
            has_trip_rows = has_provider_trip_rows(key)
            ownership_members: tuple[str, ...] = ()
            with OperationMonitor(
                "bootstrap-provider-ownership",
                stage="baseline-bootstrap",
                release_id=release.name,
                provider_id=key,
            ):
                if not detailed_capability:
                    ownership_result = {
                        "verified": False,
                        "reasons": ["provider-not-selected-for-incremental-capability"],
                        "entityCounts": {},
                        "cities": [],
                    }
                elif grouped and has_trip_rows:
                    ownership_members = tuple(
                        member for member in group_active_members
                        if has_provider_trip_rows(member)
                    )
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
            with OperationMonitor(
                "bootstrap-provider-calendar",
                stage="baseline-bootstrap",
                release_id=release.name,
                provider_id=key,
            ):
                if detailed_capability:
                    dates = witness_dates(connection, key) if owned else []
                    window = published_window(connection, key, state, dates)
                else:
                    dates = []
                    window = _database_window(state) if expects_sql_trips else None
            components = {}
            for item in observed.get("componentSources", []):
                component = item["componentID"]
                if component in components:
                    raise ValueError(f"duplicate component for {key}")
                components[component] = archive_fields(item)
            configured = config.get("source", {})
            dependencies = source_dependencies(
                config, repository, sql_generator_hashes, importer_hashes, schema_hash,
                source_id=key, city_hash_cache=city_hash_cache,
            )
            receipt = generator_receipt(release, key)
            with OperationMonitor(
                "bootstrap-provider-capability",
                stage="baseline-bootstrap",
                release_id=release.name,
                provider_id=key,
            ):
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
                    stop_data_identity=assets.get("stop-data", {}).get("treeIdentity"),
                    group_members=group_members if grouped else None,
                    group_active_members=group_active_members if grouped else None,
                    verified_group_ownership=ownership_result if grouped else None,
                    verified_ownership=ownership_result,
                    active_group_members=ownership_members if grouped else None,
                ) if has_trip_rows and detailed_capability else {
                    "schemaVersion": 1,
                    "importerFamily": config.get("kind", "unclassified"),
                    "implementationSupported": False,
                    "localEquivalenceVerified": False,
                    "productionEvidenceVerified": False,
                    "supported": False,
                    "ownership": ownership_result,
                    "calendarWindowVerified": detailed_capability and window is not None,
                    "generatorInputSHA256": receipt.get("sha256"),
                    "acceptedInputSHA256": entry["sha256"],
                    "dependencyFingerprints": dependencies,
                    "stopDataSealed": "stop-data" in assets,
                    "stopDataSHA256": assets.get("stop-data", {}).get("sha256"),
                    "stopDataIdentity": assets.get("stop-data", {}).get("treeIdentity"),
                    "mergeGroupMembers": list(group_members) if grouped else [],
                    "mergeGroupActiveMembers": list(group_active_members) if grouped else [],
                    "mergeGroupOwnershipMembers": [],
                    "mergeGroupOwnershipVerified": False if grouped else None,
                    "blockers": [
                        "provider-trip-ownership-missing" if detailed_capability
                        else "provider-not-selected-for-incremental-capability"
                    ],
                }
            if role == "austria" and len(components) > 1:
                scope_evidence = scope_evidence | {
                    "supported": False, "productionEvidenceVerified": False,
                    "blockers": sorted(set(scope_evidence["blockers"]) | {"annual-window-aware-scoped-import-unverified"}),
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
            with OperationMonitor(
                "bootstrap-provider-evidence",
                stage="baseline-bootstrap",
                release_id=release.name,
                provider_id=key,
            ):
                semantic_evidence = source_semantic_evidence(
                    key, {"sha256": entry["sha256"]} | observed,
                    raw_input, config, dependencies, release,
                    # Full validation has already inspected the archives. Reuse its
                    # fingerprints when present; never unpack or scan an archive in Bootstrap.
                    reuse_cached=True,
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
                    "stopDataIdentity": assets.get("stop-data", {}).get("treeIdentity"),
                },
                "operations": (
                    ["REUSE"] if (expects_sql_trips and window) or key == "kyiv:supplemental-stop-catalog" else []
                ) + (["CALENDAR_ONLY"] if calendar_output_verified else [])
                + (["SCOPED_UPDATE"] if scope else []),
                "limitations": limitations,
            }
            emit_event(
                "PROGRESS",
                operation="bootstrap-providers",
                stage="baseline-bootstrap",
                release_id=release.name,
                provider_id=key,
                details={
                    "providerIndex": provider_index,
                    "providerCount": len(provenance),
                    "state": "completed",
                },
            )
            artifact_adapter = adapter_for_source(key, config)
            if artifact_adapter is not None:
                sources[key]["artifactAdapter"] = artifact_adapter.adapter_id
                sources[key]["artifactDependencies"] = source_dependency_fingerprint(
                    artifact_adapter.adapter_id, repository, config,
                )
                artifact_group = config.get("artifactGroup")
                if artifact_group is None and isinstance(config.get("source"), dict):
                    artifact_group = config["source"].get("artifactGroup")
                if artifact_group is not None:
                    sources[key]["artifactGroup"] = artifact_group

    for source_id, entry in sources.items():
        adapter = adapter_for_source(source_id, registry.get(source_id, {}))
        if adapter is None:
            continue
        receipt = generator_receipt(release, source_id)
        prior_evidence = dict(entry.get("publishedOutputEvidence", {}))
        prior_evidence.update({
            "seal": "stop-data",
            "generatorInputSHA256": receipt.get("sha256"),
        })
        rnv_dependency = receipt.get("rnvDependencyEvidence") if source_id == "rnv" else None
        if validate_rnv_dependency_evidence(rnv_dependency):
            prior_evidence["rnvDependencyFingerprint"] = rnv_dependency["fingerprint"]
            prior_evidence["rnvBkgMunicipalitySHA256"] = rnv_dependency["bkgMunicipalitySHA256"]
            prior_evidence["rnvGatewayURLSHA256"] = rnv_dependency["gatewayURLSHA256"]
            prior_evidence["rnvDependencyEvidence"] = rnv_dependency
        entry["publishedOutputEvidence"] = prior_evidence
        try:
            paths = output_paths_for_source(source_id, adapter.adapter_id, repository, release, receipt)
            inventory = output_inventory(release, paths)
            prior_evidence["artifactEvidence"] = {
                "schemaVersion": 1,
                "adapter": adapter.adapter_id,
                "dependencySHA256": entry["artifactDependencies"],
                "inputSHA256": entry["sha256"],
                "outputs": inventory,
                "calendarEvidence": entry.get("calendarEvidence"),
            }
            entry["publishedOutputEvidence"] = prior_evidence
            entry["artifactOperations"] = list(adapter.operations)
        except (OSError, ValueError, KeyError, TypeError) as error:
            prior_evidence["artifactEvidenceStatus"] = "unverified"
            prior_evidence["artifactEvidenceFailure"] = f"{type(error).__name__}: {error}"
            entry["publishedOutputEvidence"] = prior_evidence
            entry["artifactOperations"] = []
    for source_id, entry in sources.items():
        if entry.get("expectsSqlTripOwnership"):
            published_output_evidence = dict(entry.get("publishedOutputEvidence", {}))
            published_output_evidence.update({
                "seal": "stop-data",
                "generatorInputSHA256": generator_receipt(release, source_id).get("sha256"),
                "scopedCapability": entry["scopedOperationEvidence"]["supported"],
                "mergeGroupMembers": entry.get("mergeGroupMembers", []),
                "mergeGroupActiveMembers": entry.get("mergeGroupActiveMembers", []),
                "mergeGroupOwnershipMembers": entry.get("mergeGroupOwnershipMembers", []),
                "mergeGroupOwnershipVerified": entry["scopedOperationEvidence"].get(
                    "mergeGroupOwnershipVerified"
                ),
            })
            entry["publishedOutputEvidence"] = published_output_evidence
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
            "generators": sql_generator_hashes,
            "sharedConfig": fingerprints(("cities.json", "swiss-cities.json", "city-id-aliases.json"), repository / "config"),
        }, "shared-inputs"),
        "ownershipVerified": ownership,
        "sources": sources, "artifactDigests": assets, "generatorFingerprints": generator_hashes,
        "sqlGeneratorFingerprints": sql_generator_hashes,
        "importerFiles": importer_hashes, "databaseSchemaVersion": state.get("schemaVersion"),
        "databaseWindow": {key: state.get(key) for key in ("validFrom", "validThrough", "timezone")},
        "externalGeometryEvidence": "not-captured-by-full-sqlite-build",
    }
    Manifest.parse(result, baseline=True)
    return result


def bootstrap(
    release, repository, *, verified_candidate_integrity=None,
    reuse_cached_semantics=False, database_seal=None, publish_metadata=True,
    provider_ids=None,
):
    validate_release(release)
    path = release / "release-metadata.json"
    metadata = read_object(path)
    if "incrementalBuild" in metadata:
        raise ValueError("incremental baseline already exists")
    evidence = make_evidence(
        release,
        repository,
        metadata,
        verified_candidate_integrity=verified_candidate_integrity,
        reuse_cached_semantics=reuse_cached_semantics,
        database_seal=database_seal,
        provider_ids=provider_ids,
    )
    if not publish_metadata:
        return evidence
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
