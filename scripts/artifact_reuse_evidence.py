"""Verify published output seals before planning from verified upstream inputs."""

from __future__ import annotations

import json
import re
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import replace
from datetime import date, timedelta
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from scripts.transaction_file_seal import TransactionFileSeal

from scripts.artifact_provenance import file_artifact_provenance
from scripts.incremental_build_planner import (
    Manifest,
    Operation,
    Window,
    read_object,
    semantic_change as classify_source_semantic_change,
)
from scripts.release_state import read_state, verify_candidate_stop_data
from scripts.artifact_only_operations import (
    configured_artifact_adapters,
    output_contract_for_adapter,
    output_inventory,
    output_paths_for_source,
    verify_artifact_evidence,
    validate_rnv_dependency_evidence,
)

_database_seals: ContextVar[dict | None] = ContextVar("database_seals", default=None)


@contextmanager
def reuse_database_seals():
    """Reuse a verified database digest only within one preflight."""
    token = _database_seals.set({})
    try:
        yield
    finally:
        _database_seals.reset(token)


def file_record(path: Path) -> dict:
    if path.is_symlink() or not path.is_file():
        raise ValueError(f"unsealed published file: {path.name}")
    sha, size = file_artifact_provenance(path)
    return {"sha256": sha, "size": size}


def verify_output_seals(
    release: Path, metadata: dict, *, database_seal: TransactionFileSeal | None = None,
    verify_stop_data: bool = True,
) -> None:
    digests = metadata["incrementalBuild"].get("artifactDigests", {})
    database = release / "departures.sqlite"
    seals = _database_seals.get()
    expected_database = digests.get("departures.sqlite")
    if database_seal is None and isinstance(expected_database, dict) \
            and isinstance(expected_database.get("fileIdentity"), dict):
        from scripts.transaction_file_seal import TransactionFileSeal

        database_seal = TransactionFileSeal.capture_identity(database)
    if database_seal is None and seals is not None:
        from scripts.transaction_file_seal import TransactionFileSeal
        from scripts.pipeline_observability import ProgressReporter

        key = database.absolute()
        database_seal = seals.get(key)
        if database_seal is None:
            database_seal = TransactionFileSeal.capture(database, ProgressReporter(
                "verify-published-database", release_id=release.name, artifact=database.name,
            ))
            seals[key] = database_seal
    record = database_seal.record(database) if database_seal is not None else file_record(database)
    if record != digests.get("departures.sqlite"):
        raise ValueError("published departures.sqlite checksum or size mismatch")
    # The committed checkpoint predates the shared digest contract on older releases.
    # It seals the same immutable tree and also binds the release metadata.
    state = read_state(release, release.name)
    files = state.get("candidateIntegrity", {}).get("files", {})
    if state["completedStage"] != "commit" or files.get("release-metadata.json") != file_record(
        release / "release-metadata.json"
    ):
        raise ValueError("published metadata is not bound to a committed checkpoint")
    verify_candidate_stop_data(release, verify_checksum=verify_stop_data)


def generator_receipt(release: Path, source_id: str) -> dict:
    receipt = release / "stop-data/provenance/input-artifacts.json"
    if not receipt.is_file():
        return {}
    return read_object(receipt).get("sources", {}).get(source_id, {})


def matches_generator_receipt(release: Path, source_id: str, checksum: str) -> bool:
    return generator_receipt(release, source_id).get("sha256") == checksum


def covers_dates(covered: set[date], required: Window) -> bool:
    return sum(required.start <= day <= required.end for day in covered) == (required.end - required.start).days + 1


def stop_ids(root: Path, city: str) -> set[str]:
    path = root / "stops" / f"{city}.json"
    rows = json.loads(path.read_text(encoding="utf-8"))
    return {str(item["id"]) for item in rows}


def dutch_window(release: Path, repository: Path, required: Window, checksum: str) -> Window | None:
    from scripts.build_stop_packages import nl_city_ids

    if not matches_generator_receipt(release, "netherlands", checksum):
        return None
    cities = nl_city_ids(json.loads((repository / "config/cities.json").read_text(encoding="utf-8")))
    if not cities:
        return None
    for city in cities:
        read_object(release / "stop-data/routes" / f"{city}.json")
        ids = stop_ids(release / "stop-data", city)
        index = read_object(release / "stop-data/departures" / f"{city}.json")
        departures = index["stops"]
        witnessed = {
            date.fromisoformat(row["serviceDate"])
            for key, rows in departures.items() if key in ids
            for row in rows if row.get("p") and row.get("serviceDate")
        }
        if not witnessed:
            return None
        covered = {date.fromisoformat(day) for day in index.get("coveredDates", [])}
        if not covers_dates(witnessed | covered, required):
            return None
    return required


def vbb_window(root: Path, repository: Path, required: Window) -> Window | None:
    from scripts.build_stop_packages import transit_radar_configurations
    from scripts.artifact_only_operations import ADAPTERS, artifact_calendar_windows

    # The generator consumes the previous service day for trips after midnight,
    # but publishes only the three actual target days.
    adapter = ADAPTERS["vbb-network-index"]
    validation_offsets = adapter.validation_day_offsets
    output_offsets = adapter.output_day_offsets
    output_window = required
    if validation_offsets and output_offsets and (required.end - required.start).days == validation_offsets[1] - validation_offsets[0]:
        reference = required.start - timedelta(days=validation_offsets[0])
        ranges = artifact_calendar_windows(adapter, reference)
        output_window = Window(*ranges[0])
    cities = json.loads((repository / "config/cities.json").read_text(encoding="utf-8"))
    expected = {
        str(city["id"]) for city in cities if city.get("transitRadar")
        and any(row.get("adapter") == "vbb" for row in transit_radar_configurations(city["transitRadar"]))
    }
    if not expected:
        return None
    for city in expected:
        folder = root / "transit/vbb" / city
        proof = read_object(root / "provenance/vbb-calendar" / f"{city}.json")
        if proof.get("schemaVersion") != 1 or proof.get("cityID") != city or not stop_ids(root, city):
            return None
        covered = {date.fromisoformat(day) for day in proof["coveredDates"]}
        hours = proof["hourlyPackages"]
        if not covers_dates(covered, output_window) or not hours:
            return None
        if any(not isinstance(hour, str) or not re.fullmatch(r"[0-9]{8}-[0-9]{2}", hour)
               or not (folder / f"{hour}.json").is_file() for hour in hours):
            return None
    return required


def swiss_window(root: Path, repository: Path, required: Window) -> Window | None:
    index = read_object(root / "swiss-static/manifest.json")
    stops = index["stops"]
    if index.get("schemaVersion") != 1 or index.get("stopCount") != len(stops) or not stops:
        return None
    for name in stops.values():
        if not isinstance(name, str) or Path(name).name != name or not (root / "swiss-static/stops" / name).is_file():
            return None
    cities = json.loads((repository / "config/swiss-cities.json").read_text(encoding="utf-8"))
    if not cities:
        return None
    for city in cities:
        city_id = city["id"]
        indexed_ids = stop_ids(root, city_id) & stops.keys()
        compact = read_object(root / "departures" / f"{city_id}.json")
        allowed_ids = {stop_id.rsplit(":", 1)[-1] for stop_id in indexed_ids}
        if not indexed_ids or not compact["stops"] or not compact["stops"].keys() <= allowed_ids:
            return None
        if not covers_dates({date.fromisoformat(day) for day in compact["coveredDates"]}, required):
            return None
    return required


def rnv_static_output(root: Path, receipt: dict) -> bool:
    network = read_object(root / "transit/rnv/network.json")
    routes = {route["id"] for route in network["routes"] if route.get("id")}
    trips = network["trips"]
    cities = receipt.get("generatedCities", [])
    return bool(routes and trips and cities and all(
        trip.get("id") and trip.get("routeID") in routes for trip in trips
    ) and all(stop_ids(root, city) for city in cities))


def validate_kyiv_systems_provenance(root: Path, checksum: str) -> None:
    from scripts.kyiv_open_data import validate_kyiv_systems_artifact

    payload = validate_kyiv_systems_artifact(root / "transit/kyiv-systems.json")
    if payload["source"]["contentDigest"] != checksum:
        raise ValueError("Kyiv systems source fingerprint differs from the accepted input")
    # Station opening hours and weekday/holiday periods in this schema do not
    # declare effective dates or provide a dated holiday/exception authority.


def recover_legacy_namespace_fingerprints(baseline, candidate, repository: Path):
    """Translate the two-field namespace digest only with matching legacy evidence."""
    from scripts.bootstrap_incremental_baseline import digest, source_dependencies
    from scripts.verified_upstream_manifest import configured_inputs

    try:
        configs = configured_inputs(repository)
    except (OSError, ValueError, KeyError, TypeError):
        return baseline
    sources = dict(baseline.sources)
    for key, previous in baseline.sources.items():
        current = candidate.sources.get(key)
        config = configs.get(key)
        namespace = previous.namespace
        if not current or not config or not isinstance(namespace, dict):
            continue
        prefix = config.get("identifierPrefix")
        stop_prefix = config.get("stopPrefix")
        native = config.get("preserveNativeIDs")
        old_digest = digest([prefix, stop_prefix], "namespace")
        new_digest = digest([prefix, stop_prefix, native], "namespace")
        if (previous.dependencies.get("namespace") != old_digest
                or current.dependencies.get("namespace") != new_digest
                or namespace.get("identifierPrefix") != prefix
                or namespace.get("stopPrefix") != stop_prefix
                or previous.dependencies.get("ownership") != current.dependencies.get("ownership")):
            continue
        migrated_dependencies = {"namespace": new_digest}
        if config.get("kind") == "external":
            # The old registry omitted the top-level flag but retained the source
            # configuration. Verify that complete legacy configuration.
            legacy_config = dict(config)
            legacy_config.pop("preserveNativeIDs", None)
            if key == "kyiv" and native is False:
                # The published registry predates the artifact adapter labels.
                # Keep the actual supplemental source settings in the digest.
                old_source = dict(config.get("source", {}))
                catalog = old_source.get("supplementalStopCatalog")
                if isinstance(catalog, dict):
                    old_source["supplementalStopCatalog"] = {
                        name: value for name, value in catalog.items()
                        if name not in {"sourceID", "artifactAdapter", "artifactGroup", "inputFile"}
                    }
                for name in ("artifactAdapter", "artifactGroup"):
                    old_source.pop(name, None)
                legacy_config["source"] = old_source
            legacy = source_dependencies(
                legacy_config, repository, {}, {}, baseline.database_schema, source_id=key,
            )
            modern = source_dependencies(
                config, repository, {}, {}, baseline.database_schema, source_id=key,
            )
            if (previous.dependencies.get("config") != legacy["config"]
                    or current.dependencies.get("config") != modern["config"]):
                continue
            migrated_dependencies["config"] = modern["config"]
        elif native is not None:
            continue
        sources[key] = replace(
            previous, dependencies=previous.dependencies | migrated_dependencies,
        )
    return replace(baseline, sources=sources)


def recover_published_sql_operations(
    release: Path, baseline: Manifest, candidate: Manifest, repository: Path,
) -> Manifest:
    """Recover operations from sealed legacy ownership and input receipts.

    The caller must verify the release checkpoint and output seals first.
    Shared groups retain their published capabilities until group evidence exists.
    """
    from scripts.bootstrap_incremental_baseline import accepted_records
    from scripts.incremental_unified_sqlite import source_registry
    from scripts.scoped_provider_operations import classify_sql_adapter

    stop_data = baseline.artifact_digests.get("stop-data")
    stop_data_is_sealed = bool(
        isinstance(stop_data, dict)
        and type(stop_data.get("size")) is int
        and stop_data.get("size", 0) > 0
        and (
            (isinstance(stop_data.get("sha256"), str)
             and re.fullmatch(r"[0-9a-f]{64}", stop_data["sha256"]))
            or (isinstance(stop_data.get("treeIdentity"), str)
                and re.fullmatch(r"[0-9a-f]{64}", stop_data["treeIdentity"]))
        )
    )
    if (not baseline.ownership_verified or baseline.database_schema != candidate.database_schema
            or not stop_data_is_sealed):
        return baseline
    receipt_path = release / "stop-data/provenance/input-artifacts.json"
    if not receipt_path.is_file():
        return baseline
    receipts = read_object(receipt_path).get("sources", {})
    accepted = accepted_records(release)
    try:
        registry = source_registry(repository)
    except FileNotFoundError:
        # Incomplete repositories cannot establish current provider capabilities.
        return baseline
    sources = dict(baseline.sources)
    for key, previous in baseline.sources.items():
        current = candidate.sources.get(key)
        if (current is None or previous.expects_sql_trip_ownership is not True
                or previous.sql_ownership_witness is not True
                or previous.source_role != current.source_role
                or any(previous.dependencies.get(name) != current.dependencies.get(name)
                       for name in ("namespace", "ownership"))
                or accepted.get(key, {}).get("sha256") != previous.archive.sha256
                or receipts.get(key, {}).get("sha256") != previous.archive.sha256):
            continue
        config = registry.get(key, {})
        capability = classify_sql_adapter(config, previous.source_role)
        if not capability["implementationSupported"] or not capability["localEquivalenceVerified"]:
            continue
        operations = set(previous.operations or ())
        if previous.dependencies == current.dependencies and current.content_matches(previous):
            operations.add(Operation.REUSE)
        if (previous.window is not None and not previous.merge_group and not current.merge_group
                and not config.get("mergeGroup")):
            operations.update((Operation.SCOPED_UPDATE, Operation.CALENDAR_ONLY))
        sources[key] = replace(previous, operations=frozenset(operations))
    return replace(baseline, sources=sources)


def verified_baseline(release: Path, baseline: Manifest, candidate: Manifest, repository: Path) -> Manifest:
    """Recover REUSE evidence without changing the published manifest or granting write operations."""

    from scripts.incremental_unified_sqlite import source_registry

    metadata = read_object(release / "release-metadata.json")
    verify_output_seals(release, metadata)
    if (isinstance(metadata.get("incrementalBuild"), dict)
            and "semanticFingerprintSchemaVersion" not in metadata["incrementalBuild"]):
        baseline = recover_legacy_namespace_fingerprints(baseline, candidate, repository)
    baseline = recover_published_sql_operations(release, baseline, candidate, repository)
    sources = dict(baseline.sources)
    for key, previous in tuple(sources.items()):
        if previous.artifact_adapter is None:
            continue
        output_evidence = dict(previous.published_output_evidence or {})
        output_evidence["artifactEvidenceVerified"] = False
        output_evidence["artifactReuseVerified"] = False
        output_evidence.pop("artifactReuseBlocker", None)
        sources[key] = replace(previous, published_output_evidence=output_evidence)
    root = release / "stop-data"
    for key, previous in baseline.sources.items():
        current = candidate.sources.get(key)
        if (previous.artifact_adapter is None or current is None
                or current.artifact_adapter != previous.artifact_adapter
                or current.artifact_dependencies is None
                or previous.artifact_dependencies is None):
            continue
        evidence = (previous.published_output_evidence or {}).get("artifactEvidence")
        if (not isinstance(evidence, dict)
                or evidence.get("inputSHA256") != previous.archive.sha256
                or evidence.get("dependencySHA256") != previous.artifact_dependencies):
            continue
        try:
            receipt = generator_receipt(release, key)
            paths = output_paths_for_source(
                key, previous.artifact_adapter, repository, release, receipt,
            )
            outputs = output_inventory(release, paths)
            if not verify_artifact_evidence(
                evidence, adapter_id=previous.artifact_adapter,
                dependency_fingerprint=previous.artifact_dependencies, outputs=outputs,
            ):
                continue
        except (OSError, ValueError, KeyError, TypeError):
            continue
        output_evidence = dict(previous.published_output_evidence or {})
        output_evidence["artifactEvidenceVerified"] = True
        sources[key] = replace(previous, published_output_evidence=output_evidence)
    try:
        registry = source_registry(repository)
        artifact_adapters = configured_artifact_adapters(repository, registry)
    except (OSError, ValueError, KeyError, TypeError):
        # A caller without the configured source registry cannot recover artifact reuse.
        return replace(baseline, sources=sources)
    for key, source_configuration in artifact_adapters.items():
        previous = sources.get(key)
        current = candidate.sources.get(key)
        if (previous is None or current is None
                or previous.dependencies != current.dependencies
                or previous.artifact_dependencies != current.artifact_dependencies):
            continue
        adapter = source_configuration.get("artifactAdapter")
        if not isinstance(adapter, str) or previous.artifact_adapter != adapter:
            continue
        semantic = classify_source_semantic_change(current, previous)
        raw_matches = current.content_matches(previous)
        semantic_repack_matches = semantic.get("classification") in {
            "ZIP_REPACK_ONLY", "SEMANTICALLY_UNCHANGED",
        }
        if not raw_matches and not semantic_repack_matches:
            continue
        checksum = previous.archive.sha256
        window = None
        try:
            if adapter == "kyiv-systems":
                from scripts.kyiv_open_data import recurring_schedule_fingerprint

                published = metadata["incrementalBuild"]["sources"][key].get("publishedOutputEvidence", {})
                fingerprint = current.live_recurring_fingerprint
                if (not fingerprint or current.window is not None or previous.window is not None
                        or published.get("calendarSemantics") != "RECURRING_SCHEDULE"
                        or published.get("generatorInputSHA256") != checksum
                        or published.get("scheduleFingerprint") != fingerprint):
                    continue
                validate_kyiv_systems_provenance(root, checksum)
                config = read_object(repository / "config/kyiv-systems-resources.json")
                if recurring_schedule_fingerprint(root / "transit/kyiv-systems.json", config) != fingerprint:
                    continue
            elif adapter in {"vbb-network-index", "swiss-departure-index", "netherlands-stop-packages"}:
                if current.window is None or not matches_generator_receipt(release, key, checksum):
                    continue
                if adapter == "vbb-network-index":
                    window = vbb_window(root, repository, current.window)
                elif adapter == "swiss-departure-index":
                    window = swiss_window(root, repository, current.window)
                else:
                    window = dutch_window(release, repository, current.window, checksum)
                if window is None:
                    continue
            else:
                if adapter == "kyiv-external-package" and current.window is not None:
                    # The current stop-package validator does not yet prove the dated output window.
                    continue
                if current.window is not None or previous.window is not None:
                    continue
                receipt = generator_receipt(release, key)
                if receipt.get("sha256") != checksum:
                    continue
                if adapter == "rnv-network-overlay":
                    published = previous.published_output_evidence or {}
                    receipt_evidence = receipt.get("rnvDependencyEvidence")
                    receipt_dependency = receipt.get("rnvDependencyFingerprint")
                    if validate_rnv_dependency_evidence(receipt_evidence):
                        receipt_dependency = receipt_evidence["fingerprint"]
                    candidate_dependency = (current.semantic_fingerprints or {}).get(
                        "rnvDependencyFingerprint",
                    )
                    if (not isinstance(receipt_dependency, str)
                            or receipt_dependency != published.get("rnvDependencyFingerprint")
                            or receipt_dependency != candidate_dependency):
                        output_evidence = dict(published)
                        output_evidence["artifactEvidenceVerified"] = True
                        output_evidence["artifactReuseVerified"] = False
                        output_evidence["artifactReuseBlocker"] = (
                            "rnv-bkg-municipality-or-gateway-dependency-unproven"
                        )
                        sources[key] = replace(previous, published_output_evidence=output_evidence)
                        continue
                    if not rnv_static_output(root, receipt):
                        continue
                if adapter in {"kyiv-supplemental-stop-catalog", "kyiv-external-package"}:
                    try:
                        stops = stop_ids(root, "kyiv")
                        routes = json.loads((root / "routes/kyiv.json").read_text(encoding="utf-8"))
                        from scripts.artifact_only_operations import (
                            kyiv_output_configuration, kyiv_uses_sqlite_departures,
                        )
                        sqlite_departures = kyiv_uses_sqlite_departures(
                            release, kyiv_output_configuration(repository),
                        )
                        if not sqlite_departures:
                            departures = read_object(root / "departures/kyiv.json")
                            if not departures.get("stops"):
                                continue
                    except (OSError, ValueError, KeyError, TypeError):
                        continue
                    if not stops or not isinstance(routes, list):
                        continue
                elif adapter != "rnv-network-overlay" and not stop_ids(root, "kyiv"):
                    continue
        except (OSError, ValueError, KeyError, TypeError):
            # Missing or malformed role-specific output never grants REUSE.
            continue
        output_evidence = dict(previous.published_output_evidence or {})
        output_evidence["artifactEvidenceVerified"] = True
        output_evidence["artifactReuseVerified"] = True
        operations = previous.operations
        if previous.expects_sql_trip_ownership is not False:
            operations = (operations or frozenset()) | {Operation.REUSE}
        sources[key] = replace(
            previous, operations=operations, window=window,
            published_output_evidence=output_evidence,
        )
    return replace(baseline, sources=sources)


def source_matrix(repository: Path):
    from scripts.bootstrap_incremental_baseline import source_role
    from scripts.incremental_build_planner import DEPENDENCIES
    from scripts.incremental_unified_sqlite import source_registry
    from scripts.scoped_provider_operations import (
        classify_sql_adapter,
        configured_family,
        configured_group_members,
        generator_family,
    )
    from scripts.verified_upstream_manifest import configured_inputs
    from scripts.artifact_only_operations import adapter_for_source

    registry = source_registry(repository)
    for key, config in sorted(configured_inputs(repository).items()):
        role, sql = source_role(key, config)
        artifact_adapter = adapter_for_source(key, config)
        adapter = registry.get(key, {"kind": "unclassified"})
        scoped = classify_sql_adapter(adapter, role)
        group_members = configured_group_members(registry, key)
        atomic_group = len(group_members) > 1
        source_config = adapter.get("source", {}) if isinstance(adapter.get("source"), dict) else {}
        availability = source_config.get("classification", "generator-specific or unspecified")
        if adapter.get("kind") == "external":
            if adapter.get("preserveNativeIDs"):
                namespace = (
                    "trip/route IDs preserve native values under a configured scoped feed; "
                    f"stopPrefix={adapter.get('stopPrefix') or 'preserved-or-unset'}; "
                    "exclusive ownership proof required"
                )
            else:
                namespace = (
                    f"identifierPrefix={adapter.get('identifierPrefix') or 'unset'}; "
                    f"stopPrefix={adapter.get('stopPrefix') or 'preserved-or-unset'}"
                )
        elif adapter.get("kind") == "austria":
            namespace = (
                f"identifierPrefix={adapter.get('identifierPrefix') or 'unset'}; "
                f"stopIDs={'preserved' if adapter.get('preserveStopIDs') else adapter.get('stopPrefix') or 'unset'}"
            )
        elif adapter.get("kind") == "germany":
            namespace = "canonical Germany importer IDs and stop matching"
        else:
            namespace = f"generator-owned namespace for {role}"
        shared = []
        if adapter.get("mergeGroup"):
            shared.append(f"mergeGroup={adapter['mergeGroup']}")
        if adapter.get("agencyID"):
            shared.append(f"agencyFilter={adapter['agencyID']}")
        if adapter.get("components"):
            shared.append("components=" + ",".join(str(item) for item in adapter["components"]))
        if source_config.get("supplementalStopCatalog"):
            shared.append("supplemental-stop-catalog")
        if source_config.get("buildRadarTopology"):
            shared.append("radar-topology")
        if scoped["sqliteImporterSupported"]:
            shared.append("provider row ownership; affected city/canonical-stop derivatives are rebuilt")
        if not shared:
            shared.append("no provider-specific shared dependency declared")
        if key == "kyiv:supplemental-stop-catalog":
            calendar, reuse = "none", "sealed static output and unchanged inputs"
        elif key == "netherlands":
            calendar, reuse = "all configured cities cover requested service dates", "sealed outputs and generator input receipt"
        elif key in {"vbb", "swiss"}:
            calendar, reuse = "published city coverage", "sealed outputs and generator input receipt"
        elif key == "rnv":
            calendar, reuse = "none for static network overlay", "sealed network and generated city receipt"
        elif key == "kyiv-systems":
            calendar, reuse = "weekly rules without effective dates", "fresh matching recurring rules and sealed output"
        else:
            calendar, reuse = "published window and verified upstream coverage", "requires published operation evidence"
        if artifact_adapter is None:
            artifact_reuse_prerequisite = "not-applicable"
            artifact_publication = "not-applicable"
            artifact_execution = "not-applicable"
        elif artifact_adapter.adapter_id == "rnv-network-overlay":
            artifact_reuse_prerequisite = (
                "sealed BKG municipality fingerprint and runtime gateway URL fingerprint in baseline and candidate"
            )
            artifact_publication = (
                "conditional detached rebuild; fresh input receipt, BKG/gateway dependency proof, "
                "sealed owned outputs, and consumer preflight required"
            )
            artifact_execution = "independent SQLite backup; rebuild changed outputs; reuse sealed immutable files"
        else:
            artifact_reuse_prerequisite = (
                "verified semantic inputs, unchanged generator/config dependencies, sealed outputs, "
                "and consumer/calendar proof"
            )
            artifact_publication = (
                "conditional detached whole-release assembly; disk guard, release consistency, "
                "and consumer preflight required"
            )
            artifact_execution = "independent SQLite backup; rebuild changed outputs; reuse sealed immutable files"
        sqlite_operations = (
            "REUSE|CALENDAR_ONLY|SCOPED_UPDATE"
            if sql and scoped["implementationSupported"] else
            "verified REUSE only; update unsupported"
            if sql else "not-applicable"
        )
        if artifact_adapter is not None:
            remaining_blockers = [artifact_publication]
            if artifact_adapter.adapter_id == "rnv-network-overlay":
                remaining_blockers.append(
                    "REUSE requires matching published and current BKG municipality and gateway fingerprints"
                )
            if key in {"kyiv", "kyiv-systems", "kyiv:supplemental-stop-catalog"}:
                remaining_blockers.append(
                    "changed Kyiv inputs require FULL_REBUILD_REQUIRED until SQL and dependent stop-data outputs are atomic"
                )
        elif sql and not scoped["implementationSupported"]:
            remaining_blockers = list(scoped["reasons"])
        else:
            remaining_blockers = ["production ownership and consumer readiness evidence required"]
        yield {
            "sourceID": key, "role": role, "sqlOwnership": sql,
            "sqliteOperations": sqlite_operations,
            "artifactOnlyOperations": "|".join(artifact_adapter.operations) if artifact_adapter else "not-applicable",
            "artifactExecution": artifact_execution,
            "geometryStrategy": (
                "separate contract-bound geometry evidence and consumer preflight; independent of SQLite operation"
            ),
            "productionEvidenceRequirements": artifact_reuse_prerequisite if artifact_adapter else (
                "published provider ownership, namespace, calendar and generator evidence required"
            ),
            "remainingBlockers": "; ".join(remaining_blockers),
            "mergeGroup": adapter.get("mergeGroup"),
            "mergeGroupMembers": list(group_members) if atomic_group else [],
            "mergeGroupSize": len(group_members) if atomic_group else 0,
            "availabilityPolicy": availability,
            "importerFamily": configured_family(config, role, adapter),
            "generatorFamily": generator_family(role),
            "sqliteImporter": "implemented" if scoped["sqliteImporterSupported"] else "not-applicable",
            "namespace": namespace,
            "ownershipRequirement": (
                "provider_entities plus trip/route/stop/calendar dependency closure"
                if sql else "generator input receipt and sealed output artifact fingerprints"
            ),
            "sharedDependencies": "; ".join(shared),
            "scopedImplementation": "supported" if scoped["implementationSupported"] else "unsupported",
            "localEquivalence": (
                "family-fixture-verified; not provider-specific"
                if scoped["localEquivalenceVerified"] and scoped["implementationSupported"] else "unverified"
            ),
            "productionEvidence": (
                "unverified; published baseline proof required"
                if scoped["implementationSupported"] else "not-applicable-until-adapter-is-supported"
            ),
            "inputDependencies": "|".join(DEPENDENCIES),
            "outputArtifacts": "|".join(
                output_contract_for_adapter(artifact_adapter.adapter_id, repository)
                if artifact_adapter else
                ("departures.sqlite", "stop-data/<provider-owned dependencies>") if sql else ("stop-data",)
            ),
            "artifactAdapter": artifact_adapter.adapter_id if artifact_adapter else "",
            "artifactOperations": "|".join(artifact_adapter.operations) if artifact_adapter else "",
            "artifactReusePrerequisite": artifact_reuse_prerequisite,
            "artifactPublication": artifact_publication,
            "artifactGroup": config.get("artifactGroup") or (
                config.get("source", {}).get("artifactGroup", "")
                if isinstance(config.get("source"), dict) else ""
            ),
            "calendar": calendar, "reuse": reuse,
            "calendarOnly": (
                "requires published operation evidence" if scoped["implementationSupported"]
                else "not enabled until the end-to-end provider artifact adapter is integrated"
            ),
            "scopedUpdate": (
                "Atomic complete-group SCOPED_UPDATE only when every participant input, namespace, ownership, calendar, receipt and sealed output is verified"
                if atomic_group and scoped["implementationSupported"] else
                "SCOPED_UPDATE only when ownership, calendar, receipt and sealed outputs pass"
                if scoped["implementationSupported"] else "; ".join(scoped["reasons"])
            ),
        }


if __name__ == "__main__":
    import csv
    import sys

    rows = list(source_matrix(Path(__file__).resolve().parents[1]))
    writer = csv.DictWriter(sys.stdout, fieldnames=list(rows[0]), lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
