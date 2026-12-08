"""Verify published output seals before planning from verified upstream inputs."""

from __future__ import annotations

import json
import re
from dataclasses import replace
from datetime import date
from pathlib import Path

from scripts.artifact_provenance import file_artifact_provenance
from scripts.incremental_build_planner import (
    Manifest,
    Operation,
    Window,
    read_object,
    semantic_change as classify_source_semantic_change,
)
from scripts.release_state import read_state, verify_candidate_stop_data

# These roles use dedicated artifacts instead of a scoped SQLite import adapter.
OUTPUTS = {
    "kyiv:supplemental-stop-catalog": ("stop-data/stops/kyiv.json",),
    "kyiv-systems": ("stop-data/transit/kyiv-systems.json",),
    "netherlands": ("stop-data/stops/{city}.json", "stop-data/routes/{city}.json", "stop-data/departures/{city}.json"),
    "rnv": ("stop-data/transit/rnv/network.json", "stop-data/stops/{city}.json"),
    "swiss": ("stop-data/swiss-static/manifest.json", "stop-data/swiss-static/stops", "stop-data/departures/{city}.json"),
    "vbb": ("stop-data/transit/vbb", "stop-data/stops/{city}.json", "stop-data/provenance/vbb-calendar/{city}.json"),
}


def file_record(path: Path) -> dict:
    if path.is_symlink() or not path.is_file():
        raise ValueError(f"unsealed published file: {path.name}")
    sha, size = file_artifact_provenance(path)
    return {"sha256": sha, "size": size}


def verify_output_seals(release: Path, metadata: dict) -> None:
    digests = metadata["incrementalBuild"].get("artifactDigests", {})
    if file_record(release / "departures.sqlite") != digests.get("departures.sqlite"):
        raise ValueError("published departures.sqlite checksum or size mismatch")
    # The committed checkpoint predates the shared digest contract on older releases.
    # It seals the same immutable tree and also binds the release metadata.
    state = read_state(release, release.name)
    files = state.get("candidateIntegrity", {}).get("files", {})
    if state["completedStage"] != "commit" or files.get("release-metadata.json") != file_record(
        release / "release-metadata.json"
    ):
        raise ValueError("published metadata is not bound to a committed checkpoint")
    verify_candidate_stop_data(release)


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
        if not covers_dates(covered, required) or not hours:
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


def verified_baseline(release: Path, baseline: Manifest, candidate: Manifest, repository: Path) -> Manifest:
    """Recover REUSE evidence without changing the published manifest or granting write operations."""

    metadata = read_object(release / "release-metadata.json")
    verify_output_seals(release, metadata)
    sources = dict(baseline.sources)
    root = release / "stop-data"
    for key in OUTPUTS:
        previous = sources.get(key)
        current = candidate.sources.get(key)
        if previous is None or current is None or previous.dependencies != current.dependencies:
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
            if key == "kyiv-systems":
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
            elif key in {"vbb", "swiss", "netherlands"}:
                if current.window is None or not matches_generator_receipt(release, key, checksum):
                    continue
                if key == "vbb":
                    window = vbb_window(root, repository, current.window)
                elif key == "swiss":
                    window = swiss_window(root, repository, current.window)
                else:
                    window = dutch_window(release, repository, current.window, checksum)
                if window is None:
                    continue
            else:
                if current.window is not None or previous.window is not None:
                    continue
                receipt = generator_receipt(release, key)
                if receipt.get("sha256") != checksum:
                    continue
                if key == "rnv" and not rnv_static_output(root, receipt):
                    continue
                if key != "rnv" and not stop_ids(root, "kyiv"):
                    continue
        except (OSError, ValueError, KeyError, TypeError):
            # Missing or malformed role-specific output never grants REUSE.
            continue
        operations = (previous.operations or frozenset()) | {Operation.REUSE}
        sources[key] = replace(previous, operations=operations, window=window)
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

    registry = source_registry(repository)
    for key, config in sorted(configured_inputs(repository).items()):
        role, sql = source_role(key, config)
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
        yield {
            "sourceID": key, "role": role, "sqlOwnership": sql,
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
            "outputArtifacts": "|".join(OUTPUTS.get(key, ("stop-data", "departures.sqlite") if sql else ("stop-data",))),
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
