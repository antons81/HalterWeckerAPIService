"""Describe and plan source-owned stop-data artifacts independently of SQLite."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any

try:
    from .artifact_provenance import file_artifact_provenance
except ImportError:
    from artifact_provenance import file_artifact_provenance


ARTIFACT_SCHEMA_VERSION = 1
REGISTRY_PATH = Path("config/incremental-artifact-sources.json")


@dataclass(frozen=True)
class ArtifactAdapter:
    adapter_id: str
    role: str
    generators: tuple[str, ...]
    configuration: tuple[str, ...]
    calendar_mode: str
    operations: tuple[str, ...] = ("REUSE", "ARTIFACT_REBUILD")


ADAPTERS = {
    "netherlands-stop-packages": ArtifactAdapter(
        "netherlands-stop-packages", "stop-package-gtfs",
        ("build_stop_packages.py", "gtfs_early_validation.py", "gtfs_csv.py"),
        ("config/cities.json",), "DATED_SCHEDULE",
        ("REUSE", "CALENDAR_ONLY", "ARTIFACT_REBUILD"),
    ),
    "rnv-network-overlay": ArtifactAdapter(
        "rnv-network-overlay", "rnv-network-overlay",
        ("build_stop_packages.py", "gtfs_csv.py"),
        ("config/cities.json",), "STATIC_CATALOG",
        ("REUSE", "ARTIFACT_REBUILD"),
    ),
    "swiss-departure-index": ArtifactAdapter(
        "swiss-departure-index", "separate-departure-index-gtfs",
        ("build_stop_packages.py", "build_swiss_departure_index.py", "gtfs_csv.py"),
        ("config/swiss-cities.json",), "DATED_SCHEDULE",
        ("REUSE", "CALENDAR_ONLY", "ARTIFACT_REBUILD"),
    ),
    "vbb-network-index": ArtifactAdapter(
        "vbb-network-index", "vbb-network-overlay",
        ("build_stop_packages.py", "gtfs_csv.py"),
        ("config/cities.json",), "ROLLING_CALENDAR",
        ("REUSE", "CALENDAR_ONLY", "ARTIFACT_REBUILD"),
    ),
    "kyiv-systems": ArtifactAdapter(
        "kyiv-systems", "supplemental-transit-systems",
        ("kyiv_open_data.py",), ("config/kyiv-systems-resources.json",),
        "RECURRING_SCHEDULE", ("REUSE", "ARTIFACT_REBUILD"),
    ),
    "kyiv-supplemental-stop-catalog": ArtifactAdapter(
        "kyiv-supplemental-stop-catalog", "supplemental-stop-catalog",
        ("external_gtfs.py", "prepare_gtfs_artifacts.py"),
        ("config/external-gtfs-sources.json",), "STATIC_CATALOG",
        ("REUSE", "ARTIFACT_REBUILD"),
    ),
    "kyiv-external-package": ArtifactAdapter(
        "kyiv-external-package", "external",
        ("external_gtfs.py", "kyiv_radar_topology.py", "build_stop_packages.py"),
        ("config/kyiv-cities.json", "config/external-gtfs-sources.json"),
        "DATED_SCHEDULE", ("REUSE", "CALENDAR_ONLY", "ARTIFACT_REBUILD"),
    ),
}

ARTIFACT_ONLY_ROLES = frozenset(adapter.role for adapter in ADAPTERS.values())
SUPPORTED_OPERATIONS = frozenset({
    "REUSE", "CALENDAR_ONLY", "ARTIFACT_REBUILD", "PRESERVED_STALE", "SKIPPED_UNAVAILABLE",
})


def _read_json(path: Path) -> dict[str, Any]:
    value = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(value, dict):
        raise ValueError(f"{path.name} must contain a JSON object")
    return value


def load_artifact_source_registry(repository: Path) -> dict[str, dict[str, Any]]:
    payload = _read_json(repository / REGISTRY_PATH)
    rows = payload.get("sources")
    if payload.get("schemaVersion") != ARTIFACT_SCHEMA_VERSION or not isinstance(rows, list):
        raise ValueError("incremental artifact source registry has an unsupported schema")
    result: dict[str, dict[str, Any]] = {}
    for row in rows:
        if not isinstance(row, dict):
            raise ValueError("incremental artifact source entries must be objects")
        source_id = row.get("id")
        adapter_id = row.get("artifactAdapter")
        if not isinstance(source_id, str) or not source_id or source_id in result:
            raise ValueError("incremental artifact source IDs must be unique nonempty strings")
        adapter = ADAPTERS.get(adapter_id)
        if adapter is None or row.get("role") != adapter.role:
            raise ValueError(f"incremental artifact source has an unsupported adapter: {source_id}")
        if not isinstance(row.get("urlEnvironment"), str) or not row["urlEnvironment"].isidentifier():
            raise ValueError(f"incremental artifact source URL setting is invalid: {source_id}")
        result[source_id] = dict(row)
    return result


def configured_artifact_sources(repository: Path, provider_registry: dict[str, dict]) -> dict[str, dict]:
    """Derive non-SQL inputs from their owning source configuration."""
    configured = load_artifact_source_registry(repository)
    for source_id, row in configured.items():
        if source_id in provider_registry:
            raise ValueError(f"artifact source overlaps the SQLite provider registry: {source_id}")
    result = {
        source_id: {
            "kind": "artifact",
            "artifactAdapter": row["artifactAdapter"],
            "sourceRole": row["role"],
            "timezone": row["timezone"],
            "source": row,
        }
        for source_id, row in configured.items()
    }

    systems_config = _read_json(repository / "config/kyiv-systems-resources.json")
    systems_id = systems_config.get("sourceID")
    systems_adapter = systems_config.get("artifactAdapter")
    if systems_id is not None or systems_adapter is not None:
        adapter = ADAPTERS.get(systems_adapter)
        if not isinstance(systems_id, str) or adapter is None or adapter.role != "supplemental-transit-systems":
            raise ValueError("Kyiv systems source metadata is incomplete")
        if systems_id in result:
            raise ValueError(f"artifact source ID is already configured: {systems_id}")
        result[systems_id] = {"kind": "artifact", "artifactAdapter": systems_adapter,
                              "sourceRole": adapter.role, "source": systems_config,
                              "timezone": "Europe/Kyiv"}

    for provider_id, provider in provider_registry.items():
        source = provider.get("source", {})
        catalog = source.get("supplementalStopCatalog") if isinstance(source, dict) else None
        if not isinstance(catalog, dict):
            continue
        source_id, adapter_id = catalog.get("sourceID"), catalog.get("artifactAdapter")
        adapter = ADAPTERS.get(adapter_id)
        if not isinstance(source_id, str) or adapter is None or adapter.role != "supplemental-stop-catalog":
            raise ValueError(f"unsupported supplemental catalog source: {provider_id}:supplemental-stop-catalog")
        if source_id in result:
            raise ValueError(f"artifact source ID is already configured: {source_id}")
        result[source_id] = {"kind": "artifact", "artifactAdapter": adapter_id,
                             "sourceRole": adapter.role, "artifactGroup": catalog.get("artifactGroup"),
                             "source": catalog,
                             "timezone": provider.get("timezone")}
    return result


def configured_artifact_adapters(repository: Path, provider_registry: dict[str, dict]) -> dict[str, dict]:
    """Return every configured artifact adapter, including SQL sources with artifact outputs."""
    result = configured_artifact_sources(repository, provider_registry)
    for source_id, config in provider_registry.items():
        adapter = adapter_for_source(source_id, config)
        if adapter is None:
            continue
        if source_id in result:
            raise ValueError(f"artifact adapter source overlaps another configured source: {source_id}")
        result[source_id] = {
            "kind": config.get("kind"),
            "artifactAdapter": adapter.adapter_id,
            "sourceRole": adapter.role,
            "source": config,
            "timezone": config.get("timezone"),
        }
    return result


def output_contract_for_adapter(adapter_id: str, repository: Path) -> tuple[str, ...]:
    """Describe source-owned outputs for reports without implying publication support."""
    shared = (
        "stop-data/cities.json", "stop-data/manifest.json",
        "stop-data/transit-radar-cities.json", "stop-data/attributions.json",
    )
    if adapter_id == "netherlands-stop-packages":
        return (*shared, "stop-data/stops,routes,departures/<configured Netherlands city>.json",
                "stop-data/transit/city-lines/<configured Netherlands city>.json")
    if adapter_id == "rnv-network-overlay":
        return ("stop-data/transit/rnv/network.json", "stop-data/transit-radar-cities.json",
                "stop-data/transit/city-lines/<receipt generated city>.json")
    if adapter_id == "vbb-network-index":
        return ("stop-data/transit/vbb/<configured VBB city>/<hour>.json",
                "stop-data/provenance/vbb-calendar/<configured VBB city>.json")
    if adapter_id == "swiss-departure-index":
        return ("stop-data/swiss-static/**", "stop-data/departures/<configured Swiss city>.json",
                *shared, "stop-data/stops/<configured Swiss city>.json")
    if adapter_id == "kyiv-systems":
        return ("stop-data/transit/kyiv-systems.json",)
    if adapter_id == "kyiv-supplemental-stop-catalog":
        return (*shared, "stop-data/stops/kyiv.json", "stop-data/routes/kyiv.json",
                "stop-data/departures/kyiv.json", "stop-data/transit/kyiv/**",
                "stop-data/transit/city-lines/kyiv.json")
    if adapter_id == "kyiv-external-package":
        return (*shared, "stop-data/stops/kyiv.json", "stop-data/routes/kyiv.json",
                "stop-data/departures/kyiv.json", "stop-data/transit/kyiv/**",
                "stop-data/transit/city-lines/kyiv.json")
    raise ValueError(f"unknown artifact output contract: {adapter_id}")


def adapter_for_source(source_id: str, config: dict[str, Any]) -> ArtifactAdapter | None:
    adapter_id = config.get("artifactAdapter")
    if not isinstance(adapter_id, str):
        source = config.get("source")
        adapter_id = source.get("artifactAdapter") if isinstance(source, dict) else None
    if adapter_id is None:
        return None
    adapter = ADAPTERS.get(adapter_id)
    if adapter is None:
        raise ValueError(f"{source_id}: unknown artifact adapter")
    return adapter


def output_paths_for_source(source_id: str, adapter_id: str, repository: Path,
                            release: Path, generator_receipt: dict[str, Any]) -> list[str]:
    """Resolve generator-owned outputs from current config and recorded ownership."""
    shared_package_outputs = [
        "stop-data/cities.json",
        "stop-data/manifest.json",
        "stop-data/transit-radar-cities.json",
        "stop-data/attributions.json",
    ]
    if adapter_id == "netherlands-stop-packages":
        from scripts.build_stop_packages import nl_city_ids

        cities = json.loads((repository / "config/cities.json").read_text(encoding="utf-8"))
        city_ids = sorted(nl_city_ids(cities))
        return [*shared_package_outputs,
                *[f"stop-data/{directory}/{city_id}.json" for city_id in city_ids
                  for directory in ("stops", "routes", "departures")],
                *[f"stop-data/transit/city-lines/{city_id}.json" for city_id in city_ids]]
    if adapter_id == "rnv-network-overlay":
        cities = generator_receipt.get("generatedCities", [])
        if not isinstance(cities, list) or any(not isinstance(city, str) or not city for city in cities):
            raise ValueError("RNV artifact receipt has no generated city ownership")
        return ["stop-data/transit/rnv/network.json", "stop-data/transit-radar-cities.json",
                *[f"stop-data/transit/city-lines/{city}.json" for city in sorted(set(cities))]]
    if adapter_id == "vbb-network-index":
        return ["stop-data/transit/vbb", "stop-data/provenance/vbb-calendar"]
    if adapter_id == "swiss-departure-index":
        cities = json.loads((repository / "config/swiss-cities.json").read_text(encoding="utf-8"))
        city_ids = sorted(str(row["id"]) for row in cities)
        return ["stop-data/swiss-static", *shared_package_outputs, *[
            f"stop-data/{directory}/{city_id}.json" for city_id in city_ids
            for directory in ("stops", "departures")
        ]]
    if adapter_id == "kyiv-systems":
        return ["stop-data/transit/kyiv-systems.json"]
    if adapter_id in {"kyiv-supplemental-stop-catalog", "kyiv-external-package"}:
        return [*shared_package_outputs,
            "stop-data/stops/kyiv.json", "stop-data/routes/kyiv.json",
            "stop-data/departures/kyiv.json", "stop-data/transit/kyiv",
            "stop-data/transit/city-lines/kyiv.json"]
    raise ValueError(f"{source_id}: artifact output contract is unregistered")


def source_dependency_fingerprint(adapter_id: str, repository: Path, config: dict[str, Any]) -> str:
    adapter = ADAPTERS.get(adapter_id)
    if adapter is None:
        raise ValueError("unknown artifact adapter")
    scripts = repository / "scripts"
    files = {}
    names = ("artifact_only_operations.py", *adapter.generators, *adapter.configuration)
    for name in names:
        path = repository / name if name.startswith("config/") else scripts / name
        if not path.is_file() or path.is_symlink():
            raise ValueError(f"artifact dependency is missing or unsafe: {name}")
        files[name] = file_artifact_provenance(path)[0]
    source_config = config.get("source", config)
    encoded = json.dumps({"adapter": adapter_id, "files": files, "source": source_config},
                         ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def rnv_dependency_evidence(
    municipalities: list[dict[str, Any]], gateway_url: str,
) -> dict[str, Any]:
    """Fingerprint the exact BKG polygons and gateway setting consumed by the RNV renderer."""
    rows = []
    for municipality in municipalities:
        if not isinstance(municipality, dict):
            raise ValueError("RNV municipality dependency contains a non-object")
        required = ("code", "name", "state", "bbox", "geometry")
        if any(key not in municipality for key in required):
            raise ValueError("RNV municipality dependency is incomplete")
        rows.append({key: municipality[key] for key in required})
    rows.sort(key=lambda row: str(row["code"]))
    if not rows or len({str(row["code"]) for row in rows}) != len(rows):
        raise ValueError("RNV municipality dependency is empty or has duplicate codes")

    def fingerprint(value: Any) -> str:
        encoded = json.dumps(
            value, ensure_ascii=False, sort_keys=True, separators=(",", ":"),
        ).encode("utf-8")
        return hashlib.sha256(encoded).hexdigest()

    municipality_sha = fingerprint(rows)
    gateway_sha = fingerprint(gateway_url.strip())
    combined = fingerprint({
        "schemaVersion": 1,
        "bkgMunicipalitySHA256": municipality_sha,
        "gatewayURLSHA256": gateway_sha,
    })
    return {
        "schemaVersion": 1,
        "bkgMunicipalitySHA256": municipality_sha,
        "gatewayURLSHA256": gateway_sha,
        "fingerprint": combined,
    }


def validate_rnv_dependency_evidence(value: Any) -> bool:
    if not isinstance(value, dict) or value.get("schemaVersion") != 1:
        return False
    municipality_sha = value.get("bkgMunicipalitySHA256")
    gateway_sha = value.get("gatewayURLSHA256")
    fingerprint = value.get("fingerprint")
    if any(not isinstance(item, str) or len(item) != 64 for item in
           (municipality_sha, gateway_sha, fingerprint)):
        return False
    try:
        for item in (municipality_sha, gateway_sha, fingerprint):
            bytes.fromhex(item)
    except ValueError:
        return False
    expected = hashlib.sha256(json.dumps({
        "schemaVersion": 1,
        "bkgMunicipalitySHA256": municipality_sha,
        "gatewayURLSHA256": gateway_sha,
    }, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()
    return fingerprint == expected


def json_artifact_semantic_fingerprints(
    *,
    source_id: str,
    adapter_id: str,
    payload: Any,
    source_config: dict[str, Any],
    raw_sha256: str,
    content_sha256: str,
    dependencies: dict[str, str],
) -> dict[str, Any]:
    """Seal validated non-GTFS JSON inputs without inventing dated GTFS calendars."""
    def fingerprint(value: Any, identity: str) -> str:
        encoded = json.dumps(
            {"identity": identity, "value": value}, ensure_ascii=False,
            sort_keys=True, separators=(",", ":"),
        ).encode("utf-8")
        return hashlib.sha256(encoded).hexdigest()

    empty = fingerprint([], "empty")
    structure: Any = payload
    schedule: Any = []
    calendar: Any = []
    geometry: Any = []
    metadata: Any = []
    provider_specific: Any = []
    if adapter_id == "kyiv-supplemental-stop-catalog":
        settings = source_config
        if not isinstance(payload, list):
            raise ValueError(f"{source_id}: supplemental catalog must be a list")
        id_field = settings["idField"]
        type_field = settings.get("typeField")
        latitude_field = settings["latitudeField"]
        longitude_field = settings["longitudeField"]
        name_field = settings["nameField"]
        code_field = settings.get("stopCodeField")
        known = {id_field, name_field, latitude_field, longitude_field}
        known.update(field for field in (type_field, code_field) if field)
        structure = [{key: row.get(key) for key in (id_field, type_field) if key} for row in payload]
        geometry = [{key: row.get(key) for key in (latitude_field, longitude_field)} for row in payload]
        metadata = [{key: row.get(key) for key in (name_field, code_field) if key} for row in payload]
        provider_specific = [
            {key: value for key, value in row.items() if key not in known}
            for row in payload
        ]
    elif adapter_id == "kyiv-systems":
        if not isinstance(payload, dict) or not isinstance(payload.get("systems"), dict):
            raise ValueError(f"{source_id}: Kyiv systems artifact has no systems object")
        structure = payload["systems"]
        schedule = payload["systems"]
        metadata = {
            "timezone": payload.get("timezone"),
            "provenanceIdentity": (payload.get("source") or {}).get("provenanceIdentity"),
            "resourceIDs": (payload.get("source") or {}).get("resourceIDs"),
        }
    else:
        provider_specific = payload

    dependency_bytes = json.dumps(
        dependencies, ensure_ascii=False, sort_keys=True, separators=(",", ":"),
    ).encode("utf-8")
    return {
        "schemaVersion": 1,
        "status": "verified",
        "rawArtifactSHA256": raw_sha256,
        "rawArchiveFingerprint": raw_sha256,
        "memberSetFingerprint": fingerprint([source_id], "members"),
        "contentFingerprint": content_sha256,
        "structureFingerprint": fingerprint(structure, "structure"),
        "scheduleFingerprint": fingerprint(schedule, "schedule"),
        "calendarFingerprint": fingerprint(calendar, "calendar"),
        "geometryFingerprint": fingerprint(geometry, "geometry"),
        "metadataFingerprint": fingerprint(metadata, "metadata"),
        "providerSpecificFingerprint": fingerprint(provider_specific, "provider-specific"),
        "providerDependenciesFingerprint": hashlib.sha256(dependency_bytes).hexdigest(),
        "components": {},
        "files": [{"name": source_id, "kind": "validated-json-artifact",
                   "rawSHA256": raw_sha256, "semanticSHA256": content_sha256}],
        "unsupportedDependencies": [],
        "semanticKind": "RECURRING_SCHEDULE" if adapter_id == "kyiv-systems" else "STATIC_CATALOG",
    }


def classify_artifact_operation(
    source, previous, *, output_evidence_valid: bool, output_reuse_verified: bool = False,
) -> dict[str, Any]:
    adapter_id = source.artifact_adapter
    adapter = ADAPTERS.get(adapter_id or "")
    if adapter is None:
        return {"operation": "UNSUPPORTED", "reason": "artifact-adapter-unregistered", "blockers": ["artifact-adapter-unregistered"]}
    if (adapter.calendar_mode in {"DATED_SCHEDULE", "ROLLING_CALENDAR"}
            and source.window is not None
            and (source.coverage is None or not source.coverage.covers(source.window))):
        if source.artifact_optional:
            return {"operation": "SKIPPED_UNAVAILABLE", "reason": "artifact-calendar-coverage-unproven", "blockers": []}
        return {"operation": "UNSUPPORTED", "reason": "artifact-calendar-coverage-unproven",
                "blockers": ["artifact-calendar-coverage-unproven"]}
    if any(item.status == "unavailable" for item in source.archives().values()):
        if previous is not None and output_evidence_valid:
            return {"operation": "PRESERVED_STALE", "reason": "upstream-unavailable;sealed-output-retained", "blockers": []}
        return {"operation": "SKIPPED_UNAVAILABLE", "reason": "upstream-unavailable;no-sealed-output", "blockers": []}
    if any(item.status == "preserved-stale" for item in source.archives().values()):
        if output_evidence_valid and previous is not None:
            return {"operation": "PRESERVED_STALE", "reason": "verified-last-known-good-input-retained", "blockers": []}
        return {"operation": "SKIPPED_UNAVAILABLE", "reason": "stale-input-has-no-valid-published-output", "blockers": []}
    if (source.archive.status != "verified" or source.semantic_fingerprints is None
            or source.semantic_fingerprints.get("status") != "verified"):
        return {"operation": "UNSUPPORTED", "reason": "semantic-input-unverified",
                "blockers": ["semantic-input-unverified"]}
    if previous is None:
        return {"operation": "ARTIFACT_REBUILD", "reason": "artifact-source-added", "blockers": []}
    if not output_evidence_valid:
        return {"operation": "UNSUPPORTED", "reason": "published-artifact-seal-missing-or-invalid", "blockers": ["published-artifact-seal-missing-or-invalid"]}
    if source.artifact_dependencies is None or previous.artifact_dependencies is None:
        return {"operation": "UNSUPPORTED", "reason": "artifact-dependency-fingerprint-unproven", "blockers": ["artifact-dependency-fingerprint-unproven"]}
    if source.artifact_dependencies != previous.artifact_dependencies:
        return {"operation": "ARTIFACT_REBUILD", "reason": "artifact-generator-or-configuration-changed", "blockers": []}
    if adapter_id == "rnv-network-overlay":
        old_output = previous.published_output_evidence or {}
        old_dependency = old_output.get("rnvDependencyEvidence")
        if old_dependency is None:
            old_dependency = {
                "schemaVersion": 1,
                "bkgMunicipalitySHA256": old_output.get("rnvBkgMunicipalitySHA256"),
                "gatewayURLSHA256": old_output.get("rnvGatewayURLSHA256"),
                "fingerprint": old_output.get("rnvDependencyFingerprint"),
            }
        new_dependency = (source.semantic_fingerprints or {}).get("rnvDependencyEvidence")
        if validate_rnv_dependency_evidence(old_dependency) and validate_rnv_dependency_evidence(new_dependency):
            if old_dependency["fingerprint"] != new_dependency["fingerprint"]:
                semantic = source.semantic_fingerprints or {}
                if (source.archive.status != "verified"
                        or semantic.get("status") != "verified"
                        or semantic.get("unsupportedDependencies") != []):
                    return {"operation": "UNSUPPORTED", "reason": "rnv-rebuild-input-dependency-unverified",
                            "blockers": ["rnv-rebuild-input-dependency-unverified"]}
                if "ARTIFACT_REBUILD" not in (previous.artifact_operations or ()):
                    return {"operation": "UNSUPPORTED", "reason": "rnv-artifact-rebuild-not-authorized-by-baseline",
                            "blockers": ["rnv-artifact-rebuild-not-authorized-by-baseline"]}
                return {"operation": "ARTIFACT_REBUILD", "reason": "rnv-bkg-or-gateway-dependency-changed",
                        "blockers": []}
    window_changed = bool(
        adapter.calendar_mode in {"DATED_SCHEDULE", "ROLLING_CALENDAR"}
        and source.window is not None
        and (previous.window is None or not previous.window.covers(source.window))
    )
    if window_changed:
        if "CALENDAR_ONLY" in adapter.operations and "CALENDAR_ONLY" in (previous.artifact_operations or ()):
            return {"operation": "CALENDAR_ONLY", "reason": "artifact-calendar-window-advanced", "blockers": []}
        if "ARTIFACT_REBUILD" in (previous.artifact_operations or ()):
            return {"operation": "ARTIFACT_REBUILD", "reason": "artifact-calendar-window-advanced", "blockers": []}
        return {"operation": "UNSUPPORTED", "reason": "artifact-calendar-window-advance-not-proven",
                "blockers": ["artifact-calendar-window-advance-not-proven"]}
    from scripts.normalized_provider_artifact import classify_semantic_change

    artifact_change = classify_semantic_change(
        previous.semantic_fingerprints,
        source.semantic_fingerprints,
        dependencies_unchanged=True,
    )
    classification = artifact_change.get("classification")
    changed = set(artifact_change.get("changedGroups", []))
    if classification == "UNVERIFIED":
        return {"operation": "UNSUPPORTED", "reason": str(artifact_change.get("reason")),
                "blockers": ["artifact-semantic-change-unverified"]}
    if classification == "CALENDAR_ONLY" or (changed == {"calendar"} and adapter.calendar_mode in {"DATED_SCHEDULE", "ROLLING_CALENDAR"}):
        operation = (
            "CALENDAR_ONLY" if "CALENDAR_ONLY" in adapter.operations
            and "CALENDAR_ONLY" in (previous.artifact_operations or ())
            else "ARTIFACT_REBUILD"
        )
        if operation not in (previous.artifact_operations or ()):
            return {"operation": "UNSUPPORTED", "reason": "calendar-artifact-operation-not-proven", "blockers": ["calendar-artifact-operation-not-proven"]}
        return {"operation": operation, "reason": "artifact-calendar-dependency-changed", "blockers": []}
    if classification in {"ZIP_REPACK_ONLY", "SEMANTICALLY_UNCHANGED"}:
        if output_reuse_verified and "REUSE" in (previous.artifact_operations or ()):
            return {"operation": "REUSE", "reason": "artifact-input-and-dependencies-match", "blockers": []}
        published_evidence = previous.published_output_evidence or {}
        blocker = published_evidence.get("artifactReuseBlocker")
        if not isinstance(blocker, str) or not blocker:
            blocker = "published-artifact-not-proven-consumer-and-calendar-compatible"
        return {"operation": "UNSUPPORTED", "reason": blocker, "blockers": [blocker]}
    if classification == "UNVERIFIED":
        return {"operation": "UNSUPPORTED", "reason": "artifact-semantic-change-unverified", "blockers": ["artifact-semantic-change-unverified"]}
    if "ARTIFACT_REBUILD" not in (previous.artifact_operations or ()):
        return {"operation": "UNSUPPORTED", "reason": "artifact-rebuild-not-proven-by-bootstrap", "blockers": ["artifact-rebuild-not-proven-by-bootstrap"]}
    return {"operation": "ARTIFACT_REBUILD", "reason": f"artifact-input-changed:{classification or 'unclassified'}", "blockers": []}


def output_inventory(root: Path, relative_paths: list[str]) -> dict[str, dict[str, Any]]:
    """Hash immutable files and trees without following links or crossing symlinks."""
    result = {}
    for relative in sorted(set(relative_paths)):
        path = root / relative
        if path.is_symlink() or not path.exists():
            raise ValueError(f"artifact output is missing or a symlink: {relative}")
        if path.is_file():
            sha, size = file_artifact_provenance(path)
            result[relative] = {"sha256": sha, "size": size, "kind": "file"}
            continue
        if not path.is_dir():
            raise ValueError(f"artifact output has an unsupported file type: {relative}")
        members = []
        total_size = 0
        for child in sorted(path.rglob("*")):
            if child.is_symlink():
                raise ValueError(f"artifact output tree contains a symlink: {relative}")
            if not child.is_file():
                continue
            child_relative = child.relative_to(path).as_posix()
            sha, size = file_artifact_provenance(child)
            total_size += size
            members.append({"path": child_relative, "sha256": sha, "size": size})
        if not members:
            raise ValueError(f"artifact output tree is empty: {relative}")
        encoded = json.dumps(members, sort_keys=True, separators=(",", ":")).encode("utf-8")
        result[relative] = {"sha256": hashlib.sha256(encoded).hexdigest(), "size": total_size,
                            "kind": "tree", "members": members}
    if not result:
        raise ValueError("artifact output inventory is empty")
    return result


def verify_artifact_evidence(evidence: object, *, adapter_id: str,
                             dependency_fingerprint: str, outputs: dict[str, dict[str, Any]]) -> bool:
    if not isinstance(evidence, dict) or evidence.get("schemaVersion") != ARTIFACT_SCHEMA_VERSION:
        return False
    if evidence.get("adapter") != adapter_id or evidence.get("dependencySHA256") != dependency_fingerprint:
        return False
    sealed = evidence.get("outputs")
    if not isinstance(sealed, dict) or set(sealed) != set(outputs):
        return False
    return all(sealed[key] == outputs[key] for key in outputs)
