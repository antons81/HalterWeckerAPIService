"""Fail-safe cache for immutable external GTFS build artifacts."""

from __future__ import annotations

import errno
import ast
import hashlib
import json
import os
import shutil
import stat
import tempfile
from collections.abc import Mapping
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from pathlib import Path

try:
    from .artifact_provenance import artifact_provenance
    from .normalized_provider_artifact import SEMANTIC_FINGERPRINT_SCHEMA_VERSION
except ImportError:
    from artifact_provenance import artifact_provenance
    from normalized_provider_artifact import SEMANTIC_FINGERPRINT_SCHEMA_VERSION


CACHE_SCHEMA_VERSION = 4
LEGACY_CACHE_SCHEMA_VERSION = 3
CTA_PROVIDER_ID = "cta-chicago"
FEATURE_GATE = "HALTEWECKER_EXTERNAL_BUILD_CACHE"
PROVIDER_ALLOWLIST = "HALTEWECKER_EXTERNAL_BUILD_CACHE_PROVIDERS"
DEFAULT_PROVIDER_ALLOWLIST = frozenset({CTA_PROVIDER_ID})
CACHEABLE_PROVIDER_CITY_IDS = {
    "cta-chicago": "chicago",
    "translink": "vancouver",
    "king-county-metro": "seattle",
    "stm-montreal": "montreal",
}
TRANSFORMED_CACHE_PROVIDER_IDS = frozenset(
    {
        *CACHEABLE_PROVIDER_CITY_IDS,
        "511-bay-area",
        "australia-translink-seq",
        "finland-hsl",
        "norway",
        "poland-warsaw",
        "poland-wkd",
        "wmata-bus",
        "mbta-boston",
        "sweden",
        "mta-ny-nyct-bus",
        "ttc-surface",
        "ttc-subway",
        "israel-mot",
        "australia-transport-nsw",
    }
)
TRANSFORMED_CACHE_LAYER = "external-transformed-provider-v1"
TRANSFORMED_FEATURE_GATE = "HALTEWECKER_EXTERNAL_TRANSFORMED_BUILD_CACHE"
BUILDER_FAMILY = "external-standard-immutable-v1"
# These are the source fields that can change the immutable stop/route/trip/
# line projection stored by ExternalBuildCache. Departure-window settings are
# deliberately excluded: departures are rebuilt separately because they are
# date-dependent.
IMMUTABLE_OUTPUT_CONFIG_KEYS = (
    "agencyID",
    "buildRoutes",
    "buildStops",
    "buildTripIndex",
    "exclusiveCityPartition",
    "filterCitiesByProvider",
    "mergeGroup",
    "namespace",
    "publishPassengerStopIDs",
    "stopIDMode",
    "supplementalStopCatalog",
)
SEMANTIC_FINGERPRINT_SCHEMA = "external-gtfs-v1"
SEMANTIC_INPUT_SCHEMA_VERSION = SEMANTIC_FINGERPRINT_SCHEMA_VERSION
EXTERNAL_STATIC_OUTPUT_CONTRACT = "external-static-output-v1"
EXTERNAL_STATIC_OUTPUT_GROUPS = (
    "structure",
    "schedule",
    "metadata",
    "providerSpecific",
)
DEPARTURE_STRUCTURAL_CONTRACT = "external-departure-structure-v1"
DEPARTURE_STRUCTURAL_GROUPS = EXTERNAL_STATIC_OUTPUT_GROUPS
DEPARTURE_CALENDAR_CONTRACT = "external-departure-calendar-v1"
DEPARTURE_CALENDAR_GROUPS = ("calendar",)
COMPATIBLE_LEGACY_BUILDER_FINGERPRINTS = {
    SEMANTIC_FINGERPRINT_SCHEMA: frozenset(
        {
            "e89943c0e6b7cb4116fd415b0e5fbad6b25453dba4ea82473c490636ab042cca",
        }
    ),
}
# Reviewed migration from the December 13 builder. The output symbol closure is
# unchanged; resolver and cache-state changes affect input selection only. Raw
# input, configuration and all output hashes must still match. Bind both ends
# so a later generator change cannot silently inherit this permission.
REVIEWED_BUILDER_MIGRATIONS = {
    # MVO credential refresh changes source resolution only. Verified raw input,
    # configuration and output hashes remain mandatory for this migration.
    "0cc06ff005e63566f2052ed0c8f6ea2f4e519cad7f9b84cdaff0c881535df3d7": {
        "7b6379416ac453ad0cf3ed67b4acf9c6ab57fd072793add1478011b3a7c4d494":
            "a039b7d29e483b3c0d5fe313274ed83d2681a5382519865e6f0f8ddc65df9760",
    },
    "4817e92df006be3d63401054297ba3c72c35a215b76e2507f338cb7bebee1163": {
        "7b6379416ac453ad0cf3ed67b4acf9c6ab57fd072793add1478011b3a7c4d494":
            "a039b7d29e483b3c0d5fe313274ed83d2681a5382519865e6f0f8ddc65df9760",
    },
    # Phase 6 removed semantic scans from the cache-key path and tightened raw
    # cache handling. The external output-builder symbols and call sites remain
    # identical to the December 16 cache producer; retain those entries only
    # when their raw input, configuration, old code fingerprint, and artifacts
    # all validate.
    "a202dfee18b4dd4c34cd30b19692a47c1a1cf4e01d175e6b07795bceab94b693": {
        "6bb06f15dee168ed9c730f29d3262b001e212c3dbd26d10e1c8c4959642876c9":
            "bba9dac9cfaee1a4c92574bfb22244a93688fd9fbb85658d247b971d587c5778",
    },
}
BUILDER_INPUTS = (
    "scripts/external_gtfs.py",
    "scripts/external_staging.py",
    "scripts/gtfs_csv.py",
    "scripts/gtfs_stop_metadata.py",
)
CODE_FINGERPRINT_INPUTS = (*BUILDER_INPUTS, "scripts/build_stop_packages.py")
LEGACY_BUILDER_INPUTS = (
    "scripts/external_gtfs.py",
    "scripts/external_staging.py",
    "scripts/gtfs_csv.py",
    "scripts/external_build_cache.py",
)
EXTERNAL_STATIC_BUILDERS = (
    "build_external_stop_packages",
    "build_external_route_index",
    "build_external_trip_index",
    "build_external_lines",
    "load_external_cities",
)
EXTERNAL_DEPARTURE_BUILDERS = (
    "build_external_departure_index_bounded",
    "_build_external_departure_partitions",
)


def expected_artifacts(
    city_id: str,
    *,
    city_ids: tuple[str, ...] | None = None,
    include_trip_index: bool = True,
) -> tuple[tuple[str, str], ...]:
    normalized_city_ids = city_ids or (city_id,)
    if not normalized_city_ids or any(
        not value or Path(value).name != value for value in normalized_city_ids
    ):
        raise ValueError(f"invalid cache city ids: {normalized_city_ids!r}")
    artifacts: list[tuple[str, str]] = []
    single_city = len(normalized_city_ids) == 1
    for normalized_city_id in normalized_city_ids:
        artifacts.extend(
            [
                (
                    "stops" if single_city else f"stops:{normalized_city_id}",
                    f"stops/{normalized_city_id}.json",
                ),
                (
                    "routes" if single_city else f"routes:{normalized_city_id}",
                    f"routes/{normalized_city_id}.json",
                ),
            ]
        )
        if include_trip_index:
            artifacts.append(
                (
                    "tripIndexBase"
                    if single_city
                    else f"tripIndexBase:{normalized_city_id}",
                    f"trip-index-base/{normalized_city_id}.json",
                )
            )
    artifacts.append(("lineMembership", "line-membership.json"))
    return tuple(artifacts)


SENSITIVE_CONFIG_MARKERS = (
    "authorization",
    "credential",
    "password",
    "secret",
    "token",
    "apikey",
    "api_key",
)


class CacheKeyUnavailable(ValueError):
    """The cache key cannot be computed safely for the current input."""


@dataclass(frozen=True)
class CacheKey:
    value: str
    raw_sha256: str
    provider_config_fingerprint: str
    city_config_fingerprint: str
    builder_fingerprint: str
    supplemental_inputs_fingerprint: str = ""
    provider_id: str = ""
    city_id: str = ""
    projection_fingerprint: str = ""
    city_ids: tuple[str, ...] = ()
    legacy_value: str = ""
    legacy_provider_config_fingerprint: str = ""
    legacy_builder_fingerprint: str = ""
    semantic_fingerprint: str = ""
    code_fingerprint: str = ""
    compatibility_values: tuple[tuple[str, str], ...] = ()
    input_fingerprint: str = ""
    input_fingerprint_mode: str = "raw-sha256"
    input_fingerprint_schema_version: int = 0


@dataclass(frozen=True)
class CacheLookup:
    status: str
    reason: str
    key: CacheKey
    directory: Path | None = None
    manifest: dict[str, object] | None = None


@dataclass(frozen=True)
class CacheRestore:
    stops: list[dict[str, object]]
    lines_by_stop_id: dict[str, dict[str, dict[str, object]]]
    package_stops_by_city_id: dict[str, list[dict[str, object]]] | None = None


DEPARTURE_CACHE_SCHEMA_VERSION = 3
DEPARTURE_OUTPUT_SCHEMA_VERSION = 2
DEPARTURE_CACHE_LAYER = "external-departure-partition-v3"
DEPARTURE_CACHE_FEATURE_GATE = "HALTEWECKER_EXTERNAL_DEPARTURE_CACHE"
DEPARTURE_CACHE_PROVIDER_ALLOWLIST = "HALTEWECKER_EXTERNAL_DEPARTURE_CACHE_PROVIDERS"


@dataclass(frozen=True)
class DeparturePartitionKey:
    value: str
    provider_id: str
    city_id: str
    service_date: str
    raw_sha256: str
    structural_input_key: str
    stop_set_digest: str
    calendar_fingerprint: str
    builder_fingerprint: str
    config_fingerprint: str
    input_fingerprint_mode: str = "raw-sha256"


@dataclass(frozen=True)
class DeparturePartitionLookup:
    status: str
    reason: str
    key: DeparturePartitionKey
    directory: Path | None = None


def departure_cache_enabled(environ: Mapping[str, str] | None = None) -> bool:
    values = environ if environ is not None else os.environ
    return values.get(DEPARTURE_CACHE_FEATURE_GATE, "0").strip() == "1"


def departure_provider_allowed(
    provider_id: str,
    environ: Mapping[str, str] | None = None,
) -> bool:
    values = environ if environ is not None else os.environ
    configured = values.get(DEPARTURE_CACHE_PROVIDER_ALLOWLIST)
    if configured is None:
        return False
    return provider_id in {item.strip() for item in configured.split(",") if item.strip()}


def departure_config_fingerprint(source: Mapping[str, object]) -> str:
    keys = (
        "departurePackageDays",
        "namespace",
        "timezone",
        "stopIDMode",
        "publishPassengerStopIDs",
        "exclusiveCityPartition",
        "supplementalStopCatalog",
    )
    payload = {
        key: _safe_config_value(key, source.get(key))
        for key in keys
        if key in source
    }
    return _sha256_json(payload)


def departure_builder_fingerprint(repository_root: Path) -> str:
    return _generator_fingerprint(
        repository_root,
        ("build_external_departure_index_bounded", "build_external_trip_index"),
    )


def departure_stop_set_digest(stop_package: Path) -> tuple[str, int]:
    """Return the canonical identity of the stop IDs consumed by the builder."""
    try:
        package = json.loads(stop_package.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as error:
        raise CacheKeyUnavailable(
            f"departure stop package is unreadable: {stop_package}"
        ) from error
    if not isinstance(package, list):
        raise CacheKeyUnavailable(
            f"departure stop package must be a JSON array: {stop_package}"
        )
    try:
        stop_ids = sorted({str(stop["id"]) for stop in package})
    except (KeyError, TypeError) as error:
        raise CacheKeyUnavailable(
            f"departure stop package has an invalid stop entry: {stop_package}"
        ) from error
    canonical_membership = "\n".join(stop_ids) + "\n"
    return hashlib.sha256(canonical_membership.encode("utf-8")).hexdigest(), len(stop_ids)


def departure_partition_key(
    *,
    repository_root: Path,
    provider_id: str,
    city_id: str,
    service_date: str,
    raw_sha256: str,
    structural_input_key: str,
    stop_set_digest: str,
    calendar_fingerprint: str,
    source: Mapping[str, object],
    input_fingerprint_mode: str = "raw-sha256",
) -> DeparturePartitionKey:
    if not provider_id or not city_id or not service_date:
        raise CacheKeyUnavailable("departure partition identity is incomplete")
    if len(raw_sha256) != 64 or len(stop_set_digest) != 64 or not calendar_fingerprint:
        raise CacheKeyUnavailable("departure partition provenance is incomplete")
    if input_fingerprint_mode not in {"raw-sha256", "semantic"}:
        raise CacheKeyUnavailable("departure input fingerprint mode is invalid")
    builder = departure_builder_fingerprint(repository_root)
    config = departure_config_fingerprint(source)
    payload = {
        "cacheSchemaVersion": DEPARTURE_CACHE_SCHEMA_VERSION,
        "outputSchemaVersion": DEPARTURE_OUTPUT_SCHEMA_VERSION,
        "cacheLayer": DEPARTURE_CACHE_LAYER,
        "providerID": provider_id,
        "cityID": city_id,
        "serviceDate": service_date,
        "inputFingerprintMode": input_fingerprint_mode,
        "inputFingerprintSchemaVersion": (
            SEMANTIC_INPUT_SCHEMA_VERSION if input_fingerprint_mode == "semantic" else 0
        ),
        "rawGTFSsha256": raw_sha256 if input_fingerprint_mode == "raw-sha256" else None,
        "structuralInputKey": structural_input_key,
        "stopSetDigest": stop_set_digest,
        "calendarFingerprint": calendar_fingerprint,
        "builderFingerprint": builder,
        "departureConfigFingerprint": config,
    }
    return DeparturePartitionKey(
        value=_sha256_json(payload),
        provider_id=provider_id,
        city_id=city_id,
        service_date=service_date,
        raw_sha256=raw_sha256,
        structural_input_key=structural_input_key,
        stop_set_digest=stop_set_digest,
        calendar_fingerprint=calendar_fingerprint,
        builder_fingerprint=builder,
        config_fingerprint=config,
        input_fingerprint_mode=input_fingerprint_mode,
    )


def _materialize_file(source: Path, destination: Path) -> None:
    destination.parent.mkdir(parents=True, exist_ok=True)
    temporary = destination.with_name(f".{destination.name}.tmp-{os.getpid()}")
    temporary.unlink(missing_ok=True)
    try:
        try:
            os.link(source, temporary)
        except OSError as error:
            if error.errno != errno.EXDEV:
                raise
            shutil.copyfile(source, temporary)
        os.replace(temporary, destination)
    finally:
        temporary.unlink(missing_ok=True)


class DeparturePartitionCache:
    """Atomic cache for one v2 departure service-date partition."""

    def __init__(self, root: Path | str, provider_id: str) -> None:
        self.root = Path(root) / provider_id
        self.provider_id = provider_id

    def _directory(self, key: DeparturePartitionKey) -> Path:
        return self.root / key.city_id / key.service_date / key.value

    def lookup(self, key: DeparturePartitionKey) -> DeparturePartitionLookup:
        return self._lookup(key, remove_invalid=True)

    def probe(self, key: DeparturePartitionKey) -> DeparturePartitionLookup:
        """Validate an exact partition key without building or mutating cache state."""
        return self._lookup(key, remove_invalid=False)

    def _invalid_lookup(
        self,
        key: DeparturePartitionKey,
        directory: Path,
        reason: str,
        *,
        remove_invalid: bool,
    ) -> DeparturePartitionLookup:
        if remove_invalid:
            print(
                f"[StopData] source={self.provider_id} stage=departures-partition "
                f"cityID={key.city_id} serviceDate={key.service_date} status=INVALID "
                f"key={key.value[:12]} action=remove-and-rebuild reason={reason}",
                flush=True,
            )
            # Removal errors must stop recovery before rebuilding or publishing.
            shutil.rmtree(directory)
        return DeparturePartitionLookup("INVALID", reason, key)

    def _lookup(
        self,
        key: DeparturePartitionKey,
        *,
        remove_invalid: bool,
    ) -> DeparturePartitionLookup:
        directory = self._directory(key).absolute()
        if not directory.is_dir():
            return DeparturePartitionLookup("MISS", "cache key not found", key)
        manifest_path = directory / "manifest.json"
        try:
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        except (OSError, ValueError, TypeError) as error:
            return self._invalid_lookup(
                key, directory,
                f"partition cache is unreadable: path={manifest_path} "
                f"error={type(error).__name__}: {error}",
                remove_invalid=remove_invalid,
            )
        partition = directory / "partition.json"
        try:
            digest, size = artifact_provenance(partition)
        except (OSError, ValueError, TypeError) as error:
            return self._invalid_lookup(
                key, directory,
                f"partition cache is unreadable: path={partition} "
                f"error={type(error).__name__}: {error}",
                remove_invalid=remove_invalid,
            )
        expected = {
            "cacheSchemaVersion": DEPARTURE_CACHE_SCHEMA_VERSION,
            "outputSchemaVersion": DEPARTURE_OUTPUT_SCHEMA_VERSION,
            "cacheLayer": DEPARTURE_CACHE_LAYER,
            "providerID": key.provider_id,
            "cityID": key.city_id,
            "serviceDate": key.service_date,
            "key": key.value,
            "inputFingerprintMode": key.input_fingerprint_mode,
            "inputFingerprintSchemaVersion": (
                SEMANTIC_INPUT_SCHEMA_VERSION
                if key.input_fingerprint_mode == "semantic"
                else 0
            ),
            "structuralInputKey": key.structural_input_key,
            "stopSetDigest": key.stop_set_digest,
            "calendarFingerprint": key.calendar_fingerprint,
            "builderFingerprint": key.builder_fingerprint,
            "departureConfigFingerprint": key.config_fingerprint,
        }
        if key.input_fingerprint_mode == "raw-sha256":
            expected["rawGTFSsha256"] = key.raw_sha256
        if not isinstance(manifest, dict):
            return self._invalid_lookup(
                key, directory,
                f"partition manifest mismatch: path={manifest_path} "
                f"expected=object actual={type(manifest).__name__}",
                remove_invalid=remove_invalid,
            )
        raw_provenance = manifest.get("rawGTFSsha256")
        if not _is_sha256(raw_provenance):
            return self._invalid_lookup(
                key,
                directory,
                "partition manifest raw GTFS provenance is invalid",
                remove_invalid=remove_invalid,
            )
        if (
            key.input_fingerprint_mode == "raw-sha256"
            and raw_provenance != key.raw_sha256
        ):
            return self._invalid_lookup(
                key,
                directory,
                "partition manifest raw GTFS digest mismatch",
                remove_invalid=remove_invalid,
            )
        mismatches = [
            f"{name}: expected={value!r} actual={manifest.get(name)!r}"
            for name, value in expected.items()
            if manifest.get(name) != value
        ]
        if mismatches:
            return self._invalid_lookup(
                key, directory,
                f"partition manifest mismatch: path={manifest_path} "
                + "; ".join(mismatches),
                remove_invalid=remove_invalid,
            )
        if manifest.get("status") != "complete" or manifest.get("sha256") != digest or manifest.get("size") != size:
            return self._invalid_lookup(
                key, directory,
                f"partition provenance mismatch: path={partition} manifestPath={manifest_path} "
                f"status={manifest.get('status')!r} "
                f"sha256: expected={manifest.get('sha256')!r} actual={digest!r} "
                f"size: expected={manifest.get('size')!r} actual={size}",
                remove_invalid=remove_invalid,
            )
        return DeparturePartitionLookup("HIT", "validated partition", key, directory)

    def restore(self, lookup: DeparturePartitionLookup, destination: Path) -> None:
        if lookup.status != "HIT" or lookup.directory is None:
            raise ValueError("only a validated departure partition HIT can be restored")
        _materialize_file(lookup.directory / "partition.json", destination)

    def persist(self, key: DeparturePartitionKey, source: Path) -> None:
        digest, size = artifact_provenance(source)
        directory = self._directory(key)
        if directory.exists():
            return
        directory.parent.mkdir(parents=True, exist_ok=True)
        temporary = Path(tempfile.mkdtemp(prefix=f".{key.value}.", dir=directory.parent))
        try:
            _materialize_file(source, temporary / "partition.json")
            manifest = {
                "cacheSchemaVersion": DEPARTURE_CACHE_SCHEMA_VERSION,
                "outputSchemaVersion": DEPARTURE_OUTPUT_SCHEMA_VERSION,
                "cacheLayer": DEPARTURE_CACHE_LAYER,
                "providerID": key.provider_id,
                "cityID": key.city_id,
                "serviceDate": key.service_date,
                "key": key.value,
                "rawGTFSsha256": key.raw_sha256,
                "inputFingerprintMode": key.input_fingerprint_mode,
                "inputFingerprintSchemaVersion": (
                    SEMANTIC_INPUT_SCHEMA_VERSION
                    if key.input_fingerprint_mode == "semantic"
                    else 0
                ),
                "structuralInputKey": key.structural_input_key,
                "stopSetDigest": key.stop_set_digest,
                "calendarFingerprint": key.calendar_fingerprint,
                "builderFingerprint": key.builder_fingerprint,
                "departureConfigFingerprint": key.config_fingerprint,
                "status": "complete",
                "sha256": digest,
                "size": size,
            }
            (temporary / "manifest.json").write_text(
                json.dumps(manifest, sort_keys=True, separators=(",", ":")),
                encoding="utf-8",
            )
            try:
                os.replace(temporary, directory)
                temporary = None
            except FileExistsError:
                pass
        finally:
            if temporary is not None:
                shutil.rmtree(temporary, ignore_errors=True)


def cache_enabled(environ: Mapping[str, str] | None = None) -> bool:
    values = environ if environ is not None else os.environ
    return values.get(FEATURE_GATE, "0").strip() == "1"


def transformed_cache_enabled(environ: Mapping[str, str] | None = None) -> bool:
    values = environ if environ is not None else os.environ
    return values.get(TRANSFORMED_FEATURE_GATE, "0").strip() == "1"


def cache_provider_allowed(
    provider_id: str,
    environ: Mapping[str, str] | None = None,
) -> bool:
    values = environ if environ is not None else os.environ
    configured = values.get(PROVIDER_ALLOWLIST)
    if configured is None:
        return provider_id in DEFAULT_PROVIDER_ALLOWLIST
    requested = {item.strip() for item in configured.split(",") if item.strip()}
    return provider_id in requested


def _now() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def _sha256_bytes(payload: bytes) -> str:
    return hashlib.sha256(payload).hexdigest()


def _sha256_json(payload: object) -> str:
    encoded = json.dumps(
        payload,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    return _sha256_bytes(encoded)


def _supplemental_inputs_fingerprint(
    supplemental_input_digests: Mapping[str, str] | None,
) -> str:
    values = supplemental_input_digests or {}
    normalized = {
        str(name): str(digest)
        for name, digest in sorted(values.items(), key=lambda item: str(item[0]))
    }
    return _sha256_json(normalized)


def projection_fingerprint(
    source: Mapping[str, object],
    city_ids: tuple[str, ...],
    merge_group_members: tuple[str, ...] = (),
) -> str:
    """Hash the source-to-city transformation semantics explicitly."""
    payload = {
        "namespace": source.get("namespace", ""),
        "mergeGroup": source.get("mergeGroup"),
        "filterCitiesByProvider": source.get("filterCitiesByProvider", False),
        "exclusiveCityPartition": source.get("exclusiveCityPartition", False),
        "agencyID": source.get("agencyID"),
        "stopIDMode": source.get("stopIDMode", "exact"),
        "publishPassengerStopIDs": source.get("publishPassengerStopIDs", False),
        "cityIDs": list(city_ids),
        "mergeGroupMembers": list(merge_group_members),
    }
    return _sha256_json(payload)


def canonical_merge_group_members(
    source: Mapping[str, object],
    sources: Mapping[str, Mapping[str, object]] | list[Mapping[str, object]] | tuple[Mapping[str, object], ...],
) -> tuple[str, ...]:
    """Resolve merge members in the provider registry's canonical order."""
    merge_group = str(source.get("mergeGroup", "")).strip()
    if not merge_group:
        return ()
    candidates = sources.values() if isinstance(sources, Mapping) else sources
    return tuple(
        str(candidate["id"])
        for candidate in candidates
        if str(candidate.get("mergeGroup", "")).strip() == merge_group
    )


def _safe_config_value(key: str, value: object) -> object:
    lowered = key.casefold()
    if any(marker in lowered for marker in SENSITIVE_CONFIG_MARKERS):
        return "<redacted>"
    if isinstance(value, dict):
        return {
            str(child_key): _safe_config_value(str(child_key), child_value)
            for child_key, child_value in sorted(
                value.items(), key=lambda item: str(item[0])
            )
        }
    if isinstance(value, list):
        return [_safe_config_value(key, item) for item in value]
    return value


def provider_config_fingerprint(source: Mapping[str, object]) -> str:
    """Fingerprint only configuration consumed by immutable output builders."""
    payload = {
        key: _safe_config_value(key, source.get(key))
        for key in IMMUTABLE_OUTPUT_CONFIG_KEYS
        if key in source
    }
    return _sha256_json(payload)


def legacy_provider_config_fingerprint(source: Mapping[str, object]) -> str:
    """Return the pre-boundary config fingerprint for cache migration."""
    payload = {
        str(key): _safe_config_value(str(key), value)
        for key, value in sorted(source.items(), key=lambda item: str(item[0]))
        if str(key) not in {"url", "scopedURL", "localPath"}
    }
    return _sha256_json(payload)


def _file_fingerprint(repository_root: Path, relative_paths: tuple[str, ...]) -> str:
    digest = hashlib.sha256()
    for relative in relative_paths:
        path = repository_root / relative
        if not path.is_file():
            raise CacheKeyUnavailable(f"builder input is missing: {relative}")
        digest.update(relative.encode("utf-8"))
        digest.update(b"\0")
        with path.open("rb") as stream:
            for chunk in iter(lambda: stream.read(1024 * 1024), b""):
                digest.update(chunk)
        digest.update(b"\0")
    return digest.hexdigest()


def _defined_names(node: ast.AST) -> set[str]:
    if isinstance(node, (ast.Assign, ast.AnnAssign)):
        targets = node.targets if isinstance(node, ast.Assign) else [node.target]
        return {
            child.id
            for target in targets
            for child in ast.walk(target)
            if isinstance(child, ast.Name)
        }
    return set()


def _stable_ast_dump(node: ast.AST) -> str:
    """Keep the Python 3.12 fingerprint representation on Python 3.13+ too."""
    try:
        return ast.dump(node, annotate_fields=True, include_attributes=False, show_empty=True)
    except TypeError:
        return ast.dump(node, annotate_fields=True, include_attributes=False)


def _stable_generator_call_dump(node: ast.AST) -> str:
    """Ignore cache-only semantic evidence arguments when fingerprinting outputs."""
    import copy

    normalized = copy.deepcopy(node)
    for child in ast.walk(normalized):
        if isinstance(child, ast.Call):
            child.keywords = [
                keyword for keyword in child.keywords
                if keyword.arg != "semantic_fingerprints"
            ]
    return _stable_ast_dump(normalized)


def _symbol_dependency_payload(
    path: Path,
    entrypoints: tuple[str, ...],
) -> list[dict[str, str]]:
    try:
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    except (OSError, UnicodeDecodeError, SyntaxError) as error:
        raise CacheKeyUnavailable(f"generator source cannot be parsed: {path.name}") from error

    symbols: dict[str, ast.AST] = {}
    for node in tree.body:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            symbols[node.name] = node
        else:
            for name in _defined_names(node):
                symbols[name] = node
    missing = sorted(set(entrypoints) - set(symbols))
    if missing:
        raise CacheKeyUnavailable(
            f"generator entrypoints are missing: {', '.join(missing)}"
        )

    included: dict[str, ast.AST] = {}
    pending = list(entrypoints)
    while pending:
        name = pending.pop()
        if name in included:
            continue
        node = symbols[name]
        included[name] = node
        for child in ast.walk(node):
            if isinstance(child, ast.Call) and isinstance(child.func, ast.Name):
                if child.func.id in {
                    "eval", "exec", "__import__", "getattr", "globals", "locals",
                    "vars", "setattr", "delattr", "import_module",
                }:
                    raise CacheKeyUnavailable(
                        f"dynamic generator dependency is unsupported: {child.func.id}"
                    )
            if isinstance(child, ast.Call) and isinstance(child.func, ast.Attribute):
                if child.func.attr in {
                    "import_module", "getattr", "setattr", "delattr",
                }:
                    raise CacheKeyUnavailable(
                        f"dynamic generator dependency is unsupported: {child.func.attr}"
                    )
            if isinstance(child, ast.Name) and isinstance(child.ctx, ast.Load):
                if child.id in symbols and child.id not in included:
                    pending.append(child.id)

    return [
        {
            "name": name,
            "ast": _stable_ast_dump(included[name]),
        }
        for name in sorted(included)
    ]


def _callsite_dependency_payload(
    path: Path,
    builder_names: tuple[str, ...],
) -> list[dict[str, object]]:
    try:
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    except (OSError, UnicodeDecodeError, SyntaxError) as error:
        raise CacheKeyUnavailable(f"generator call sites cannot be parsed: {path.name}") from error

    process = next(
        (
            node for node in tree.body
            if isinstance(node, ast.FunctionDef)
            and node.name == "process_external_gtfs_sources"
        ),
        None,
    )
    if process is None:
        raise CacheKeyUnavailable("external GTFS source orchestration is missing")

    parent_by_node = {
        child: parent
        for parent in ast.walk(process)
        for child in ast.iter_child_nodes(parent)
    }
    builder_name_set = set(builder_names)
    calls: list[dict[str, object]] = []
    for node in ast.walk(process):
        if not isinstance(node, ast.Call):
            continue
        referenced_names = {
            child.id for child in ast.walk(node) if isinstance(child, ast.Name)
        }
        matched = sorted(referenced_names & builder_name_set)
        if not matched:
            continue
        controls: list[str] = []
        parent = parent_by_node.get(node)
        while parent is not None and parent is not process:
            if isinstance(parent, ast.If):
                controls.append(_stable_ast_dump(parent.test))
            elif isinstance(parent, (ast.For, ast.AsyncFor, ast.While)):
                expression = parent.iter if isinstance(parent, (ast.For, ast.AsyncFor)) else parent.test
                controls.append(_stable_ast_dump(expression))
            parent = parent_by_node.get(parent)
        calls.append({
            "builders": matched,
            "call": _stable_generator_call_dump(node),
            "controls": controls,
        })
    if not calls:
        raise CacheKeyUnavailable("external output builder call sites are missing")
    return sorted(calls, key=lambda item: (tuple(item["builders"]), str(item["call"])))


def _generator_fingerprint(
    repository_root: Path,
    entrypoints: tuple[str, ...],
    *,
    callsite_names: tuple[str, ...] = (),
) -> str:
    external_gtfs = repository_root / "scripts/external_gtfs.py"
    payload: dict[str, object] = {
        "fingerprintContract": "external-generator-dependency-ast-v2",
        "externalGTFS": _symbol_dependency_payload(external_gtfs, entrypoints),
        "buildStopPackageSymbols": _symbol_dependency_payload(
            repository_root / "scripts/build_stop_packages.py",
            (
                "build_lines_by_stop_id_noncanonical",
                "distance_meters",
                "iter_table",
                "load_cities",
                "load_gtfs_archive",
                "load_table",
                "line_names",
                "normalized",
                "write_stop_package",
            ),
        ),
        "supportingFilesSHA256": _file_fingerprint(
            repository_root,
            (
                "scripts/dynamic_resource_resolver.py",
                "scripts/external_staging.py",
                "scripts/gtfs_csv.py",
                "scripts/gtfs_stop_metadata.py",
                "scripts/gtfs_agency.py",
                "scripts/gtfs_source_cache.py",
                "scripts/kyiv_open_data.py",
                "scripts/normalized_provider_artifact.py",
                "scripts/provider_artifact_capabilities.py",
            ),
        ),
    }
    if callsite_names:
        payload["orchestrationCallSites"] = _callsite_dependency_payload(
            external_gtfs,
            callsite_names,
        )
    return _sha256_json(payload)


def semantic_group_fingerprint(
    semantic_fingerprints: Mapping[str, object] | None,
    *,
    groups: tuple[str, ...],
    dependency_contract: str,
) -> str | None:
    """Return a conservative fingerprint for a reviewed GTFS dependency set."""
    if not isinstance(semantic_fingerprints, Mapping):
        return None
    if (
        semantic_fingerprints.get("schemaVersion") != SEMANTIC_INPUT_SCHEMA_VERSION
        or semantic_fingerprints.get("status") != "verified"
        or semantic_fingerprints.get("unsupportedDependencies") != []
        or not dependency_contract
    ):
        return None
    values: dict[str, str] = {}
    for group in groups:
        value = semantic_fingerprints.get(f"{group}Fingerprint")
        if not isinstance(value, str) or len(value) != 64:
            return None
        values[group] = value
    return _sha256_json({
        "schemaVersion": SEMANTIC_INPUT_SCHEMA_VERSION,
        "dependencyContract": dependency_contract,
        "groups": values,
    })


def semantic_builder_fingerprint(repository_root: Path) -> str:
    return _generator_fingerprint(
        repository_root,
        EXTERNAL_STATIC_BUILDERS,
        callsite_names=EXTERNAL_STATIC_BUILDERS[:4],
    )


def builder_fingerprint(repository_root: Path) -> str:
    """Return the semantic artifact fingerprint for compatibility callers."""
    return semantic_builder_fingerprint(repository_root)


def code_fingerprint(repository_root: Path) -> str:
    """Fingerprint orchestration and semantic code for diagnostics."""
    return _file_fingerprint(repository_root, CODE_FINGERPRINT_INPUTS)


def legacy_builder_fingerprint(repository_root: Path) -> str:
    """Return the pre-boundary builder fingerprint for cache migration."""
    return _file_fingerprint(repository_root, LEGACY_BUILDER_INPUTS)


def city_config_fingerprint(repository_root: Path, source: Mapping[str, object]) -> str:
    cities_path_value = source.get("cities")
    if not isinstance(cities_path_value, str) or not cities_path_value.strip():
        raise CacheKeyUnavailable("city configuration path is missing")
    cities_path = (repository_root / cities_path_value).resolve()
    try:
        cities_path.relative_to(repository_root.resolve())
    except ValueError as error:
        raise CacheKeyUnavailable("city configuration is outside repository") from error
    if not cities_path.is_file():
        raise CacheKeyUnavailable(f"city configuration is missing: {cities_path_value}")
    digest = hashlib.sha256()
    digest.update(cities_path_value.encode("utf-8"))
    digest.update(b"\0")
    with cities_path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def cache_key(
    *,
    repository_root: Path,
    provider_id: str,
    raw_sha256: str,
    source: Mapping[str, object],
    city_id: str = "",
    city_ids: tuple[str, ...] | None = None,
    merge_group_members: tuple[str, ...] = (),
    supplemental_input_digests: Mapping[str, str] | None = None,
    semantic_fingerprints: Mapping[str, object] | None = None,
) -> CacheKey:
    if not raw_sha256 or len(raw_sha256) != 64:
        raise CacheKeyUnavailable("raw GTFS SHA256 is unavailable")
    provider_fingerprint = provider_config_fingerprint(source)
    legacy_provider_fingerprint = legacy_provider_config_fingerprint(source)
    cities_fingerprint = city_config_fingerprint(repository_root, source)
    semantic_fingerprint = builder_fingerprint(repository_root)
    full_code_fingerprint = code_fingerprint(repository_root)
    legacy_build_fingerprint = legacy_builder_fingerprint(repository_root)
    normalized_city_ids = tuple(city_ids or ((city_id,) if city_id else ()))
    if not normalized_city_ids or any(
        not value or Path(value).name != value for value in normalized_city_ids
    ):
        raise CacheKeyUnavailable("cache city IDs are unavailable")
    projection = projection_fingerprint(
        source,
        normalized_city_ids,
        merge_group_members,
    )
    supplemental_fingerprint = _supplemental_inputs_fingerprint(
        supplemental_input_digests
    )
    semantic_input = semantic_group_fingerprint(
        semantic_fingerprints,
        groups=EXTERNAL_STATIC_OUTPUT_GROUPS,
        dependency_contract=EXTERNAL_STATIC_OUTPUT_CONTRACT,
    )
    input_fingerprint_mode = "semantic" if semantic_input is not None else "raw-sha256"
    input_fingerprint = semantic_input or raw_sha256
    input_fingerprint_schema_version = (
        SEMANTIC_INPUT_SCHEMA_VERSION if semantic_input is not None else 0
    )
    def payload_for(
        provider_config: str,
        builder: str,
        *,
        input_value: str = input_fingerprint,
        input_mode: str = input_fingerprint_mode,
        input_schema: int = input_fingerprint_schema_version,
        cache_schema: int = CACHE_SCHEMA_VERSION,
    ) -> dict[str, object]:
        return {
            "cacheSchemaVersion": cache_schema,
            "builderFamily": BUILDER_FAMILY,
            "cacheLayer": TRANSFORMED_CACHE_LAYER,
            "providerID": provider_id,
            "cityID": city_id,
            "cityIDs": list(normalized_city_ids),
            "inputFingerprintMode": input_mode,
            "inputFingerprintSchemaVersion": input_schema,
            "inputDependencyContract": EXTERNAL_STATIC_OUTPUT_CONTRACT,
            "inputFingerprint": input_value,
            "providerConfigFingerprint": provider_config,
            "cityConfigFingerprint": cities_fingerprint,
            "builderFingerprint": builder,
            "projectionFingerprint": projection,
            "supplementalInputsFingerprint": supplemental_fingerprint,
        }

    return CacheKey(
        value=_sha256_json(payload_for(provider_fingerprint, semantic_fingerprint)),
        raw_sha256=raw_sha256,
        provider_config_fingerprint=provider_fingerprint,
        city_config_fingerprint=cities_fingerprint,
        builder_fingerprint=semantic_fingerprint,
        supplemental_inputs_fingerprint=supplemental_fingerprint,
        provider_id=provider_id,
        city_id=city_id,
        projection_fingerprint=projection,
        city_ids=normalized_city_ids,
        legacy_value=_sha256_json(
            {
                "cacheSchemaVersion": LEGACY_CACHE_SCHEMA_VERSION,
                "builderFamily": BUILDER_FAMILY,
                "cacheLayer": TRANSFORMED_CACHE_LAYER,
                "providerID": provider_id,
                "cityID": city_id,
                "cityIDs": list(normalized_city_ids),
                "rawGTFSsha256": raw_sha256,
                "providerConfigFingerprint": legacy_provider_fingerprint,
                "cityConfigFingerprint": cities_fingerprint,
                "builderFingerprint": legacy_build_fingerprint,
                "projectionFingerprint": projection,
                "supplementalInputsFingerprint": supplemental_fingerprint,
            }
        ),
        legacy_provider_config_fingerprint=legacy_provider_fingerprint,
        legacy_builder_fingerprint=legacy_build_fingerprint,
        semantic_fingerprint=semantic_fingerprint,
        code_fingerprint=full_code_fingerprint,
        compatibility_values=tuple(
            (
                _sha256_json(payload_for(provider_fingerprint, compatible_builder)),
                compatible_builder,
            )
            for compatible_builder in (
                set(COMPATIBLE_LEGACY_BUILDER_FINGERPRINTS.get(SEMANTIC_FINGERPRINT_SCHEMA, ()))
                | set(REVIEWED_BUILDER_MIGRATIONS.get(semantic_fingerprint, ()))
            )
            if compatible_builder != semantic_fingerprint
        ),
        input_fingerprint=input_fingerprint,
        input_fingerprint_mode=input_fingerprint_mode,
        input_fingerprint_schema_version=input_fingerprint_schema_version,
    )


def _safe_relative_path(value: object) -> Path | None:
    if not isinstance(value, str) or not value or Path(value).is_absolute():
        return None
    path = Path(value)
    if ".." in path.parts:
        return None
    return path


def _is_sha256(value: object) -> bool:
    return (
        isinstance(value, str)
        and len(value) == 64
        and all(character in "0123456789abcdef" for character in value)
    )


def _immutable_trip_index_base_is_valid(path: Path) -> bool:
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, TypeError, ValueError):
        return False
    if not isinstance(payload, dict):
        return False
    for trip_id, entry in payload.items():
        if (
            not isinstance(trip_id, str)
            or not isinstance(entry, dict)
            or set(entry) != {"r"}
            or not isinstance(entry["r"], str)
        ):
            return False
    return True


def _manifest_matches(
    manifest: object,
    expected: CacheKey,
    directory: Path,
    provider_id: str,
    artifacts: tuple[tuple[str, str], ...],
    *,
    compatibility: bool = False,
    raw_sha_compatibility: bool = False,
) -> tuple[bool, str]:
    if not isinstance(manifest, dict):
        return False, "manifest is not an object"
    manifest_schema = manifest.get("cacheSchemaVersion")
    accepted_schemas = (
        {LEGACY_CACHE_SCHEMA_VERSION, CACHE_SCHEMA_VERSION}
        if compatibility
        else {CACHE_SCHEMA_VERSION}
    )
    if manifest_schema not in accepted_schemas:
        return False, "cache schema mismatch"
    if manifest.get("cacheLayer") != TRANSFORMED_CACHE_LAYER:
        return False, "cache layer mismatch"
    if manifest.get("builderFamily") != BUILDER_FAMILY:
        return False, "builder family mismatch"
    if manifest.get("providerID") != provider_id:
        return False, "provider mismatch"
    if manifest.get("key") != expected.value:
        return False, "cache key mismatch"
    raw_provenance = manifest.get("rawGTFSsha256")
    if not _is_sha256(raw_provenance):
        return False, "raw GTFS provenance is invalid"
    if (
        (compatibility or expected.input_fingerprint_mode == "raw-sha256")
        and raw_provenance != expected.raw_sha256
    ):
        return False, "raw GTFS digest mismatch"
    if (
        manifest.get("providerConfigFingerprint")
        != expected.provider_config_fingerprint
    ):
        return False, "provider configuration fingerprint mismatch"
    if manifest.get("cityConfigFingerprint") != expected.city_config_fingerprint:
        return False, "city configuration fingerprint mismatch"
    if manifest.get("builderFingerprint") != expected.builder_fingerprint:
        return False, "builder fingerprint mismatch"
    if compatibility:
        if manifest.get("semanticFingerprint") not in (None, expected.semantic_fingerprint):
            return False, "semantic fingerprint mismatch"
        if manifest_schema == CACHE_SCHEMA_VERSION:
            same_raw_semantic_input = bool(
                raw_sha_compatibility
                and expected.input_fingerprint_mode == "raw-sha256"
                and manifest.get("inputFingerprintMode") == "semantic"
                and raw_provenance == expected.raw_sha256
            )
            if not same_raw_semantic_input and (
                manifest.get("inputFingerprintMode") != expected.input_fingerprint_mode
                or manifest.get("inputFingerprintSchemaVersion")
                != expected.input_fingerprint_schema_version
                or manifest.get("inputDependencyContract") != EXTERNAL_STATIC_OUTPUT_CONTRACT
                or manifest.get("inputFingerprint") != expected.input_fingerprint
            ):
                return False, "input fingerprint mismatch"
    else:
        if manifest.get("inputFingerprintMode") != expected.input_fingerprint_mode:
            return False, "input fingerprint mode mismatch"
        if manifest.get("inputFingerprintSchemaVersion") != expected.input_fingerprint_schema_version:
            return False, "input fingerprint schema mismatch"
        if manifest.get("inputDependencyContract") != EXTERNAL_STATIC_OUTPUT_CONTRACT:
            return False, "input dependency contract mismatch"
        if manifest.get("inputFingerprint") != expected.input_fingerprint:
            return False, "input fingerprint mismatch"
        if manifest.get("semanticSchemaVersion") != SEMANTIC_FINGERPRINT_SCHEMA:
            return False, "semantic fingerprint schema mismatch"
        if manifest.get("semanticFingerprint") != expected.semantic_fingerprint:
            return False, "semantic fingerprint mismatch"
    if manifest.get("projectionFingerprint") != expected.projection_fingerprint:
        return False, "projection fingerprint mismatch"
    expected_city_ids = expected.city_ids or (
        (expected.city_id,) if expected.city_id else ()
    )
    if manifest.get("cityIDs") != list(expected_city_ids):
        return False, "cache city set mismatch"
    manifest_supplemental = manifest.get("supplementalInputsFingerprint")
    if manifest_supplemental is not None:
        if manifest_supplemental != expected.supplemental_inputs_fingerprint:
            return False, "supplemental input fingerprint mismatch"
    elif expected.supplemental_inputs_fingerprint != _supplemental_inputs_fingerprint(
        {}
    ):
        return False, "supplemental input fingerprint is missing"
    if manifest.get("status") != "complete" or manifest.get("complete") is not True:
        return False, "cache is not complete"
    cached_outputs = manifest.get("cachedOutputs")
    if not isinstance(cached_outputs, list):
        return False, "cached outputs are missing"
    entries: dict[str, dict[str, object]] = {}
    for item in cached_outputs:
        if not isinstance(item, dict) or not isinstance(item.get("name"), str):
            return False, "cached output entry is invalid"
        entries[str(item["name"])] = item
    if len(entries) != len(cached_outputs):
        return False, "cached output names are duplicated"
    if set(entries) != {name for name, _path in artifacts}:
        return False, "cached output set mismatch"
    for name, expected_path in artifacts:
        entry = entries[name]
        if entry.get("path") != expected_path:
            return False, f"cached output path mismatch for {name}"
        relative = _safe_relative_path(entry.get("path"))
        if relative is None:
            return False, f"cached output path is unsafe for {name}"
        artifact = directory / relative
        if not artifact.is_file():
            return False, f"cached artifact is missing for {name}"
        if (
            name.startswith("tripIndexBase")
            and not _immutable_trip_index_base_is_valid(artifact)
        ):
            return False, f"immutable trip index base is invalid for {name}"
        identity = _cache_file_identity(artifact)
        if identity is None or identity != entry.get("fileIdentity"):
            try:
                digest, size = artifact_provenance(artifact)
            except (OSError, ValueError):
                return False, f"cached artifact cannot be read for {name}"
            if digest != entry.get("sha256") or size != entry.get("size"):
                return False, f"cached artifact digest mismatch for {name}"
    return True, "validated manifest and artifacts"


def _cache_file_identity(path: Path) -> dict[str, int] | None:
    try:
        value = path.stat(follow_symlinks=False)
    except OSError:
        return None
    if (
        not stat.S_ISREG(value.st_mode)
        or stat.S_IMODE(value.st_mode) & 0o222
        or value.st_nlink != 1
    ):
        return None
    return {
        "device": value.st_dev,
        "inode": value.st_ino,
        "size": value.st_size,
        "mtimeNs": value.st_mtime_ns,
        "ctimeNs": value.st_ctime_ns,
        "mode": stat.S_IMODE(value.st_mode),
        "links": value.st_nlink,
    }


def _seal_cache_manifest(manifest_path: Path, manifest: dict[str, object], directory: Path) -> None:
    """Record immutable file identities after their checksums have been validated."""
    outputs = manifest.get("cachedOutputs")
    if not isinstance(outputs, list):
        return
    changed = False
    for item in outputs:
        if not isinstance(item, dict):
            continue
        relative = _safe_relative_path(item.get("path"))
        if relative is None:
            continue
        artifact = directory / relative
        try:
            artifact.chmod(0o444)
        except OSError:
            continue
        identity = _cache_file_identity(artifact)
        if identity is not None and item.get("fileIdentity") != identity:
            item["fileIdentity"] = identity
            changed = True
    if not changed:
        return
    descriptor, name = tempfile.mkstemp(prefix=".manifest-", suffix=".tmp", dir=directory)
    temporary = Path(name)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8") as stream:
            descriptor = -1
            json.dump(manifest, stream, ensure_ascii=False, sort_keys=True, indent=2)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.chmod(temporary, 0o444)
        os.replace(temporary, manifest_path)
        directory_descriptor = os.open(directory, os.O_RDONLY)
        try:
            os.fsync(directory_descriptor)
        finally:
            os.close(directory_descriptor)
    except OSError:
        return
    finally:
        if descriptor >= 0:
            os.close(descriptor)
        temporary.unlink(missing_ok=True)


class ExternalBuildCache:
    """Atomic, provider-scoped storage for immutable build artifacts."""

    def __init__(
        self,
        root: Path | str,
        provider_id: str = CTA_PROVIDER_ID,
        city_id: str = "chicago",
        city_ids: tuple[str, ...] | None = None,
        include_trip_index: bool = True,
    ) -> None:
        self.root = Path(root) / provider_id
        self.provider_id = provider_id
        self.city_id = city_id
        self.city_ids = city_ids or (city_id,)
        self.artifacts = expected_artifacts(
            city_id,
            city_ids=self.city_ids,
            include_trip_index=include_trip_index,
        )

    def _directory(self, key: CacheKey) -> Path:
        return self.root / key.value

    def lookup(self, key: CacheKey) -> CacheLookup:
        return self._lookup(key, allow_legacy=True, remove_invalid=True)

    def probe(self, key: CacheKey, *, allow_compatible: bool = False) -> CacheLookup:
        """Validate cache availability without building, cleanup, or cache writes."""
        return self._lookup(
            key,
            allow_legacy=allow_compatible,
            remove_invalid=False,
        )

    def _lookup(
        self,
        key: CacheKey,
        *,
        allow_legacy: bool,
        remove_invalid: bool,
    ) -> CacheLookup:
        directory = self._directory(key)
        validation_key = key
        migration = False
        if not directory.exists():
            for compatible_value, compatible_builder in key.compatibility_values:
                compatible_directory = self.root / compatible_value
                if not compatible_directory.is_dir():
                    continue
                compatible_key = replace(
                    key,
                    value=compatible_value,
                    builder_fingerprint=compatible_builder,
                    semantic_fingerprint=compatible_builder,
                    code_fingerprint="",
                )
                manifest_path = compatible_directory / "manifest.json"
                try:
                    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
                except (OSError, ValueError, TypeError):
                    continue
                reviewed_code = REVIEWED_BUILDER_MIGRATIONS.get(
                    key.builder_fingerprint, {}
                ).get(compatible_builder)
                if reviewed_code is not None and (
                    not isinstance(manifest, dict)
                    or manifest.get("codeFingerprint") != reviewed_code
                ):
                    continue
                valid, reason = _manifest_matches(
                    manifest,
                    compatible_key,
                    compatible_directory,
                    self.provider_id,
                    self.artifacts,
                    compatibility=True,
                )
                if valid:
                    return CacheLookup(
                        "HIT_COMPATIBLE",
                        "validated explicit compatibility manifest",
                        compatible_key,
                        compatible_directory,
                        manifest,
                    )
            directory = self._directory(key)
        if (
            not directory.exists()
            and key.input_fingerprint_mode == "raw-sha256"
            and self.root.is_dir()
            and not self.root.is_symlink()
        ):
            for candidate_directory in sorted(self.root.iterdir()):
                if (
                    candidate_directory.is_symlink()
                    or not candidate_directory.is_dir()
                    or candidate_directory.name.startswith(".")
                ):
                    continue
                manifest_path = candidate_directory / "manifest.json"
                try:
                    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
                except (OSError, ValueError, TypeError):
                    continue
                if (
                    not isinstance(manifest, dict)
                    or manifest.get("key") != candidate_directory.name
                    or manifest.get("rawGTFSsha256") != key.raw_sha256
                    or manifest.get("inputFingerprintMode") != "semantic"
                    or manifest.get("inputDependencyContract") != EXTERNAL_STATIC_OUTPUT_CONTRACT
                    or not _is_sha256(manifest.get("inputFingerprint"))
                    or type(manifest.get("inputFingerprintSchemaVersion")) is not int
                ):
                    continue
                manifest_builder = manifest.get("builderFingerprint")
                if manifest_builder != key.builder_fingerprint:
                    reviewed_builders = {
                        builder for _value, builder in key.compatibility_values
                    }
                    if not isinstance(manifest_builder, str) or manifest_builder not in reviewed_builders:
                        continue
                    reviewed_code = REVIEWED_BUILDER_MIGRATIONS.get(
                        key.builder_fingerprint, {}
                    ).get(manifest_builder)
                    if manifest.get("codeFingerprint") != reviewed_code:
                        continue
                compatible_key = replace(
                    key,
                    value=candidate_directory.name,
                    builder_fingerprint=str(manifest_builder),
                    semantic_fingerprint=str(manifest_builder),
                    input_fingerprint=str(manifest["inputFingerprint"]),
                    input_fingerprint_mode="semantic",
                    input_fingerprint_schema_version=manifest["inputFingerprintSchemaVersion"],
                )
                valid, reason = _manifest_matches(
                    manifest,
                    compatible_key,
                    candidate_directory,
                    self.provider_id,
                    self.artifacts,
                    compatibility=True,
                    raw_sha_compatibility=True,
                )
                if not valid:
                    continue
                if remove_invalid:
                    _seal_cache_manifest(manifest_path, manifest, candidate_directory)
                return CacheLookup(
                    "HIT_COMPATIBLE",
                    "reused same raw GTFS input from the previous cache key",
                    compatible_key,
                    candidate_directory,
                    manifest,
                )
        if allow_legacy and not directory.exists() and key.legacy_value:
            legacy_key = CacheKey(
                value=key.legacy_value,
                raw_sha256=key.raw_sha256,
                provider_config_fingerprint=key.legacy_provider_config_fingerprint,
                city_config_fingerprint=key.city_config_fingerprint,
                builder_fingerprint=key.legacy_builder_fingerprint,
                supplemental_inputs_fingerprint=key.supplemental_inputs_fingerprint,
                provider_id=key.provider_id,
                city_id=key.city_id,
                projection_fingerprint=key.projection_fingerprint,
                city_ids=key.city_ids,
                legacy_builder_fingerprint=key.legacy_builder_fingerprint,
                semantic_fingerprint=key.legacy_builder_fingerprint,
            )
            legacy_directory = self._directory(legacy_key)
            if legacy_directory.exists():
                directory = legacy_directory
                validation_key = legacy_key
                migration = True
        if not directory.exists():
            return CacheLookup("MISS", "cache key not found", key)
        manifest_path = directory / "manifest.json"
        try:
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        except (OSError, ValueError, TypeError):
            if remove_invalid:
                shutil.rmtree(directory, ignore_errors=True)
            return CacheLookup("INVALID", "manifest is unreadable", key)
        valid, reason = _manifest_matches(
            manifest,
            validation_key,
            directory,
            self.provider_id,
            self.artifacts,
            compatibility=migration,
        )
        if not valid:
            if remove_invalid:
                shutil.rmtree(directory, ignore_errors=True)
            return CacheLookup("INVALID", reason, key)
        if migration:
            reason = "validated legacy manifest after fingerprint boundary change"
        if remove_invalid:
            _seal_cache_manifest(manifest_path, manifest, directory)
        return CacheLookup("HIT", reason, validation_key, directory, manifest)

    def restore(self, lookup: CacheLookup, output: Path) -> CacheRestore:
        if lookup.status not in {"HIT", "HIT_COMPATIBLE"} or lookup.directory is None:
            raise ValueError("only a validated cache HIT can be restored")
        source_directory = lookup.directory
        package_stops: dict[str, list[dict[str, object]]] = {}
        lines_by_stop_id: dict[str, dict[str, dict[str, object]]] | None = None
        for name, relative_value in self.artifacts:
            source = source_directory / relative_value
            if name == "lineMembership":
                payload = json.loads(source.read_text(encoding="utf-8"))
                if (
                    not isinstance(payload, dict)
                    or payload.get("schemaVersion") not in {
                        CACHE_SCHEMA_VERSION,
                        *(
                            (LEGACY_CACHE_SCHEMA_VERSION,)
                            if isinstance(lookup.manifest, dict)
                            and lookup.manifest.get("cacheSchemaVersion")
                            == LEGACY_CACHE_SCHEMA_VERSION
                            else ()
                        ),
                    }
                ):
                    raise ValueError("cached line membership is invalid")
                value = payload.get("linesByStopID")
                if not isinstance(value, dict):
                    raise ValueError("cached line membership payload is invalid")
                for stop_id, route_lines in value.items():
                    if not isinstance(stop_id, str) or not isinstance(
                        route_lines, dict
                    ):
                        raise TypeError("cached line membership entry is invalid")
                    for route_id, line in route_lines.items():
                        if not isinstance(route_id, str) or not isinstance(line, dict):
                            raise TypeError("cached line membership route is invalid")
                        if not isinstance(line.get("routeID"), str):
                            raise TypeError(
                                "cached line membership route ID is invalid"
                            )
                        names = line.get("names")
                        if not isinstance(names, list) or not all(
                            isinstance(name, str) for name in names
                        ):
                            raise ValueError("cached line membership names are invalid")
                lines_by_stop_id = value
                continue
            destination = output / relative_value
            destination.parent.mkdir(parents=True, exist_ok=True)
            temporary = destination.with_name(f".{destination.name}.cache-tmp")
            try:
                try:
                    os.link(source, temporary)
                except OSError as error:
                    if error.errno != errno.EXDEV:
                        raise
                    shutil.copyfile(source, temporary)
                os.replace(temporary, destination)
            finally:
                temporary.unlink(missing_ok=True)
            if Path(relative_value).parts[0] == "stops":
                payload = json.loads(destination.read_text(encoding="utf-8"))
                if not isinstance(payload, list) or not all(
                    isinstance(item, dict) for item in payload
                ):
                    raise ValueError("cached stops payload is invalid")
                package_stops[Path(relative_value).stem] = payload
            elif Path(relative_value).parts[0] in {"routes", "trips"}:
                payload = json.loads(destination.read_text(encoding="utf-8"))
                if not isinstance(payload, dict) or not all(
                    isinstance(key, str) and isinstance(value, dict)
                    for key, value in payload.items()
                ):
                    raise ValueError(
                        f"cached {Path(relative_value).parts[0]} payload is invalid"
                    )
        if set(package_stops) != set(self.city_ids) or lines_by_stop_id is None:
            raise ValueError("cache restore is incomplete")
        return CacheRestore(
            package_stops[self.city_ids[0]],
            lines_by_stop_id,
            package_stops_by_city_id=package_stops,
        )

    def persist(
        self,
        key: CacheKey,
        output: Path,
        lines_by_stop_id: Mapping[str, Mapping[str, Mapping[str, object]]],
    ) -> None:
        expected_city_ids = key.city_ids or ((key.city_id,) if key.city_id else ())
        if tuple(expected_city_ids) != self.city_ids:
            raise ValueError("cache key city set does not match cache storage")
        self.root.mkdir(parents=True, exist_ok=True)
        final_directory = self._directory(key)
        temporary_directory = Path(
            tempfile.mkdtemp(prefix=f".{key.value}.tmp-", dir=self.root)
        )
        try:
            for _name, relative_value in self.artifacts:
                if _name == "lineMembership":
                    continue
                source = output / relative_value
                if not source.is_file():
                    raise ValueError(f"cacheable output is missing: {relative_value}")
                destination = temporary_directory / relative_value
                destination.parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(source, destination)

            line_path = temporary_directory / "line-membership.json"
            line_path.write_text(
                json.dumps(
                    {
                        "schemaVersion": CACHE_SCHEMA_VERSION,
                        "linesByStopID": lines_by_stop_id,
                    },
                    ensure_ascii=False,
                    sort_keys=True,
                    separators=(",", ":"),
                ),
                encoding="utf-8",
            )

            cached_outputs: list[dict[str, object]] = []
            for name, relative_value in self.artifacts:
                artifact = temporary_directory / relative_value
                artifact.chmod(0o444)
                digest, size = artifact_provenance(artifact)
                cached_outputs.append(
                    {
                        "name": name,
                        "path": relative_value,
                        "sha256": digest,
                        "size": size,
                        "fileIdentity": _cache_file_identity(artifact),
                    }
                )
            manifest = {
                "cacheSchemaVersion": CACHE_SCHEMA_VERSION,
                "cacheLayer": TRANSFORMED_CACHE_LAYER,
                "builderFamily": BUILDER_FAMILY,
                "providerID": self.provider_id,
                "key": key.value,
                "rawGTFSsha256": key.raw_sha256,
                "providerConfigFingerprint": key.provider_config_fingerprint,
                "cityConfigFingerprint": key.city_config_fingerprint,
                "builderFingerprint": key.builder_fingerprint,
                "inputFingerprintMode": key.input_fingerprint_mode,
                "inputFingerprintSchemaVersion": key.input_fingerprint_schema_version,
                "inputDependencyContract": EXTERNAL_STATIC_OUTPUT_CONTRACT,
                "inputFingerprint": key.input_fingerprint,
                "semanticSchemaVersion": SEMANTIC_FINGERPRINT_SCHEMA,
                "semanticFingerprint": key.semantic_fingerprint,
                "codeFingerprint": key.code_fingerprint,
                "projectionFingerprint": key.projection_fingerprint,
                "cityIDs": list(key.city_ids or self.city_ids),
                "supplementalInputsFingerprint": key.supplemental_inputs_fingerprint,
                "createdAt": _now(),
                "cachedOutputs": cached_outputs,
                "status": "complete",
                "complete": True,
            }
            manifest_path = temporary_directory / "manifest.json"
            manifest_path.write_text(
                json.dumps(manifest, ensure_ascii=False, indent=2) + "\n",
                encoding="utf-8",
            )
            manifest_path.chmod(0o444)
            published = False
            try:
                os.replace(temporary_directory, final_directory)
                published = True
            except OSError as error:
                # Another writer published the same validated key first.
                if (
                    error.errno not in {errno.EEXIST, errno.ENOTEMPTY}
                    or not final_directory.is_dir()
                ):
                    raise
            if published:
                temporary_directory = Path()
        finally:
            if temporary_directory != Path():
                shutil.rmtree(temporary_directory, ignore_errors=True)
