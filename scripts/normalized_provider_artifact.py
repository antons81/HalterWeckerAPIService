"""Persistent semantic normalized artifacts for selected external providers."""

from __future__ import annotations

import ast
import csv
import hashlib
import heapq
import json
import os
import shutil
import sqlite3
import tempfile
import time
import zipfile
from collections import Counter
from dataclasses import dataclass
from pathlib import Path
from typing import Iterator

try:
    from .artifact_provenance import canonical_content_provenance
except ImportError:
    from artifact_provenance import canonical_content_provenance

try:
    from .gtfs_csv import GTFSHeaderError, normalized_dict_reader
except ImportError:
    from gtfs_csv import GTFSHeaderError, normalized_dict_reader

try:
    from .provider_artifact_capabilities import PERSISTENT_NORMALIZED, provider_capability
except ImportError:
    from provider_artifact_capabilities import PERSISTENT_NORMALIZED, provider_capability


ISRAEL_PROVIDER_ID = "israel-mot"
FEATURE_GATE = "HALTEWECKER_PERSISTENT_NORMALIZED_PROVIDER_ARTIFACT"
STATIC_DEPARTURES_FEATURE_GATE = "HALTEWECKER_STATIC_DEPARTURES_NORMALIZED_PROVIDER_ARTIFACT"
CACHE_ROOT_ENV = "HALTEWECKER_NORMALIZED_PROVIDER_CACHE_ROOT"
ARTIFACT_SCHEMA_VERSION = 2
SEMANTIC_FINGERPRINT_SCHEMA_VERSION = 1
SEMANTIC_FINGERPRINT_CHUNK_ROWS = 100_000

# These names include reviewed standard GTFS tables and provider-specific
# extensions. Unrecognized members are retained as provider dependencies and
# make changed-input classification fail closed.
GTFS_TABLE_DOMAINS = {
    "agency.txt": "structure",
    "attributions.txt": "metadata",
    "areas.txt": "structure",
    "booking_rules.txt": "providerSpecific",
    "booking_types.txt": "providerSpecific",
    "calendar.txt": "calendar",
    "calendar_dates.txt": "calendar",
    "fare_attributes.txt": "providerSpecific",
    "fare_leg_rules.txt": "providerSpecific",
    "fare_media.txt": "providerSpecific",
    "fare_products.txt": "providerSpecific",
    "fare_rules.txt": "providerSpecific",
    "fare_transfer_rules.txt": "providerSpecific",
    "feed_info.txt": "metadata",
    "frequencies.txt": "schedule",
    "levels.txt": "structure",
    "location_group_stops.txt": "structure",
    "location_groups.txt": "structure",
    "network.txt": "structure",
    "pathways.txt": "structure",
    "route_networks.txt": "structure",
    "routes.txt": "structure",
    "shapes.txt": "geometry",
    "stop_areas.txt": "structure",
    "stop_attributes.txt": "structure",
    "stop_extensions.txt": "structure",
    "stop_times.txt": "schedule",
    "stops.txt": "structure",
    "timepoint_times.txt": "providerSpecific",
    "timepoints.txt": "providerSpecific",
    "timeframes.txt": "providerSpecific",
    "transfers.txt": "structure",
    "translations.txt": "metadata",
    "trips.txt": "structure",
}

GTFS_KNOWN_COLUMNS = {
    "agency.txt": {"agency_id", "agency_name", "agency_url", "agency_timezone", "agency_lang",
                    "agency_phone", "agency_fare_url", "agency_email"},
    "attributions.txt": {"attribution_id", "agency_id", "route_id", "trip_id", "organization_name",
                         "is_producer", "is_operator", "is_authority", "attribution_url",
                         "attribution_email", "attribution_phone"},
    "calendar.txt": {"service_id", "monday", "tuesday", "wednesday", "thursday", "friday",
                      "saturday", "sunday", "start_date", "end_date"},
    "calendar_dates.txt": {"service_id", "date", "exception_type"},
    "feed_info.txt": {"feed_publisher_name", "feed_publisher_url", "feed_lang", "default_lang",
                       "feed_start_date", "feed_end_date", "feed_version", "feed_contact_email",
                       "feed_contact_url"},
    "frequencies.txt": {"trip_id", "start_time", "end_time", "headway_secs", "exact_times"},
    "levels.txt": {"level_id", "level_index", "level_name"},
    "pathways.txt": {"pathway_id", "from_stop_id", "to_stop_id", "pathway_mode", "is_bidirectional",
                      "length", "traversal_time", "stair_count", "max_slope", "min_width",
                      "signposted_as", "reverse_signposted_as", "reversed_signposted_as"},
    "routes.txt": {"route_id", "agency_id", "route_short_name", "route_long_name", "route_desc",
                    "route_type", "route_url", "route_color", "route_text_color", "route_sort_order",
                    "continuous_pickup", "continuous_drop_off", "network_id"},
    "shapes.txt": {"shape_id", "shape_pt_lat", "shape_pt_lon", "shape_pt_sequence", "shape_dist_traveled"},
    "stop_times.txt": {"trip_id", "arrival_time", "departure_time", "stop_id", "stop_sequence",
                        "stop_headsign", "pickup_type", "drop_off_type", "continuous_pickup",
                        "continuous_drop_off", "shape_dist_traveled", "timepoint", "start_pickup_drop_off_window",
                        "end_pickup_drop_off_window", "pickup_booking_rule_id", "drop_off_booking_rule_id"},
    "stops.txt": {"stop_id", "stop_code", "stop_name", "tts_stop_name", "stop_desc", "stop_lat",
                   "stop_lon", "zone_id", "stop_url", "location_type", "parent_station",
                   "stop_timezone", "wheelchair_boarding", "level_id", "platform_code"},
    "transfers.txt": {"from_stop_id", "to_stop_id", "from_route_id", "to_route_id", "from_trip_id",
                       "to_trip_id", "transfer_type", "min_transfer_time"},
    "timepoint_times.txt": {"trip_id", "arrival_time", "departure_time", "stop_id", "stop_sequence",
                             "stop_headsign", "pickup_type", "drop_off_type", "shape_dist_traveled",
                             "timepoint"},
    "timepoints.txt": {"stop_id", "stop_code", "stop_name", "stop_desc", "stop_lat", "stop_lon",
                       "zone_id", "stop_url"},
    "trips.txt": {"route_id", "service_id", "trip_id", "trip_headsign", "trip_short_name",
                  "direction_id", "block_id", "shape_id", "wheelchair_accessible", "bikes_allowed",
                  "cars_allowed", "exceptional"},
}

GTFS_DOMAIN_COLUMNS = {
    "agency.txt": {
        "structure": {"agency_id"},
        "metadata": GTFS_KNOWN_COLUMNS["agency.txt"] - {"agency_id"},
    },
    "routes.txt": {
        "structure": {"route_id", "agency_id", "route_type", "network_id"},
        "metadata": GTFS_KNOWN_COLUMNS["routes.txt"] - {"route_id", "agency_id", "route_type", "network_id"},
    },
    "stops.txt": {
        "structure": {"stop_id", "stop_lat", "stop_lon", "zone_id", "location_type",
                      "parent_station", "stop_timezone", "wheelchair_boarding", "level_id"},
        "metadata": GTFS_KNOWN_COLUMNS["stops.txt"] - {
            "stop_id", "stop_lat", "stop_lon", "zone_id", "location_type", "parent_station",
            "stop_timezone", "wheelchair_boarding", "level_id",
        },
    },
    "trips.txt": {
        "structure": {"route_id", "service_id", "trip_id", "direction_id", "block_id", "shape_id"},
        "metadata": GTFS_KNOWN_COLUMNS["trips.txt"] - {
            "route_id", "service_id", "trip_id", "direction_id", "block_id", "shape_id",
        },
    },
}

SEMANTIC_GROUPS = ("structure", "schedule", "calendar", "geometry", "metadata", "providerSpecific")

NORMALIZED_FILES = (
    "agency.txt",
    "stops.txt",
    "routes.txt",
    "trips.txt",
    "stop_times.txt",
    "calendar.txt",
    "calendar_dates.txt",
    "transfers.txt",
    "pathways.txt",
)

REQUIRED_TABLES = (
    "agencies",
    "routes",
    "stops",
    "trips",
    "stop_times",
    "calendar",
    "calendar_dates",
    "transfers",
    "pathways",
    "source_metadata",
)

REQUIRED_INDEXES = (
    "stop_times_trip_sequence",
    "stop_times_stop_trip",
    "trips_service",
)

NORMALIZED_SCHEMA_COLUMNS = {
    "agencies": ("agency_id", "agency_name"),
    "routes": (
        "route_id", "route_short_name", "route_long_name", "route_type",
        "agency_id", "agency_name",
    ),
    "stops": (
        "stop_id", "stop_name", "stop_lat", "stop_lon", "stop_code",
        "parent_station", "location_type", "platform_code", "stop_desc",
        "platform_display", "floor_display",
    ),
    "trips": ("trip_id", "route_id", "service_id", "trip_headsign", "direction_id"),
    "stop_times": (
        "trip_id", "stop_id", "arrival_time", "departure_time",
        "arrival_seconds", "departure_seconds", "stop_sequence",
    ),
    "calendar": (
        "service_id", "start_date", "end_date", "monday", "tuesday",
        "wednesday", "thursday", "friday", "saturday", "sunday",
    ),
    "calendar_dates": ("service_id", "service_date", "exception_type"),
    "transfers": (
        "from_stop_id", "to_stop_id", "from_trip_id", "to_trip_id",
        "from_route_id", "to_route_id", "transfer_type", "min_transfer_time",
    ),
    "pathways": ("payload",),
    "source_metadata": ("filename", "columns_json"),
}

# Only code that can change the normalized representation belongs here. External
# projection, departure, line, logging, and cache-retention code is deliberately
# excluded from this fingerprint.
BUILDER_SYMBOLS = {
    "scripts/external_staging.py": (
        "legacy_int_or_none",
        "SOURCE_FILENAMES",
        "SOURCE_COLUMNS",
        "_serialize_source_row",
        "_deserialize_source_row",
        "NormalizedProviderContext.__init__",
        "NormalizedProviderContext._populate",
    ),
    "scripts/gtfs_csv.py": (
        "_skip_leading_blank_lines",
        "_normalized_fieldnames",
        "NormalizedGTFSReader",
        "normalized_dict_reader",
    ),
    "scripts/gtfs_stop_metadata.py": ("display_stop_metadata",),
    "scripts/build_german_departure_index.py": ("parse_gtfs_time",),
    "scripts/normalized_provider_artifact.py": (
        "_canonical_row_payload",
        "_semantic_fingerprint_for_file",
        "_semantic_manifest",
        "_normalized_schema_fingerprint",
        "_semantic_key",
        "builder_fingerprint",
    ),
}


class NormalizedArtifactError(ValueError):
    """Raised when a persistent normalized artifact cannot be trusted."""


@dataclass(frozen=True)
class SemanticManifest:
    file_fingerprints: dict[str, str]
    row_counts: dict[str, int]
    file_columns: dict[str, list[str]]


@dataclass(frozen=True)
class NormalizedArtifactUse:
    status: str
    reason: str
    semantic_key: str
    artifact_directory: Path
    database_path: Path
    manifest: dict[str, object]
    duration_seconds: float
    resolution_status: str = "HIT_EXACT"


def feature_enabled(environ: dict[str, str] | None = None) -> bool:
    values = environ if environ is not None else os.environ
    return values.get(FEATURE_GATE, "0").strip() == "1"


def static_departures_feature_enabled(environ: dict[str, str] | None = None) -> bool:
    values = environ if environ is not None else os.environ
    return values.get(STATIC_DEPARTURES_FEATURE_GATE, "0").strip() == "1"


def provider_enabled(provider_id: str, repository_root: Path) -> bool:
    return provider_capability(repository_root, provider_id, PERSISTENT_NORMALIZED)


def default_cache_root(
    *,
    gtfs_cache_root: Path | None,
    environ: dict[str, str] | None = None,
) -> Path:
    values = environ if environ is not None else os.environ
    configured = values.get(CACHE_ROOT_ENV, "").strip()
    if configured:
        return Path(configured)
    if gtfs_cache_root is not None:
        return gtfs_cache_root.parent / "normalized-providers"
    gtfs_cache = values.get("GTFS_CACHE_ROOT", "").strip()
    if gtfs_cache:
        return Path(gtfs_cache).parent / "normalized-providers"
    return Path("cache") / "normalized-providers"


def _canonical_row_payload(row: dict[object, object], columns: tuple[str, ...]) -> bytes:
    values: list[object] = []
    for column in columns:
        if column == "__extra__":
            value = row.get(None, [])
        else:
            value = row.get(column, "")
        if value is None:
            value = ""
        values.append(value)
    return json.dumps(
        {"columns": columns, "values": values},
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")


def _iter_binary_digests(path: Path) -> Iterator[bytes]:
    with path.open("rb") as stream:
        while True:
            value = stream.read(32)
            if not value:
                return
            if len(value) != 32:
                raise NormalizedArtifactError(f"Truncated semantic digest chunk: {path}")
            yield value


def _semantic_fingerprint_for_file(
    archive,
    filename: str,
    temporary_root: Path,
    *,
    chunk_size: int = 100_000,
) -> tuple[str, int, list[str]]:
    """Hash a CSV row multiset in deterministic order without retaining all rows."""
    if filename not in set(archive.namelist()):
        payload = json.dumps(
            {"filename": filename, "columns": [], "rowCount": 0},
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
        return hashlib.sha256(payload).hexdigest(), 0, []

    chunks: list[Path] = []
    row_buffer: list[bytes] = []
    row_count = 0
    columns: tuple[str, ...] = ()
    with archive.open(filename) as raw:
        reader = normalized_dict_reader(
            (line.decode("utf-8-sig") for line in raw)
        )
        columns = tuple(sorted(tuple(reader.fieldnames or ()) + ("__extra__",)))
        for row in reader:
            row_buffer.append(hashlib.sha256(_canonical_row_payload(row, columns)).digest())
            row_count += 1
            if len(row_buffer) >= chunk_size:
                chunk_path = temporary_root / f"{filename.replace('/', '_')}.{len(chunks)}.bin"
                row_buffer.sort()
                with chunk_path.open("wb") as chunk:
                    for digest in row_buffer:
                        chunk.write(digest)
                chunks.append(chunk_path)
                row_buffer = []

    if row_buffer:
        chunk_path = temporary_root / f"{filename.replace('/', '_')}.{len(chunks)}.bin"
        row_buffer.sort()
        with chunk_path.open("wb") as chunk:
            for digest in row_buffer:
                chunk.write(digest)
        chunks.append(chunk_path)

    digest = hashlib.sha256()
    digest.update(filename.encode("utf-8"))
    digest.update(b"\0")
    digest.update(json.dumps(columns, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))
    digest.update(b"\0")
    digest.update(str(row_count).encode("ascii"))
    digest.update(b"\0")
    for row_digest in heapq.merge(*(_iter_binary_digests(path) for path in chunks)):
        digest.update(row_digest)
    for chunk in chunks:
        chunk.unlink(missing_ok=True)
    return digest.hexdigest(), row_count, list(columns)


def _semantic_manifest(archive) -> SemanticManifest:
    with tempfile.TemporaryDirectory(prefix="haltewecker-semantic-fingerprint-") as temporary:
        temporary_root = Path(temporary)
        fingerprints: dict[str, str] = {}
        row_counts: dict[str, int] = {}
        file_columns: dict[str, list[str]] = {}
        for filename in NORMALIZED_FILES:
            fingerprint, row_count, columns = _semantic_fingerprint_for_file(
                archive,
                filename,
                temporary_root,
            )
            fingerprints[filename] = fingerprint
            row_counts[filename] = row_count
            file_columns[filename] = columns
    return SemanticManifest(fingerprints, row_counts, file_columns)


class SemanticFingerprintError(ValueError):
    """Raised when input files cannot be fingerprinted deterministically."""


def unverified_semantic_fingerprints(
    raw_sha256: str | None,
    provider_dependencies: dict[str, str],
    reason: str,
) -> dict[str, object]:
    dependency_fingerprint, _ = canonical_content_provenance(
        provider_dependencies, identity="semantic-provider-dependencies",
    )
    empty = hashlib.sha256(b"[]").hexdigest()
    return {
        "schemaVersion": SEMANTIC_FINGERPRINT_SCHEMA_VERSION,
        "status": "unverified",
        "rawZipSHA256": raw_sha256,
        "providerDependenciesFingerprint": dependency_fingerprint,
        "components": {},
        "unsupportedDependencies": [{"name": "source", "reason": reason}],
        **{f"{group}Fingerprint": empty for group in SEMANTIC_GROUPS},
    }


def _update_raw_stream(stream, digest, *, line_mode: bool, metrics: dict[str, int]):
    if line_mode:
        first = True
        while True:
            chunk = stream.readline()
            if not chunk:
                return
            digest.update(chunk)
            metrics["bytesRead"] += len(chunk)
            encoding = "utf-8-sig" if first else "utf-8"
            first = False
            yield chunk.decode(encoding)
    else:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
            metrics["bytesRead"] += len(chunk)


def _write_fingerprint_chunk(
    *,
    path: Path,
    values: list[bytes],
    metrics: dict[str, int],
    maximum_temporary_bytes: int | None = None,
) -> None:
    if not values:
        return
    requested_bytes = len(values) * 32
    if (maximum_temporary_bytes is not None
            and metrics["temporaryBytes"] + requested_bytes > maximum_temporary_bytes):
        raise SemanticFingerprintError("semantic fingerprint temporary-disk budget exceeded")
    values.sort()
    with path.open("wb") as chunk:
        for value in values:
            chunk.write(value)
    size = path.stat().st_size
    metrics["temporaryBytes"] += size
    metrics["peakTemporaryBytes"] = max(
        metrics["peakTemporaryBytes"], metrics["temporaryBytes"]
    )


def _finish_multiset_fingerprint(
    *,
    filename: str,
    columns: list[str],
    row_count: int,
    chunks: list[Path],
    metrics: dict[str, int],
) -> str:
    digest = hashlib.sha256()
    digest.update(json.dumps(
        {"schemaVersion": SEMANTIC_FINGERPRINT_SCHEMA_VERSION,
         "filename": filename, "columns": columns, "rowCount": row_count},
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8"))
    for row_digest in heapq.merge(*(_iter_binary_digests(path) for path in chunks)):
        digest.update(row_digest)
    for chunk in chunks:
        size = chunk.stat().st_size
        chunk.unlink(missing_ok=True)
        metrics["temporaryBytes"] -= size
    return digest.hexdigest()


def _fingerprint_csv_member(
    *,
    filename: str,
    stream,
    temporary_root: Path,
    metrics: dict[str, int],
    maximum_temporary_bytes: int | None = None,
) -> dict[str, object]:
    raw_digest = hashlib.sha256()
    raw_size = 0
    projections: dict[str, list[str]] = {}
    chunks: dict[tuple[str, ...], list[Path]] = {}
    buffers: dict[tuple[str, ...], list[bytes]] = {}
    counts: dict[tuple[str, ...], int] = {}
    full_columns: list[str] = []
    malformed = False
    name = Path(filename).name
    table_domain = GTFS_TABLE_DOMAINS.get(name)
    try:
        lines = _update_raw_stream(
            stream, raw_digest, line_mode=True, metrics=metrics
        )
        reader = normalized_dict_reader(lines)
        full_columns = sorted(tuple(reader.fieldnames or ()))
        if table_domain is None:
            projections["providerSpecific"] = full_columns
        elif name in GTFS_DOMAIN_COLUMNS:
            for domain, configured_columns in GTFS_DOMAIN_COLUMNS[name].items():
                projections[domain] = sorted(set(full_columns) & configured_columns)
        else:
            known_columns = GTFS_KNOWN_COLUMNS.get(name)
            if known_columns is None:
                projections[table_domain] = full_columns
            else:
                projections[table_domain] = sorted(set(full_columns) & known_columns)
        known_columns = GTFS_KNOWN_COLUMNS.get(name)
        extra_columns = sorted(
            set(full_columns) - known_columns
        ) if known_columns is not None else []
        if extra_columns:
            projections["providerSpecific"] = [*extra_columns, "__extra__"]
        elif table_domain is None or known_columns is None:
            projections["providerSpecific"] = [
                *projections.get("providerSpecific", []), "__extra__",
            ]
        projections["__full__"] = [*full_columns, "__extra__"]
        for columns in {tuple(value) for value in projections.values()}:
            chunks[columns] = []
            buffers[columns] = []
            counts[columns] = 0
        safe_name = hashlib.sha256(filename.encode("utf-8")).hexdigest()[:20]
        for row in reader:
            metrics["rowsProcessed"] += 1
            for columns in buffers:
                buffers[columns].append(
                    hashlib.sha256(_canonical_row_payload(row, columns)).digest()
                )
                counts[columns] += 1
                if len(buffers[columns]) >= SEMANTIC_FINGERPRINT_CHUNK_ROWS:
                    projection_hash = hashlib.sha256(repr(columns).encode()).hexdigest()[:8]
                    chunk_path = temporary_root / (
                        f"{safe_name}.{projection_hash}.{len(chunks[columns])}.bin"
                    )
                    _write_fingerprint_chunk(
                        path=chunk_path, values=buffers[columns], metrics=metrics,
                        maximum_temporary_bytes=maximum_temporary_bytes,
                    )
                    chunks[columns].append(chunk_path)
                    buffers[columns] = []
    except SemanticFingerprintError:
        raise
    except (csv.Error, GTFSHeaderError, UnicodeDecodeError, TypeError, ValueError):
        malformed = True
        # Drain the member after a parse error so its raw digest and ZIP CRC are
        # still complete. The file remains an unclassified dependency.
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            raw_digest.update(chunk)
            raw_size += len(chunk)
            metrics["bytesRead"] += len(chunk)
    if malformed:
        for chunks_for_projection in chunks.values():
            for chunk_path in chunks_for_projection:
                size = chunk_path.stat().st_size
                chunk_path.unlink(missing_ok=True)
                metrics["temporaryBytes"] -= size
        return {
            "name": filename,
            "kind": "unclassified",
            "rawSHA256": raw_digest.hexdigest(),
            "semanticSHA256": None,
            "rowCount": None,
            "columns": full_columns,
            "domainFingerprints": {"providerSpecific": raw_digest.hexdigest()},
            "unsupportedReason": "malformed-csv",
        }

    fingerprints_by_columns: dict[tuple[str, ...], str] = {}
    for columns in buffers:
        if buffers[columns]:
            safe_name = hashlib.sha256(filename.encode("utf-8")).hexdigest()[:20]
            projection_hash = hashlib.sha256(repr(columns).encode()).hexdigest()[:8]
            chunk_path = temporary_root / (
                f"{safe_name}.{projection_hash}.{len(chunks[columns])}.bin"
            )
            _write_fingerprint_chunk(
                path=chunk_path, values=buffers[columns], metrics=metrics,
                maximum_temporary_bytes=maximum_temporary_bytes,
            )
            chunks[columns].append(chunk_path)
        fingerprints_by_columns[columns] = _finish_multiset_fingerprint(
            filename=filename,
            columns=list(columns),
            row_count=counts[columns],
            chunks=chunks[columns],
            metrics=metrics,
        )
    fingerprints = {
        projection: fingerprints_by_columns[tuple(columns)]
        for projection, columns in projections.items()
    }
    domain_fingerprints = {
        domain: fingerprints[domain]
        for domain in projections
        if domain != "__full__"
    }
    return {
        "name": filename,
        "kind": "gtfs-table" if table_domain is not None else "unclassified",
        "rawSHA256": raw_digest.hexdigest(),
        "semanticSHA256": fingerprints["__full__"],
        "rowCount": counts[tuple(projections["__full__"])],
        "columns": full_columns,
        "domainFingerprints": domain_fingerprints,
        **({"unsupportedColumns": extra_columns} if extra_columns else {}),
        **({"unsupportedReason": "unrecognized-gtfs-member"} if table_domain is None else {}),
        **({"unsupportedReason": "no-reviewed-column-contract"}
           if table_domain is not None and known_columns is None else {}),
        **({"unsupportedReason": "unreviewed-columns"} if extra_columns else {}),
    }


def _fingerprint_raw_member(
    *, filename: str, stream, metrics: dict[str, int]
) -> dict[str, object]:
    digest = hashlib.sha256()
    for _ in _update_raw_stream(stream, digest, line_mode=False, metrics=metrics):
        pass
    value = digest.hexdigest()
    return {
        "name": filename,
        "kind": "unclassified",
        "rawSHA256": value,
        "semanticSHA256": None,
        "rowCount": None,
        "columns": [],
        "domainFingerprints": {"providerSpecific": value},
        "unsupportedReason": "unrecognized-gtfs-member",
    }


def _fingerprint_members(
    members: list[tuple[str, object, int]],
    *,
    raw_field: str,
    raw_sha256: str,
    temporary_root: Path,
    metrics: dict[str, int],
    maximum_temporary_bytes: int | None = None,
) -> dict[str, object]:
    temporary_root.mkdir(parents=True, exist_ok=True)
    names = [name for name, _, _ in members]
    duplicate_names = sorted(name for name, count in Counter(names).items() if count > 1)
    file_records: list[dict[str, object]] = []
    for filename, opener, declared_size in members:
        try:
            with opener() as stream:
                if filename.lower().endswith(".txt"):
                    record = _fingerprint_csv_member(
                        filename=filename, stream=stream,
                        temporary_root=temporary_root, metrics=metrics,
                        maximum_temporary_bytes=maximum_temporary_bytes,
                    )
                else:
                    record = _fingerprint_raw_member(
                        filename=filename, stream=stream, metrics=metrics,
                    )
        except (OSError, EOFError, zipfile.BadZipFile, RuntimeError) as error:
            raise SemanticFingerprintError(
                f"cannot read GTFS member {filename}: {type(error).__name__}"
            ) from error
        record["size"] = declared_size
        file_records.append(record)

    file_records.sort(key=lambda item: (str(item["name"]), str(item["rawSHA256"])))
    groups: dict[str, list[dict[str, str]]] = {name: [] for name in SEMANTIC_GROUPS}
    unsupported: list[dict[str, str]] = []
    for record in file_records:
        member_name = str(record["name"])
        member_path = Path(member_name)
        basename = member_path.name
        is_root_table = member_path.as_posix() == basename
        domains = record.get("domainFingerprints", {})
        if not is_root_table and basename in GTFS_TABLE_DOMAINS:
            unsupported.append({"name": member_name, "reason": "nested-gtfs-table"})
            groups["providerSpecific"].append({
                "name": member_name, "sha256": str(record["rawSHA256"]),
            })
            continue
        for domain, value in domains.items():
            if domain not in groups:
                unsupported.append({"name": member_name, "reason": "unknown-domain"})
                continue
            groups[domain].append({"name": member_name, "sha256": str(value)})
        reason = record.get("unsupportedReason")
        if reason:
            unsupported.append({"name": member_name, "reason": str(reason)})
    if duplicate_names:
        unsupported.extend({"name": name, "reason": "duplicate-zip-member"} for name in duplicate_names)

    def hash_payload(payload: object) -> str:
        return hashlib.sha256(json.dumps(
            payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")
        ).encode("utf-8")).hexdigest()

    domain_fingerprints = {
        domain: hash_payload(sorted(items, key=lambda item: (item["name"], item["sha256"])))
        for domain, items in groups.items()
    }
    content_fingerprint = hash_payload([
        {"name": item["name"], "size": item["size"], "rawSHA256": item["rawSHA256"]}
        for item in file_records
    ])
    result = {
        "schemaVersion": SEMANTIC_FINGERPRINT_SCHEMA_VERSION,
        "status": "unverified" if unsupported else "verified",
        raw_field: raw_sha256,
        "memberSetFingerprint": hash_payload(sorted(names)),
        "contentFingerprint": content_fingerprint,
        **{f"{domain}Fingerprint": value for domain, value in domain_fingerprints.items()},
        "files": file_records,
        "unsupportedDependencies": sorted(unsupported, key=lambda item: (item["name"], item["reason"])),
    }
    metrics["fileCount"] += len(file_records)
    return result


def fingerprint_gtfs_archive(
    archive,
    *,
    raw_zip_sha256: str,
    temporary_root: Path | None = None,
    metrics: dict[str, int] | None = None,
    maximum_temporary_bytes: int | None = None,
) -> dict[str, object]:
    """Fingerprint every ZIP member while keeping row order and ZIP metadata out of semantics."""
    measured = metrics if metrics is not None else {
        "bytesRead": 0, "rowsProcessed": 0, "fileCount": 0,
        "temporaryBytes": 0, "peakTemporaryBytes": 0,
    }
    members = [
        (info.filename, lambda info=info: archive.open(info), info.file_size)
        for info in archive.infolist() if not info.is_dir()
    ]
    if temporary_root is not None:
        return _fingerprint_members(
            members, raw_field="rawZipSHA256", raw_sha256=raw_zip_sha256,
            temporary_root=temporary_root, metrics=measured,
            maximum_temporary_bytes=maximum_temporary_bytes,
        )
    with tempfile.TemporaryDirectory(prefix="haltewecker-gtfs-semantic-") as temporary:
        return _fingerprint_members(
            members, raw_field="rawZipSHA256", raw_sha256=raw_zip_sha256,
            temporary_root=Path(temporary), metrics=measured,
            maximum_temporary_bytes=maximum_temporary_bytes,
        )


def fingerprint_gtfs_directory(
    directory: Path,
    *,
    raw_artifact_sha256: str,
    temporary_root: Path | None = None,
    metrics: dict[str, int] | None = None,
    maximum_temporary_bytes: int | None = None,
) -> dict[str, object]:
    """Fingerprint a directory-backed GTFS source such as the Ireland snapshot."""
    measured = metrics if metrics is not None else {
        "bytesRead": 0, "rowsProcessed": 0, "fileCount": 0,
        "temporaryBytes": 0, "peakTemporaryBytes": 0,
    }
    members: list[tuple[str, object, int]] = []
    unsupported_paths: list[str] = []
    for current, dirs, filenames in os.walk(directory, followlinks=False):
        current_path = Path(current)
        for name in list(dirs):
            path = current_path / name
            if path.is_symlink():
                unsupported_paths.append(path.relative_to(directory).as_posix())
                dirs.remove(name)
        for name in filenames:
            path = current_path / name
            if path.is_symlink() or not path.is_file():
                unsupported_paths.append(path.relative_to(directory).as_posix())
                continue
            relative = path.relative_to(directory).as_posix()
            members.append((relative, lambda path=path: path.open("rb"), path.stat().st_size))
    members.sort(key=lambda item: item[0])
    if temporary_root is not None:
        result = _fingerprint_members(
            members, raw_field="rawArtifactSHA256", raw_sha256=raw_artifact_sha256,
            temporary_root=temporary_root, metrics=measured,
            maximum_temporary_bytes=maximum_temporary_bytes,
        )
    else:
        with tempfile.TemporaryDirectory(prefix="haltewecker-gtfs-semantic-") as temporary:
            result = _fingerprint_members(
                members, raw_field="rawArtifactSHA256", raw_sha256=raw_artifact_sha256,
                temporary_root=Path(temporary), metrics=measured,
                maximum_temporary_bytes=maximum_temporary_bytes,
            )
    if unsupported_paths:
        result["status"] = "unverified"
        result["unsupportedDependencies"] = sorted(
            [*result["unsupportedDependencies"],
             *({"name": name, "reason": "unsupported-filesystem-entry"} for name in unsupported_paths)],
            key=lambda item: (item["name"], item["reason"]),
        )
    return result


def classify_semantic_change(
    previous: object,
    current: object,
    *,
    dependencies_unchanged: bool,
) -> dict[str, object]:
    """Classify an input delta without granting permission to reuse or update it."""
    if not isinstance(previous, dict) or not isinstance(current, dict):
        return {"classification": "UNVERIFIED", "changedGroups": [],
                "reason": "semantic evidence is missing"}
    if (previous.get("schemaVersion") != SEMANTIC_FINGERPRINT_SCHEMA_VERSION
            or current.get("schemaVersion") != SEMANTIC_FINGERPRINT_SCHEMA_VERSION
            or previous.get("status") != "verified" or current.get("status") != "verified"):
        return {"classification": "UNVERIFIED", "changedGroups": [],
                "reason": "semantic evidence is absent, unsupported, or uses another schema"}
    if not dependencies_unchanged:
        return {"classification": "UNVERIFIED", "changedGroups": ["providerDependencies"],
                "reason": "provider configuration or generator/importer dependencies changed"}
    groups = ("structure", "schedule", "calendar", "geometry", "metadata", "providerSpecific")
    changed = [
        group for group in groups
        if previous.get(f"{group}Fingerprint") != current.get(f"{group}Fingerprint")
    ]
    if "providerSpecific" in changed:
        return {"classification": "UNVERIFIED", "changedGroups": changed,
                "reason": "provider-specific or unrecognized input dependency changed"}
    if not changed:
        raw_changed = (
            previous.get("rawArchiveFingerprint", previous.get("rawZipSHA256"))
            != current.get("rawArchiveFingerprint", current.get("rawZipSHA256"))
        )
        content_same = previous.get("contentFingerprint") == current.get("contentFingerprint")
        return {
            "classification": "ZIP_REPACK_ONLY" if raw_changed and content_same else "SEMANTICALLY_UNCHANGED",
            "changedGroups": [],
            "reason": "ZIP envelope changed while member bytes stayed identical" if raw_changed and content_same
                      else "all supported semantic fingerprints match",
        }
    if "structure" in changed or "geometry" in changed:
        classification = "STRUCTURE_CHANGED"
    elif "schedule" in changed:
        classification = "SCHEDULE_CHANGED"
    elif changed == ["calendar"]:
        classification = "CALENDAR_ONLY"
    elif changed == ["metadata"]:
        classification = "METADATA_ONLY"
    else:
        classification = "UNVERIFIED"
    return {"classification": classification, "changedGroups": changed,
            "reason": "semantic fingerprints changed in supported input groups"}


def classify_source_presence(previous_present: bool, current_present: bool) -> dict[str, object]:
    if previous_present == current_present:
        return {"classification": "UNVERIFIED", "changedGroups": [],
                "reason": "source presence did not change; compare semantic evidence"}
    return {"classification": "SOURCE_ADDED_OR_REMOVED", "changedGroups": ["sourceInventory"],
            "reason": "source inventory membership changed"}


def combine_semantic_fingerprints(
    primary: dict[str, object],
    components: dict[str, dict[str, object]],
    *,
    provider_dependencies_fingerprint: str,
) -> dict[str, object]:
    """Seal a composed source from its main artifact and every input component."""
    result = dict(primary)
    result["providerDependenciesFingerprint"] = provider_dependencies_fingerprint
    result["components"] = components
    if components:
        result["status"] = (
            "verified"
            if result.get("status") == "verified"
            and all(item.get("status") == "verified" for item in components.values())
            else "unverified"
        )
        component_ids = sorted(components)
        for group in SEMANTIC_GROUPS:
            result[f"{group}Fingerprint"] = hashlib.sha256(json.dumps(
                {
                    "archive": result.get(f"{group}Fingerprint"),
                    "components": {
                        component_id: components[component_id].get(f"{group}Fingerprint")
                        for component_id in component_ids
                    },
                },
                ensure_ascii=False,
                sort_keys=True,
                separators=(",", ":"),
            ).encode("utf-8")).hexdigest()
        result["contentFingerprint"] = hashlib.sha256(json.dumps(
            {
                "archive": result.get("contentFingerprint"),
                "components": {
                    component_id: components[component_id].get("contentFingerprint")
                    for component_id in component_ids
                },
            },
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")).hexdigest()
        raw_inputs = {
            "archive": result.get("rawZipSHA256") or result.get("rawArtifactSHA256"),
            "components": {
                component_id: components[component_id].get("rawZipSHA256")
                or components[component_id].get("rawArtifactSHA256")
                for component_id in component_ids
            },
        }
        result["rawArchiveFingerprint"] = hashlib.sha256(json.dumps(
            raw_inputs, sort_keys=True, separators=(",", ":")
        ).encode("utf-8")).hexdigest()
    else:
        result["rawArchiveFingerprint"] = (
            result.get("rawZipSHA256") or result.get("rawArtifactSHA256")
        )
    return result


def _ast_symbol_payload(path: Path, names: tuple[str, ...]) -> list[dict[str, object]]:
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    top_level_nodes: dict[str, ast.AST] = {}
    for node in tree.body:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            top_level_nodes[node.name] = node
        elif isinstance(node, (ast.Assign, ast.AnnAssign)):
            targets = node.targets if isinstance(node, ast.Assign) else (node.target,)
            for target in targets:
                if isinstance(target, ast.Name):
                    top_level_nodes[target.id] = node
    nodes: dict[str, ast.AST] = {}
    for name in names:
        if "." not in name:
            node = top_level_nodes.get(name)
            if node is not None:
                nodes[name] = node
            continue
        class_name, method_name = name.split(".", 1)
        class_node = top_level_nodes.get(class_name)
        if not isinstance(class_node, ast.ClassDef):
            continue
        method = next(
            (
                node
                for node in class_node.body
                if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
                and node.name == method_name
            ),
            None,
        )
        if method is not None:
            nodes[name] = method
    missing = [name for name in names if name not in nodes]
    if missing:
        raise NormalizedArtifactError(
            f"Missing normalized builder symbols in {path}: {', '.join(missing)}"
        )
    return [
        {
            "name": name,
            "ast": ast.dump(nodes[name], annotate_fields=True, include_attributes=False),
        }
        for name in names
    ]


def builder_fingerprint(repository_root: Path) -> str:
    payload: list[dict[str, object]] = []
    for relative, names in sorted(BUILDER_SYMBOLS.items()):
        path = repository_root / relative
        if not path.is_file():
            raise NormalizedArtifactError(f"Missing normalized builder input: {relative}")
        payload.append(
            {
                "path": relative,
                "symbols": _ast_symbol_payload(path, names),
            }
        )
    payload.append({"normalizedSourceFiles": NORMALIZED_FILES})
    payload.append({"artifactSchemaVersion": ARTIFACT_SCHEMA_VERSION})
    encoded = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


def _semantic_key(
    *,
    provider_id: str,
    builder: str,
    semantic: SemanticManifest,
) -> str:
    payload = {
        "schemaVersion": ARTIFACT_SCHEMA_VERSION,
        "providerID": provider_id,
        "fileFingerprints": semantic.file_fingerprints,
        "normalizedSchemaFingerprint": _normalized_schema_fingerprint(),
        "builderFingerprint": builder,
    }
    encoded = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


def _normalized_schema_fingerprint() -> str:
    payload = {
        "tables": NORMALIZED_SCHEMA_COLUMNS,
        "indexes": REQUIRED_INDEXES,
        "artifactSchemaVersion": ARTIFACT_SCHEMA_VERSION,
    }
    return hashlib.sha256(
        json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()


def _artifact_provenance(path: Path) -> tuple[str, int]:
    digest = hashlib.sha256()
    size = 0
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
            size += len(chunk)
    return digest.hexdigest(), size


def _validate_sqlite(path: Path) -> None:
    try:
        connection = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
        tables = {
            str(row[0])
            for row in connection.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            )
        }
        indexes = {
            str(row[0])
            for row in connection.execute(
                "SELECT name FROM sqlite_master WHERE type='index'"
            )
        }
        missing_tables = set(REQUIRED_TABLES) - tables
        missing_indexes = set(REQUIRED_INDEXES) - indexes
        if missing_tables or missing_indexes:
            raise NormalizedArtifactError(
                "normalized SQLite schema is incomplete: "
                f"tables={sorted(missing_tables)} indexes={sorted(missing_indexes)}"
            )
        for table, expected_columns in NORMALIZED_SCHEMA_COLUMNS.items():
            actual_columns = tuple(
                str(row[1]) for row in connection.execute(f"PRAGMA table_info({table})")
            )
            if actual_columns != expected_columns:
                raise NormalizedArtifactError(
                    f"normalized SQLite table schema mismatch for {table}: "
                    f"expected={expected_columns!r} actual={actual_columns!r}"
                )
        quick_check = connection.execute("PRAGMA quick_check").fetchone()
        if quick_check != ("ok",):
            raise NormalizedArtifactError(
                f"normalized SQLite quick_check failed: {quick_check!r}"
            )
    except sqlite3.DatabaseError as error:
        raise NormalizedArtifactError(f"normalized SQLite cannot be opened: {error}") from error
    finally:
        try:
            connection.close()
        except UnboundLocalError:
            pass


def _manifest_for(
    *,
    provider_id: str,
    semantic_key: str,
    semantic: SemanticManifest,
    builder: str,
    raw_artifact_sha256: str,
    database_path: Path,
    created_at: str,
) -> dict[str, object]:
    digest, size = _artifact_provenance(database_path)
    return {
        "artifactSchemaVersion": ARTIFACT_SCHEMA_VERSION,
        "providerID": provider_id,
        "semanticKey": semantic_key,
        "rawArtifactSHA256": raw_artifact_sha256 or None,
        "fileFingerprints": semantic.file_fingerprints,
        "rowCounts": semantic.row_counts,
        "fileColumns": semantic.file_columns,
        "normalizedSchemaFingerprint": _normalized_schema_fingerprint(),
        "builderFingerprint": builder,
        "createdAt": created_at,
        "status": "complete",
        "normalizedSQLite": {
            "path": "normalized.sqlite",
            "sha256": digest,
            "size": size,
        },
    }


def _validate_manifest(
    manifest: object,
    *,
    directory: Path,
    provider_id: str,
    semantic_key: str,
    builder: str,
    expected_semantic: SemanticManifest | None = None,
    expected_raw_sha256: str | None = None,
) -> dict[str, object]:
    if not isinstance(manifest, dict):
        raise NormalizedArtifactError("manifest is not an object")
    if manifest.get("artifactSchemaVersion") != ARTIFACT_SCHEMA_VERSION:
        raise NormalizedArtifactError("artifact schema version mismatch")
    if manifest.get("providerID") != provider_id:
        raise NormalizedArtifactError("provider ID mismatch")
    if manifest.get("semanticKey") != semantic_key:
        raise NormalizedArtifactError("semantic key mismatch")
    if expected_raw_sha256 and manifest.get("rawArtifactSHA256") != expected_raw_sha256:
        raise NormalizedArtifactError("raw artifact provenance mismatch")
    if manifest.get("normalizedSchemaFingerprint") != _normalized_schema_fingerprint():
        raise NormalizedArtifactError("normalized schema fingerprint mismatch")
    if manifest.get("builderFingerprint") != builder and not _manifest_allows_compatible_builder(
        manifest,
        builder,
    ):
        raise NormalizedArtifactError("normalized builder fingerprint mismatch")
    if manifest.get("status") != "complete":
        raise NormalizedArtifactError("artifact is not complete")
    fingerprints = manifest.get("fileFingerprints")
    row_counts = manifest.get("rowCounts")
    if not isinstance(fingerprints, dict) or set(fingerprints) != set(NORMALIZED_FILES):
        raise NormalizedArtifactError("file fingerprints are incomplete")
    if not isinstance(row_counts, dict) or set(row_counts) != set(NORMALIZED_FILES):
        raise NormalizedArtifactError("row counts are incomplete")
    file_columns = manifest.get("fileColumns")
    if not isinstance(file_columns, dict) or set(file_columns) != set(NORMALIZED_FILES):
        raise NormalizedArtifactError("file columns are incomplete")
    for filename in ("stops.txt", "routes.txt", "trips.txt", "stop_times.txt"):
        columns = file_columns.get(filename)
        if not isinstance(columns, list) or not columns:
            raise NormalizedArtifactError(
                f"required normalized source file is absent: {filename}"
            )
    if expected_semantic is not None:
        if fingerprints != expected_semantic.file_fingerprints:
            raise NormalizedArtifactError("semantic file fingerprints mismatch")
        if row_counts != expected_semantic.row_counts:
            raise NormalizedArtifactError("semantic row counts mismatch")
        if manifest.get("fileColumns") != expected_semantic.file_columns:
            raise NormalizedArtifactError("semantic file columns mismatch")
    database = manifest.get("normalizedSQLite")
    if not isinstance(database, dict) or database.get("path") != "normalized.sqlite":
        raise NormalizedArtifactError("normalized SQLite provenance is invalid")
    database_path = directory / "normalized.sqlite"
    if not database_path.is_file():
        raise NormalizedArtifactError("normalized SQLite is missing")
    digest, size = _artifact_provenance(database_path)
    if digest != database.get("sha256") or size != database.get("size"):
        raise NormalizedArtifactError("normalized SQLite provenance mismatch")
    _validate_sqlite(database_path)
    return manifest


def _read_raw_index(path: Path) -> dict[str, str]:
    if not path.is_file():
        return {}
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, TypeError, ValueError) as error:
        raise NormalizedArtifactError(f"raw SHA index is unreadable: {error}") from error
    if not isinstance(payload, dict) or not all(
        isinstance(key, str) and isinstance(value, str)
        for key, value in payload.items()
    ):
        raise NormalizedArtifactError("raw SHA index is invalid")
    return payload


def _normalized_provider_root(
    *,
    provider_id: str,
    gtfs_cache_root: Path | None,
    environ: dict[str, str] | None,
) -> Path:
    return default_cache_root(
        gtfs_cache_root=gtfs_cache_root,
        environ=environ,
    ) / provider_id


def _manifest_allows_compatible_builder(
    manifest: dict[str, object],
    builder: str,
) -> bool:
    compatible = manifest.get("compatibleBuilderFingerprints")
    return (
        isinstance(compatible, list)
        and all(isinstance(value, str) for value in compatible)
        and builder in compatible
    )


def _write_raw_index(path: Path, values: dict[str, str]) -> None:
    temporary = path.with_name(f".{path.name}.tmp-{os.getpid()}")
    temporary.write_text(
        json.dumps(values, ensure_ascii=False, sort_keys=True, indent=2) + "\n",
        encoding="utf-8",
    )
    os.replace(temporary, path)


def _live_raw_index(path: Path) -> dict[str, str]:
    """Retire references to missing directories, never damaged artifacts."""
    values = _read_raw_index(path)
    live = {}
    for raw_sha, key in values.items():
        directory = path.parent / key
        try:
            directory.lstat()
        except FileNotFoundError:
            print(f"[NormalizedCache] status=MISS reason=stale-index key={key}", flush=True)
        else:
            live[raw_sha] = key
    if live != values:
        _write_raw_index(path, live)
    return live


def resolve_normalized_artifact(
    *,
    repository_root: Path,
    provider_id: str,
    raw_artifact_sha256: str,
    gtfs_cache_root: Path | None,
    environ: dict[str, str] | None = None,
    archive=None,
) -> NormalizedArtifactUse:
    """Resolve one normalized artifact without building or mutating cache state."""
    if not provider_enabled(provider_id, repository_root):
        raise NormalizedArtifactError(f"provider is not enabled: {provider_id}")
    raw_sha = str(raw_artifact_sha256 or "").strip()
    if not raw_sha:
        raise NormalizedArtifactError("raw artifact SHA-256 is unavailable")
    started = time.monotonic()
    provider_root = _normalized_provider_root(
        provider_id=provider_id,
        gtfs_cache_root=gtfs_cache_root,
        environ=environ,
    )
    raw_index = _read_raw_index(provider_root / "raw-sha-index.json")
    semantic_key = raw_index.get(raw_sha)
    indexed_resolution = semantic_key is not None
    expected_semantic = None
    if not semantic_key and archive is not None:
        expected_semantic = _semantic_manifest(archive)
        semantic_key = _semantic_key(
            provider_id=provider_id,
            builder=builder_fingerprint(repository_root),
            semantic=expected_semantic,
        )
    if not semantic_key:
        return NormalizedArtifactUse(
            status="MISS",
            reason="persistent normalized artifact is absent for raw artifact SHA-256",
            semantic_key="",
            artifact_directory=provider_root,
            database_path=provider_root / "normalized.sqlite",
            manifest={},
            duration_seconds=time.monotonic() - started,
            resolution_status="MISS",
        )
    directory = provider_root / semantic_key
    if not directory.is_dir():
        return NormalizedArtifactUse(
            status="MISS",
            reason=f"normalized artifact directory is absent for key {semantic_key}",
            semantic_key=semantic_key,
            artifact_directory=directory,
            database_path=directory / "normalized.sqlite",
            manifest={},
            duration_seconds=time.monotonic() - started,
            resolution_status="MISS",
        )
    try:
        manifest = json.loads((directory / "manifest.json").read_text(encoding="utf-8"))
        builder = builder_fingerprint(repository_root)
        validated = _validate_manifest(
            manifest,
            directory=directory,
            provider_id=provider_id,
            semantic_key=semantic_key,
            builder=builder,
            expected_semantic=expected_semantic,
            expected_raw_sha256=raw_sha if indexed_resolution else None,
        )
    except NormalizedArtifactError as error:
        if "normalized builder fingerprint mismatch" in str(error):
            return NormalizedArtifactUse(
                status="MISS",
                reason=f"normalized artifact is incompatible: {error}",
                semantic_key=semantic_key,
                artifact_directory=directory,
                database_path=directory / "normalized.sqlite",
                manifest={},
                duration_seconds=time.monotonic() - started,
                resolution_status="MISS",
            )
        raise
    except (OSError, TypeError, ValueError) as error:
        raise NormalizedArtifactError(
            f"persistent normalized artifact INVALID: {error}"
        ) from error
    exact = manifest.get("builderFingerprint") == builder_fingerprint(repository_root)
    return NormalizedArtifactUse(
        status="HIT" if exact else "HIT_COMPATIBLE",
        reason=(
            "raw SHA index matched; semantic manifest validated"
            if exact
            else "raw SHA index matched; explicitly compatible manifest validated"
        ),
        semantic_key=semantic_key,
        artifact_directory=directory,
        database_path=directory / "normalized.sqlite",
        manifest=validated,
        duration_seconds=time.monotonic() - started,
        resolution_status="HIT_EXACT" if exact else "HIT_COMPATIBLE",
    )


def load_existing_for_raw_sha(
    *,
    repository_root: Path,
    provider_id: str,
    raw_artifact_sha256: str,
    gtfs_cache_root: Path | None,
    environ: dict[str, str] | None = None,
) -> tuple[object, NormalizedArtifactUse]:
    """Load a previously published artifact without opening the GTFS archive."""
    try:
        from .external_staging import NormalizedProviderContext
    except ImportError:
        from external_staging import NormalizedProviderContext

    resolution = resolve_normalized_artifact(
        repository_root=repository_root,
        provider_id=provider_id,
        raw_artifact_sha256=raw_artifact_sha256,
        gtfs_cache_root=gtfs_cache_root,
        environ=environ,
    )
    if resolution.resolution_status == "MISS":
        raise NormalizedArtifactError(resolution.reason)
    context = NormalizedProviderContext.from_database(resolution.database_path)
    return context, resolution


def probe_existing_for_raw_sha(
    *,
    repository_root: Path,
    provider_id: str,
    raw_artifact_sha256: str,
    gtfs_cache_root: Path | None,
    environ: dict[str, str] | None = None,
    archive=None,
) -> NormalizedArtifactUse:
    """Probe a raw-SHA normalized artifact without mutating or building cache."""
    resolution = resolve_normalized_artifact(
        repository_root=repository_root,
        provider_id=provider_id,
        raw_artifact_sha256=raw_artifact_sha256,
        gtfs_cache_root=gtfs_cache_root,
        environ=environ,
        archive=archive,
    )
    if resolution.resolution_status == "MISS":
        raise NormalizedArtifactError(resolution.reason)
    return resolution

def load_or_build(
    *,
    archive,
    repository_root: Path,
    provider_id: str,
    raw_artifact_sha256: str | None,
    gtfs_cache_root: Path | None,
    environ: dict[str, str] | None = None,
) -> tuple[object, NormalizedArtifactUse]:
    """Load or atomically build the selected provider's normalized artifact."""
    try:
        from .external_staging import NormalizedProviderContext
    except ImportError:
        from external_staging import NormalizedProviderContext

    if not provider_enabled(provider_id, repository_root):
        raise NormalizedArtifactError(f"provider is not enabled: {provider_id}")
    cache_root = default_cache_root(
        gtfs_cache_root=gtfs_cache_root,
        environ=environ,
    )
    provider_root = cache_root / provider_id
    provider_root.mkdir(parents=True, exist_ok=True)
    builder = builder_fingerprint(repository_root)
    raw_sha = str(raw_artifact_sha256 or "")
    started = time.monotonic()

    if raw_sha:
        resolution = resolve_normalized_artifact(
            repository_root=repository_root,
            provider_id=provider_id,
            raw_artifact_sha256=raw_sha,
            gtfs_cache_root=gtfs_cache_root,
            environ=environ,
            archive=archive,
        )
        if resolution.resolution_status != "MISS":
            context = NormalizedProviderContext.from_database(
                resolution.database_path
            )
            return context, resolution

    raw_index_path = provider_root / "raw-sha-index.json"
    raw_index = _live_raw_index(raw_index_path)

    semantic = _semantic_manifest(archive)
    semantic_key = _semantic_key(
        provider_id=provider_id,
        builder=builder,
        semantic=semantic,
    )
    directory = provider_root / semantic_key
    manifest_path = directory / "manifest.json"
    if directory.exists():
        try:
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
            validated = _validate_manifest(
                manifest,
                directory=directory,
                provider_id=provider_id,
                semantic_key=semantic_key,
                builder=builder,
                expected_semantic=semantic,
            )
        except (OSError, TypeError, ValueError, NormalizedArtifactError) as error:
            raise NormalizedArtifactError(
                f"normalized artifact INVALID for semantic key {semantic_key[:12]}: {error}"
            ) from error
        context = NormalizedProviderContext.from_database(directory / "normalized.sqlite")
        if raw_sha:
            raw_index[raw_sha] = semantic_key
            _write_raw_index(raw_index_path, raw_index)
        return context, NormalizedArtifactUse(
            status="HIT",
            reason="semantic manifest matched",
            semantic_key=semantic_key,
            artifact_directory=directory,
            database_path=directory / "normalized.sqlite",
            manifest=validated,
            duration_seconds=time.monotonic() - started,
            resolution_status="HIT_EXACT",
        )

    temporary = Path(tempfile.mkdtemp(prefix=f".{semantic_key}.tmp-", dir=provider_root))
    database_path = temporary / "normalized.sqlite"
    try:
        context = NormalizedProviderContext.from_archive(
            archive,
            database_path=database_path,
        )
        context.close()
        manifest = _manifest_for(
            provider_id=provider_id,
            semantic_key=semantic_key,
            semantic=semantic,
            builder=builder,
            raw_artifact_sha256=raw_sha,
            database_path=database_path,
            created_at=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        )
        manifest_temporary = temporary / ".manifest.json.tmp"
        manifest_temporary.write_text(
            json.dumps(manifest, ensure_ascii=False, sort_keys=True, indent=2) + "\n",
            encoding="utf-8",
        )
        os.replace(manifest_temporary, temporary / "manifest.json")
        _validate_manifest(
            manifest,
            directory=temporary,
            provider_id=provider_id,
            semantic_key=semantic_key,
            builder=builder,
            expected_semantic=semantic,
        )
        if directory.exists():
            raise NormalizedArtifactError(
                f"normalized artifact appeared concurrently: {semantic_key[:12]}"
            )
        os.replace(temporary, directory)
        temporary = Path()
        if raw_sha:
            raw_index[raw_sha] = semantic_key
            _write_raw_index(raw_index_path, raw_index)
        context = NormalizedProviderContext.from_database(directory / "normalized.sqlite")
        return context, NormalizedArtifactUse(
            status="MISS",
            reason="semantic key not found; artifact built and published",
            semantic_key=semantic_key,
            artifact_directory=directory,
            database_path=directory / "normalized.sqlite",
            manifest=manifest,
            duration_seconds=time.monotonic() - started,
            resolution_status="MISS",
        )
    finally:
        if temporary != Path():
            shutil.rmtree(temporary, ignore_errors=True)
