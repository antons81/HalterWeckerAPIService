"""Plan a unified departures.sqlite build from verified input evidence.

Created by Anton on 2026-11-30.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import sys
from dataclasses import dataclass, field
from datetime import date, timedelta
from enum import Enum
from pathlib import Path

if __package__:
    from .artifact_provenance import canonical_content_provenance, file_artifact_provenance
    from .normalized_provider_artifact import (
        SEMANTIC_FINGERPRINT_SCHEMA_VERSION,
        classify_semantic_change,
    )
else:
    from artifact_provenance import canonical_content_provenance, file_artifact_provenance
    from normalized_provider_artifact import (
        SEMANTIC_FINGERPRINT_SCHEMA_VERSION,
        classify_semantic_change,
    )

if __package__:
    from .disk_budget import (
        GIB, MAX_INCREMENTAL_ADDITIONAL_BYTES, MINIMUM_FREE_GIB,
        disposable_staging_peak_bytes, effective_budget_bytes, free_bytes,
        guard_threshold_bytes, operation_context,
    )
else:
    from disk_budget import (
        GIB, MAX_INCREMENTAL_ADDITIONAL_BYTES, MINIMUM_FREE_GIB,
        disposable_staging_peak_bytes, effective_budget_bytes, free_bytes,
        guard_threshold_bytes, operation_context,
    )


PLAN_SCHEMA = 1
DEPENDENCIES = ("config", "namespace", "ownership", "stops", "shapes", "indexes", "calendar")
SHARED_DEPENDENCIES = ("namespace", "ownership")
IDENTIFIER = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]*")


class Operation(str, Enum):
    NOOP = "NOOP"
    REUSE = "REUSE"
    CALENDAR_ONLY = "CALENDAR_ONLY"
    SCOPED_UPDATE = "SCOPED_UPDATE"
    ADD_SOURCE = "ADD_SOURCE"
    REMOVE_SOURCE = "REMOVE_SOURCE"
    PRESERVED_STALE = "PRESERVED_STALE"
    SKIPPED_UNAVAILABLE = "SKIPPED_UNAVAILABLE"
    FULL_REBUILD = "FULL_REBUILD"


def object_value(value: object, label: str) -> dict:
    if not isinstance(value, dict):
        raise ValueError(f"{label} must be an object")
    return value


def digest(value: object, label: str) -> str:
    if not isinstance(value, str) or not re.fullmatch(r"[a-f0-9]{64}", value):
        raise ValueError(f"{label} must be a lowercase SHA-256")
    return value


def identifier(value: object, label: str) -> str:
    if label == "source ID" and value == "kyiv:supplemental-stop-catalog":
        return value
    if not isinstance(value, str) or not IDENTIFIER.fullmatch(value):
        raise ValueError(f"{label} is invalid")
    return value


def byte_count(value: object, label: str) -> int:
    if type(value) is not int or value < 0:
        raise ValueError(f"{label} must be a nonnegative byte count")
    return value


@dataclass(frozen=True)
class Window:
    start: date
    end: date

    @classmethod
    def parse(cls, value: object) -> Window:
        payload = object_value(value, "calendar window")
        dates = [payload.get(key) for key in ("validFrom", "validThrough")]
        if any(not isinstance(item, str) or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", item) for item in dates):
            raise ValueError("calendar window requires ISO calendar dates")
        start, end = (date.fromisoformat(item) for item in dates)
        if end < start:
            raise ValueError("calendar window ends before it begins")
        return cls(start, end)

    def covers(self, other: Window) -> bool:
        return self.start <= other.start <= other.end <= self.end


@dataclass(frozen=True)
class Archive:
    sha256: str | None
    etag: str | None
    last_modified: str | None
    status: str
    http_status: int | None

    @classmethod
    def parse(cls, payload: dict, *, composite: bool = False) -> Archive:
        status = payload.get("status")
        if status not in ("verified", "preserved-stale", "unavailable"):
            raise ValueError("invalid archive verification status")
        sha = payload.get("sha256")
        if sha is not None:
            sha = digest(sha, "archive checksum")
        elif status != "unavailable" and not composite:
            raise ValueError("usable archive requires a verified SHA-256")
        http = payload.get("httpStatus")
        if http is not None and (type(http) is not int or not 100 <= http <= 599):
            raise ValueError("invalid archive HTTP status")
        if http is not None and http != 200 and http != 304 and status == "verified":
            raise ValueError("HTTP failure requires preserved-stale or unavailable evidence")
        validators = [payload.get(key) for key in ("etag", "lastModified")]
        if any(value is not None and (not isinstance(value, str) or not value.strip()
                                     or value.strip().lower() == "none") for value in validators):
            raise ValueError("HTTP validators must be nonempty strings or null")
        return cls(sha, *validators, status, http)


@dataclass(frozen=True)
class Source:
    archive: Archive
    components: dict[str, Archive]
    dependencies: dict[str, str]
    window: Window | None
    coverage: Window | None
    operations: frozenset[str] | None = None
    live_recurring_fingerprint: str | None = None
    semantic_fingerprints: dict | None = None
    source_role: str | None = None
    expects_sql_trip_ownership: bool | None = None
    sql_ownership_witness: bool | None = None
    namespace: dict | None = None
    published_output_evidence: dict | None = None
    calendar_evidence: dict | None = None
    merge_group: str | None = None
    merge_group_members: tuple[str, ...] = ()
    artifact_adapter: str | None = None
    artifact_dependencies: str | None = None
    artifact_operations: frozenset[str] | None = None
    artifact_group: str | None = None
    artifact_optional: bool = False

    @classmethod
    def parse(cls, payload: dict, *, baseline: bool) -> Source:
        components = {
            identifier(key, "component ID"): Archive.parse(object_value(value, "component evidence"))
            for key, value in object_value(payload.get("components", {}), "components").items()
        }
        archive = Archive.parse(payload, composite=bool(components) and not baseline)
        annual_source = payload.get("sourceRole") == "austria"
        if components and ((len(components) < 2 and not annual_source) or archive.http_status is not None):
            raise ValueError("bundles require at least two components and component-level HTTP evidence")
        if baseline and any(item.status == "unavailable" for item in (archive, *components.values())):
            raise ValueError("active baseline requires verified archive provenance")
        dependencies = object_value(payload.get("dependencies"), "source dependencies")
        if set(dependencies) != set(DEPENDENCIES):
            raise ValueError("source dependencies must cover config, namespace, ownership, stops, shapes, indexes and calendar")
        dependencies = {key: digest(value, key) for key, value in dependencies.items()}
        window_key = "publishedWindow" if baseline else "requiredWindow"
        if window_key not in payload:
            raise ValueError(f"source must declare {window_key} (null for nonscheduled sources)")
        window = Window.parse(payload[window_key]) if payload[window_key] is not None else None
        coverage = Window.parse(payload["coverage"]) if payload.get("coverage") is not None else None
        operations = payload.get("operations") if baseline else None
        if operations is not None and (
            not isinstance(operations, list) or any(
                item not in ("REUSE", "CALENDAR_ONLY", "SCOPED_UPDATE", "REMOVE_SOURCE") for item in operations
            )
        ):
            raise ValueError("invalid baseline operation evidence")
        recurring = payload.get("scheduleFingerprint")
        live_recurring = None
        if recurring is not None:
            recurring = digest(recurring, "recurring schedule fingerprint")
            if payload.get("calendarSemantics") != "RECURRING_SCHEDULE" or window is not None:
                raise ValueError("recurring schedule evidence cannot declare a dated window")
            provenance = object_value(payload.get("provenance", {}), "source provenance")
            if not baseline and provenance.get("mode") == "online-verification" and archive.status == "verified":
                live_recurring = recurring
        semantic_fingerprints = payload.get("semanticFingerprints")
        if semantic_fingerprints is not None and not isinstance(semantic_fingerprints, dict):
            raise ValueError("semantic fingerprints must be an object when present")
        source_role = payload.get("sourceRole")
        if source_role is not None and (not isinstance(source_role, str) or not source_role.strip()):
            raise ValueError("source role must be a nonempty string when present")
        expects_sql = payload.get("expectsSqlTripOwnership")
        ownership_witness = payload.get("sqlOwnershipWitness")
        if expects_sql is not None and type(expects_sql) is not bool:
            raise ValueError("SQL ownership requirement must be boolean when present")
        if ownership_witness is not None and type(ownership_witness) is not bool:
            raise ValueError("SQL ownership witness must be boolean when present")
        namespace = payload.get("namespace")
        if namespace is not None and not isinstance(namespace, dict):
            raise ValueError("source namespace must be an object when present")
        output_evidence = payload.get("publishedOutputEvidence")
        if output_evidence is not None and not isinstance(output_evidence, dict):
            raise ValueError("published output evidence must be an object when present")
        merge_group = payload.get("mergeGroup")
        if merge_group is not None and (not isinstance(merge_group, str) or not merge_group.strip()):
            raise ValueError("merge group must be a nonempty string or null")
        raw_members = payload.get("mergeGroupMembers", [])
        if not isinstance(raw_members, list) or any(not isinstance(item, str) or not item for item in raw_members):
            raise ValueError("merge group members must be a list of source IDs")
        merge_members = tuple(raw_members)
        if merge_members != tuple(sorted(set(merge_members))):
            raise ValueError("merge group members must be unique and sorted")
        if merge_group and len(merge_members) < 2:
            raise ValueError("merge group membership is incomplete")
        if not merge_group and merge_members:
            raise ValueError("ungrouped source cannot declare merge group members")
        artifact_adapter = payload.get("artifactAdapter")
        if artifact_adapter is not None:
            if not isinstance(artifact_adapter, str) or not artifact_adapter.strip():
                raise ValueError("artifact adapter must be a nonempty string")
            from scripts.artifact_only_operations import ADAPTERS
            if artifact_adapter not in ADAPTERS:
                raise ValueError("artifact adapter is not registered")
        artifact_dependencies = payload.get("artifactDependencies")
        if artifact_dependencies is not None:
            artifact_dependencies = digest(artifact_dependencies, "artifact dependencies")
        artifact_operations = payload.get("artifactOperations") if baseline else None
        if artifact_operations is not None and (
            not isinstance(artifact_operations, list)
            or any(item not in {"REUSE", "CALENDAR_ONLY", "ARTIFACT_REBUILD"} for item in artifact_operations)
        ):
            raise ValueError("invalid published artifact operations")
        artifact_group = payload.get("artifactGroup")
        if artifact_group is not None and (not isinstance(artifact_group, str) or not artifact_group.strip()):
            raise ValueError("artifact group must be a nonempty string")
        artifact_optional = payload.get("artifactOptional", False)
        if type(artifact_optional) is not bool:
            raise ValueError("artifact source optionality must be boolean")
        if baseline and artifact_adapter and not isinstance(output_evidence, dict):
            raise ValueError("artifact baseline requires published output evidence")
        if baseline and merge_group and Operation.SCOPED_UPDATE.value in (operations or ()):
            if (not isinstance(output_evidence, dict)
                    or output_evidence.get("mergeGroupMembers") != list(merge_members)
                    or not isinstance(output_evidence.get("mergeGroupActiveMembers"), list)
                    or not isinstance(output_evidence.get("mergeGroupOwnershipMembers"), list)
                    or output_evidence.get("mergeGroupOwnershipVerified") is not True
                    or output_evidence.get("scopedCapability") is not True):
                raise ValueError("published shared-group scoped evidence is incomplete")
        calendar_evidence = payload.get("calendarEvidence")
        if calendar_evidence is not None:
            calendar_evidence = object_value(calendar_evidence, "calendar evidence")
            if calendar_evidence.get("schemaVersion") != 1:
                raise ValueError("unsupported calendar evidence schema")
            if calendar_evidence.get("coverageStatus") not in {
                "confirmed-full", "confirmed-no-service", "partial", "expired", "future", "unknown",
            }:
                raise ValueError("invalid calendar coverage status")
            if calendar_evidence.get("calendarSemantics") not in {
                "DATED_SCHEDULE", "EXCEPTION_ONLY", "UNKNOWN",
            }:
                raise ValueError("invalid calendar semantics")
            raw_sha = calendar_evidence.get("rawSHA256")
            if not isinstance(raw_sha, str) or not re.fullmatch(r"[0-9a-f]{64}", raw_sha):
                raise ValueError("calendar evidence requires a raw archive SHA-256")
            if raw_sha != archive.sha256:
                raise ValueError("calendar evidence does not match the verified archive")
            dates = calendar_evidence.get("serviceDates", [])
            no_service_dates = calendar_evidence.get("noServiceDates", [])
            coverage_dates = calendar_evidence.get("coverageDates", [])
            if not isinstance(dates, list) or not isinstance(no_service_dates, list) or not isinstance(coverage_dates, list):
                raise ValueError("calendar evidence dates must be arrays")
            for value in (*dates, *no_service_dates, *coverage_dates):
                if not isinstance(value, str) or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", value):
                    raise ValueError("calendar evidence contains an invalid date")
                if date.fromisoformat(value).isoformat() != value:
                    raise ValueError("calendar evidence contains a noncanonical date")
            if any(values != sorted(set(values)) for values in (dates, no_service_dates, coverage_dates)):
                raise ValueError("calendar evidence dates must be unique and sorted")
            if set(dates) & set(no_service_dates):
                raise ValueError("calendar service and no-service dates overlap")
            if set(dates) | set(no_service_dates) != set(coverage_dates):
                raise ValueError("calendar evidence must partition proven dates into service and no-service")
            checked_window = Window.parse(
                object_value(calendar_evidence.get("requiredWindow"), "calendar evidence window")
            )
            expected_dates = {
                (checked_window.start + timedelta(days=offset)).isoformat()
                for offset in range((checked_window.end - checked_window.start).days + 1)
            }
            if "uncoveredDates" not in calendar_evidence:
                raise ValueError("calendar evidence must include uncovered dates")
            uncovered_dates = calendar_evidence.get("uncoveredDates")
            if not isinstance(uncovered_dates, list):
                raise ValueError("calendar evidence uncovered dates must be an array")
            for value in uncovered_dates:
                if not isinstance(value, str) or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", value):
                    raise ValueError("calendar evidence contains an invalid uncovered date")
                if date.fromisoformat(value).isoformat() != value:
                    raise ValueError("calendar evidence contains a noncanonical uncovered date")
            if uncovered_dates != sorted(set(uncovered_dates)):
                raise ValueError("calendar evidence uncovered dates must be unique and sorted")
            if set(uncovered_dates) & set(coverage_dates):
                raise ValueError("calendar evidence cannot mark a date covered and uncovered")
            if set(coverage_dates) | set(uncovered_dates) != expected_dates:
                raise ValueError("calendar evidence does not partition its requested window")
            complete = calendar_evidence.get("complete")
            if type(complete) is not bool:
                raise ValueError("calendar evidence completeness must be explicit")
            status = calendar_evidence["coverageStatus"]
            if complete != (status in {"confirmed-full", "confirmed-no-service"}):
                raise ValueError("calendar evidence status conflicts with completeness")
            if status == "confirmed-no-service" and dates:
                raise ValueError("no-service calendar evidence contains active service dates")
            if status == "confirmed-full" and not dates:
                raise ValueError("full calendar evidence contains no active service dates")
            if not baseline:
                if window is None or checked_window != window:
                    raise ValueError("candidate calendar evidence must match its requested window")
                if complete != (coverage is not None and coverage.covers(window)):
                    raise ValueError("calendar evidence completeness conflicts with coverage")
                if complete:
                    expected_dates = {
                        (window.start + timedelta(days=offset)).isoformat()
                        for offset in range((window.end - window.start).days + 1)
                    }
                    if set(coverage_dates) != expected_dates:
                        raise ValueError("complete calendar evidence does not cover every requested date")
        return cls(archive, components, dependencies, window, coverage,
                   frozenset(operations) if operations is not None else None, live_recurring,
                   semantic_fingerprints, source_role, expects_sql, ownership_witness,
                   namespace, output_evidence, calendar_evidence, merge_group, merge_members,
                   artifact_adapter, artifact_dependencies,
                   frozenset(artifact_operations) if artifact_operations is not None else None,
                   artifact_group, artifact_optional)

    def archives(self) -> dict[str, Archive]:
        return {"archive": self.archive, **{f"component:{key}": value for key, value in self.components.items()}}

    def content_matches(self, previous: Source) -> bool:
        if self.components or previous.components:
            current = {key: value.sha256 for key, value in self.components.items()}
            old = {key: value.sha256 for key, value in previous.components.items()}
            return current == old and (self.archive.sha256 is None or self.archive.sha256 == previous.archive.sha256)
        return self.archive.sha256 == previous.archive.sha256


@dataclass(frozen=True)
class Manifest:
    importer: str
    database_schema: str
    shared_inputs: str
    ownership_verified: bool
    sources: dict[str, Source]
    skipped_sources: dict[str, dict] = field(default_factory=dict)
    calendar_window: Window | None = None
    artifact_digests: dict = field(default_factory=dict)

    @classmethod
    def parse(cls, payload: dict, *, baseline: bool) -> Manifest:
        if type(payload.get("schemaVersion")) is not int or payload["schemaVersion"] != PLAN_SCHEMA:
            raise ValueError("unsupported incremental input manifest schema")
        ownership = payload.get("ownershipVerified")
        if type(ownership) is not bool:
            raise ValueError("manifest requires explicit ownership verification")
        sources = {
            identifier(key, "source ID"): Source.parse(object_value(value, "source evidence"), baseline=baseline)
            for key, value in object_value(payload.get("sources"), "sources").items()
        }
        if not sources:
            raise ValueError("source inventory is empty")
        for key, source in sources.items():
            if source.merge_group and key not in source.merge_group_members:
                raise ValueError(f"{key}: source is missing from its declared merge group")
            for other_id in set(source.merge_group_members) & sources.keys():
                other = sources[other_id]
                if other.merge_group != source.merge_group or other.merge_group_members != source.merge_group_members:
                    raise ValueError(f"{key}: merge group participant contract differs for {other_id}")
        if baseline:
            grouped_sources: dict[str, list[str]] = {}
            for key, source in sources.items():
                if source.merge_group:
                    grouped_sources.setdefault(source.merge_group, []).append(key)
            for group_id, active_ids in grouped_sources.items():
                expected_active = sorted(active_ids)
                members = sources[expected_active[0]].merge_group_members
                if not set(expected_active) <= set(members):
                    raise ValueError(f"{group_id}: active baseline sources exceed configured group members")
                for source_id in expected_active:
                    output = sources[source_id].published_output_evidence or {}
                    ownership_members = output.get("mergeGroupOwnershipMembers", [])
                    if (output.get("mergeGroupActiveMembers") != expected_active
                            or not isinstance(ownership_members, list)
                            or not set(ownership_members) <= set(expected_active)):
                        raise ValueError(
                            f"{group_id}: published active group membership is inconsistent for {source_id}; "
                            f"expected={expected_active}, reported={output.get('mergeGroupActiveMembers')}"
                        )
        skipped = {}
        for key, entry in object_value(payload.get("skippedSources", {}), "skipped sources").items():
            source_id = identifier(key, "skipped source ID")
            evidence = object_value(entry, "source outage evidence")
            reason = evidence.get("reason")
            if (source_id in sources or evidence.get("status") != "skipped-unavailable"
                    or evidence.get("classification") != "optional" or not isinstance(reason, str)
                    or not reason.strip() or len(reason) > 400
                    or any(field in evidence for field in ("path", "sha256", "size"))):
                raise ValueError(f"invalid source outage evidence for {source_id}")
            skipped[source_id] = evidence
        if baseline:
            grouped_sources: dict[str, set[str]] = {}
            grouped_members: dict[str, set[str]] = {}
            for source_id, source in sources.items():
                if source.merge_group:
                    grouped_sources.setdefault(source.merge_group, set()).add(source_id)
                    grouped_members.setdefault(source.merge_group, set()).update(source.merge_group_members)
            for group_id, configured_members in grouped_members.items():
                missing_members = configured_members - grouped_sources.get(group_id, set())
                if any(
                    member not in skipped or skipped[member].get("classification") != "optional"
                    for member in missing_members
                ):
                    raise ValueError(f"{group_id}: missing baseline group members lack optional outage evidence")
        calendar_key = "databaseWindow" if baseline else "requiredCalendarWindow"
        calendar_payload = payload.get(calendar_key)
        if (baseline and isinstance(calendar_payload, dict)
                and calendar_payload.get("validFrom") is None
                and calendar_payload.get("validThrough") is None):
            calendar_payload = None
        calendar_window = Window.parse(calendar_payload) if calendar_payload is not None else None
        artifact_digests = payload.get("artifactDigests", {}) if baseline else {}
        if not isinstance(artifact_digests, dict):
            raise ValueError("artifact digests must be an object when present")
        return cls(
            digest(payload.get("importerFingerprint"), "importer fingerprint"),
            digest(payload.get("databaseSchemaFingerprint"), "database schema fingerprint"),
            digest(payload.get("sharedInputsFingerprint"), "shared inputs fingerprint"),
            ownership,
            sources,
            skipped,
            calendar_window,
            artifact_digests,
        )


def read_object(path: Path) -> dict:
    def unique_object(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError("duplicate JSON object key")
            result[key] = value
        return result

    return object_value(json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=unique_object), "manifest")


def load_baseline(release: Path) -> tuple[str, set[str], Manifest | None]:
    metadata = read_object(release / "release-metadata.json")
    release_id = identifier(metadata.get("releaseID"), "release ID")
    if release_id != release.name:
        raise ValueError("active manifest release ID does not match directory")
    provenance = {}
    for field in ("sourceArtifacts", "inputProvenance"):
        for key, entry in object_value(metadata.get(field, {}), field).items():
            source_id = identifier(key, "source ID")
            checksum = digest(object_value(entry, "release provenance").get("sha256"), "release source checksum")
            if provenance.setdefault(source_id, checksum) != checksum:
                raise ValueError("active manifest has conflicting source checksums")
    if not provenance:
        raise ValueError("active manifest has no source provenance")
    evidence = metadata.get("incrementalBuild")
    if evidence is None:
        return release_id, set(provenance), None
    baseline = Manifest.parse(object_value(evidence, "baseline evidence"), baseline=True)
    if metadata.get("skippedSources", {}) != evidence.get("skippedSources", {}):
        raise ValueError("incremental baseline differs from release source availability")
    actual = {key: source.archive.sha256 for key, source in baseline.sources.items()}
    if actual != provenance:
        _verify_scoped_provenance(release, evidence, actual, provenance)
    return release_id, set(provenance), baseline


def _verify_scoped_provenance(release: Path, evidence: dict, actual: dict, published: dict) -> None:
    """Verify SQLite inputs separately from the original immutable output provenance."""
    if set(actual) != set(published):
        raise ValueError("incremental baseline source inventory differs from release provenance")
    path = release / "gtfs-artifacts.json"
    if path.is_symlink() or not path.is_file():
        raise ValueError("scoped freshness manifest is missing")
    digest, size = file_artifact_provenance(path)
    digests = evidence.get("artifactDigests", {})
    if digests.get("gtfs-artifacts.json") != {"sha256": digest, "size": size}:
        raise ValueError("scoped freshness manifest is not sealed")
    fresh = read_object(path).get("verifiedSources", {})
    stop_digest = digests.get("stop-data", {}).get("sha256")
    for provider, sha in actual.items():
        if sha == published[provider]:
            continue
        source = evidence["sources"].get(provider, {})
        binding = source.get("scopedInputEvidence", {})
        capability = source.get("scopedOperationEvidence", {})
        incoming = fresh.get(provider, {})
        if (binding.get("artifactInputSHA256") != published[provider]
                or binding.get("acceptedInputSHA256") != sha or binding.get("freshnessSHA256") != digest
                or capability.get("acceptedInputSHA256") != sha
                or capability.get("stopDataSHA256") != stop_digest or not stop_digest
                or capability.get("stopDataSealed") is not True
                or not capability.get("ownership", {}).get("verified")
                or incoming.get("sha256") != sha or incoming.get("validation") != "passed"
                or incoming.get("semanticFingerprints") != source.get("semanticFingerprints")):
            raise ValueError(f"{provider}: scoped baseline provenance is unverified")


SEMANTIC_GROUPS = ("structure", "schedule", "calendar", "geometry", "metadata", "providerSpecific")
SEMANTICALLY_UNCHANGED = frozenset({"ZIP_REPACK_ONLY", "SEMANTICALLY_UNCHANGED"})


def _semantic_json_sha256(value: object, *, ensure_ascii: bool = False) -> str:
    encoded = json.dumps(value, ensure_ascii=ensure_ascii, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


def _semantic_payload_errors(
    evidence: object,
    *,
    expected_raw_sha: str | None,
    expected_dependencies: dict[str, str] | None = None,
) -> list[str]:
    if not isinstance(evidence, dict):
        return ["semantic-fingerprints-missing"]
    if evidence.get("schemaVersion") != SEMANTIC_FINGERPRINT_SCHEMA_VERSION:
        return ["semantic-fingerprint-schema-unsupported"]
    if evidence.get("status") != "verified" or evidence.get("unsupportedDependencies") != []:
        return ["semantic-fingerprints-unverified"]
    raw_sha = evidence.get("rawZipSHA256", evidence.get("rawArtifactSHA256"))
    if expected_raw_sha is None or raw_sha != expected_raw_sha:
        return ["semantic-raw-checksum-mismatch"]
    if expected_dependencies is not None:
        dependency_sha, _ = canonical_content_provenance(
            expected_dependencies, identity="semantic-provider-dependencies",
        )
        if evidence.get("providerDependenciesFingerprint") != dependency_sha:
            return ["semantic-provider-dependencies-mismatch"]

    try:
        for field in ("contentFingerprint", "memberSetFingerprint", "rawArchiveFingerprint"):
            digest(evidence.get(field), f"{field} semantic fingerprint")
        for group in SEMANTIC_GROUPS:
            digest(evidence.get(f"{group}Fingerprint"), f"{group} semantic fingerprint")
    except ValueError:
        return ["semantic-fingerprint-invalid"]

    if evidence.get("semanticKind") == "canonical-stop-catalog":
        empty = hashlib.sha256(b"[]").hexdigest()
        expected = {
            "contentFingerprint": raw_sha,
            "memberSetFingerprint": raw_sha,
            "rawArchiveFingerprint": raw_sha,
            "structureFingerprint": raw_sha,
            **{f"{group}Fingerprint": empty for group in SEMANTIC_GROUPS if group != "structure"},
        }
        if any(evidence.get(key) != value for key, value in expected.items()):
            return ["canonical-stop-catalog-fingerprint-mismatch"]
        if evidence.get("files") != [] or evidence.get("components") != {}:
            return ["canonical-stop-catalog-evidence-invalid"]
        return []

    files = evidence.get("files")
    if not isinstance(files, list) or not files:
        return ["semantic-file-evidence-missing"]
    names: list[str] = []
    records: list[dict[str, object]] = []
    grouped: dict[str, list[dict[str, str]]] = {group: [] for group in SEMANTIC_GROUPS}
    for entry in files:
        if not isinstance(entry, dict):
            return ["semantic-file-record-invalid"]
        name = entry.get("name")
        raw_file_sha = entry.get("rawSHA256")
        size = entry.get("size")
        domains = entry.get("domainFingerprints")
        if (not isinstance(name, str) or not name or type(size) is not int or size < 0
                or not isinstance(domains, dict) or entry.get("unsupportedReason") is not None):
            return ["semantic-file-record-invalid"]
        try:
            digest(raw_file_sha, "semantic member checksum")
        except ValueError:
            return ["semantic-member-checksum-invalid"]
        names.append(name)
        records.append({"name": name, "size": size, "rawSHA256": raw_file_sha})
        for group, value in domains.items():
            if group not in grouped:
                return ["semantic-domain-unrecognized"]
            try:
                digest(value, f"{group} member fingerprint")
            except ValueError:
                return ["semantic-domain-fingerprint-invalid"]
            grouped[group].append({"name": name, "sha256": value})

    grouped_fingerprints = {
        group: _semantic_json_sha256(sorted(items, key=lambda item: (item["name"], item["sha256"])))
        for group, items in grouped.items()
    }
    if evidence.get("memberSetFingerprint") != _semantic_json_sha256(sorted(names)):
        return ["semantic-member-set-mismatch"]
    content_fingerprint = _semantic_json_sha256(
        sorted(records, key=lambda item: (item["name"], item["rawSHA256"])),
    )
    components = evidence.get("components", {})
    if not isinstance(components, dict):
        return ["semantic-components-invalid"]
    component_summaries = {}
    for component_id, component in sorted(components.items()):
        if not isinstance(component_id, str) or not component_id or not isinstance(component, dict):
            return ["semantic-component-record-invalid"]
        component_raw = component.get("rawZipSHA256", component.get("rawArtifactSHA256"))
        errors = _semantic_payload_errors(component, expected_raw_sha=component_raw)
        if errors:
            return [f"semantic-component-invalid:{component_id}:{errors[0]}"]
        component_summaries[component_id] = component

    if component_summaries:
        expected_groups = {
            group: _semantic_json_sha256({
                "archive": grouped_fingerprints[group],
                "components": {
                    component_id: component[f"{group}Fingerprint"]
                    for component_id, component in component_summaries.items()
                },
            })
            for group in SEMANTIC_GROUPS
        }
        content_fingerprint = _semantic_json_sha256({
            "archive": content_fingerprint,
            "components": {
                component_id: component["contentFingerprint"]
                for component_id, component in component_summaries.items()
            },
        })
        expected_raw_archive = _semantic_json_sha256({
            "archive": raw_sha,
            "components": {
                component_id: component.get("rawZipSHA256", component.get("rawArtifactSHA256"))
                for component_id, component in component_summaries.items()
            },
        }, ensure_ascii=True)
    else:
        expected_groups = grouped_fingerprints
        expected_raw_archive = raw_sha
    if any(evidence.get(f"{group}Fingerprint") != value for group, value in expected_groups.items()):
        return ["semantic-domain-aggregate-mismatch"]
    if evidence.get("contentFingerprint") != content_fingerprint:
        return ["semantic-content-aggregate-mismatch"]
    if evidence.get("rawArchiveFingerprint") != expected_raw_archive:
        return ["semantic-raw-archive-aggregate-mismatch"]
    return []


def _semantic_evidence_errors(source: Source) -> list[str]:
    evidence = source.semantic_fingerprints
    errors = _semantic_payload_errors(
        evidence, expected_raw_sha=source.archive.sha256,
        expected_dependencies=source.dependencies,
    )
    if errors:
        return errors
    component_evidence = evidence.get("components", {})
    if set(component_evidence) != set(source.components):
        return ["semantic-component-inventory-mismatch"]
    for component_id, archive in source.components.items():
        component = component_evidence.get(component_id)
        if component.get("rawZipSHA256", component.get("rawArtifactSHA256")) != archive.sha256:
            return [f"semantic-component-checksum-mismatch:{component_id}"]
    return []


def semantic_change(source: Source, previous: Source) -> dict:
    raw_changed = not source.content_matches(previous)
    changed_dependencies = [
        key for key in DEPENDENCIES if source.dependencies[key] != previous.dependencies[key]
    ]
    independent_dependencies = {"calendar", "shapes"}
    dependencies_unchanged = not changed_dependencies
    current_errors = _semantic_evidence_errors(source)
    previous_errors = _semantic_evidence_errors(previous)
    if changed_dependencies and not set(changed_dependencies) <= independent_dependencies:
        return {"classification": "UNVERIFIED", "changedGroups": [
            key for key in changed_dependencies
        ], "reason": "provider configuration or build dependencies changed",
            "currentEvidence": current_errors, "baselineEvidence": previous_errors}
    if not raw_changed and (current_errors or previous_errors):
        groups = ["geometry"] if "shapes" in changed_dependencies else []
        classification = "UNVERIFIED" if groups else "SEMANTICALLY_UNCHANGED"
        if "calendar" in changed_dependencies:
            groups.append("calendar")
            classification = "UNVERIFIED"
        return {"classification": classification, "changedGroups": groups,
                "reason": ("exact archive and departure dependencies match; geometry dependency is independent"
                           if groups == ["geometry"] else
                           "exact published archive checksum and provider dependencies match"
                           if not changed_dependencies else
                           "calendar dependency changed without complete semantic evidence"),
                "currentEvidence": current_errors, "baselineEvidence": previous_errors}
    if current_errors or previous_errors:
        groups = ["geometry"] if "shapes" in changed_dependencies else []
        if "calendar" in changed_dependencies:
            groups.append("calendar")
        return {"classification": "UNVERIFIED", "changedGroups": groups,
                "reason": "semantic evidence is incomplete or inconsistent",
                "currentEvidence": current_errors, "baselineEvidence": previous_errors}
    result = classify_semantic_change(
        previous.semantic_fingerprints, source.semantic_fingerprints,
        dependencies_unchanged=dependencies_unchanged or set(changed_dependencies) <= independent_dependencies,
    )
    if not isinstance(result, dict):
        return {"classification": "UNVERIFIED", "changedGroups": [],
                "reason": "semantic classifier returned invalid evidence"}
    if not raw_changed and result.get("changedGroups"):
        return result | {
            "classification": "UNVERIFIED",
            "reason": "semantic fingerprints conflict with the identical raw archive checksum",
        }
    groups = list(result.get("changedGroups", []))
    if "shapes" in changed_dependencies and "geometry" not in groups:
        groups.append("geometry")
    if "calendar" in changed_dependencies and "calendar" not in groups:
        groups.append("calendar")
    if groups != result.get("changedGroups", []):
        if groups == ["geometry"]:
            result = result | {
                "classification": "STRUCTURE_CHANGED",
                "reason": "only the independent geometry dependency changed",
            }
        elif groups == ["calendar"]:
            result = result | {
                "classification": "CALENDAR_ONLY",
                "reason": "only the independent calendar dependency changed",
            }
        elif "providerSpecific" in groups:
            result = result | {"classification": "UNVERIFIED"}
        result = result | {"changedGroups": groups}
    if not result.get("changedGroups") and raw_changed and (
        source.semantic_fingerprints.get("contentFingerprint")
        == previous.semantic_fingerprints.get("contentFingerprint")
    ):
        result = result | {
            "classification": "ZIP_REPACK_ONLY",
            "reason": "raw archive changed while all uncompressed member bytes and semantic groups match",
        }
    return result


def source_decision(
    source: Source,
    previous: Source | None,
    *,
    already_present: bool,
    required_calendar_window: Window | None = None,
    calendar_horizon_changed: bool = False,
) -> dict:
    archives = source.archives()
    old_archives = previous.archives() if previous else {}
    evidence = {
        key: {
            "status": archive.status,
            "httpStatus": archive.http_status,
            "etagChanged": archive.etag != old_archives[key].etag if key in old_archives else None,
            "lastModifiedChanged": archive.last_modified != old_archives[key].last_modified if key in old_archives else None,
        }
        for key, archive in archives.items()
    }


    result = {"evidence": evidence, "blockers": [], "fullRebuildReasons": []}
    has_sql_ownership = source.expects_sql_trip_ownership is not False
    if has_sql_ownership and any(archive.status == "unavailable" for archive in archives.values()):
        result["blockers"].append("verified-archive-unavailable")
    required_window = source.window
    if (required_calendar_window is not None and source.expects_sql_trip_ownership
            and (source.window is not None or (previous and previous.window is not None))):
        required_window = required_calendar_window
    if has_sql_ownership and required_window and (source.coverage is None or not source.coverage.covers(required_window)):
        result["blockers"].append("required-calendar-coverage-unproven")

    if previous is None:
        proposed, reason = (Operation.FULL_REBUILD, "incremental-baseline-missing") if already_present else (
            Operation.ADD_SOURCE, "source-added",
        )
        changed = []
        change = {"classification": "SOURCE_ADDED_OR_REMOVED", "changedGroups": ["sourceInventory"],
                  "reason": "source was not present in the published baseline"}
    else:
        changed = [key for key in DEPENDENCIES if source.dependencies[key] != previous.dependencies[key]]
        change = semantic_change(source, previous)
        for key in changed:
            if key in SHARED_DEPENDENCIES:
                result["fullRebuildReasons"].append(f"{key}-changed")
        semantic_class = change["classification"]
        geometry_only = semantic_class == "STRUCTURE_CHANGED" and change.get("changedGroups") == ["geometry"]
        geometry_dependency_only = (
            changed == ["shapes"] and change.get("changedGroups") == ["geometry"]
            and source.content_matches(previous)
        )
        window_expanded = bool(source.window and (previous.window is None or not previous.window.covers(source.window)))
        if any(key in SHARED_DEPENDENCIES for key in changed):
            proposed, reason = Operation.FULL_REBUILD, "shared-dependency-changed"
        elif any(key not in {"calendar", "shapes"} for key in changed) or (previous.window is None) != (source.window is None):
            proposed, reason = Operation.SCOPED_UPDATE, "provider-dependency-changed"
        elif geometry_dependency_only:
            proposed, reason = Operation.REUSE, "departure-inputs-unchanged; geometry-is-an-independent-dependency"
        elif changed == ["calendar"] and source.content_matches(previous) \
                and change.get("classification") == "CALENDAR_ONLY" \
                and change.get("changedGroups") == ["calendar"]:
            proposed, reason = Operation.CALENDAR_ONLY, "only-calendar-dependency-changed"
        elif semantic_class in {"METADATA_ONLY", "SCHEDULE_CHANGED", "STRUCTURE_CHANGED", "UNVERIFIED"} \
                and not geometry_only \
                and not (changed == ["shapes"] and change.get("changedGroups") == ["geometry"]):
            proposed, reason = Operation.SCOPED_UPDATE, f"semantic-change:{semantic_class.lower()}"
        elif "calendar" in changed or semantic_class == "CALENDAR_ONLY" or window_expanded:
            proposed, reason = Operation.CALENDAR_ONLY, "calendar-window-or-dependencies-changed"
        elif calendar_horizon_changed and source.expects_sql_trip_ownership and required_window is not None:
            proposed, reason = Operation.CALENDAR_ONLY, "global-calendar-window-changed"
        elif semantic_class in SEMANTICALLY_UNCHANGED or geometry_only:
            proposed, reason = Operation.REUSE, (
                "geometry-is-independent-of-departure-artifacts" if geometry_only
                else "semantic-content-and-dependencies-match"
            )
        else:
            proposed, reason = Operation.SCOPED_UPDATE, f"semantic-change:{semantic_class.lower()}"

    if not has_sql_ownership:
        proposed, permitted, reason = Operation.REUSE, Operation.REUSE, "artifact-source-has-no-unified-sqlite-rows"
        # Artifact-only sources have their own dependency and output checks.
        result["fullRebuildReasons"].clear()
    else:
        permitted = proposed
    capability = False
    if has_sql_ownership and previous is not None and proposed in (Operation.REUSE, Operation.CALENDAR_ONLY, Operation.SCOPED_UPDATE):
        capability = previous.operations is not None and proposed in previous.operations
        if not capability:
            permitted = Operation.FULL_REBUILD
            blocker = "operation-not-proven-by-bootstrap"
            result["fullRebuildReasons"].append(blocker)
        elif proposed == Operation.SCOPED_UPDATE and previous.expects_sql_trip_ownership:
            if previous.sql_ownership_witness is not True:
                permitted = Operation.FULL_REBUILD
                result["fullRebuildReasons"].append("scoped-sql-ownership-witness-missing")
        elif proposed == Operation.CALENDAR_ONLY and previous.window is None:
            permitted = Operation.FULL_REBUILD
            result["fullRebuildReasons"].append("published-calendar-window-missing")

    if (source.source_role == "austria"
            and proposed in (Operation.ADD_SOURCE, Operation.SCOPED_UPDATE, Operation.CALENDAR_ONLY)
            and (len(source.components) > 1 or (previous and len(previous.components) > 1))):
        permitted = Operation.FULL_REBUILD
        capability = False
        result["fullRebuildReasons"].append("annual-window-aware-scoped-import-unverified")

    stale = any(archive.status == "preserved-stale" for archive in archives.values())
    if result["blockers"] and has_sql_ownership:
        permitted, reason = Operation.FULL_REBUILD, "source-evidence-incomplete"
    geometry_changed = "geometry" in change.get("changedGroups", [])
    ownership_evidence = {
        "candidateManifestVerified": None,
        "publishedManifestVerified": previous.sql_ownership_witness if previous else False,
        "sourceRole": source.source_role,
        "expectsSqlTripOwnership": source.expects_sql_trip_ownership,
        "namespaceUnchanged": previous is not None and source.dependencies["namespace"] == previous.dependencies["namespace"],
    }
    semantic_current_ok = not _semantic_evidence_errors(source)
    semantic_baseline_ok = bool(previous and not _semantic_evidence_errors(previous))
    dependency_match = bool(previous and source.dependencies == previous.dependencies)
    return result | {
        "operation": Operation.PRESERVED_STALE if stale else permitted,
        "sqliteOperation": ("NOT_APPLICABLE" if not has_sql_ownership else
                            Operation.PRESERVED_STALE if stale else permitted),
        "geometryOperation": "NOT_EVALUATED",
        "candidateReadiness": "NOT_EVALUATED",
        "work": Operation.REUSE if not has_sql_ownership else permitted,
        "proposedOperation": proposed,
        "permittedOperation": permitted,
        "rawSHAChanged": bool(previous and not source.content_matches(previous)),
        "semanticClassification": change["classification"],
        "changedDependencyGroups": change.get("changedGroups", []),
        "semanticEvidence": change,
        "calendarCoverage": {
            "required": ({"validFrom": required_window.start.isoformat(),
                          "validThrough": required_window.end.isoformat()} if required_window else None),
            "available": ({"validFrom": source.coverage.start.isoformat(),
                           "validThrough": source.coverage.end.isoformat()} if source.coverage else None),
            "proven": required_window is None or (source.coverage is not None and source.coverage.covers(required_window)),
            "status": (source.calendar_evidence or {}).get("coverageStatus", "unverified"),
            "calendarSemantics": (source.calendar_evidence or {}).get("calendarSemantics", "unknown"),
            "serviceDates": (source.calendar_evidence or {}).get("serviceDates", []),
            "noServiceDates": (source.calendar_evidence or {}).get("noServiceDates", []),
            "coverageDates": (source.calendar_evidence or {}).get("coverageDates", []),
            "timezone": (source.calendar_evidence or {}).get("timezone"),
        },
        "ownershipEvidence": ownership_evidence,
        "artifactDependencyEvidence": {
            "configurationDependenciesMatch": dependency_match,
            "currentSemanticEvidenceVerified": semantic_current_ok,
            "baselineSemanticEvidenceVerified": semantic_baseline_ok,
            "publishedOperationCapability": sorted(previous.operations) if previous and previous.operations else [],
            "proposedOperationCapabilityProven": capability or proposed in (Operation.ADD_SOURCE, Operation.FULL_REBUILD),
            "publishedOutputEvidencePresent": bool(previous and previous.published_output_evidence),
        },
        "geometryCompatibility": "REQUIRES_EXTERNAL_EVIDENCE" if geometry_changed else "NOT_CHANGED",
        "reason": reason,
        "changedDependencies": changed,
    }


def artifact_source_decision(source: Source, previous: Source | None, semantic_evidence: dict) -> dict:
    if not source.artifact_adapter:
        return {"operation": "NOT_APPLICABLE", "reason": "source-has-no-artifact-adapter", "blockers": []}
    previous_evidence = previous.published_output_evidence if previous else None
    output_verified = bool(
        isinstance(previous_evidence, dict)
        and previous_evidence.get("artifactEvidenceVerified") is True
    )
    output_reuse_verified = bool(
        isinstance(previous_evidence, dict)
        and previous_evidence.get("artifactReuseVerified") is True
    )
    from scripts.artifact_only_operations import classify_artifact_operation

    return classify_artifact_operation(
        source, previous, output_evidence_valid=output_verified,
        output_reuse_verified=output_reuse_verified,
    )

def close_merge_group_operations(
    candidate: Manifest,
    baseline: Manifest | None,
    decisions: dict[str, dict],
) -> list[str]:
    """Expand a group operation to its complete registry-derived participant set."""
    blockers: list[str] = []
    groups: dict[str, tuple[str, ...]] = {}
    for source_id, source in candidate.sources.items():
        if not source.merge_group:
            continue
        previous_members = groups.setdefault(source.merge_group, source.merge_group_members)
        if previous_members != source.merge_group_members or source_id not in source.merge_group_members:
            blockers.append(f"{source.merge_group}:candidate-merge-group-membership-inconsistent")

    for group_id, members in groups.items():
        trigger = {
            decisions[member]["work"] for member in members if member in decisions
        }
        structural = bool(trigger & {Operation.SCOPED_UPDATE, Operation.ADD_SOURCE})
        calendar_only = not structural and Operation.CALENDAR_ONLY in trigger
        if not structural and not calendar_only:
            continue

        missing = [member for member in members if member not in candidate.sources]
        if missing:
            blockers.append(f"{group_id}:atomic-merge-group-input-unavailable:{','.join(missing)}")
            continue
        if baseline is None:
            blockers.append(f"{group_id}:published-merge-group-evidence-missing")
            continue

        expected_operation = Operation.CALENDAR_ONLY if calendar_only else Operation.SCOPED_UPDATE
        for member in members:
            current = candidate.sources[member]
            previous = baseline.sources.get(member)
            if current.merge_group != group_id or current.merge_group_members != members:
                blockers.append(f"{group_id}:candidate-participant-contract-mismatch:{member}")
                continue
            if previous is None:
                skipped = baseline.skipped_sources.get(member)
                if (structural and skipped is not None
                        and skipped.get("classification") == "optional"):
                    if decisions.get(member, {}).get("work") != Operation.ADD_SOURCE:
                        blockers.append(f"{group_id}:recovered-participant-operation-mismatch:{member}")
                    continue
                blockers.append(f"{group_id}:published-participant-evidence-missing:{member}")
                continue
            if previous.merge_group != group_id or previous.merge_group_members != members:
                blockers.append(f"{group_id}:published-participant-contract-mismatch:{member}")
                continue
            output = previous.published_output_evidence or {}
            if (previous.operations is None
                    or Operation.SCOPED_UPDATE.value not in previous.operations
                    or output.get("mergeGroupMembers") != list(members)
                    or output.get("mergeGroupActiveMembers") != sorted(
                        source_id for source_id, source in baseline.sources.items()
                        if source.merge_group == group_id
                    )
                    or output.get("mergeGroupOwnershipVerified") is not True
                    or output.get("scopedCapability") is not True
                    or previous.sql_ownership_witness is not True):
                blockers.append(f"{group_id}:published-atomic-group-capability-missing:{member}")
            if calendar_only and Operation.CALENDAR_ONLY.value not in (previous.operations or ()):
                blockers.append(f"{group_id}:published-calendar-capability-missing:{member}")

        if any(member not in decisions or decisions[member]["work"] == Operation.FULL_REBUILD for member in members):
            blockers.append(f"{group_id}:participant-has-unsupported-operation")
            continue

        for member in members:
            decision = decisions[member]
            if structural:
                if decision["work"] == Operation.ADD_SOURCE:
                    continue
                decision["work"] = Operation.SCOPED_UPDATE
                decision["reason"] = f"atomic-merge-group-update:{group_id}"
            else:
                decision["work"] = Operation.CALENDAR_ONLY
                decision["reason"] = f"atomic-merge-group-calendar-update:{group_id}"
            decision["atomicMergeGroup"] = group_id
            decision["atomicMergeGroupMembers"] = list(members)
            decision["atomicMergeGroupOperation"] = expected_operation.value
    return sorted(set(blockers))


def close_artifact_group_operations(candidate: Manifest, baseline: Manifest | None,
                                    decisions: dict[str, dict]) -> list[str]:
    groups: dict[str, tuple[str, ...]] = {}
    blockers: list[str] = []
    for source_id, source in candidate.sources.items():
        if not source.artifact_group:
            continue
        members = tuple(sorted(
            key for key, value in candidate.sources.items()
            if value.artifact_group == source.artifact_group
        ))
        if source.artifact_group in groups and groups[source.artifact_group] != members:
            blockers.append(f"{source.artifact_group}:artifact-group-membership-inconsistent")
        groups[source.artifact_group] = members
    for group_id, members in groups.items():
        operations = {
            decisions[key].get("operation", "UNSUPPORTED")
            for key in members
            if key in decisions
        }
        if not operations & {"ARTIFACT_REBUILD", "CALENDAR_ONLY"}:
            continue
        if baseline is None:
            blockers.append(f"{group_id}:published-artifact-group-evidence-missing")
            continue
        group_blockers: list[str] = []
        for member in members:
            current, previous = candidate.sources[member], baseline.sources.get(member)
            if previous is None or previous.artifact_group != group_id:
                group_blockers.append(f"{group_id}:published-artifact-group-member-missing:{member}")
                continue
            evidence = previous.published_output_evidence or {}
            if (previous.artifact_operations is None
                    or "ARTIFACT_REBUILD" not in previous.artifact_operations
                    or not evidence.get("artifactEvidenceVerified")):
                group_blockers.append(f"{group_id}:artifact-group-member-capability-unproven:{member}")
        if group_blockers:
            blockers.extend(group_blockers)
            continue
        operation = "ARTIFACT_REBUILD" if "ARTIFACT_REBUILD" in operations else "CALENDAR_ONLY"
        for member in members:
            if member in decisions:
                decisions[member]["operation"] = operation
                decisions[member]["reason"] = f"atomic-artifact-group-update:{group_id}"
                decisions[member]["artifactGroupMembers"] = list(members)
    return sorted(set(blockers))

def build_plan(candidate: Manifest, baseline: Manifest | None, inventory: set[str], removals: set[str]) -> dict:
    previous_skipped = set(baseline.skipped_sources) if baseline else set()
    absent = (inventory | previous_skipped) - candidate.sources.keys() - candidate.skipped_sources.keys()
    if removals - absent:
        raise ValueError("explicit removals must name sources present only in the active release")
    blockers = [f"source-missing-without-explicit-removal:{key}" for key in sorted(absent - removals)]
    rebuild = []
    if baseline is None:
        rebuild.append("incremental-baseline-missing")
    else:
        for field in ("importer", "database_schema", "shared_inputs"):
            if getattr(candidate, field) != getattr(baseline, field):
                rebuild.append(f"{field.replace('_', '-')}-changed")
    if baseline is None or not baseline.ownership_verified or not candidate.ownership_verified:
        rebuild.append("scoped-ownership-unverified")

    skipped = {}
    artifact_decisions: dict[str, dict] = {}
    artifact_blockers: list[str] = []
    for key, evidence in sorted(candidate.skipped_sources.items()):
        skipped[key] = {
            "sourceID": key,
            "sourceRole": evidence.get("sourceRole"),
            "rawSHAChanged": False,
            "semanticClassification": evidence.get("semanticChange", {}).get("classification", "UNVERIFIED"),
            "changedDependencyGroups": evidence.get("semanticChange", {}).get("changedGroups", []),
            "proposedOperation": Operation.SKIPPED_UNAVAILABLE,
            "permittedOperation": Operation.SKIPPED_UNAVAILABLE,
            "operation": Operation.SKIPPED_UNAVAILABLE,
            "reason": evidence["reason"],
            "calendarCoverage": {
                "required": None, "available": None, "proven": False,
                "status": (evidence.get("calendarEvidence") or {}).get("coverageStatus", "unavailable"),
                "calendarSemantics": (evidence.get("calendarEvidence") or {}).get("calendarSemantics", "unknown"),
                "serviceDates": (evidence.get("calendarEvidence") or {}).get("serviceDates", []),
                "noServiceDates": (evidence.get("calendarEvidence") or {}).get("noServiceDates", []),
                "coverageDates": (evidence.get("calendarEvidence") or {}).get("coverageDates", []),
                "timezone": (evidence.get("calendarEvidence") or {}).get("timezone"),
            },
            "ownershipEvidence": {"candidateManifestVerified": candidate.ownership_verified,
                                  "publishedManifestVerified": False},
            "artifactDependencyEvidence": {"configurationDependenciesMatch": None,
                                            "currentSemanticEvidenceVerified": False,
                                            "baselineSemanticEvidenceVerified": False,
                                            "publishedOperationCapability": []},
            "geometryCompatibility": "NOT_VERIFIED",
        }
        artifact_adapter = evidence.get("artifactAdapter")
        if isinstance(artifact_adapter, str):
            previous = baseline.sources.get(key) if baseline else None
            output_verified = bool(
                previous and (previous.published_output_evidence or {}).get("artifactEvidenceVerified")
            )
            operation = "PRESERVED_STALE" if output_verified else "SKIPPED_UNAVAILABLE"
            artifact_decisions[key] = {
                "sourceID": key, "artifactAdapter": artifact_adapter,
                "operation": operation,
                "reason": evidence.get("reason", "optional-source-unavailable"),
                "blockers": [],
            }
            if operation == "SKIPPED_UNAVAILABLE" and evidence.get("classification") != "optional":
                artifact_blockers.append(f"{key}:required-artifact-source-unavailable")
    # Removing unavailable data transactionally is not yet a scoped build operation.
    rebuild.extend(f"{key}:optional-source-became-unavailable" for key in sorted(inventory & skipped.keys()))
    calendar_status = "unavailable"
    calendar_horizon_changed = False
    if candidate.calendar_window is not None:
        if baseline is None or baseline.calendar_window is None:
            calendar_status = "published-window-unproven"
            if baseline is not None:
                rebuild.append("published-calendar-window-unproven")
        else:
            calendar_horizon_changed = candidate.calendar_window != baseline.calendar_window
            calendar_status = "changed" if calendar_horizon_changed else "unchanged"
    elif baseline and baseline.calendar_window:
        calendar_status = "candidate-window-unproven"
        blockers.append("required-global-calendar-window-unproven")
    decisions = {}
    for key, source in sorted(candidate.sources.items()):
        previous = baseline.sources.get(key) if baseline else None
        decision = source_decision(
            source, previous, already_present=key in inventory,
            required_calendar_window=candidate.calendar_window,
            calendar_horizon_changed=calendar_horizon_changed,
        )
        decision["ownershipEvidence"]["candidateManifestVerified"] = candidate.ownership_verified
        decision["ownershipEvidence"]["publishedManifestVerified"] = (
            baseline.ownership_verified if baseline is not None else False
        )
        decision["ownershipEvidence"]["sqlTripOwnershipWitness"] = (
            previous.sql_ownership_witness if previous is not None else None
        )
        if key in previous_skipped:
            decision["reason"] = "previously-unavailable-source-recovered"
        if source.artifact_adapter:
            artifact_decision = artifact_source_decision(
                source, previous, decision.get("semanticEvidence", {}),
            )
            artifact_decision.update({"sourceID": key, "artifactAdapter": source.artifact_adapter})
            artifact_decisions[key] = artifact_decision
            artifact_blockers.extend(
                f"{key}:{reason}" for reason in artifact_decision.get("blockers", [])
            )
        decisions[key] = decision
        blockers.extend(f"{key}:{reason}" for reason in decision["blockers"])
        rebuild.extend(f"{key}:{reason}" for reason in decision["fullRebuildReasons"])
    blockers.extend(close_merge_group_operations(candidate, baseline, decisions))
    artifact_blockers.extend(close_artifact_group_operations(candidate, baseline, artifact_decisions))
    if calendar_horizon_changed:
        calendar_sources = [
            value for value in decisions.values()
            if value.get("proposedOperation") == Operation.CALENDAR_ONLY
            and value.get("ownershipEvidence", {}).get("expectsSqlTripOwnership") is True
        ]
        if not calendar_sources:
            rebuild.append("global-calendar-window-has-no-supported-calendar-operation")
    for key in sorted(removals - previous_skipped):
        previous_source = baseline.sources[key] if baseline else None
        if previous_source is not None and previous_source.merge_group:
            rebuild.append(f"{key}:shared-merge-group-removal-not-supported")
        if baseline and baseline.sources[key].operations is not None and Operation.REMOVE_SOURCE not in baseline.sources[key].operations:
            rebuild.append(f"{key}:removal-not-proven-by-bootstrap")
        decisions[key] = {"operation": Operation.REMOVE_SOURCE, "work": Operation.REMOVE_SOURCE,
                          "reason": "explicit-source-removal"}

    artifact_values = {item["operation"] for item in artifact_decisions.values()}
    artifact_changes = artifact_values & {"ARTIFACT_REBUILD", "CALENDAR_ONLY"}
    if "ARTIFACT_REBUILD" in artifact_changes:
        artifact_operation = "ARTIFACT_REBUILD"
    elif "CALENDAR_ONLY" in artifact_changes:
        artifact_operation = "CALENDAR_ONLY"
    elif "PRESERVED_STALE" in artifact_values:
        artifact_operation = "PRESERVED_STALE"
    elif "SKIPPED_UNAVAILABLE" in artifact_values:
        artifact_operation = "SKIPPED_UNAVAILABLE"
    else:
        artifact_operation = "REUSE" if artifact_decisions else "NOT_APPLICABLE"

    work = {value["work"] for value in decisions.values()} - {Operation.REUSE}
    if blockers or rebuild or Operation.FULL_REBUILD in work:
        operation = Operation.FULL_REBUILD
    elif not work:
        operation = Operation.NOOP
    elif work == {Operation.CALENDAR_ONLY}:
        operation = Operation.CALENDAR_ONLY
    else:
        operation = Operation.SCOPED_UPDATE
    for decision in decisions.values():
        decision["effectiveWork"] = (
            Operation.FULL_REBUILD
            if operation == Operation.FULL_REBUILD and decision["work"] != Operation.REMOVE_SOURCE
            else decision["work"]
        )
    artifact_only = operation == Operation.NOOP and bool(artifact_changes)
    if artifact_changes and not artifact_blockers:
        changed_kyiv_artifacts = {
            key for key, value in artifact_decisions.items()
            if key in {"kyiv", "kyiv-systems", "kyiv:supplemental-stop-catalog"}
            and value.get("operation") in {"ARTIFACT_REBUILD", "CALENDAR_ONLY"}
        }
        if changed_kyiv_artifacts:
            rebuild.append(
                "kyiv:unified-sqlite-and-dependent-stop-artifacts-lack-a-proven-atomic-operation:"
                + ",".join(sorted(changed_kyiv_artifacts))
            )
            operation = Operation.FULL_REBUILD
            artifact_only = False
            for decision in decisions.values():
                decision["effectiveWork"] = (
                    Operation.FULL_REBUILD
                    if decision["work"] != Operation.REMOVE_SOURCE
                    else Operation.REMOVE_SOURCE
                )
    if artifact_blockers:
        candidate_readiness = "BLOCKED_ARTIFACT_EVIDENCE"
    elif operation == Operation.FULL_REBUILD and rebuild:
        candidate_readiness = "FULL_REBUILD_REQUIRED"
    elif artifact_changes:
        candidate_readiness = "READY_FOR_ARTIFACT_ONLY_ASSEMBLY" if artifact_only else "READY_FOR_COMBINED_ASSEMBLY"
    else:
        candidate_readiness = "NOT_EVALUATED"
    return {"operation": operation, "sqliteOperation": operation,
            "artifactOperation": artifact_operation,
            "artifactOnly": artifact_only,
            "artifactPublicationSupported": True,
            "artifactOnlyPublication": (
                "INDEPENDENT_SQLITE_STAGING_AND_WHOLE_RELEASE_ASSEMBLY" if artifact_only
                else "COMBINED_WITH_SQLITE_CANDIDATE" if artifact_changes
                else "NOT_REQUIRED"
            ),
            "artifactSources": artifact_decisions,
            "artifactBlockers": sorted(set(artifact_blockers)),
            "geometryOperation": "NOT_EVALUATED", "candidateReadiness": candidate_readiness,
            "sources": decisions, "skippedSources": skipped,
            "calendarWindow": {
                "status": calendar_status,
                "published": ({"validFrom": baseline.calendar_window.start.isoformat(),
                               "validThrough": baseline.calendar_window.end.isoformat()}
                              if baseline and baseline.calendar_window else None),
                "required": ({"validFrom": candidate.calendar_window.start.isoformat(),
                              "validThrough": candidate.calendar_window.end.isoformat()}
                             if candidate.calendar_window else None),
                "changed": calendar_horizon_changed,
            },
            "blockers": sorted(set(blockers)), "fullRebuildReasons": sorted(set(rebuild))}


def apply_geometry_evidence(plan: dict, geometry_report: dict | None) -> None:
    external = (geometry_report or {}).get("externalGeometry", {})
    providers = external.get("providers", {})
    bound_sources: set[str] = set()
    geometry_blockers: list[str] = []
    for provider_id, result in sorted(providers.items()):
        binding = result.get("upstreamBinding", {})
        source_id = binding.get("sourceID") if isinstance(binding, dict) else None
        if not isinstance(source_id, str) or not source_id:
            geometry_blockers.append(f"geometry:{provider_id}:upstream-source-binding-unverified")
            continue
        bound_sources.add(source_id)
        decision = plan["sources"].get(source_id)
        if decision is None:
            geometry_blockers.append(f"geometry:{provider_id}:bound-source-missing-from-sqlite-plan")
            continue
        compatibility = result.get("indexCompatibility", result.get("status", "UNVERIFIED"))
        operation = result.get("geometryOperation", "UNVERIFIED")
        runtime_operation = result.get("runtimeIndexOperation", "UNVERIFIED")
        readiness = result.get("candidateReadiness", "BLOCKED")
        decision["geometryCompatibility"] = compatibility
        decision["geometryOperation"] = operation
        decision["runtimeIndexOperation"] = runtime_operation
        decision["candidateReadiness"] = readiness
        if result.get("indexReuseAllowed") is not True:
            geometry_blockers.append(f"geometry:{provider_id}:current-index-not-proven-reusable")

    changed = [
        key for key, decision in plan["sources"].items()
        if "geometry" in decision.get("changedDependencyGroups", [])
    ]
    for source_id in changed:
        if source_id not in bound_sources:
            geometry_blockers.append(f"{source_id}:geometry-compatibility-not-bound-to-external-index")
            plan["sources"][source_id]["geometryCompatibility"] = "UNVERIFIED"
            plan["sources"][source_id]["geometryOperation"] = "UNVERIFIED"
            plan["sources"][source_id]["runtimeIndexOperation"] = "UNVERIFIED"
            plan["sources"][source_id]["candidateReadiness"] = "BLOCKED"

    plan["geometryBlockers"] = sorted(set(geometry_blockers))
    plan["sqliteOperation"] = plan["operation"]
    plan["geometryOperation"] = external.get("geometryOperation", "NOT_EVALUATED")
    plan["runtimeIndexOperation"] = external.get("runtimeIndexOperation", "NOT_EVALUATED")
    plan["geometryCandidateReadiness"] = external.get(
        "candidateReadiness",
        "BLOCKED_GEOMETRY_UNVERIFIED" if plan["geometryBlockers"] else "NOT_EVALUATED",
    )
    if plan.get("artifactBlockers"):
        plan["candidateReadiness"] = "BLOCKED_ARTIFACT_EVIDENCE"
    elif plan.get("artifactOperation") not in {"ARTIFACT_REBUILD", "CALENDAR_ONLY"}:
        plan["candidateReadiness"] = plan["geometryCandidateReadiness"]


def disk_plan(
    plan: dict,
    estimates: dict,
    active_database: int,
    available: int,
    minimum_gib: int,
    *,
    native_writer: bool = False,
) -> dict:
    threshold = guard_threshold_bytes(minimum_gib)
    required_fields = {"artifactsBytes", "workspaceBytes", "beforeCloneWorkspaceBytes"}
    allowed_fields = required_fields | {"candidateDatabaseBytes", "sqliteJournalBytes"}
    if native_writer:
        required_fields.add("sqliteJournalBytes")
    else:
        required_fields.add("candidateDatabaseBytes")
    if estimates.keys() - allowed_fields:
        raise ValueError("unknown disk estimate field")
    values = {key: byte_count(value, key) for key, value in estimates.items()}
    needs_build = plan["operation"] != Operation.NOOP or (
        plan.get("artifactOnly") is True
        and plan.get("artifactOperation") in {"ARTIFACT_REBUILD", "CALENDAR_ONLY"}
    )
    missing = sorted(required_fields - values.keys()) if needs_build else []
    staging = values.get("candidateDatabaseBytes", 0) if needs_build and not native_writer else 0
    if needs_build and not native_writer and plan["operation"] != Operation.FULL_REBUILD:
        staging = max(staging, active_database)
    artifacts = values.get("artifactsBytes", 0) if needs_build else 0
    workspace = values.get("workspaceBytes", 0) if needs_build else 0
    preparation = values.get("beforeCloneWorkspaceBytes", 0) if needs_build else 0
    sqlite_journal = values.get("sqliteJournalBytes", 0) if needs_build and native_writer else 0
    additional = disposable_staging_peak_bytes(
        database=staging, retained_artifacts=artifacts, preparation=preparation, staging_workspace=workspace,
    ) + sqlite_journal
    reserve = minimum_gib * GIB
    effective = effective_budget_bytes(available, minimum_gib) if needs_build else 0
    runtime_budget = max(0, min(MAX_INCREMENTAL_ADDITIONAL_BYTES, available - threshold)) if needs_build else 0
    required = (additional + threshold) if needs_build else 0
    if needs_build and not native_writer and staging == 0 and "candidateDatabaseBytes" not in missing:
        raise ValueError("a writing plan needs a nonzero candidate database estimate")
    if not needs_build:
        status = "PASS"
    elif missing:
        status = "UNKNOWN"
    elif (
        available < reserve
        or additional > MAX_INCREMENTAL_ADDITIONAL_BYTES
        or additional > effective
        or additional > runtime_budget
    ):
        status = "INSUFFICIENT"
    else:
        status = "PASS"
    return {
        "status": status,
        "missingEstimates": missing,
        "activeDatabaseBytes": active_database,
        "rollbackAdditionalBytes": 0,
        "stagingPolicy": ("journaled-in-place" if native_writer else "disposable-journal-off") if needs_build else None,
        "stagingDatabaseBytes": staging,
        "sqliteJournalBytes": sqlite_journal,
        "artifactsBytes": artifacts,
        "beforeCloneWorkspaceBytes": preparation,
        "workspaceBytes": workspace,
        "additionalBytes": additional,
        "maximumAdditionalBytes": MAX_INCREMENTAL_ADDITIONAL_BYTES,
        "effectiveAdditionalBudgetBytes": effective,
        "runtimeGuardAdditionalBudgetBytes": runtime_budget,
        "availableBytes": available,
        "guardReserveBytes": minimum_gib * GIB,
        "guardThresholdBytes": threshold,
        "requiredFreeBytes": required,
    }


def _main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dry-run", action="store_true", required=True)
    parser.add_argument("--data-root", type=Path, required=True)
    parser.add_argument("--inputs", type=Path, required=True, help="verified candidate input manifest")
    parser.add_argument("--minimum-free-gib", type=int, default=MINIMUM_FREE_GIB)
    parser.add_argument("--external-geometry-contract", type=Path)
    args = parser.parse_args()
    try:
        root = args.data_root.resolve(strict=True)
        pointer = root / "current-release"
        release = pointer.resolve(strict=True)
        if not pointer.is_symlink() or release.parent != (root / "releases").resolve(strict=True):
            raise ValueError("active release pointer must resolve to a unified release")
        release_id, inventory, baseline = load_baseline(release)
        payload = read_object(args.inputs)
        if payload.get("baselineReleaseID", release_id) != release_id:
            raise ValueError("verified inputs target a different baseline release")
        candidate = Manifest.parse(payload, baseline=False)
        if baseline is not None and "baselineReleaseID" in payload:
            from scripts.artifact_reuse_evidence import verified_baseline
            baseline = verified_baseline(release, baseline, candidate, Path(__file__).resolve().parents[1])
        removals = payload.get("removedSources", [])
        if not isinstance(removals, list):
            raise ValueError("removedSources must be an array of source IDs")
        removals = [identifier(key, "removed source ID") for key in removals]
        if len(set(removals)) != len(removals):
            raise ValueError("removedSources contains duplicate IDs")
        plan = build_plan(candidate, baseline, inventory, set(removals))
        geometry_report = {}
        geometry_contract = (
            read_object(args.external_geometry_contract)
            if args.external_geometry_contract is not None
            else payload.get("externalGeometryContract")
        )
        if geometry_contract is not None:
            from scripts.external_geometry_compatibility import planner_evidence

            geometry_report = {"externalGeometry": planner_evidence(
                object_value(geometry_contract, "external geometry contract"), candidate,
            )}
        apply_geometry_evidence(plan, geometry_report or None)
        database = release / "departures.sqlite"
        if database.is_symlink() or not database.is_file() or database.stat().st_size == 0:
            raise ValueError("active release has no local unified database")
        budget = disk_plan(plan, object_value(payload.get("diskEstimates", {}), "disk estimates"),
                           database.stat().st_size, free_bytes(root), args.minimum_free_gib)
        if pointer.resolve(strict=True) != release:
            raise ValueError("active release changed while planning")
        geometry_ready = not plan.get("geometryBlockers") and (
            not geometry_report or geometry_report["externalGeometry"]["mountReuseAllowed"]
        )
        sqlite_plan_ready = (
            plan["operation"] != Operation.FULL_REBUILD
            and not plan["blockers"]
            and not plan["fullRebuildReasons"]
            and budget["status"] == "PASS"
        )
        candidate_readiness = plan.get("candidateReadiness", "NOT_EVALUATED")
        candidate_ready = sqlite_plan_ready and candidate_readiness in {
            "READY", "READY_FOR_ARTIFACT_ONLY_ASSEMBLY", "READY_FOR_COMBINED_ASSEMBLY",
        }
        artifact_ready = not plan["artifactBlockers"] and plan.get("artifactPublicationSupported") is True
        ready = sqlite_plan_ready and geometry_ready and artifact_ready
        print(json.dumps({"stage": "incremental-build-plan", "dryRun": True, "baselineReleaseID": release_id,
                          "ready": ready, "sqlitePlanReady": sqlite_plan_ready,
                          "candidateReady": candidate_ready, "artifactReady": artifact_ready,
                          **plan, **geometry_report, "disk": budget}, sort_keys=True))
        return 0 if ready else 75
    except (OSError, ValueError) as error:
        parser.exit(2, f"incremental build planner: {error}\n")


def main() -> int:
    preview = argparse.ArgumentParser(add_help=False)
    preview.add_argument("--data-root", type=Path)
    preview.add_argument("--minimum-free-gib", type=int, default=MINIMUM_FREE_GIB)
    selected, _unknown = preview.parse_known_args()
    if selected.data_root is None:
        return _main()
    try:
        with operation_context(selected.data_root, selected.minimum_free_gib):
            return _main()
    except (OSError, ValueError, RuntimeError) as error:
        print(f"incremental build planner: {error}", file=sys.stderr)
        return 75


if __name__ == "__main__":
    raise SystemExit(main())
