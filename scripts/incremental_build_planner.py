"""Plan a unified departures.sqlite build from verified input evidence.

Created by Anton on 2026-11-30.
"""

from __future__ import annotations

import argparse
import json
import re
from dataclasses import dataclass, field
from datetime import date
from enum import Enum
from pathlib import Path

if __package__:
    from .disk_budget import GIB, MINIMUM_FREE_GIB, disposable_staging_peak_bytes, free_bytes, guard_threshold_bytes
else:
    from disk_budget import GIB, MINIMUM_FREE_GIB, disposable_staging_peak_bytes, free_bytes, guard_threshold_bytes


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

    @classmethod
    def parse(cls, payload: dict, *, baseline: bool) -> Source:
        components = {
            identifier(key, "component ID"): Archive.parse(object_value(value, "component evidence"))
            for key, value in object_value(payload.get("components", {}), "components").items()
        }
        archive = Archive.parse(payload, composite=bool(components) and not baseline)
        if components and (len(components) < 2 or archive.http_status is not None):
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
        return cls(archive, components, dependencies, window, coverage,
                   frozenset(operations) if operations is not None else None, live_recurring,
                   semantic_fingerprints)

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
    skipped_sources: dict[str, str] = field(default_factory=dict)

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
            skipped[source_id] = reason
        return cls(
            digest(payload.get("importerFingerprint"), "importer fingerprint"),
            digest(payload.get("databaseSchemaFingerprint"), "database schema fingerprint"),
            digest(payload.get("sharedInputsFingerprint"), "shared inputs fingerprint"),
            ownership,
            sources,
            skipped,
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
    if {key: source.archive.sha256 for key, source in baseline.sources.items()} != provenance:
        raise ValueError("incremental baseline differs from active release provenance")
    return release_id, set(provenance), baseline


def source_decision(source: Source, previous: Source | None, *, already_present: bool) -> dict:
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
    if any(archive.status == "unavailable" for archive in archives.values()):
        result["blockers"].append("verified-archive-unavailable")
    if source.window and (source.coverage is None or not source.coverage.covers(source.window)):
        result["blockers"].append("required-calendar-coverage-unproven")

    if previous is None:
        operation = Operation.FULL_REBUILD if already_present else Operation.ADD_SOURCE
        reason = "incremental-baseline-missing" if already_present else "source-added"
        changed = []
    else:
        changed = [key for key in DEPENDENCIES if source.dependencies[key] != previous.dependencies[key]]
        for key in changed:
            if key in SHARED_DEPENDENCIES:
                result["fullRebuildReasons"].append(f"{key}-changed")
        if not source.content_matches(previous):
            operation, reason = Operation.SCOPED_UPDATE, "source-checksum-or-components-changed"
        elif any(key != "calendar" for key in changed) or (previous.window is None) != (source.window is None):
            operation, reason = Operation.SCOPED_UPDATE, "structural-dependencies-changed"
        elif "calendar" in changed or (source.window and not previous.window.covers(source.window)):
            operation, reason = Operation.CALENDAR_ONLY, "calendar-window-or-dependencies-changed"
        else:
            operation, reason = Operation.REUSE, "verified-content-and-dependencies-match"
    if previous and previous.operations is not None and operation not in previous.operations:
        result["fullRebuildReasons"].append("operation-not-proven-by-bootstrap")
    stale = any(archive.status == "preserved-stale" for archive in archives.values())
    if result["blockers"]:
        operation, reason = Operation.FULL_REBUILD, "source-evidence-incomplete"
    return result | {
        "operation": Operation.PRESERVED_STALE if stale else operation,
        "work": operation,
        "reason": reason,
        "changedDependencies": changed,
    }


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

    skipped = {
        key: {"operation": Operation.SKIPPED_UNAVAILABLE, "reason": reason}
        for key, reason in sorted(candidate.skipped_sources.items())
    }
    # Removing unavailable data transactionally is not yet a scoped build operation.
    rebuild.extend(f"{key}:optional-source-became-unavailable" for key in sorted(inventory & skipped.keys()))
    decisions = {}
    for key, source in sorted(candidate.sources.items()):
        previous = baseline.sources.get(key) if baseline else None
        decision = source_decision(source, previous, already_present=key in inventory)
        if key in previous_skipped:
            decision["reason"] = "previously-unavailable-source-recovered"
        decisions[key] = decision
        blockers.extend(f"{key}:{reason}" for reason in decision["blockers"])
        rebuild.extend(f"{key}:{reason}" for reason in decision["fullRebuildReasons"])
    for key in sorted(removals - previous_skipped):
        if baseline and baseline.sources[key].operations is not None and Operation.REMOVE_SOURCE not in baseline.sources[key].operations:
            rebuild.append(f"{key}:removal-not-proven-by-bootstrap")
        decisions[key] = {"operation": Operation.REMOVE_SOURCE, "work": Operation.REMOVE_SOURCE,
                          "reason": "explicit-source-removal"}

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
    return {"operation": operation, "sources": decisions, "skippedSources": skipped,
            "blockers": blockers, "fullRebuildReasons": rebuild}


def disk_plan(plan: dict, estimates: dict, active_database: int, available: int, minimum_gib: int) -> dict:
    threshold = guard_threshold_bytes(minimum_gib)
    required_fields = {"candidateDatabaseBytes", "artifactsBytes", "workspaceBytes", "beforeCloneWorkspaceBytes"}
    if estimates.keys() - required_fields:
        raise ValueError("unknown disk estimate field")
    values = {key: byte_count(value, key) for key, value in estimates.items()}
    needs_build = plan["operation"] != Operation.NOOP
    missing = sorted(required_fields - values.keys()) if needs_build else []
    staging = values.get("candidateDatabaseBytes", 0) if needs_build else 0
    if needs_build and plan["operation"] != Operation.FULL_REBUILD:
        staging = max(staging, active_database)
    artifacts = values.get("artifactsBytes", 0) if needs_build else 0
    workspace = values.get("workspaceBytes", 0) if needs_build else 0
    preparation = values.get("beforeCloneWorkspaceBytes", 0) if needs_build else 0
    additional = disposable_staging_peak_bytes(
        database=staging, retained_artifacts=artifacts, preparation=preparation, staging_workspace=workspace,
    )
    required = (additional + threshold) if needs_build else 0
    if needs_build and staging == 0 and "candidateDatabaseBytes" not in missing:
        raise ValueError("a writing plan needs a nonzero candidate database estimate")
    return {
        "status": "UNKNOWN" if missing else "PASS" if available >= required else "INSUFFICIENT",
        "missingEstimates": missing,
        "activeDatabaseBytes": active_database,
        "rollbackAdditionalBytes": 0,
        "stagingPolicy": "disposable-journal-off" if needs_build else None,
        "stagingDatabaseBytes": staging,
        "sqliteJournalBytes": 0,
        "artifactsBytes": artifacts,
        "beforeCloneWorkspaceBytes": preparation,
        "workspaceBytes": workspace,
        "additionalBytes": additional,
        "availableBytes": available,
        "guardReserveBytes": minimum_gib * GIB,
        "guardThresholdBytes": threshold,
        "requiredFreeBytes": required,
    }


def main() -> int:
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
        if args.external_geometry_contract is not None:
            from scripts.external_geometry_compatibility import planner_evidence

            geometry_report = {"externalGeometry": planner_evidence(
                read_object(args.external_geometry_contract), candidate,
            )}
        database = release / "departures.sqlite"
        if database.is_symlink() or not database.is_file() or database.stat().st_size == 0:
            raise ValueError("active release has no local unified database")
        budget = disk_plan(plan, object_value(payload.get("diskEstimates", {}), "disk estimates"),
                           database.stat().st_size, free_bytes(root), args.minimum_free_gib)
        if pointer.resolve(strict=True) != release:
            raise ValueError("active release changed while planning")
        geometry_ready = not geometry_report or geometry_report["externalGeometry"]["mountReuseAllowed"]
        ready = not plan["blockers"] and budget["status"] == "PASS" and geometry_ready
        print(json.dumps({"stage": "incremental-build-plan", "dryRun": True, "baselineReleaseID": release_id,
                          "ready": ready, **plan, **geometry_report, "disk": budget}, sort_keys=True))
        return 0 if ready else 75
    except (OSError, ValueError) as error:
        parser.exit(2, f"incremental build planner: {error}\n")


if __name__ == "__main__":
    raise SystemExit(main())
