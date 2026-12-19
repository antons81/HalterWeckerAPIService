"""Run the verified incremental decision before the scheduled full importer."""

from __future__ import annotations

import argparse
from dataclasses import replace
import json
import os
import sys
import tempfile
import uuid
from contextlib import closing, contextmanager
from datetime import date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

from scripts.disk_budget import free_bytes
from scripts.incremental_build_planner import (
    Manifest,
    Operation,
    apply_geometry_evidence,
    build_plan,
    disk_plan,
    load_baseline,
    read_object,
)
from scripts.incremental_unified_sqlite import (
    execute as execute_sqlite_plan,
    execute_native_candidate,
    inspect_plan as inspect_sqlite_plan,
)
from scripts.incremental_workspace import workspace
from scripts.native_reader_coordination import ReaderCoordinationError, verify_native_readers
from scripts.provider_release_assembler import validate_candidate_release
from scripts.run_incremental_provider_pipeline import (
    build_incremental_candidate,
    full_chain_preflight,
    provider_selection_plan,
    service_dates,
)
from scripts.verified_upstream_manifest import (
    build_manifest,
    collect_online,
    configured_inputs,
)


def allocated_bytes(path: Path) -> int:
    """Return allocated blocks, counting each inode once."""
    total = 0
    seen: set[tuple[int, int]] = set()
    for current, directories, files in os.walk(path, followlinks=False):
        for name in (*directories, *files):
            item = Path(current, name)
            info = item.lstat()
            if item.is_symlink() or not item.is_file():
                continue
            identity = (info.st_dev, info.st_ino)
            if identity not in seen:
                seen.add(identity)
                total += info.st_blocks * 512
    return total


def write_json_atomic(path: Path, payload: dict) -> None:
    if path.exists() or path.is_symlink():
        raise ValueError("result path already exists")
    descriptor, temporary_name = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    temporary = Path(temporary_name)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8") as stream:
            descriptor = -1
            json.dump(payload, stream, sort_keys=True, indent=2)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
    finally:
        if descriptor >= 0:
            os.close(descriptor)
        temporary.unlink(missing_ok=True)


def result(status: str, reason: str, *, plan: dict | None = None, **extra) -> dict:
    operations: dict[str, int] = {}
    if plan:
        for decision in plan.get("sources", {}).values():
            operation = str(decision.get("effectiveWork", decision.get("operation", "UNKNOWN")))
            operations[operation] = operations.get(operation, 0) + 1
        for decision in plan.get("skippedSources", {}).values():
            operation = str(decision.get("operation", "SKIPPED_UNAVAILABLE"))
            operations[operation] = operations.get(operation, 0) + 1
    return {
        "schemaVersion": 1,
        "status": status,
        "reason": reason,
        "sqliteOperation": plan.get("sqliteOperation", plan.get("operation")) if plan else None,
        "artifactOperation": plan.get("artifactOperation") if plan else None,
        "providerOperationCounts": operations,
        "candidateReleaseDirectory": extra.get("candidateReleaseDirectory"),
        "activeReleaseID": extra.get("activeReleaseID"),
        "transactionJournal": extra.get("transactionJournal"),
        "disk": extra.get("disk"),
    }


@contextmanager
def workspace_environment(directory: Path):
    keys = (
        "TMPDIR",
        "SQLITE_TMPDIR",
        "HALTEWECKER_GTFS_VALIDATION_WORKSPACE",
        "HALTEWECKER_GTFS_FAILURE_EVENT",
        "KYIV_OPEN_DATA_CACHE_ROOT",
        "HALTEWECKER_KYIV_STALE_CACHE_ROOT",
        "HALTEWECKER_GTFS_EARLY_VALIDATION",
        "HALTEWECKER_UPSTREAM_VERIFICATION",
    )
    original_environment = {
        key: (key in os.environ, os.environ.get(key))
        for key in keys
    }
    original_tempdir = tempfile.tempdir
    workspace_path = str(directory.resolve(strict=True))
    os.environ["TMPDIR"] = workspace_path
    os.environ["SQLITE_TMPDIR"] = workspace_path
    os.environ["HALTEWECKER_GTFS_VALIDATION_WORKSPACE"] = workspace_path
    os.environ["HALTEWECKER_GTFS_FAILURE_EVENT"] = str(directory / "validation-event.json")
    os.environ["KYIV_OPEN_DATA_CACHE_ROOT"] = str(directory / "kyiv-cache")
    os.environ["HALTEWECKER_KYIV_STALE_CACHE_ROOT"] = str(directory / "cache")
    os.environ["HALTEWECKER_GTFS_EARLY_VALIDATION"] = "1"
    os.environ["HALTEWECKER_UPSTREAM_VERIFICATION"] = "1"
    tempfile.tempdir = workspace_path
    try:
        yield
    finally:
        for key, (was_present, value) in original_environment.items():
            if was_present:
                os.environ[key] = value or ""
            else:
                os.environ.pop(key, None)
        tempfile.tempdir = original_tempdir


def adopt_committed_release(release, metadata, baseline):
    """Use a committed full release without rewriting its historical evidence."""
    from scripts.artifact_reuse_evidence import verify_output_seals
    from scripts.incremental_unified_sqlite import assert_sealed
    from scripts.release_state import read_state

    state = read_state(release, release.name)
    files = state["candidateIntegrity"]["files"]
    if state["completedStage"] != "commit" or not baseline.ownership_verified:
        raise ValueError("uncommitted release or unverified ownership")
    for name in ("departures.sqlite", "stop-data"):
        if not files.get(name) or files[name] != baseline.artifact_digests.get(name):
            raise ValueError(f"checkpoint disagrees with bootstrap: {name}")
    assert_sealed(release / "departures.sqlite")
    from scripts.pipeline_observability import OperationMonitor
    with OperationMonitor("verify-legacy-baseline", stage="incremental-preflight",
                          release_id=release.name, interval_seconds=45):
        verify_output_seals(release, metadata)
    stop = read_object(release / "stop-data" / "manifest.json")
    if stop.get("releaseID") != release.name:
        raise ValueError("legacy stop-data release mismatch")
    return files["stop-data"]["sha256"]


def recover_identical_inputs(baseline, candidate):
    """Recover only evidence for identical bytes under identical dependencies."""
    from scripts.incremental_build_planner import _semantic_evidence_errors

    sources = dict(baseline.sources)
    for key, old in baseline.sources.items():
        new = candidate.sources.get(key)
        if (old.semantic_fingerprints is not None or new is None
                or old.dependencies != new.dependencies or old.source_role != new.source_role
                or old.artifact_dependencies != new.artifact_dependencies
                or new.archive.status != "verified" or not new.content_matches(old)
                or old.archive.sha256 != new.archive.sha256 or old.components or new.components
                or new.semantic_fingerprints is None or _semantic_evidence_errors(new)):
            continue
        sources[key] = replace(old, semantic_fingerprints=new.semantic_fingerprints)
    return replace(baseline, sources=sources)


def _published_provider_inputs(release: Path, metadata: dict) -> tuple[dict[str, str], dict[str, dict]]:
    checksums: dict[str, str] = {}
    components: dict[str, dict] = {}
    for field in ("sourceArtifacts", "inputProvenance"):
        entries = metadata.get(field, {})
        if not isinstance(entries, dict):
            continue
        for source_id, entry in entries.items():
            if isinstance(entry, dict) and isinstance(entry.get("sha256"), str):
                checksums.setdefault(source_id, entry["sha256"])

    for name in ("austrian-artifacts.json", "gtfs-artifacts.json", "custom-gtfs-artifacts.json"):
        path = release / name
        if path.is_symlink() or not path.is_file():
            continue
        try:
            document = read_object(path)
        except (OSError, ValueError, TypeError):
            continue
        for field in ("sources", "external", "supplemental"):
            entries = document.get(field, {})
            if isinstance(entries, list):
                entries = {
                    str(item.get("source")): item for item in entries
                    if isinstance(item, dict) and isinstance(item.get("source"), str)
                }
            if not isinstance(entries, dict):
                continue
            for source_id, entry in entries.items():
                if not isinstance(entry, dict):
                    continue
                if isinstance(entry.get("sha256"), str):
                    checksums.setdefault(str(source_id), entry["sha256"])
                rows = entry.get("componentSources", entry.get("components", []))
                if not isinstance(rows, list):
                    continue
                values = {}
                for item in rows:
                    if not isinstance(item, dict) or not isinstance(item.get("sha256"), str):
                        continue
                    component_id = item.get("componentID", item.get("year"))
                    if component_id is not None:
                        values[str(component_id)] = item
                if values:
                    components[str(source_id)] = values
    return checksums, components


def _baseline_from_published_checksums(candidate: Manifest, state: dict) -> Manifest | None:
    from dataclasses import replace

    from scripts.incremental_build_planner import Archive, Window

    checksums = state.get("sourceProvenance", {})
    component_records = state.get("sourceComponents", {})
    if not isinstance(checksums, dict):
        checksums = {}
    if not isinstance(component_records, dict):
        component_records = {}
    sources = {}
    for source_id, current in candidate.sources.items():
        old_components = component_records.get(source_id, {})
        if current.components:
            if set(old_components) != set(current.components):
                continue
            parsed_components = {}
            for component_id, current_archive in current.components.items():
                entry = old_components[component_id]
                parsed_components[component_id] = Archive(
                    entry["sha256"], None, None, "verified", None,
                )
            old_archive_sha = checksums.get(source_id, current.archive.sha256)
            archive = replace(current.archive, sha256=old_archive_sha,
                              status="verified", http_status=None)
            sources[source_id] = replace(
                current, archive=archive, components=parsed_components,
                window=Window.parse(state["databaseWindow"])
                if state.get("databaseWindow") else current.window,
                coverage=None, operations=None, semantic_fingerprints=None,
                sql_ownership_witness=None, published_output_evidence=None,
            )
            continue
        checksum = checksums.get(source_id)
        if not isinstance(checksum, str):
            continue
        archive = Archive(checksum, None, None, "verified", None)
        sources[source_id] = replace(
            current, archive=archive,
            window=Window.parse(state["databaseWindow"])
            if state.get("databaseWindow") else current.window,
            coverage=None, operations=None, semantic_fingerprints=None,
            sql_ownership_witness=None, published_output_evidence=None,
        )
    if not sources:
        return None
    return Manifest(
        candidate.importer,
        state.get("databaseSchemaFingerprint", candidate.database_schema),
        candidate.shared_inputs,
        False,
        sources,
        state.get("skippedSources", {}),
        Window.parse(state["databaseWindow"]) if state.get("databaseWindow") else None,
        {},
    )


def _window_record(window):
    if window is None:
        return None
    return {"validFrom": window.start.isoformat(), "validThrough": window.end.isoformat()}


def _baseline_manifest_payload(baseline: Manifest) -> dict:
    """Persist the checksum baseline already used by the current plan."""
    def archive_record(archive):
        return {
            "sha256": archive.sha256,
            "status": archive.status,
            "etag": archive.etag,
            "lastModified": archive.last_modified,
            "httpStatus": archive.http_status,
        }

    sources = {}
    for source_id, source in baseline.sources.items():
        entry = archive_record(source.archive)
        entry.update({
            "components": {name: archive_record(value) for name, value in source.components.items()},
            "dependencies": dict(source.dependencies),
            "publishedWindow": _window_record(source.window),
        })
        if source.coverage is not None:
            entry["coverage"] = _window_record(source.coverage)
        if source.live_recurring_fingerprint is not None:
            entry["scheduleFingerprint"] = source.live_recurring_fingerprint
            entry["calendarSemantics"] = "RECURRING_SCHEDULE"
        for key, value in (
            ("sourceRole", source.source_role),
            ("expectsSqlTripOwnership", source.expects_sql_trip_ownership),
            ("sqlOwnershipWitness", source.sql_ownership_witness),
            ("namespace", source.namespace),
            ("publishedOutputEvidence", source.published_output_evidence),
            ("calendarEvidence", source.calendar_evidence),
            ("mergeGroup", source.merge_group),
            ("artifactAdapter", source.artifact_adapter),
            ("artifactDependencies", source.artifact_dependencies),
            ("artifactGroup", source.artifact_group),
        ):
            if value is not None:
                entry[key] = value
        if source.merge_group_members:
            entry["mergeGroupMembers"] = list(source.merge_group_members)
        if source.artifact_operations is not None:
            entry["artifactOperations"] = sorted(source.artifact_operations)
        if source.artifact_optional:
            entry["artifactOptional"] = True
        sources[source_id] = entry

    return {
        "schemaVersion": 1,
        "importerFingerprint": baseline.importer,
        "databaseSchemaFingerprint": baseline.database_schema,
        "sharedInputsFingerprint": baseline.shared_inputs,
        "ownershipVerified": bool(baseline.ownership_verified),
        "sources": sources,
        "skippedSources": baseline.skipped_sources,
        "databaseWindow": _window_record(baseline.calendar_window),
        "artifactDigests": baseline.artifact_digests,
    }


def baseline_compatibility(data_root: Path, pointer: Path, repository: Path) -> tuple[Path | None, dict, str]:
    try:
        release = pointer.resolve(strict=True)
        expected_parent = (data_root / "releases").resolve(strict=True)
        allowed_parents = {expected_parent, expected_parent / "incremental"}
        if not pointer.is_symlink() or release.parent not in allowed_parents:
            return None, {}, "active-release-pointer-is-not-a-unified-release"
        metadata_path = release / "release-metadata.json"
        if metadata_path.is_symlink() or not metadata_path.is_file():
            return None, {}, "active-release-metadata-missing"
        metadata = read_object(metadata_path)
        active_database = release / "departures.sqlite"
        if active_database.is_symlink() or not active_database.is_file() or active_database.stat().st_size == 0:
            return None, {}, "active-unified-sqlite-missing"
        from scripts.incremental_unified_sqlite import REQUIRED_INDEXES, assert_sealed, open_readonly, schema
        from scripts.static_departures_ownership import OWNERSHIP_SCHEMA_VERSION, has_ownership_schema
        from scripts.validate_release_consistency import validate_release

        assert_sealed(active_database)
        validate_release(release, active_database)
        with closing(open_readonly(active_database)) as connection:
            sqlite_metadata = dict(connection.execute("SELECT key, value FROM metadata"))
            indexes = {name for kind, name, _, _ in schema(connection) if kind == "index"}
            if not has_ownership_schema(connection) or not REQUIRED_INDEXES <= indexes:
                return None, {}, "active-sqlite-provider-ownership-unavailable"
            if connection.execute(
                "SELECT value FROM ownership_metadata WHERE key='schemaVersion'"
            ).fetchone() != (OWNERSHIP_SCHEMA_VERSION,):
                return None, {}, "active-sqlite-ownership-schema-incompatible"
            schema_payload = schema(connection)
            from scripts.artifact_provenance import canonical_content_provenance

            schema_fingerprint, _ = canonical_content_provenance(schema_payload, identity="sqlite-schema")
            database_window = None
            valid_from, valid_through = sqlite_metadata.get("validFrom"), sqlite_metadata.get("validThrough")
            if valid_from and valid_through:
                database_window = {"validFrom": valid_from, "validThrough": valid_through}
            if sqlite_metadata.get("releaseID") != release.name:
                return None, {}, "active-sqlite-release-identity-mismatch"
        release_id, inventory, baseline = load_baseline(release)
        if release_id != metadata.get("releaseID"):
            return None, {}, "active-release-metadata-identity-mismatch"
        source_release = release / "release.json"
        stop_data_link = release / "stop-data"
        source_manifest = {}
        if source_release.exists() or source_release.is_symlink():
            if source_release.is_symlink() or not source_release.is_file():
                return None, {}, "active-release-manifest-invalid"
            source_manifest = read_object(source_release)
            if source_manifest.get("releaseID") != release.name:
                return None, {}, "active-release-manifest-identity-mismatch"
        if not stop_data_link.exists():
            return None, {}, "active-stop-data-missing"
        stop_data_path = stop_data_link.resolve(strict=True)
        stop_manifest = read_object(stop_data_path / "manifest.json")
        if stop_manifest.get("releaseID") != release.name:
            return None, {}, "active-stop-data-release-identity-mismatch"
        checksums, components = _published_provider_inputs(release, metadata)
        return release, {
            "inventory": inventory,
            "baseline": baseline,
            "releaseID": release_id,
            "database": active_database,
            "stopData": stop_data_path,
            "sourceProvenance": checksums,
            "sourceComponents": components,
            "databaseWindow": database_window,
            "databaseSchemaFingerprint": baseline.database_schema if baseline else schema_fingerprint,
            "releaseManifest": source_manifest,
        }, "compatible"
    except (OSError, ValueError, TypeError, KeyError) as error:
        return None, {}, f"bootstrap-baseline-invalid:{type(error).__name__}"


def attach_input_paths(payload: dict, records: dict) -> None:
    for source_id, record in records.items():
        target = payload.get("sources", {}).get(source_id)
        if not isinstance(target, dict):
            continue
        path = record.get("path")
        if isinstance(path, str) and path:
            target["path"] = path
        component_paths = {
            str(item.get("componentID")): item.get("path")
            for item in record.get("componentSources", ())
            if isinstance(item, dict) and isinstance(item.get("path"), str)
        }
        components = target.get("components")
        if isinstance(components, dict):
            for component_id, component in components.items():
                if isinstance(component, dict) and component_id in component_paths:
                    component["path"] = component_paths[component_id]


def _without_local_paths(value):
    if isinstance(value, dict):
        return {key: _without_local_paths(item) for key, item in value.items() if key != "path"}
    if isinstance(value, list):
        return [_without_local_paths(item) for item in value]
    return value


def source_freshness_payload(payload: dict, artifact_manifest: dict) -> dict:
    artifact_groups: dict[str, dict] = {}
    for group in ("sources", "external", "supplemental"):
        entries = artifact_manifest.get(group)
        if not isinstance(entries, dict):
            continue
        compact_entries = {}
        for source_id, entry in sorted(entries.items()):
            if not isinstance(entry, dict):
                continue
            compact_entries[source_id] = _without_local_paths(entry)
        artifact_groups[group] = compact_entries

    verified_sources: dict[str, dict] = {}
    for source_id, entry in sorted(payload.get("sources", {}).items()):
        if not isinstance(entry, dict):
            continue
        verified_sources[source_id] = _without_local_paths({
            "sourceID": source_id,
            "sourceRole": entry.get("sourceRole"),
            "status": entry.get("status"),
            "sha256": entry.get("sha256"),
            "components": entry.get("components", {}),
            "dependencies": entry.get("dependencies"),
            "configurationFingerprint": entry.get("configurationFingerprint"),
            "provenance": entry.get("provenance"),
            "validation": entry.get("validation"),
            "requiredWindow": entry.get("requiredWindow"),
            "coverage": entry.get("coverage"),
            "calendarEvidence": entry.get("calendarEvidence"),
            "reason": entry.get("reason"),
        })
    return {
        "schemaVersion": 1,
        "baselineReleaseID": payload.get("baselineReleaseID"),
        "requiredCalendarWindow": payload.get("requiredCalendarWindow"),
        **artifact_groups,
        "verifiedSources": verified_sources,
        "skippedSources": payload.get("skippedSources", {}),
    }


def plan_candidate(repository: Path, active_release: Path, baseline_state: dict,
                   payload: dict, geometry_contract: Path | None) -> dict:
    candidate = Manifest.parse(payload, baseline=False)
    baseline = baseline_state.get("baseline")
    if baseline is None:
        baseline = _baseline_from_published_checksums(candidate, baseline_state)
    plan = build_plan(candidate, baseline, baseline_state["inventory"], set())
    geometry_report = {}
    if geometry_contract is not None:
        from scripts.external_geometry_compatibility import planner_evidence

        geometry_report = {"externalGeometry": planner_evidence(read_object(geometry_contract), candidate)}
    apply_geometry_evidence(plan, geometry_report or None)
    return plan


def operation_counts(plan: dict) -> dict[str, int]:
    counts: dict[str, int] = {}
    for row in plan.get("sources", {}).values():
        operation = str(row.get("effectiveWork", row.get("operation", "UNKNOWN")))
        counts[operation] = counts.get(operation, 0) + 1
    for row in plan.get("skippedSources", {}).values():
        operation = str(row.get("operation", "SKIPPED_UNAVAILABLE"))
        counts[operation] = counts.get(operation, 0) + 1
    return counts


def eligible_for_calendar_only(plan: dict) -> tuple[bool, str]:
    if plan.get("operation") != Operation.CALENDAR_ONLY:
        return False, "operation-not-calendar-only"
    if plan.get("artifactOnly") or plan.get("artifactOperation") not in {"REUSE", "NOT_APPLICABLE"}:
        return False, "calendar-plan-has-artifact-work"
    for key in ("blockers", "fullRebuildReasons", "artifactBlockers"):
        if plan.get(key):
            return False, f"planner-{key}-present"
    allowed = {
        Operation.REUSE.value,
        Operation.CALENDAR_ONLY.value,
        Operation.PRESERVED_STALE.value,
        Operation.SKIPPED_UNAVAILABLE.value,
    }
    unsupported = sorted({
        str(row.get("effectiveWork", row.get("operation", "UNKNOWN")))
        for row in plan.get("sources", {}).values()
        if str(row.get("effectiveWork", row.get("operation", "UNKNOWN"))) not in allowed
    })
    if unsupported:
        return False, "unsupported-provider-work:" + ",".join(unsupported)
    return True, "calendar-only-capabilities-proven"


def eligible_for_scoped_update(plan: dict) -> tuple[bool, str]:
    if plan.get("operation") != Operation.SCOPED_UPDATE:
        return False, "operation-not-scoped-update"
    if plan.get("sqliteOperation", plan.get("operation")) != Operation.SCOPED_UPDATE:
        return False, "sqlite-operation-not-scoped-update"
    if plan.get("artifactOnly"):
        return False, "scoped-plan-is-artifact-only"
    if plan.get("artifactOperation") not in {
        "REUSE", "NOT_APPLICABLE", "ARTIFACT_REBUILD", "CALENDAR_ONLY",
    }:
        return False, "scoped-plan-has-unsupported-artifact-operation"
    for key in ("blockers", "fullRebuildReasons", "artifactBlockers"):
        if plan.get(key):
            return False, f"planner-{key}-present"
    allowed = {
        Operation.REUSE.value,
        Operation.CALENDAR_ONLY.value,
        Operation.SCOPED_UPDATE.value,
        Operation.PRESERVED_STALE.value,
        Operation.SKIPPED_UNAVAILABLE.value,
    }
    work = {
        str(row.get("effectiveWork", row.get("operation", "UNKNOWN")))
        for row in plan.get("sources", {}).values()
    }
    unsupported = sorted(work - allowed)
    if unsupported:
        return False, "unsupported-provider-work:" + ",".join(unsupported)
    if Operation.SCOPED_UPDATE.value not in work:
        return False, "scoped-plan-has-no-provider-update"
    return True, "scoped-update-capabilities-proven"


def forecast_calendar_artifacts(repository: Path, stop_data: Path, gtfs_artifacts: Path,
                                active_release: Path, normalized_root: Path,
                                static_root: Path, provider_ids: tuple[str, ...],
                                runtime_ids: tuple[str, ...], dates: list[date],
                                verified_sources: dict | None = None) -> dict:
    from scripts.estimate_provider_disk import forecast_provider_allocations

    selection = provider_selection_plan(repository, provider_ids=provider_ids)
    plan = full_chain_preflight(
        repository_root=repository,
        stop_data_root=stop_data,
        normalized_cache_root=normalized_root,
        static_artifact_root=static_root,
        dates=dates,
        provider_ids=tuple(selection["selectedProviders"]),
        raw_snapshot=None,
        runtime_provider_ids=runtime_ids,
        gtfs_artifacts=read_object(gtfs_artifacts),
        verified_sources=verified_sources,
    )
    forecast = forecast_provider_allocations(
        plan,
        active_release,
        normalized_cache_root=normalized_root,
    )
    common = active_release / "common.sqlite"
    common_allocated = common.stat().st_blocks * 512 if common.is_file() else 0
    forecast["commonDatabaseBytes"] = common_allocated
    forecast["additionalBytes"] += common_allocated + 8 * 1024 * 1024
    return forecast


def run(args) -> dict:
    root = args.data_root.resolve(strict=True)
    from scripts.native_incremental_transaction import (
        LOCK_NAME, TRANSACTION_ROOT, reader_lease, recover_all,
    )
    transaction_root = root / TRANSACTION_ROOT
    if transaction_root.exists() or transaction_root.is_symlink():
        recover_all(root)
    lock_path = root / LOCK_NAME
    if lock_path.exists() or lock_path.is_symlink():
        with reader_lease(root):
            pass
    from scripts.artifact_reuse_evidence import reuse_database_seals

    with reuse_database_seals():
        return _run_with_stable_baseline(args)


def _native_calendar_only_safe(plan: dict, inspected: dict) -> tuple[bool, str]:
    if plan.get("operation") != Operation.CALENDAR_ONLY:
        return False, "not-calendar-only"
    if plan.get("artifactOperation") not in {"REUSE", "NOT_APPLICABLE", None}:
        return False, "artifact-operation-requires-release-assembly"
    if plan.get("artifactBlockers"):
        return False, "artifact-evidence-is-incomplete"
    if any(
        decision.get("operation") not in {"REUSE", "NOT_APPLICABLE"}
        for decision in plan.get("artifactSources", {}).values()
        if isinstance(decision, dict)
    ):
        return False, "provider-artifact-operation-requires-release-assembly"
    work = inspected.get("work", {})
    if not work or set(work.values()) - {Operation.REUSE, Operation.CALENDAR_ONLY}:
        return False, "sqlite-work-is-not-calendar-only"
    calendar_providers = [
        provider for provider, operation in work.items()
        if operation == Operation.CALENDAR_ONLY
    ]
    if not calendar_providers:
        return False, "calendar-update-has-no-provider-scope"
    candidate = inspected["candidate"]
    baseline = inspected.get("baseline")
    if baseline is None:
        return False, "published-provider-baseline-is-missing"
    for provider in calendar_providers:
        current = candidate.sources.get(provider)
        previous = baseline.sources.get(provider)
        if (
            current is None or previous is None
            or not current.content_matches(previous)
            or any(item.status != "verified" or not isinstance(item.sha256, str)
                   for item in current.archives().values())
        ):
            return False, f"{provider}:calendar-input-is-not-identical-to-published-baseline"
    return True, "verified-calendar-only-inputs"


def _native_calendar_journal_estimate(provider_count: int) -> int:
    # This is a conservative reservation estimate. The transaction's runtime
    # progress handler remains authoritative and aborts before the reserve.
    return min(30 * 1024**3, max(16 * 1024**2, provider_count * 64 * 1024**2))


def _native_scoped_safe(plan: dict, inspected: dict, release_manifest: dict,
                        legacy_freshness: dict | None = None) -> tuple[bool, str]:
    """Run provider-scoped SQL work from checksum-verified inputs."""
    if not eligible_for_scoped_update(plan)[0]:
        return False, "scoped-plan-not-eligible"
    if plan.get("artifactOperation") not in {"REUSE", "NOT_APPLICABLE", None}:
        return False, "scoped-artifacts-require-rebuild"
    if any(isinstance(row, dict) and row.get("operation") not in {"REUSE", "NOT_APPLICABLE"}
           for row in plan.get("artifactSources", {}).values()):
        return False, "scoped-artifacts-require-rebuild"
    freshness = release_manifest.get("sourceFreshness")
    work = inspected.get("work", {})
    if not work or set(work.values()) - {Operation.REUSE, Operation.CALENDAR_ONLY, Operation.SCOPED_UPDATE}:
        return False, "scoped-work-is-not-closed"
    if Operation.SCOPED_UPDATE not in work.values():
        return False, "scoped-work-is-empty"
    baseline = inspected.get("baseline")
    candidate = inspected.get("candidate")
    if baseline is None or candidate is None:
        return False, "scoped-baseline-is-missing"
    for provider, operation in work.items():
        if operation not in {Operation.SCOPED_UPDATE, Operation.CALENDAR_ONLY}:
            continue
        previous = baseline.sources.get(provider)
        current = candidate.sources.get(provider)
        if previous is None or current is None:
            return False, f"{provider}:scoped-input-contract-is-incomplete"
        if any(previous.dependencies.get(name) != current.dependencies.get(name)
               for name in ("namespace", "ownership")):
            return False, f"{provider}:provider-ownership-contract-changed"
        if any(item.status != "verified" or not isinstance(item.sha256, str)
               for item in current.archives().values()):
            return False, f"{provider}:scoped-input-is-not-available-and-verified"
        if operation == Operation.CALENDAR_ONLY and not current.content_matches(previous):
            return False, f"{provider}:mixed-calendar-input-changed"
        if operation == Operation.SCOPED_UPDATE:
            raw = inspected.get("payload", {}).get("sources", {}).get(provider, {})
            calendar = raw.get("calendarEvidence") or {}
            if raw.get("validation") != "passed":
                return False, f"{provider}:scoped-input-evidence-is-unverified"
            if current.window is not None and calendar.get("complete") is not True:
                return False, f"{provider}:scoped-calendar-coverage-is-incomplete"
    return True, "verified-scoped-inputs-and-reusable-artifacts"


def _run_with_stable_baseline(args) -> dict:
    repository = args.repository.resolve(strict=True)
    data_root = args.data_root.resolve(strict=True)
    pointer = args.baseline
    active_release, baseline_state, baseline_status = baseline_compatibility(
        data_root, pointer, repository,
    )
    if active_release is None:
        return result("FULL_FALLBACK", baseline_status)

    reference_date = datetime.now(ZoneInfo("Europe/Vienna")).date()
    calendar_window = service_dates(
        valid_from=reference_date,
        window_days=args.window_days,
    )
    window_start, window_through = calendar_window[0], calendar_window[-1]
    provider_ids = tuple(item for item in args.provider_ids.split(",") if item)
    runtime_ids = tuple(item for item in args.runtime_provider_ids.split(",") if item)
    if not provider_ids or not runtime_ids:
        return result("FULL_FALLBACK", "incremental-provider-selection-is-empty")

    with workspace(args.workspace_parent, ".phase510-upstream-") as (work_root, _lease):
        manifest_args = argparse.Namespace(
            online=True,
            offline_inputs=None,
            baseline=active_release,
            valid_from=window_start.isoformat(),
            valid_through=window_through.isoformat(),
            workspace_parent=args.workspace_parent,
            seed_cache=args.seed_cache,
            seed_kyiv_cache=args.seed_kyiv_cache,
            mvo_env=args.mvo_env,
            external_geometry_contract=args.external_geometry_contract,
            maximum_workspace_gib=70,
        )
        try:
            with workspace_environment(work_root):
                records = collect_online(manifest_args, work_root)
                payload = build_manifest(manifest_args, work_root, records=records)
        except Exception as error:
            raise RuntimeError(f"verified-upstream-inputs-failed:{type(error).__name__}") from None

        attach_input_paths(payload, records)
        inputs_path = work_root / "planner-inputs.json"
        inputs_path.write_text(json.dumps(payload, sort_keys=True) + "\n", encoding="utf-8")
        plan = plan_candidate(
            repository,
            active_release,
            baseline_state,
            payload,
            args.external_geometry_contract,
        )
        if plan.get("operation") == Operation.NOOP and not plan.get("artifactOnly"):
            if any(
                plan.get(key)
                for key in (
                    "blockers",
                    "fullRebuildReasons",
                    "artifactBlockers",
                )
            ):
                return result("FULL_FALLBACK", "noop-plan-has-unresolved-blockers", plan=plan)
            if pointer.resolve(strict=True) != active_release:
                raise RuntimeError("active-release-changed-during-noop-planning")
            return result("NOOP", "verified-inputs-and-output-evidence-are-unchanged", plan=plan)

        operation = plan.get("operation")
        if operation == Operation.CALENDAR_ONLY:
            eligible, eligibility_reason = eligible_for_calendar_only(plan)
            candidate_reason = "verified-calendar-only-candidate-assembled"
        elif operation == Operation.SCOPED_UPDATE:
            eligible, eligibility_reason = eligible_for_scoped_update(plan)
            candidate_reason = "verified-scoped-update-candidate-assembled"
        else:
            return result(
                "FULL_FALLBACK",
                "incremental-operation-not-supported:" + str(operation),
                plan=plan,
            )
        if not eligible:
            return result("FULL_FALLBACK", eligibility_reason, plan=plan)

        artifact_manifest = work_root / "inputs" / "gtfs-artifacts.json"
        if not artifact_manifest.is_file():
            return result("FULL_FALLBACK", "verified-upstream-artifact-manifest-missing", plan=plan)
        sqlite_inspection = None
        native_safe = False
        native_reason = "operation-does-not-qualify-for-native-update"
        if (
            operation in {Operation.CALENDAR_ONLY, Operation.SCOPED_UPDATE}
            and plan.get("artifactOperation") in {"REUSE", "NOT_APPLICABLE", None}
        ):
            try:
                sqlite_inspection = inspect_sqlite_plan(data_root, inputs_path)
                if operation == Operation.CALENDAR_ONLY:
                    native_safe, native_reason = _native_calendar_only_safe(plan, sqlite_inspection)
                else:
                    native_safe, native_reason = _native_scoped_safe(
                        plan, sqlite_inspection, baseline_state.get("releaseManifest", {}),
                        baseline_state.get("legacyFreshness") if baseline_state.get("adopted") else None,
                    )
            except Exception as error:
                # The detached candidate path remains the safe fallback when
                # a baseline cannot satisfy the narrower active-writer contract.
                native_reason = f"native-writer-preflight-failed:{type(error).__name__}"
        if os.environ.get("HALTEWECKER_ACTIVATION_DRY_RUN") == "1":
            native_safe = False
            native_reason = "activation-dry-run"
        if native_safe:
            assert sqlite_inspection is not None
            try:
                verify_native_readers(data_root)
            except (ReaderCoordinationError, OSError, KeyError) as error:
                return result("BLOCKED", f"native-reader-coordination-unverified:{type(error).__name__}", plan=plan)
            required_window = payload.get("requiredCalendarWindow")
            if not isinstance(required_window, dict):
                return result("FULL_FALLBACK", "native-calendar-update-window-is-missing", plan=plan)
            calendar_providers = sorted(
                provider for provider, operation in sqlite_inspection["work"].items()
                if operation == Operation.CALENDAR_ONLY
            )
            scoped_providers = sorted(
                provider for provider, work in sqlite_inspection["work"].items()
                if work == Operation.SCOPED_UPDATE
            )
            journal_estimate = (30 * 1024**3 if scoped_providers else
                                _native_calendar_journal_estimate(len(calendar_providers)))
            workspace_bytes = allocated_bytes(work_root)
            native_estimates = {
                "sqliteJournalBytes": journal_estimate,
                "artifactsBytes": 0,
                "workspaceBytes": workspace_bytes,
                "beforeCloneWorkspaceBytes": 0,
            }
            native_budget = disk_plan(
                plan,
                native_estimates,
                sqlite_inspection["database"].stat().st_blocks * 512,
                free_bytes(data_root) + workspace_bytes,
                args.minimum_free_gib,
                native_writer=True,
            )
            if native_budget.get("status") != "PASS":
                return result(
                    "FULL_FALLBACK",
                    "incremental-native-disk-budget-" + str(native_budget.get("status")),
                    plan=plan,
                    disk=native_budget,
                )

            source_checksums = {
                provider: sqlite_inspection["candidate"].sources[provider].archive.sha256
                for provider in calendar_providers
            }
            calendar_evidence_updates = {
                provider: {
                    key: value for key, value in sqlite_inspection["calendarEvidence"].get(provider, {}).items()
                    if key != "expectedRawSHA256"
                }
                for provider in calendar_providers
            }
            replacements = []
            source_updates = {}
            freshness_sha = None
            if scoped_providers:
                from scripts.native_incremental_transaction import ArtifactReplacement

                freshness_path = work_root / "source-freshness.json"
                freshness_path.write_text(json.dumps(
                    source_freshness_payload(payload, read_object(artifact_manifest)),
                    ensure_ascii=False, sort_keys=True,
                ) + "\n", encoding="utf-8")
                import hashlib
                freshness_sha = hashlib.sha256(freshness_path.read_bytes()).hexdigest()
                replacements.append(ArtifactReplacement(freshness_path, "gtfs-artifacts.json"))
                source_updates = {
                    provider: {
                        "previousSHA256": sqlite_inspection["baseline"].sources[provider].archive.sha256,
                        "inputSHA256": sqlite_inspection["candidate"].sources[provider].archive.sha256,
                    } for provider in scoped_providers
                }
            job = {
                "releaseID": active_release.name,
                "baselineReleaseID": sqlite_inspection["releaseID"],
                "baselineIdentity": sqlite_inspection["baselineIdentity"],
                "baselineManifestRecord": sqlite_inspection["manifestRecord"],
                "legacyFreshness": baseline_state.get("legacyFreshness") if baseline_state.get("adopted") else None,
                "databaseVersion": uuid.uuid4().hex,
                "databaseWindow": required_window,
                "estimatedJournalBytes": journal_estimate,
                "work": sqlite_inspection["work"],
                "adapters": sqlite_inspection["adapters"],
                "calendarAdapters": sqlite_inspection["calendarAdapters"],
                "windows": sqlite_inspection["windows"],
                "calendarEvidence": sqlite_inspection["calendarEvidence"],
                "resealEvidence": {
                    "calendarProviders": calendar_providers,
                    "baselineManifest": _baseline_manifest_payload(sqlite_inspection["baseline"]),
                    "expectedInputSHA256": source_checksums,
                    "calendarEvidence": calendar_evidence_updates,
                    "databaseWindow": required_window,
                    "scopedSources": source_updates,
                    "freshnessSHA256": freshness_sha,
                    # A published full release without release.json is a valid
                    # starting point after the ordinary release checks pass.
                    "legacyCommittedRelease": not (active_release / "release.json").is_file(),
                },
            }
            operation_id = ("scoped-" if scoped_providers else "calendar-") + uuid.uuid4().hex
            native_result = execute_native_candidate(
                data_root,
                active_release,
                job,
                operation_id,
                replacements,
                allow_active=True,
            )
            if native_result.get("status") != "ACTIVE_UPDATED":
                raise RuntimeError("native writer did not update the active release")
            if pointer.resolve(strict=True) != active_release:
                raise RuntimeError("active release changed during native calendar update")
            return result(
                "ACTIVE_UPDATED",
                native_reason,
                plan=plan,
                activeReleaseID=active_release.name,
                transactionJournal=native_result["journal"],
                disk={
                    "planner": native_budget,
                    "nativeWriter": native_result.get("metrics"),
                    "activeSQLiteCopied": False,
                },
            )

        # An unverified native update must not silently clone the unified database.
        return result("FULL_FALLBACK", native_reason, plan=plan)


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repository", type=Path, required=True)
    parser.add_argument("--data-root", type=Path, required=True)
    parser.add_argument("--release-id", required=True)
    parser.add_argument("--baseline", type=Path, required=True)
    parser.add_argument("--workspace-parent", type=Path, required=True)
    parser.add_argument("--seed-cache", type=Path, required=True)
    parser.add_argument("--seed-kyiv-cache", type=Path, required=True)
    parser.add_argument("--mvo-env", type=Path, required=True)
    parser.add_argument("--window-days", type=int, default=15)
    parser.add_argument("--provider-ids", required=True)
    parser.add_argument("--runtime-provider-ids", required=True)
    parser.add_argument("--normalized-cache-root", type=Path, required=True)
    parser.add_argument("--static-artifact-root", type=Path, required=True)
    parser.add_argument("--minimum-free-gib", type=int, default=25)
    parser.add_argument("--external-geometry-contract", type=Path)
    parser.add_argument("--result", type=Path, required=True)
    parser.add_argument("--incremental-releases-root", type=Path)
    return parser.parse_args(argv)


def main() -> int:
    args = parse_args()
    if args.window_days < 1:
        raise SystemExit("window days must be positive")
    if args.minimum_free_gib < 25:
        raise SystemExit("incremental mode requires at least 25 GiB free space")
    if not args.seed_kyiv_cache.is_dir():
        args.seed_kyiv_cache = None
    args.incremental_releases_root = (
        args.incremental_releases_root or args.data_root / "releases" / "incremental"
    ).resolve()
    try:
        report = run(args)
    except Exception as error:
        report = result("FAIL", f"{type(error).__name__};see-pipeline-diagnostics")
        write_json_atomic(args.result, report)
        print("[EarlyIncremental] " + json.dumps(report, sort_keys=True), file=sys.stderr, flush=True)
        return 1
    write_json_atomic(args.result, report)
    print("[EarlyIncremental] " + json.dumps(report, sort_keys=True), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
