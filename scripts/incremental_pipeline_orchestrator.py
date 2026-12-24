"""Run the verified incremental decision before the scheduled full importer."""

from __future__ import annotations

import argparse
import fcntl
import hashlib
from dataclasses import replace
import json
import os
import re
import shutil
import sys
import tempfile
import traceback
import uuid
import zipfile
from contextlib import closing, contextmanager
from datetime import date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

from scripts.disk_budget import MAX_INCREMENTAL_ADDITIONAL_BYTES, free_bytes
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
from scripts.pipeline_observability import emit_event
from scripts.provider_release_assembler import validate_candidate_release
from scripts.run_incremental_provider_pipeline import (
    DEFAULT_WINDOW_DAYS,
    build_incremental_candidate,
    full_chain_preflight,
    provider_selection_plan,
    service_dates,
)
from scripts.verified_upstream_manifest import (
    build_manifest,
    collect_online,
    collect_offline_cached,
    configured_inputs,
    persist_verified_cache_heads,
)


def external_stop_package_dependency_fingerprint(archive) -> str:
    """Fingerprint stop-package inputs without binding the cache to schedules."""
    from scripts.external_gtfs import _source_iter_table

    names = set(archive.namelist())
    if "stops.txt" not in names or "stop_times.txt" not in names:
        raise ValueError("GTFS input is missing stops.txt or stop_times.txt")
    digest = hashlib.sha256(b"external-stop-package-input-v2\0")
    with archive.open("stops.txt") as stop_file:
        stop_bytes = stop_file.read()
    digest.update(len(stop_bytes).to_bytes(8, "big"))
    digest.update(stop_bytes)
    served_stop_ids = sorted({
        str(row.get("stop_id", "") or "").strip()
        for row in _source_iter_table(archive, "stop_times.txt", None)
        if str(row.get("stop_id", "") or "").strip()
    })
    digest.update(len(served_stop_ids).to_bytes(8, "big"))
    for stop_id in served_stop_ids:
        encoded = stop_id.encode("utf-8")
        digest.update(len(encoded).to_bytes(8, "big"))
        digest.update(encoded)
    return digest.hexdigest()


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


def write_json_atomic(path: Path, payload: dict, *, replace_existing: bool = False) -> None:
    if path.is_symlink() or (path.exists() and (not replace_existing or not path.is_file())):
        raise ValueError("result path already exists or is unsafe")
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
    operations = operation_counts(plan) if plan else {}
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
        "errorDiagnostics": extra.get("errorDiagnostics"),
        "cachePersistence": extra.get("cachePersistence") or (plan or {}).get("cachePersistence"),
    }


def plan_diagnostics(plan: dict, payload: dict, inventory: set[str]) -> dict:
    """Keep decisions and reasons without input URLs, paths or credentials."""
    def decisions(rows):
        return {
            key: {
                "operation": row.get("operation"),
                "effectiveWork": row.get("effectiveWork"),
                "reason": safe_exception_detail(ValueError(str(row.get("reason", "")))),
                "publishedInputPresent": key in inventory,
                "classification": payload.get("skippedSources", {}).get(key, {}).get("classification"),
                "publishedOutputVerified": row.get("publishedOutputVerified"),
                "calendarCoverageStatus": (row.get("calendarCoverage") or {}).get("status"),
                "artifactOutputWindow": payload.get("sources", {}).get(key, {}).get("artifactOutputWindow"),
                "blockers": [safe_exception_detail(ValueError(str(value)))
                             for value in row.get("blockers", [])],
            }
            for key, row in sorted(rows.items())
        }

    return {
        "schemaVersion": 1,
        "baselineReleaseID": payload.get("baselineReleaseID"),
        "requiredCalendarWindow": payload.get("requiredCalendarWindow"),
        "sqliteOperation": plan.get("sqliteOperation", plan.get("operation")),
        "artifactOperation": plan.get("artifactOperation"),
        "geometryOperation": plan.get("geometryOperation"),
        "candidateReadiness": plan.get("candidateReadiness"),
        "cachePersistence": plan.get("cachePersistence"),
        "nativeDiskBudget": plan.get("nativeDiskBudget"),
        "nativeArtifactTargets": plan.get("nativeArtifactTargets", []),
        "preservedArtifactGroups": plan.get("preservedArtifactGroups", []),
        "preservedArtifactSources": plan.get("preservedArtifactSources", []),
        "deferredArtifactBlockers": plan.get("deferredArtifactBlockers", []),
        "artifactPreservationFailure": plan.get("artifactPreservationFailure"),
        "providerOperationCounts": operation_counts(plan),
        **{field: [safe_exception_detail(ValueError(str(value))) for value in plan.get(field, [])]
           for field in ("blockers", "fullRebuildReasons", "artifactBlockers", "geometryBlockers")},
        "sources": decisions(plan.get("sources", {})),
        "artifactSources": decisions(plan.get("artifactSources", {})),
        "skippedSources": decisions(plan.get("skippedSources", {})),
    }


def persist_plan_diagnostics(directory: Path, release_id: str, report: dict, *,
                             outcome: bool = False, update: bool = False) -> Path:
    from scripts.incremental_build_planner import identifier

    identifier(release_id, "release ID")
    directory.mkdir(parents=True, exist_ok=True)
    if directory.is_symlink() or not directory.is_dir():
        raise ValueError("unsafe incremental diagnostics directory")
    path = directory / f"{release_id}.plan.json"
    with (directory / ".lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        if outcome:
            if path.is_symlink():
                raise ValueError("unsafe incremental diagnostic report")
            previous = read_object(path) if path.is_file() else {"schemaVersion": 1}
            previous["outcome"] = report
            write_json_atomic(path, previous, replace_existing=True)
        else:
            write_json_atomic(path, report, replace_existing=update)
        descriptor = os.open(directory, os.O_RDONLY)
        try:
            os.fsync(descriptor)
        finally:
            os.close(descriptor)
        reports = sorted(
            (entry for entry in directory.glob("*.plan.json")
             if entry.is_file() and not entry.is_symlink()
             and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}", entry.name[:-10])),
            key=lambda entry: (entry.stat().st_mtime_ns, entry.name),
            reverse=True,
        )
        for entry in reports[32:]:
            entry.unlink()
    return path


def safe_exception_detail(error: Exception) -> str:
    detail = str(error).replace("\r", " ").replace("\n", " ")
    detail = re.sub(r"https?://\S+", "<url>", detail)
    detail = re.sub(
        r"(?i)\b(authorization|proxy-authorization|x-api-key|api[_-]?key|token|password|secret|signature|sig)\b\s*[:=]\s*['\"]?[^,\s;&'\"]+",
        r"\1=<redacted>",
        detail,
    )
    return detail[:240] or "<empty>"


def safe_exception_diagnostics(error: Exception) -> list[dict[str, object]]:
    diagnostics = []
    current: BaseException | None = error
    visited: set[int] = set()
    while current is not None and id(current) not in visited and len(diagnostics) < 8:
        visited.add(id(current))
        frames = traceback.extract_tb(current.__traceback__) if current.__traceback__ else []
        detail_error = current if isinstance(current, Exception) else Exception(str(current))
        diagnostics.append({
            "type": type(current).__name__,
            "detail": safe_exception_detail(detail_error),
            "frames": [
                {"file": Path(frame.filename).name, "line": frame.lineno, "function": frame.name}
                for frame in frames[-12:]
            ],
        })
        current = current.__cause__ or current.__context__
    return diagnostics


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
        "HALTEWECKER_UPSTREAM_VALID_FROM",
        "HALTEWECKER_UPSTREAM_VALID_THROUGH",
        "HALTEWECKER_UPSTREAM_ARTIFACT_REFERENCE_DATE",
        "HALTEWECKER_INCREMENTAL_INPUT_ISOLATION",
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
    os.environ["HALTEWECKER_INCREMENTAL_INPUT_ISOLATION"] = "1"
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
        state.get("artifactDigests", {}),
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
            ("semanticFingerprints", source.semantic_fingerprints),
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
        if source.operations is not None:
            entry["operations"] = sorted(source.operations)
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
        artifact_digests = dict(baseline.artifact_digests) if baseline else {}
        if not source_release.is_file():
            from scripts.artifact_reuse_evidence import file_record
            from scripts.release_state import read_state

            checkpoint = read_state(release, release_id)
            if checkpoint.get("completedStage") != "commit":
                return None, {}, "legacy-release-checkpoint-not-committed"
            sealed = checkpoint.get("candidateIntegrity", {}).get("files", {})
            # The native writer replaces this manifest and must have a proven
            # previous checksum to reseal it without inventing Bootstrap evidence.
            for name in ("release-metadata.json", "gtfs-artifacts.json"):
                observed = file_record(release / name)
                if sealed.get(name) != observed:
                    return None, {}, "legacy-release-checkpoint-mismatch:" + name
                if name == "gtfs-artifacts.json":
                    artifact_digests[name] = observed
        from scripts.artifact_reuse_evidence import file_record

        return release, {
            "inventory": inventory,
            "metadataRecord": file_record(metadata_path),
            "baseline": baseline,
            "releaseID": release_id,
            "database": active_database,
            "stopData": stop_data_path,
            "sourceProvenance": checksums,
            "sourceComponents": components,
            "skippedSources": metadata.get("skippedSources", {}),
            "artifactDigests": artifact_digests,
            "databaseWindow": database_window,
            "databaseSchemaFingerprint": baseline.database_schema if baseline else schema_fingerprint,
            "releaseManifest": source_manifest,
        }, "compatible"
    except (OSError, ValueError, TypeError, KeyError) as error:
        return None, {}, f"bootstrap-baseline-invalid:{type(error).__name__}"


def recover_committed_baseline(repository: Path, release: Path, inventory: set[str]) -> Manifest:
    """Recover the complete published inventory without rescanning GTFS inputs."""
    from scripts.artifact_reuse_evidence import file_record
    from scripts.bootstrap_incremental_baseline import make_evidence
    from scripts.release_state import read_state, verify_candidate_stop_data

    checkpoint = read_state(release, release.name)
    if checkpoint.get("completedStage") != "commit":
        raise ValueError("baseline recovery requires a committed release")
    integrity = checkpoint.get("candidateIntegrity", {})
    files = integrity.get("files", {})
    for name in ("release-metadata.json", "gtfs-artifacts.json", "custom-gtfs-artifacts.json",
                 "austrian-artifacts.json"):
        if name in files and file_record(release / name) != files[name]:
            raise ValueError(f"baseline recovery checkpoint mismatch: {name}")
    if files.get("release-metadata.json") != file_record(release / "release-metadata.json"):
        raise ValueError("published metadata checkpoint is missing")
    verify_candidate_stop_data(release)
    metadata = read_object(release / "release-metadata.json")
    evidence = make_evidence(
        release, repository, metadata, verified_candidate_integrity=integrity,
        reuse_cached_semantics=True, provider_ids=[],
    )
    # Output checksums prove preservation of the historical files. The current
    # generator fingerprint does not establish historical generator compatibility.
    for entry in evidence["sources"].values():
        if not entry.get("artifactAdapter"):
            continue
        published = entry.get("publishedOutputEvidence", {})
        artifact_evidence = published.pop("artifactEvidence", None)
        if isinstance(artifact_evidence, dict):
            published["preservedOutputInventory"] = artifact_evidence.get("outputs", {})
        published["artifactEvidenceVerified"] = False
        published["artifactReuseVerified"] = False
        entry["artifactOperations"] = []
        entry["artifactDependencies"] = None
    baseline = Manifest.parse(evidence, baseline=True)
    if set(baseline.sources) != inventory:
        raise ValueError("recovered published inventory differs from release provenance")
    return baseline


def attach_input_paths(payload: dict, records: dict, workspace_root: Path) -> None:
    root = workspace_root.resolve(strict=True)

    def relative_workspace_path(value: str) -> str:
        path = Path(value)
        if not path.is_absolute():
            path = root / path
        path = path.resolve(strict=True)
        try:
            relative = path.relative_to(root)
        except ValueError as error:
            raise ValueError("verified upstream input is outside its owned workspace") from error
        if not relative.parts or ".." in relative.parts:
            raise ValueError("verified upstream input path is invalid")
        return relative.as_posix()

    for source_id, record in records.items():
        target = payload.get("sources", {}).get(source_id)
        if not isinstance(target, dict):
            continue
        path = record.get("path")
        if isinstance(path, str) and path:
            target["path"] = relative_workspace_path(path)
        component_paths = {
            str(item.get("componentID")): relative_workspace_path(item["path"])
            for item in record.get("componentSources", ())
            if isinstance(item, dict) and isinstance(item.get("path"), str)
        }
        components = target.get("components")
        if isinstance(components, dict):
            for component_id, component in components.items():
                if isinstance(component, dict) and component_id in component_paths:
                    component["path"] = component_paths[component_id]


def prepare_sqlite_memberships(
    repository: Path,
    payload: dict,
    plan: dict,
    workspace_root: Path,
    processed_cache_root: Path,
    baseline_database: Path | None = None,
) -> dict[str, int]:
    """Pass verified provider stop membership to the SQLite writer."""
    work = plan.get("sources", {})
    scoped = {
        provider_id
        for provider_id, decision in work.items()
        if isinstance(decision, dict)
        and decision.get("effectiveWork") == Operation.SCOPED_UPDATE
    }
    if not scoped:
        return {"providers": 0, "cities": 0, "stops": 0}

    from scripts.external_build_cache import (
        ExternalBuildCache, cache_key, canonical_merge_group_members, code_fingerprint,
    )
    from scripts.external_gtfs import (
        _external_cache_is_eligible, build_external_stop_packages,
        load_external_cities, load_external_gtfs_sources,
    )
    from scripts.gtfs_agency import agency_scoped_archive, source_scoped_archive
    from scripts.incremental_unified_sqlite import source_registry
    from scripts.stop_package_cache import GermanStopPackageCache

    config_root = (
        repository
        if (repository / "config/external-gtfs-sources.json").is_file()
        else Path(__file__).resolve().parents[1]
    )
    sql_adapters = source_registry(config_root)
    external_sources = {
        str(item["id"]): item
        for item in load_external_gtfs_sources(
            config_root / "config/external-gtfs-sources.json"
        )
    }
    external_affected = {
        provider_id for provider_id in scoped
        if sql_adapters.get(provider_id, {}).get("kind") == "external"
    }
    published_membership_affected = {
        provider_id for provider_id in scoped
        if sql_adapters.get(provider_id, {}).get("kind") in {"germany", "austria"}
    }
    affected = external_affected | published_membership_affected
    skipped = scoped - affected
    if not affected:
        return {
            "providers": 0,
            "cities": 0,
            "stops": 0,
            "otherAdapterProviders": len(skipped),
        }
    unsupported = sorted(
        provider_id
        for provider_id in affected
        if (sql_adapters[provider_id]["kind"] == "external"
            and provider_id not in external_sources)
    )
    if unsupported:
        raise ValueError(
            "stop-package membership handoff is unsupported for: "
            + ",".join(unsupported)
        )

    sources = payload.get("sources")
    if not isinstance(sources, dict):
        raise ValueError("verified source inventory is unavailable for membership preparation")
    archive_paths: dict[str, str] = {}
    for provider_id in sorted(affected):
        entry = sources.get(provider_id)
        if not isinstance(entry, dict):
            raise ValueError(f"{provider_id}: verified source record is missing")
        relative = entry.get("path")
        if (entry.get("status") != "verified" or entry.get("validation") != "passed"
                or not isinstance(relative, str) or not relative):
            raise ValueError(f"{provider_id}: verified source archive is required")
        archive_path = (workspace_root / relative).resolve(strict=True)
        root = workspace_root.resolve(strict=True)
        if root not in archive_path.parents or not archive_path.is_file() or archive_path.is_symlink():
            raise ValueError(f"{provider_id}: source archive is outside the owned workspace")
        expected_identity = entry.get("fileIdentity")
        observed = archive_path.stat(follow_symlinks=False)
        actual_identity = {
            "device": observed.st_dev,
            "inode": observed.st_ino,
            "size": observed.st_size,
            "mtimeNs": observed.st_mtime_ns,
            "ctimeNs": observed.st_ctime_ns,
        }
        if expected_identity != actual_identity:
            digest_state = hashlib.sha256()
            with archive_path.open("rb") as archive_stream:
                for chunk in iter(lambda: archive_stream.read(1024 * 1024), b""):
                    digest_state.update(chunk)
            digest = digest_state.hexdigest()
            if digest != entry.get("sha256"):
                raise ValueError(f"{provider_id}: verified source archive changed")
        archive_paths[provider_id] = str(archive_path)

    output = workspace_root / ("prepared-sqlite-packages-" + uuid.uuid4().hex)
    output.mkdir()

    membership_root = workspace_root / ("prepared-sqlite-memberships-" + uuid.uuid4().hex)
    membership_root.mkdir()
    totals = {"providers": 0, "cities": 0, "stops": 0}
    completed = False
    try:
        for provider_id in sorted(external_affected):
            source = external_sources[provider_id]
            city_list = load_external_cities(source, config_root)
            namespace = str(source.get("namespace", ""))
            stop_prefix = str(
                source.get("staticStopIDPrefix")
                or namespace
                or source.get("identifierPrefix", "")
            )
            provider_output = output / provider_id
            provider_output.mkdir()
            cache_status = "MISS"
            package_root = provider_output
            eligible, _, city_id = _external_cache_is_eligible(source, city_list)
            if eligible and city_id is not None:
                try:
                    city_ids = tuple(str(city["id"]) for city in city_list)
                    cache = ExternalBuildCache(
                        processed_cache_root / "external-build", provider_id=provider_id,
                        city_id=city_id, city_ids=city_ids,
                        include_trip_index=bool(source.get("buildTripIndex", True)),
                    )
                    key = cache_key(
                        repository_root=config_root, provider_id=provider_id,
                        raw_sha256=sources[provider_id]["sha256"], source=source,
                        city_id=city_id, city_ids=city_ids,
                        merge_group_members=canonical_merge_group_members(source, external_sources),
                    )
                    lookup = cache.probe(key, allow_compatible=True)
                    if lookup.status in {"HIT", "HIT_COMPATIBLE"} and lookup.directory is not None:
                        package_root = lookup.directory
                        cache_status = lookup.status
                except (OSError, ValueError, TypeError) as error:
                    emit_event("PROGRESS", operation="prepare-sqlite-memberships", stage="incremental-preflight",
                               provider_id=provider_id, details={"processedCache": "MISS", "errorType": type(error).__name__})
            stop_cache = None
            stop_cache_key = None
            if package_root == provider_output:
                if source.get("supplementalStopCatalog"):
                    raise ValueError(f"{provider_id}: supplemental catalog requires its verified adapter")
                try:
                    code_root = Path(__file__).resolve().parents[1]
                    key_data = {
                        "kind": "external-stop-package-memberships-v2",
                        "provider": provider_id,
                        "input": None,
                        "cities": city_list,
                        "configuration": {key: source.get(key) for key in (
                            "agencyID", "routeTypes", "namespace", "stopIDMode",
                            "publishPassengerStopIDs", "exclusiveCityPartition",
                        )},
                        "builder": code_fingerprint(code_root),
                        "archiveFilter": hashlib.sha256((code_root / "scripts/gtfs_agency.py").read_bytes()).hexdigest(),
                    }
                    with zipfile.ZipFile(archive_paths[provider_id]) as raw_archive:
                        selected_archive = (
                            source_scoped_archive(raw_archive, source)
                            if source.get("routeTypes") is not None
                            else agency_scoped_archive(raw_archive, source.get("agencyID"))
                        )
                        try:
                            key_data["input"] = external_stop_package_dependency_fingerprint(
                                selected_archive
                            )
                        finally:
                            if selected_archive is not raw_archive:
                                selected_archive.close()
                    stop_cache_key = hashlib.sha256(json.dumps(
                        key_data, sort_keys=True, ensure_ascii=False, separators=(",", ":")
                    ).encode()).hexdigest()
                    stop_cache = GermanStopPackageCache(processed_cache_root, stop_cache_key)
                    cached, cache_reason = stop_cache.load(stop_cache_key, provider_output)
                    if cached is not None:
                        cache_status = "HIT"
                    else:
                        legacy_key_data = key_data | {
                            "kind": "external-stop-package-memberships-v1",
                            "input": sources[provider_id]["sha256"],
                        }
                        legacy_key = hashlib.sha256(json.dumps(
                            legacy_key_data, sort_keys=True, ensure_ascii=False, separators=(",", ":")
                        ).encode()).hexdigest()
                        legacy_cache = GermanStopPackageCache(processed_cache_root, legacy_key)
                        legacy_value, legacy_reason = legacy_cache.load(legacy_key, provider_output)
                        if legacy_value is not None:
                            manifest, skipped_count, package_stops = legacy_value
                            stop_cache.store(
                                stop_cache_key, provider_output, manifest, skipped_count, package_stops,
                            )
                            cache_status = "HIT_LEGACY"
                        else:
                            emit_event(
                                "PROGRESS", operation="stop-package-cache-lookup",
                                stage="incremental-preflight", provider_id=provider_id,
                                details={"status": "MISS", "reason": cache_reason,
                                         "legacyReason": legacy_reason},
                            )
                except (OSError, ValueError, TypeError) as error:
                    emit_event("PROGRESS", operation="prepare-sqlite-memberships", stage="incremental-preflight",
                               provider_id=provider_id, details={"processedCache": "MISS", "errorType": type(error).__name__})
            if package_root == provider_output and cache_status == "MISS":
                with zipfile.ZipFile(archive_paths[provider_id]) as archive:
                    scoped_archive = (source_scoped_archive(archive, source) if source.get("routeTypes") is not None
                                      else agency_scoped_archive(archive, source.get("agencyID")))
                    try:
                        manifest, package_stops = build_external_stop_packages(
                            scoped_archive, city_list, provider_output,
                            stop_id_mode=str(source.get("stopIDMode", "exact")), namespace=namespace,
                            publish_passenger_stop_ids=bool(source.get("publishPassengerStopIDs", False)),
                            exclusive_city_partition=bool(source.get("exclusiveCityPartition", False)),
                        )
                    finally:
                        if scoped_archive is not archive:
                            scoped_archive.close()
                if stop_cache is not None and stop_cache_key is not None:
                    try:
                        status = stop_cache.store(stop_cache_key, provider_output, manifest, 0, package_stops)
                        emit_event("PROGRESS", operation="persist-stop-package-cache", stage="incremental-preflight",
                                   provider_id=provider_id, details={"status": status})
                    except (OSError, ValueError, TypeError) as error:
                        emit_event("PROGRESS", operation="persist-stop-package-cache", stage="incremental-preflight",
                                   provider_id=provider_id, details={"status": "SKIP", "errorType": type(error).__name__})
            city_memberships: dict[str, list[str]] = {}
            for city in city_list:
                city_id = str(city["id"])
                package_path = package_root / "stops" / f"{city_id}.json"
                if package_path.is_symlink() or not package_path.is_file():
                    raise ValueError(
                        f"{provider_id}: stop-package output is missing for city {city_id}"
                    )
                package = json.loads(package_path.read_text(encoding="utf-8"))
                if not isinstance(package, list) or not package:
                    raise ValueError(
                        f"{provider_id}: stop-package output is empty or invalid for city {city_id}"
                    )
                memberships = set()
                for item in package:
                    if not isinstance(item, dict) or not isinstance(item.get("id"), str):
                        raise ValueError(
                            f"{provider_id}: stop-package membership is invalid for city {city_id}"
                        )
                    stop_id = item["id"]
                    if namespace:
                        if not stop_id.startswith(namespace):
                            raise ValueError(
                                f"{provider_id}: stop-package namespace mismatch for city {city_id}"
                            )
                        stop_id = stop_id[len(namespace):]
                    if not stop_id:
                        raise ValueError(
                            f"{provider_id}: stop-package contains an empty stop ID"
                        )
                    memberships.add(stop_prefix + stop_id)
                if not memberships:
                    raise ValueError(
                        f"{provider_id}: stop-package has no SQLite memberships for city {city_id}"
                    )
                city_memberships[city_id] = sorted(memberships)

            membership_path = membership_root / f"{provider_id}.json"
            encoded = (json.dumps(
                city_memberships, ensure_ascii=False, sort_keys=True, separators=(",", ":")
            ) + "\n").encode("utf-8")
            membership_path.write_bytes(encoded)
            sources[provider_id]["sqliteMemberships"] = {
                "path": membership_path.relative_to(workspace_root).as_posix(),
                "sha256": hashlib.sha256(encoded).hexdigest(),
                "size": len(encoded),
                "generator": "build_external_stop_packages",
            }
            totals["providers"] += 1
            totals["cities"] += len(city_memberships)
            totals["stops"] += sum(len(items) for items in city_memberships.values())
            emit_event(
                "PASS", operation="prepare-sqlite-memberships",
                stage="incremental-preflight", provider_id=provider_id,
                details={
                    "cities": len(city_memberships),
                    "stops": sum(len(items) for items in city_memberships.values()),
                    "processedCache": cache_status,
                },
            )

        if published_membership_affected:
            if baseline_database is None:
                raise ValueError(
                    "published provider stop memberships require the pinned active SQLite"
                )
            from scripts.build_german_departure_index import gtfs_rows, internal_stop_id
            from scripts.incremental_unified_sqlite import open_readonly

            current_stop_ids_by_provider: dict[str, set[str]] = {}
            published_memberships_by_provider: dict[str, dict[str, list[str]]] = {}
            with closing(open_readonly(baseline_database)) as connection:
                for provider_id in sorted(published_membership_affected):
                    adapter = sql_adapters[provider_id]
                    archive_path = archive_paths[provider_id]
                    with zipfile.ZipFile(archive_path) as archive:
                        current_stop_ids = {
                            internal_stop_id(row.get("stop_id", ""), adapter["stopPrefix"])
                            for row in gtfs_rows(archive, "stops.txt")
                            if row.get("stop_id", "").strip()
                        }
                    current_stop_ids.discard("")
                    current_stop_ids_by_provider[provider_id] = current_stop_ids
                    published_stop_ids = {
                        str(row[0]) for row in connection.execute(
                            "SELECT key_1 FROM provider_entities "
                            "WHERE provider_id=? AND entity_type='raw_stops'",
                            (provider_id,),
                        )
                    }
                    if not published_stop_ids or not current_stop_ids:
                        raise ValueError(
                            f"{provider_id}: verified provider stop identity is empty"
                        )
                    if (adapter["kind"] == "germany"
                            and not current_stop_ids.issubset(published_stop_ids)):
                        added = len(current_stop_ids - published_stop_ids)
                        removed = len(published_stop_ids - current_stop_ids)
                        raise ValueError(
                            f"{provider_id}: published city package cannot classify new GTFS stops "
                            f"(added={added}, removed={removed})"
                        )
                    city_memberships: dict[str, list[str]] = {}
                    if adapter["kind"] == "germany":
                        for city_id, stop_id in connection.execute(
                            "SELECT city_id, stop_id FROM provider_city_stops "
                            "WHERE provider_id=? ORDER BY city_id, stop_id",
                            (provider_id,),
                        ):
                            if str(stop_id) in current_stop_ids:
                                city_memberships.setdefault(str(city_id), []).append(str(stop_id))
                    if not city_memberships or any(not stops for stops in city_memberships.values()):
                        if adapter["kind"] == "germany":
                            raise ValueError(
                                f"{provider_id}: published provider city membership is incomplete"
                            )
                    published_memberships_by_provider[provider_id] = city_memberships

            austrian_providers = {
                provider_id for provider_id in published_membership_affected
                if sql_adapters[provider_id]["kind"] == "austria"
            }
            if austrian_providers:
                from scripts.austrian_sources import load_austrian_sources

                registry = load_austrian_sources(
                    config_root / "config/austrian-sources.json"
                )
                registry_by_id = {str(item["id"]): item for item in registry}
                stop_data_root = (baseline_database.parent / "stop-data").resolve(strict=True)
                package_manifest = json.loads(
                    (stop_data_root / "manifest.json").read_text(encoding="utf-8")
                )
                package_entries = package_manifest.get("cities")
                if not isinstance(package_entries, list):
                    raise ValueError("published Austrian stop-package manifest is invalid")
                package_by_city = {
                    str(item.get("id")): item
                    for item in package_entries if isinstance(item, dict)
                }
                for provider_id in sorted(austrian_providers):
                    source = registry_by_id.get(provider_id)
                    if not isinstance(source, dict):
                        raise ValueError(
                            f"{provider_id}: Austrian source registry entry is missing"
                        )
                    current_stop_ids = current_stop_ids_by_provider[provider_id]
                    city_memberships: dict[str, list[str]] = {}
                    for city_id in source["cities"]:
                        package_entry = package_by_city.get(str(city_id))
                        url = package_entry.get("url") if isinstance(package_entry, dict) else None
                        if not isinstance(url, str) or not url:
                            raise ValueError(
                                f"{provider_id}: published stop package is missing for {city_id}"
                            )
                        relative_package = Path(url)
                        if relative_package.is_absolute() or ".." in relative_package.parts:
                            raise ValueError(
                                f"{provider_id}: published stop package path is invalid for {city_id}"
                            )
                        package_path = stop_data_root / relative_package
                        resolved_package = package_path.resolve(strict=True)
                        if (stop_data_root not in resolved_package.parents
                                or package_path.is_symlink() or not resolved_package.is_file()):
                            raise ValueError(
                                f"{provider_id}: published stop package is unsafe for {city_id}"
                            )
                        package = json.loads(resolved_package.read_text(encoding="utf-8"))
                        if not isinstance(package, list):
                            raise ValueError(
                                f"{provider_id}: published stop package is invalid for {city_id}"
                            )
                        memberships: set[str] = set()
                        for item in package:
                            if not isinstance(item, dict):
                                raise ValueError(
                                    f"{provider_id}: published stop package row is invalid for {city_id}"
                                )
                            aliases = item.get("sourceStopIDs")
                            if aliases is None:
                                aliases = [item.get("id")]
                            if not isinstance(aliases, list):
                                raise ValueError(
                                    f"{provider_id}: published stop package aliases are invalid for {city_id}"
                                )
                            memberships.update(
                                alias for alias in aliases
                                if isinstance(alias, str) and alias in current_stop_ids
                            )
                        if memberships:
                            city_memberships[str(city_id)] = sorted(memberships)
                    if not city_memberships:
                        raise ValueError(
                            f"{provider_id}: published stop packages contain no current GTFS memberships"
                        )
                    published_memberships_by_provider[provider_id] = city_memberships

            for provider_id in sorted(published_membership_affected):
                city_memberships = published_memberships_by_provider[provider_id]
                if not city_memberships:
                    raise ValueError(
                        f"{provider_id}: published provider city membership is incomplete"
                    )
                membership_path = membership_root / f"{provider_id}.json"
                encoded = (json.dumps(
                    city_memberships, ensure_ascii=False, sort_keys=True,
                    separators=(",", ":"),
                ) + "\n").encode("utf-8")
                membership_path.write_bytes(encoded)
                sources[provider_id]["sqliteMemberships"] = {
                    "path": membership_path.relative_to(workspace_root).as_posix(),
                    "sha256": hashlib.sha256(encoded).hexdigest(),
                    "size": len(encoded),
                    "generator": (
                        "verified-published-stop-packages"
                        if sql_adapters[provider_id]["kind"] == "austria"
                        else "verified-active-sqlite-membership-reuse"
                    ),
                }
                totals["providers"] += 1
                totals["cities"] += len(city_memberships)
                totals["stops"] += sum(len(items) for items in city_memberships.values())
                emit_event(
                    "PASS", operation="prepare-sqlite-memberships",
                    stage="incremental-preflight", provider_id=provider_id,
                    details={
                        "cities": len(city_memberships),
                        "stops": sum(len(items) for items in city_memberships.values()),
                        "membershipSource": (
                            "verified-published-stop-packages"
                            if sql_adapters[provider_id]["kind"] == "austria"
                            else "verified-active-sqlite"
                        ),
                        "stopIdentity": "current-input-filtered",
                    },
                )
        completed = True
        return totals
    finally:
        shutil.rmtree(output, ignore_errors=True)
        if not completed:
            shutil.rmtree(membership_root, ignore_errors=True)


def _without_local_paths(value):
    if isinstance(value, dict):
        return {key: _without_local_paths(item) for key, item in value.items() if key != "path"}
    if isinstance(value, list):
        return [_without_local_paths(item) for item in value]
    return value


def source_freshness_payload(payload: dict, artifact_manifest: dict, *,
                             deferred_sources: frozenset[str] = frozenset(),
                             published_artifact_manifest: dict | None = None) -> dict:
    retained_sources = set(payload.get("skippedSources", {})) | deferred_sources
    published_artifact_manifest = published_artifact_manifest or {}
    artifact_groups: dict[str, dict] = {}
    for group in ("sources", "external", "supplemental"):
        entries = artifact_manifest.get(group, {})
        previous_entries = published_artifact_manifest.get(group, {})
        if not isinstance(entries, dict) or not isinstance(previous_entries, dict):
            continue
        compact_entries = {}
        for source_id, entry in sorted(entries.items()):
            if source_id in retained_sources or not isinstance(entry, dict):
                continue
            compact_entries[source_id] = _without_local_paths(entry)
        for source_id in sorted(retained_sources & previous_entries.keys()):
            entry = previous_entries[source_id]
            if isinstance(entry, dict):
                compact_entries[source_id] = _without_local_paths(entry)
        if compact_entries or group in artifact_manifest:
            artifact_groups[group] = compact_entries

    verified_sources: dict[str, dict] = {}
    for source_id, entry in sorted(payload.get("sources", {}).items()):
        if source_id in retained_sources or not isinstance(entry, dict):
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
    previous_verified = published_artifact_manifest.get("verifiedSources", {})
    if isinstance(previous_verified, dict):
        for source_id in sorted(retained_sources & previous_verified.keys()):
            entry = previous_verified[source_id]
            if isinstance(entry, dict):
                verified_sources[source_id] = _without_local_paths(entry)
    return {
        "schemaVersion": 1,
        "baselineReleaseID": payload.get("baselineReleaseID"),
        "requiredCalendarWindow": payload.get("requiredCalendarWindow"),
        **artifact_groups,
        "verifiedSources": verified_sources,
        "skippedSources": {**payload.get("skippedSources", {}), **{
            key: {"status": "skipped-unavailable", "classification": "preserved",
                  "reason": "verified-published-artifact-group-retained"}
            for key in sorted(deferred_sources - payload.get("skippedSources", {}).keys())
        }},
    }


def verify_preservable_artifacts(repository: Path, release: Path, candidate: Manifest,
                                 baseline: Manifest | None, inventory: set[str], plan: dict, *,
                                 recovered: bool = False) -> tuple[frozenset[str], frozenset[str]]:
    """Retain an unsupported atomic group only after checking its published outputs."""
    from scripts.artifact_only_operations import output_paths_for_source, output_inventory
    from scripts.artifact_reuse_evidence import file_record, generator_receipt
    from scripts.release_state import _validate_integrity_tree, read_state, verify_candidate_stop_data

    if not baseline:
        return frozenset(), frozenset()
    configured = configured_inputs(repository)
    groups: dict[str, set[str]] = {}
    for key, config in configured.items():
        group = config.get("artifactGroup") or config.get("source", {}).get("artifactGroup")
        if group:
            groups.setdefault(group, set()).add(key)
    selected = {
        group: members for group, members in groups.items()
        if any(reason.startswith(group + ":artifact-group-member-capability-unproven:")
               for reason in plan["artifactBlockers"])
        and members <= candidate.sources.keys() & baseline.sources.keys() & inventory
        and all(candidate.sources[key].artifact_group == group
                and baseline.sources[key].artifact_group == group
                and not candidate.sources[key].merge_group
                and not baseline.sources[key].merge_group for key in members)
    }
    unavailable = {
        key for key, row in plan.get("artifactSources", {}).items()
        if key in baseline.sources and key in inventory and not baseline.sources[key].artifact_group
        and (key in candidate.skipped_sources or (
            row.get("operation") == "PRESERVED_STALE"
            and plan.get("sources", {}).get(key, {}).get("work") == Operation.REUSE
        ))
    }
    if not selected and not unavailable:
        return frozenset(), frozenset()
    checkpoint = read_state(release, release.name)
    if (checkpoint.get("completedStage") != "commit"
            or checkpoint.get("candidateIntegrity", {}).get("files", {}).get("release-metadata.json")
            != file_record(release / "release-metadata.json")):
        raise ValueError("published artifact preservation requires a committed metadata checkpoint")
    expected_identity = baseline.artifact_digests.get("stop-data", {}).get("treeIdentity") if recovered else None
    reused_checkpoint = bool(expected_identity and _validate_integrity_tree(release / "stop-data") == expected_identity)
    if not reused_checkpoint:
        verify_candidate_stop_data(release)
    def verify_members(members):
        owned_paths = set()
        for key in sorted(members):
            previous = baseline.sources[key]
            receipt = generator_receipt(release, key)
            if previous.artifact_adapter == "kyiv-systems":
                from scripts.artifact_reuse_evidence import validate_kyiv_systems_provenance

                validate_kyiv_systems_provenance(release / "stop-data", previous.archive.sha256)
            elif receipt.get("sha256") != previous.archive.sha256:
                raise ValueError(f"{key}: published generator input differs from baseline")
            paths = output_paths_for_source(key, previous.artifact_adapter, repository, release, receipt)
            prior_outputs = (previous.published_output_evidence or {}).get("preservedOutputInventory", {})
            if not reused_checkpoint or set(prior_outputs) != set(paths):
                owned_paths.update(paths)
        if owned_paths:
            output_inventory(release, sorted(owned_paths))

    verified_groups, verified_sources = set(), set()
    for group, members in sorted(selected.items()):
        try:
            verify_members(members)
        except (OSError, ValueError, KeyError, TypeError):
            continue
        verified_groups.add(group)
    for key in sorted(unavailable):
        try:
            verify_members({key})
        except (OSError, ValueError, KeyError, TypeError):
            continue
        verified_sources.add(key)
    return frozenset(verified_groups), frozenset(verified_sources)


def plan_candidate(repository: Path, active_release: Path, baseline_state: dict,
                   payload: dict, geometry_contract: Path | None) -> dict:
    candidate = Manifest.parse(payload, baseline=False)
    baseline = baseline_state.get("baseline")
    if baseline is None:
        baseline = _baseline_from_published_checksums(candidate, baseline_state)
    from scripts.release_state import ResumeError

    reuse_failure = None
    if baseline is not None and not baseline_state.get("recoveredBaseline"):
        from scripts.artifact_reuse_evidence import verified_baseline

        try:
            baseline = verified_baseline(active_release, baseline, candidate, repository)
            baseline_state["baseline"] = baseline
            baseline_state["verifiedBaseline"] = True
        except (OSError, ValueError, KeyError, TypeError, ResumeError) as error:
            reuse_failure = safe_exception_detail(error)
    plan = build_plan(candidate, baseline, baseline_state["inventory"], set())
    if reuse_failure:
        plan["blockers"].append("published-output-seal-verification-failed")
        plan["artifactPreservationFailure"] = reuse_failure
        return plan

    try:
        preserved_groups, preserved_sources = verify_preservable_artifacts(
            repository, active_release, candidate, baseline, baseline_state["inventory"], plan,
            recovered=baseline_state.get("recoveredBaseline") is True,
        )
    except (OSError, ValueError, KeyError, TypeError, ResumeError) as error:
        plan["artifactPreservationFailure"] = safe_exception_detail(error)
        preserved_groups, preserved_sources = frozenset(), frozenset()
    if preserved_groups or preserved_sources:
        original_blockers = plan["artifactBlockers"]
        plan = build_plan(candidate, baseline, baseline_state["inventory"], set(),
                          preserved_artifact_groups=preserved_groups,
                          preserved_artifact_sources=preserved_sources)
        plan["deferredArtifactBlockers"] = sorted(set(original_blockers) - set(plan["artifactBlockers"]))
    geometry_report = {}
    if geometry_contract is not None:
        from scripts.external_geometry_compatibility import planner_evidence

        geometry_report = {"externalGeometry": planner_evidence(read_object(geometry_contract), candidate)}
    apply_geometry_evidence(plan, geometry_report or None)
    return plan


def operation_counts(plan: dict) -> dict[str, int]:
    counts: dict[str, int] = {}
    for row in plan.get("sources", {}).values():
        operation = row.get("effectiveWork", row.get("operation", "UNKNOWN"))
        name = operation.value if isinstance(operation, Operation) else str(operation)
        counts[name] = counts.get(name, 0) + 1
    for row in plan.get("skippedSources", {}).values():
        operation = row.get("operation", "SKIPPED_UNAVAILABLE")
        name = operation.value if isinstance(operation, Operation) else str(operation)
        counts[name] = counts.get(name, 0) + 1
    return counts


def operation_name(operation: object) -> str:
    return operation.value if isinstance(operation, Operation) else str(operation)


def reusable_or_preserved_artifacts(plan: dict) -> bool:
    if plan.get("artifactOperation") not in {"REUSE", "NOT_APPLICABLE", "PRESERVED_STALE", "SKIPPED_UNAVAILABLE", None}:
        return False
    return all(
        row.get("operation") in {"REUSE", "NOT_APPLICABLE"}
        or (row.get("operation") == "PRESERVED_STALE" and row.get("publishedOutputVerified") is True)
        or (row.get("operation") == "SKIPPED_UNAVAILABLE" and row.get("publishedInputPresent") is False)
        for row in plan.get("artifactSources", {}).values() if isinstance(row, dict)
    )


def artifact_rebuild_sources(plan: dict) -> dict[str, dict]:
    return {
        source_id: row for source_id, row in plan.get("artifactSources", {}).items()
        if isinstance(row, dict) and row.get("operation") == "ARTIFACT_REBUILD"
    }


def artifact_rebuilds_supported(plan: dict) -> bool:
    supported_sources = {"netherlands", "rnv", "swiss", "vbb", "kyiv-systems"}
    if plan.get("artifactBlockers"):
        return False
    rows = plan.get("artifactSources", {})
    if not isinstance(rows, dict):
        return False
    for source_id, row in rows.items():
        if not isinstance(row, dict):
            return False
        operation = row.get("operation")
        if operation == "ARTIFACT_REBUILD" and source_id not in supported_sources:
            return False
        if operation not in {
            "REUSE", "NOT_APPLICABLE", "ARTIFACT_REBUILD",
            "PRESERVED_STALE", "SKIPPED_UNAVAILABLE",
        }:
            return False
    return True


def eligible_for_calendar_only(plan: dict) -> tuple[bool, str]:
    if plan.get("operation") != Operation.CALENDAR_ONLY:
        return False, "operation-not-calendar-only"
    if plan.get("artifactOnly") or not artifact_rebuilds_supported(plan):
        return False, "calendar-plan-has-unsupported-artifact-work"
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
        operation_name(row.get("effectiveWork", row.get("operation", "UNKNOWN")))
        for row in plan.get("sources", {}).values()
        if operation_name(row.get("effectiveWork", row.get("operation", "UNKNOWN"))) not in allowed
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
        "REUSE", "NOT_APPLICABLE", "ARTIFACT_REBUILD", "CALENDAR_ONLY", "PRESERVED_STALE", "SKIPPED_UNAVAILABLE",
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
        operation_name(row.get("effectiveWork", row.get("operation", "UNKNOWN")))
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
        if getattr(args, "plan_only", False):
            if any(transaction_root.iterdir()):
                raise ValueError("pending native transaction; recover before planning")
        else:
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
    if not artifact_rebuilds_supported(plan):
        return False, "artifact-operation-is-not-supported-for-native-publication"
    if plan.get("artifactBlockers"):
        return False, "artifact-evidence-is-incomplete"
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
    if not artifact_rebuilds_supported(plan):
        return False, "scoped-artifact-operation-is-not-supported-for-native-publication"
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


def preserve_failed_native_inputs(payload: dict, failures: dict, inventory: set[str]) -> None:
    """Keep the published input for failed providers and their atomic peers."""
    sources = payload["sources"]
    skipped = payload.setdefault("skippedSources", {})
    affected = set(failures)
    while True:
        expanded = set(affected)
        for provider in affected:
            raw = sources[provider]
            expanded.update(raw.get("mergeGroupMembers", []))
            group = raw.get("artifactGroup")
            if group:
                expanded.update(key for key, entry in sources.items() if entry.get("artifactGroup") == group)
        expanded.intersection_update(sources)
        if expanded == affected:
            break
        affected = expanded
    for provider in sorted(affected):
        raw = sources.pop(provider)
        detail = failures.get(provider, "atomic peer input unavailable")
        reason = "native-input-unavailable: " + safe_exception_detail(ValueError(detail))[:350]
        skipped[provider] = {
            key: raw[key] for key in ("sourceRole", "mergeGroup", "mergeGroupMembers", "artifactAdapter", "artifactDependencies")
            if key in raw
        } | {
            "sourceID": provider, "status": "skipped-unavailable",
            "classification": "preserved" if provider in inventory else "optional",
            "validation": "unavailable", "reason": reason,
        }
        emit_event("PROGRESS", operation="preserve-native-input", stage="incremental-preflight",
                   provider_id=provider, details={"reason": reason, "publishedInputPresent": provider in inventory})


def native_inspection_options(plan: dict, baseline_state: dict, recovered_baseline) -> dict:
    options = {
        "preserved_artifact_groups": frozenset(plan.get("preservedArtifactGroups", [])),
        "preserved_artifact_sources": frozenset(plan.get("preservedArtifactSources", [])),
    }
    if recovered_baseline is not None or baseline_state.get("verifiedBaseline"):
        options["recovered_baseline"] = baseline_state["baseline"]
        options["expected_metadata_record"] = baseline_state["metadataRecord"]
    return options


def _run_with_stable_baseline(args) -> dict:
    repository = args.repository.resolve(strict=True)
    data_root = args.data_root.resolve(strict=True)
    operation_start_available = free_bytes(data_root)
    pointer = args.baseline
    active_release, baseline_state, baseline_status = baseline_compatibility(
        data_root, pointer, repository,
    )
    if active_release is None:
        return result("FULL_FALLBACK", baseline_status)
    recovered_baseline = None
    if baseline_state.get("baseline") is None:
        try:
            recovered_baseline = recover_committed_baseline(repository, active_release, baseline_state["inventory"])
        except Exception as error:
            return result("FULL_FALLBACK", "committed-baseline-recovery-failed:" + safe_exception_detail(error))
        baseline_state["baseline"] = recovered_baseline
        baseline_state["recoveredBaseline"] = True

    reference_date = getattr(args, "reference_date", None) or datetime.now(ZoneInfo("Europe/Vienna")).date()
    calendar_window = service_dates(
        valid_from=reference_date,
        window_days=args.window_days,
    )
    window_start, window_through = calendar_window[0], calendar_window[-1]
    provider_ids = tuple(item for item in args.provider_ids.split(",") if item)
    runtime_ids = tuple(item for item in args.runtime_provider_ids.split(",") if item)
    if not provider_ids:
        return result("FULL_FALLBACK", "incremental-provider-selection-is-empty")

    with workspace(args.workspace_parent, ".phase510-upstream-") as (work_root, _lease):
        manifest_args = argparse.Namespace(
            online=getattr(args, "offline_inputs", None) is None,
            offline_inputs=getattr(args, "offline_inputs", None),
            baseline=active_release,
            valid_from=window_start.isoformat(),
            valid_through=window_through.isoformat(),
            artifact_reference_date=datetime.now(ZoneInfo("Europe/Vienna")).date(),
            workspace_parent=args.workspace_parent,
            seed_cache=args.seed_cache,
            seed_kyiv_cache=args.seed_kyiv_cache,
            mvo_env=args.mvo_env,
            external_geometry_contract=args.external_geometry_contract,
            maximum_workspace_gib=70,
        )
        try:
            with workspace_environment(work_root):
                cache_persistence = None
                try:
                    if manifest_args.offline_inputs is not None:
                        records = collect_offline_cached(manifest_args.offline_inputs, work_root, args.seed_cache)
                    else:
                        records = collect_online(manifest_args, work_root)
                finally:
                    try:
                        cache_persistence = persist_verified_cache_heads(
                            work_root / "cache",
                            args.seed_cache,
                            already_allocated_bytes=allocated_bytes(work_root),
                            maximum_additional_bytes=70 * 1024**3,
                            minimum_free_bytes=args.minimum_free_gib * 1024**3,
                        )
                    except Exception as cache_error:
                        emit_event(
                            "FAIL", operation="persist-raw-cache", stage="incremental-preflight",
                            details={"errorType": type(cache_error).__name__},
                        )
                payload = build_manifest(
                    manifest_args,
                    work_root,
                    records=records,
                    preserve_required_source_failures=True,
                    recovered_baseline=recovered_baseline,
                )
        except Exception as error:
            raise RuntimeError(
                f"verified-upstream-inputs-failed:{type(error).__name__}:{safe_exception_detail(error)}"
            ) from error

        attach_input_paths(payload, records, work_root)
        inputs_path = work_root / "planner-inputs.json"
        inputs_path.write_text(json.dumps(payload, sort_keys=True) + "\n", encoding="utf-8")
        plan = plan_candidate(
            repository,
            active_release,
            baseline_state,
            payload,
            args.external_geometry_contract,
        )
        archive_inspection = None
        early_error = None
        inspection_options = {}
        while eligible_for_scoped_update(plan)[0] or eligible_for_calendar_only(plan)[0]:
            inspection_options = native_inspection_options(plan, baseline_state, recovered_baseline)
            try:
                emit_event("START", operation="inspect-native-inputs", stage="incremental-preflight")
                archive_inspection = inspect_sqlite_plan(
                    data_root, inputs_path, require_memberships=False, collect_input_failures=True,
                    **inspection_options,
                )
            except Exception as error:
                early_error = error
                break
            failures = archive_inspection.get("inputFailures", {})
            if not failures:
                emit_event("PASS", operation="inspect-native-inputs", stage="incremental-preflight")
                break
            preserve_failed_native_inputs(payload, failures, baseline_state["inventory"])
            inputs_path.write_text(json.dumps(payload, sort_keys=True) + "\n", encoding="utf-8")
            archive_inspection = None
            if not payload["sources"]:
                plan = {"operation": Operation.NOOP, "sqliteOperation": Operation.NOOP,
                        "artifactOperation": "PRESERVED_STALE", "sources": {},
                        "skippedSources": {key: {"operation": Operation.SKIPPED_UNAVAILABLE,
                                                 "reason": entry["reason"]}
                                           for key, entry in payload["skippedSources"].items()}}
                break
            plan = plan_candidate(repository, active_release, baseline_state, payload, args.external_geometry_contract)
        plan["cachePersistence"] = cache_persistence
        diagnostics = plan_diagnostics(plan, payload, baseline_state["inventory"])
        diagnostics_directory = getattr(args, "diagnostics_directory", None)
        if diagnostics_directory is not None:
            diagnostic_path = persist_plan_diagnostics(
                diagnostics_directory, args.release_id, diagnostics,
            )
            print("[EarlyIncrementalPlan] " + json.dumps({
                "path": str(diagnostic_path),
                "artifactBlockers": diagnostics["artifactBlockers"],
                "blockers": diagnostics["blockers"],
                "fullRebuildReasons": diagnostics["fullRebuildReasons"],
                "geometryBlockers": diagnostics["geometryBlockers"],
            }, sort_keys=True), flush=True)
        if early_error is not None:
            return result("FULL_FALLBACK", f"native-writer-preflight-failed:{type(early_error).__name__}:"
                          f"{safe_exception_detail(early_error)}", plan=plan,
                          errorDiagnostics=safe_exception_diagnostics(early_error), cachePersistence=cache_persistence)
        if getattr(args, "plan_only", False):
            return result("PLAN_ONLY", "planning-completed-without-execution", plan=plan)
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
            reason = ("no-executable-update;verified-published-artifact-groups-retained"
                      if plan.get("preservedArtifactGroups") or plan.get("preservedArtifactSources") else "verified-inputs-and-output-evidence-are-unchanged")
            return result("NOOP", reason, plan=plan)

        operation = plan.get("operation")
        if operation == Operation.CALENDAR_ONLY:
            eligible, eligibility_reason = eligible_for_calendar_only(plan)
            candidate_reason = "verified-calendar-only-candidate-assembled"
        elif operation == Operation.SCOPED_UPDATE:
            eligible, eligibility_reason = eligible_for_scoped_update(plan)
            candidate_reason = "verified-scoped-update-candidate-assembled"
        elif operation == Operation.NOOP and plan.get("artifactOnly") and artifact_rebuild_sources(plan):
            eligible = artifact_rebuilds_supported(plan)
            eligibility_reason = ("verified-artifact-only-inputs" if eligible
                                  else "artifact-only-rebuild-is-not-supported")
            candidate_reason = "verified-artifact-only-publication"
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
        artifact_updates = {}
        replacements = []
        sqlite_inspection = None
        artifact_only = operation == Operation.NOOP and bool(artifact_rebuild_sources(plan))
        native_safe = artifact_only and artifact_rebuilds_supported(plan)
        native_reason = ("verified-artifact-only-inputs" if native_safe
                         else "operation-does-not-qualify-for-native-update")
        if (
            operation in {Operation.CALENDAR_ONLY, Operation.SCOPED_UPDATE}
            and artifact_rebuilds_supported(plan)
        ):
            native_preflight_diagnostics = None
            try:
                if operation == Operation.SCOPED_UPDATE:
                    native_safe, native_reason = _native_scoped_safe(
                        plan, archive_inspection, baseline_state.get("releaseManifest", {}),
                        baseline_state.get("legacyFreshness") if baseline_state.get("adopted") else None,
                    )
                    if not native_safe:
                        return result("FULL_FALLBACK", native_reason, plan=plan, cachePersistence=cache_persistence)
                    membership_plan = {"sources": {
                        provider: {"effectiveWork": work}
                        for provider, work in archive_inspection["work"].items()
                    }}
                    membership_totals = prepare_sqlite_memberships(
                        repository, payload, membership_plan, work_root, args.seed_cache,
                        baseline_database=active_release / "departures.sqlite",
                    )
                    if membership_totals["providers"]:
                        inputs_path.write_text(json.dumps(payload, sort_keys=True) + "\n", encoding="utf-8")
                        plan["sqliteMembershipPreparation"] = membership_totals
                sqlite_inspection = (archive_inspection if operation == Operation.CALENDAR_ONLY else
                                     inspect_sqlite_plan(data_root, inputs_path, **inspection_options))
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
                native_reason = (
                    f"native-writer-preflight-failed:{type(error).__name__}:"
                    f"{safe_exception_detail(error)}"
                )
                native_preflight_diagnostics = safe_exception_diagnostics(error)
        else:
            native_preflight_diagnostics = None
        if operation in {Operation.CALENDAR_ONLY, Operation.SCOPED_UPDATE} and not native_safe:
            return result(
                "FULL_FALLBACK", native_reason, plan=plan,
                errorDiagnostics=native_preflight_diagnostics,
                cachePersistence=cache_persistence,
            )
        if artifact_rebuild_sources(plan):
            if not artifact_rebuilds_supported(plan):
                return result("BLOCKED", "artifact-rebuild-adapter-is-not-supported", plan=plan)
            try:
                from scripts.incremental_artifact_rebuild import prepare_artifact_rebuilds

                replacements, artifact_updates = prepare_artifact_rebuilds(
                    repository, active_release, work_root, payload, plan,
                )
            except Exception as error:
                return result(
                    "BLOCKED",
                    "artifact-rebuild-preparation-failed:" + type(error).__name__,
                    plan=plan,
                    errorDiagnostics=safe_exception_diagnostics(error),
                )
        artifact_only = operation == Operation.NOOP and bool(artifact_updates)
        native_safe = native_safe or (artifact_only and artifact_rebuilds_supported(plan))
        if os.environ.get("HALTEWECKER_ACTIVATION_DRY_RUN") == "1":
            native_safe = False
            native_reason = "activation-dry-run"
        if native_safe:
            try:
                verify_native_readers(data_root)
            except (ReaderCoordinationError, OSError, KeyError) as error:
                return result("BLOCKED", f"native-reader-coordination-unverified:{type(error).__name__}", plan=plan)
            required_window = payload.get("requiredCalendarWindow")
            if not artifact_only and not isinstance(required_window, dict):
                return result("FULL_FALLBACK", "native-calendar-update-window-is-missing", plan=plan)
            calendar_providers = [] if artifact_only else sorted(
                provider for provider, provider_operation in sqlite_inspection["work"].items()
                if provider_operation == Operation.CALENDAR_ONLY
            )
            scoped_providers = [] if artifact_only else sorted(
                provider for provider, provider_work in sqlite_inspection["work"].items()
                if provider_work == Operation.SCOPED_UPDATE
            )
            journal_estimate = (30 * 1024**3 if scoped_providers else
                                _native_calendar_journal_estimate(len(calendar_providers))
                                if calendar_providers else 16 * 1024**2)
            source_checksums = {} if artifact_only else {
                provider: sqlite_inspection["candidate"].sources[provider].archive.sha256
                for provider in calendar_providers
            }
            calendar_evidence_updates = {} if artifact_only else {
                provider: {
                    key: value for key, value in sqlite_inspection["calendarEvidence"].get(provider, {}).items()
                    if key != "expectedRawSHA256"
                }
                for provider in calendar_providers
            }
            scoped_source_updates = {}
            freshness_sha = None
            if scoped_providers or artifact_updates:
                from scripts.native_incremental_transaction import ArtifactReplacement
                import hashlib

                freshness_inputs = read_object(artifact_manifest)
                known_ids = set()
                for group in ("sources", "external", "supplemental"):
                    entries = freshness_inputs.get(group, {})
                    if isinstance(entries, dict):
                        known_ids.update(entries)
                external = freshness_inputs.setdefault("external", {})
                if isinstance(external, dict):
                    for source_id, update in artifact_updates.items():
                        if source_id not in known_ids:
                            external[source_id] = {
                                "sourceID": source_id,
                                "sha256": update["inputSHA256"],
                                "status": "verified",
                                "artifactAdapter": update["adapter"],
                            }
                freshness_path = work_root / "source-freshness.json"
                freshness_path.write_text(json.dumps(
                    source_freshness_payload(
                        payload, freshness_inputs,
                        deferred_sources=frozenset(
                            key for key, row in plan.get("artifactSources", {}).items()
                            if row.get("operation") == "PRESERVED_STALE" and row.get("publishedOutputVerified") is True
                        ),
                        published_artifact_manifest=read_object(active_release / "gtfs-artifacts.json"),
                    ),
                    ensure_ascii=False, sort_keys=True,
                ) + "\n", encoding="utf-8")
                freshness_sha = hashlib.sha256(freshness_path.read_bytes()).hexdigest()
                replacements.append(ArtifactReplacement(freshness_path, "gtfs-artifacts.json"))
                scoped_source_updates = {} if artifact_only else {
                    provider: {
                        "previousSHA256": sqlite_inspection["baseline"].sources[provider].archive.sha256,
                        "inputSHA256": sqlite_inspection["candidate"].sources[provider].archive.sha256,
                    } for provider in scoped_providers
                }
                for provider, update in scoped_source_updates.items():
                    previous = sqlite_inspection["baseline"].sources[provider]
                    current = sqlite_inspection["candidate"].sources[provider]
                    if previous.components or current.components:
                        update["previousComponents"] = {key: value.sha256 for key, value in previous.components.items()}
                        update["inputComponents"] = {key: value.sha256 for key, value in current.components.items()}
            workspace_bytes = allocated_bytes(work_root)
            available_now = free_bytes(data_root)
            # Include persistent cache growth from this run without charging
            # the already allocated workspace a second time.
            preparation_bytes = max(workspace_bytes, operation_start_available - available_now)
            artifact_staging_bytes = sum(
                max(replacement.source.stat().st_size, replacement.source.stat().st_blocks * 512)
                for replacement in replacements if replacement.source.is_file()
            )
            native_estimates = {
                "sqliteJournalBytes": journal_estimate,
                "artifactsBytes": artifact_staging_bytes,
                "workspaceBytes": preparation_bytes,
                "beforeCloneWorkspaceBytes": 0,
            }
            native_budget = disk_plan(
                plan,
                native_estimates,
                ((sqlite_inspection["database"].stat().st_blocks * 512)
                 if sqlite_inspection is not None else
                 (active_release / "departures.sqlite").stat().st_blocks * 512),
                available_now + preparation_bytes,
                args.minimum_free_gib,
                native_writer=True,
            )
            maximum_staging_bytes = max(0, MAX_INCREMENTAL_ADDITIONAL_BYTES - preparation_bytes)
            plan["nativeDiskBudget"] = native_budget
            plan["nativeArtifactTargets"] = [
                {"target": replacement.target_relative_path, "logicalBytes": replacement.source.stat().st_size}
                for replacement in replacements
            ]
            if diagnostics_directory is not None:
                persist_plan_diagnostics(diagnostics_directory, args.release_id,
                                         plan_diagnostics(plan, payload, baseline_state["inventory"]), update=True)
            emit_event("PROGRESS", operation="native-staging-budget", stage="incremental-preflight",
                       details={"journalEstimateBytes": journal_estimate, "stagingCopyEstimateBytes": artifact_staging_bytes,
                                "workspaceBytes": workspace_bytes, "preparationAllocatedBytes": preparation_bytes,
                                "maximumStagingBytes": maximum_staging_bytes,
                                "targetCount": len(replacements), "availableBytes": available_now})

            if native_budget.get("status") != "PASS":
                return result(
                    "FULL_FALLBACK",
                    "incremental-native-disk-budget-" + str(native_budget.get("status")),
                    plan=plan,
                    disk=native_budget,
                )

            reseal_evidence = {
                "calendarProviders": calendar_providers,
                "expectedInputSHA256": source_checksums,
                "calendarEvidence": calendar_evidence_updates,
                "scopedSources": scoped_source_updates,
                "artifactSources": artifact_updates,
                "freshnessSHA256": freshness_sha,
                "legacyCommittedRelease": not (active_release / "release.json").is_file(),
            }
            if artifact_only:
                from scripts.artifact_reuse_evidence import file_record
                from scripts.native_incremental_transaction import apply_active_update
                from scripts.transaction_file_seal import TransactionFileSeal

                database = active_release / "departures.sqlite"
                identity = TransactionFileSeal.capture_identity(database)
                expected_active = {
                    "databaseIdentity": list(identity.identity),
                    "releaseMetadata": file_record(active_release / "release-metadata.json"),
                }
                native_result = {
                    "journal": str(apply_active_update(
                        data_root, active_release, "artifact-" + uuid.uuid4().hex, [], replacements,
                        estimated_journal_bytes=journal_estimate,
                        maximum_staging_bytes=maximum_staging_bytes,
                        apply_rows=lambda _connection: None,
                        scoped_validation=True,
                        reseal_evidence=reseal_evidence,
                        expected_active_baseline=expected_active,
                    )),
                    "metrics": {"activeSQLiteCopied": False},
                    "status": "ACTIVE_UPDATED",
                }
            else:
                job = {
                    "releaseID": active_release.name,
                    "baselineReleaseID": sqlite_inspection["releaseID"],
                    "baselineIdentity": sqlite_inspection["baselineIdentity"],
                    "baselineManifestRecord": sqlite_inspection["manifestRecord"],
                    "legacyFreshness": baseline_state.get("legacyFreshness") if baseline_state.get("adopted") else None,
                    "databaseVersion": uuid.uuid4().hex,
                    "databaseWindow": required_window,
                    "estimatedJournalBytes": journal_estimate,
                    "maximumStagingBytes": maximum_staging_bytes,
                    "preparationWorkspace": str(work_root),
                    "providerInputCacheRoot": str(args.seed_cache / "external-build"),
                    "work": sqlite_inspection["work"],
                    "adapters": sqlite_inspection["adapters"],
                    "calendarAdapters": sqlite_inspection["calendarAdapters"],
                    "windows": sqlite_inspection["windows"],
                    "calendarEvidence": sqlite_inspection["calendarEvidence"],
                    "resealEvidence": {
                        **reseal_evidence,
                        "baselineManifest": _baseline_manifest_payload(sqlite_inspection["baseline"]),
                        "databaseWindow": required_window,
                    },
                }
                native_result = execute_native_candidate(
                    data_root,
                    active_release,
                    job,
                    ("scoped-" if scoped_providers else "calendar-") + uuid.uuid4().hex,
                    replacements,
                    allow_active=True,
                )
            if native_result.get("status") != "ACTIVE_UPDATED":
                raise RuntimeError("native writer did not publish the verified incremental update")
            if pointer.resolve(strict=True) != active_release:
                raise RuntimeError("active release changed during native calendar update")
            return result(
                "ACTIVE_UPDATED",
                candidate_reason,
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
        return result(
            "FULL_FALLBACK", native_reason, plan=plan,
            errorDiagnostics=native_preflight_diagnostics,
        )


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
    parser.add_argument("--window-days", type=int, default=DEFAULT_WINDOW_DAYS)
    parser.add_argument("--provider-ids", required=True)
    parser.add_argument("--runtime-provider-ids", required=True)
    parser.add_argument("--normalized-cache-root", type=Path, required=True)
    parser.add_argument("--static-artifact-root", type=Path, required=True)
    parser.add_argument("--minimum-free-gib", type=int, default=25)
    parser.add_argument("--external-geometry-contract", type=Path)
    parser.add_argument("--result", type=Path, required=True)
    parser.add_argument("--diagnostics-directory", type=Path)
    parser.add_argument("--plan-only", action="store_true")
    parser.add_argument("--offline-inputs", type=Path)
    parser.add_argument("--reference-date", type=date.fromisoformat)
    parser.add_argument("--incremental-releases-root", type=Path)
    return parser.parse_args(argv)


def persist_final_outcome(args, report: dict) -> None:
    persist_plan_diagnostics(args.diagnostics_directory, args.release_id, {
        key: report.get(key) for key in (
            "status", "reason", "sqliteOperation", "artifactOperation",
            "providerOperationCounts", "activeReleaseID", "errorDiagnostics", "cachePersistence",
        )
    }, outcome=True)


def main() -> int:
    args = parse_args()
    if args.offline_inputs is not None or args.reference_date is not None:
        root = args.data_root.resolve(strict=True)
        if (root == Path("/data") or root.is_relative_to(Path("/data"))
                or root == Path("/srv/haltewecker/data") or root.is_relative_to(Path("/srv/haltewecker/data"))
                or root.is_relative_to(Path("/srv/haltewecker"))):
            raise SystemExit("offline input and reference-date overrides are forbidden for production")
        if args.offline_inputs is None or not args.offline_inputs.resolve(strict=True).is_relative_to(root.parent):
            raise SystemExit("offline inputs must be below the isolated data root's parent")
    if args.window_days < 1:
        raise SystemExit("window days must be positive")
    if args.minimum_free_gib < 25:
        raise SystemExit("incremental mode requires at least 25 GiB free space")
    if args.diagnostics_directory is None:
        args.diagnostics_directory = args.data_root / "pipeline-diagnostics" / "incremental-plans"
    if not args.seed_kyiv_cache.is_dir():
        args.seed_kyiv_cache = None
    args.incremental_releases_root = (
        args.incremental_releases_root or args.data_root / "releases" / "incremental"
    ).resolve()
    try:
        report = run(args)
    except Exception as error:
        detail = safe_exception_detail(error)
        report = result("FAIL", f"{type(error).__name__}:{detail}")
        report["errorDiagnostics"] = safe_exception_diagnostics(error)
        persist_final_outcome(args, report)
        write_json_atomic(args.result, report)
        print("[EarlyIncremental] " + json.dumps(report, sort_keys=True), file=sys.stderr, flush=True)
        return 1
    persist_final_outcome(args, report)
    write_json_atomic(args.result, report)
    print("[EarlyIncremental] " + json.dumps(report, sort_keys=True), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
