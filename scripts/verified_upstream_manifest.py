"""Verify raw inputs and emit a manifest for the incremental build planner."""

from __future__ import annotations

import argparse
import errno
import fcntl
import hashlib
import json
import os
import re
import runpy
import shutil
import stat
import subprocess
import sys
import tempfile
import time
import zipfile
from http.client import HTTPException
from contextlib import closing
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from urllib.error import URLError

from scripts.artifact_provenance import artifact_provenance, canonical_content_provenance
from scripts.bootstrap_incremental_baseline import (
    GENERATORS, IMPORTER, SQL_GENERATORS, accepted_records, digest, fingerprints,
    source_dependencies, source_role,
)
from scripts.artifact_only_operations import (
    adapter_for_source,
    configured_artifact_sources,
    json_artifact_semantic_fingerprints,
    load_artifact_source_registry,
    rnv_dependency_evidence,
    source_dependency_fingerprint,
    validate_rnv_dependency_evidence,
)
from scripts.disk_budget import free_bytes, operation_context, run_guarded, supervised_worker
from scripts.external_gtfs import (
    load_external_cities, matching_external_cities, validate_kyiv_supplemental_catalog,
)
from scripts.gtfs_early_validation import (
    CalendarCoverageUnproven, feed_info_window, service_date_masks, validate_timetable,
    validate_calendar_window, validation_contract,
)
from scripts.gtfs_source_cache import GTFSArtifactCache, validate_gtfs_archive
from scripts.pipeline_observability import (
    OperationMonitor, ProgressReporter, emit_event, safe_error_detail,
)
from scripts.incremental_build_planner import Manifest, Window, load_baseline, read_object
from scripts.incremental_unified_sqlite import REPO, source_registry
from scripts.normalized_provider_artifact import (
    SEMANTIC_FINGERPRINT_SCHEMA_VERSION,
    combine_semantic_fingerprints,
    classify_semantic_change,
    classify_source_presence,
    fingerprint_gtfs_directory,
    unverified_semantic_fingerprints,
)
from scripts.austrian_rollover import (
    calendar_window_evidence, max_stop_time_day_offset, validate_austrian_component,
)
from scripts.kyiv_open_data import (
    KyivOpenDataError, KyivResourceCache, build_kyiv_systems_artifact, copy_validated_kyiv_systems_artifact,
    recurring_schedule_fingerprint, validate_kyiv_systems_artifact,
)

GIB = 1024**3
WORKSPACE_PREFIX = "verified-upstream-"
WORKSPACE_MARKER = ".verified-upstream-workspace.json"
WORKSPACE_LOCK = ".verified-upstream-workspace.lock"
WORKSPACE_SCHEMA_VERSION = 1


def configured_inputs(repository: Path) -> dict:
    registry = source_registry(repository)
    return registry | configured_artifact_sources(repository, registry)


def adapter_source_ids(repository: Path, adapter_ids: set[str]) -> dict[str, str]:
    sources = configured_inputs(repository)
    return {
        str(config["artifactAdapter"]): source_id
        for source_id, config in sources.items()
        if config.get("artifactAdapter") in adapter_ids
    }


def cache_seed(source: Path, destination: Path, source_ids: set[str] | None = None) -> None:
    """Copy only cache heads and validators. Never share a writable inode."""

    def file_identity(path: Path) -> dict[str, int]:
        value = path.stat(follow_symlinks=False)
        if not stat.S_ISREG(value.st_mode):
            raise ValueError("cache seed input is not a regular file")
        return {
            "device": value.st_dev,
            "inode": value.st_ino,
            "size": value.st_size,
            "mtimeNs": value.st_mtime_ns,
            "ctimeNs": value.st_ctime_ns,
        }

    def copy_cache_head(archive: Path, state_path: Path, target: Path, provider_id: str) -> None:
        if archive.is_symlink() or state_path.is_symlink():
            emit_event("PROGRESS", operation="seed-raw-cache", stage="incremental-preflight",
                       provider_id=provider_id, details={"status": "SKIP", "reason": "symlink-input"})
            return

        started = time.monotonic()
        emit_event("START", operation="seed-raw-cache", stage="incremental-preflight",
                   provider_id=provider_id)
        archive_identity_before = file_identity(archive)
        state_identity_before = file_identity(state_path)
        state_bytes = state_path.read_bytes()
        try:
            state_value = json.loads(state_bytes)
        except (UnicodeDecodeError, json.JSONDecodeError):
            state_value = None

        target_archive = target / archive.name
        descriptor, temporary_name = tempfile.mkstemp(prefix=".cache-seed-", dir=target)
        temporary_archive = Path(temporary_name)
        copied_digest = hashlib.sha256()
        copied_size = 0
        progress = ProgressReporter("seed-raw-cache", stage="incremental-preflight",
                                    provider_id=provider_id, artifact="current.zip")
        try:
            with os.fdopen(descriptor, "wb") as target_file:
                with archive.open("rb") as source_file:
                    while True:
                        chunk = source_file.read(1024 * 1024)
                        if not chunk:
                            break
                        target_file.write(chunk)
                        copied_digest.update(chunk)
                        copied_size += len(chunk)
                        progress(copied_size, archive_identity_before["size"], 0, 1)
                target_file.flush()
                os.fsync(target_file.fileno())

            archive_identity_after = file_identity(archive)
            state_identity_after = file_identity(state_path)
            if (archive_identity_before != archive_identity_after
                    or state_identity_before != state_identity_after):
                temporary_archive.unlink(missing_ok=True)
                emit_event("PROGRESS", operation="seed-raw-cache", stage="incremental-preflight",
                           provider_id=provider_id,
                           elapsed_seconds=time.monotonic() - started,
                           details={"status": "SKIP", "reason": "source-changed-during-copy"})
                return

            os.replace(temporary_archive, target_archive)
            copied_sha256 = copied_digest.hexdigest()
            reused_validation = (
                isinstance(state_value, dict)
                and state_value.get("validated") is True
                and state_value.get("sha256") == copied_sha256
                and state_value.get("size") == copied_size
                and copied_size == archive_identity_after["size"]
            )
            if isinstance(state_value, dict):
                seeded_state = dict(state_value)
                if reused_validation:
                    seeded_state["fileIdentity"] = file_identity(target_archive)
                else:
                    seeded_state.pop("fileIdentity", None)
                encoded_state = (json.dumps(seeded_state, ensure_ascii=False, indent=2) + "\n").encode("utf-8")
            else:
                encoded_state = state_bytes

            state_descriptor, temporary_state_name = tempfile.mkstemp(prefix=".state-seed-", dir=target)
            temporary_state = Path(temporary_state_name)
            try:
                with os.fdopen(state_descriptor, "wb") as output:
                    output.write(encoded_state)
                    output.flush()
                    os.fsync(output.fileno())
                os.replace(temporary_state, target / state_path.name)
            finally:
                temporary_state.unlink(missing_ok=True)

            (target / ".lock").touch()
            progress(copied_size, copied_size, 1, 1)
            emit_event("PASS", operation="seed-raw-cache", stage="incremental-preflight",
                       provider_id=provider_id, elapsed_seconds=time.monotonic() - started,
                       details={"copiedBytes": copied_size,
                                "reusedValidatedDigest": reused_validation})
        finally:
            temporary_archive.unlink(missing_ok=True)

    configured_ids = source_ids or set()
    for parent in (Path("."), Path("austria")):
        folder = source / parent
        if not folder.is_dir():
            continue
        for entry in folder.iterdir():
            if entry.is_symlink() or not entry.is_dir() or entry.name == "austria":
                continue
            annual_component = any(
                entry.name.startswith(f"{source_id}-")
                and len(entry.name) == len(source_id) + 5
                and entry.name[-4:].isdigit()
                for source_id in configured_ids
            )
            if (
                source_ids is not None
                and entry.name not in configured_ids
                and not annual_component
                and entry.name != "bkg"
            ):
                continue
            archive, state = entry / "current.zip", entry / "state.json"
            if not archive.is_file() or not state.is_file():
                continue
            target = destination / parent / entry.name
            target.mkdir(parents=True, exist_ok=True)
            copy_cache_head(archive, state, target, entry.name)
    from scripts.build_stop_packages import BKG_MUNICIPALITIES_URL

    municipality_name = "municipalities-" + hashlib.sha256(
        BKG_MUNICIPALITIES_URL.encode("utf-8"),
    ).hexdigest() + ".json"
    municipality_source = source / "bkg" / municipality_name
    if municipality_source.is_file() and not municipality_source.is_symlink():
        municipality_target = destination / "bkg" / municipality_name
        municipality_target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(municipality_source, municipality_target)


def persist_verified_cache_heads(
    source: Path,
    destination: Path,
    *,
    already_allocated_bytes: int = 0,
    maximum_additional_bytes: int = 70 * GIB,
    minimum_free_bytes: int = 25 * GIB,
) -> dict[str, object]:
    """Promote validated workspace cache heads before the disposable workspace is removed."""
    source = Path(source)
    destination = Path(destination)
    summary: dict[str, object] = {
        "status": "PASS",
        "promoted": 0,
        "metadataUpdated": 0,
        "unchanged": 0,
        "skipped": 0,
        "bytesCopied": 0,
        "reasons": {},
    }
    if not source.is_dir() or source.is_symlink() or destination.is_symlink():
        return summary
    if source.resolve() == destination.resolve():
        summary["status"] = "SKIP"
        summary["reasons"] = {"same-cache-root": 1}
        return summary

    def skip(reason: str, source_id: str, error: Exception | None = None) -> None:
        summary["skipped"] = int(summary["skipped"]) + 1
        reasons = summary["reasons"]
        reasons[reason] = reasons.get(reason, 0) + 1
        details = {"status": "SKIP", "reason": reason}
        if error is not None:
            details["errorDetail"] = safe_error_detail(error)
        emit_event("PROGRESS", operation="persist-raw-cache", stage="incremental-preflight",
                   provider_id=source_id, details=details)

    for parent in (Path("."), Path("austria")):
        source_root = source / parent
        if not source_root.is_dir() or source_root.is_symlink():
            continue
        target_root = destination / parent
        source_cache = GTFSArtifactCache(source_root)
        target_cache = GTFSArtifactCache(target_root)
        for directory in sorted(source_root.iterdir()):
            if directory.is_symlink() or not directory.is_dir():
                continue
            source_id = directory.name
            try:
                source_archive, source_state_path, source_lock_path = source_cache._paths(source_id)
                target_archive, target_state_path, target_lock_path = target_cache._paths(source_id)
            except ValueError:
                skip("invalid-source-id", source_id)
                continue
            if (source_archive.is_symlink() or source_state_path.is_symlink()
                    or not source_archive.is_file() or not source_state_path.is_file()
                    or source_lock_path.is_symlink() or not source_lock_path.is_file()):
                continue

            started = time.monotonic()
            try:
                if not source_cache.validate_cached_archive(source_id):
                    skip("workspace-cache-head-unverified", source_id)
                    continue
                source_state = source_cache.state(source_id)
                expected_sha = source_state.get("sha256") if source_state else None
                expected_size = source_state.get("size") if source_state else None
                if (not isinstance(expected_sha, str) or len(expected_sha) != 64
                        or not isinstance(expected_size, int)
                        or expected_size != source_archive.stat().st_size):
                    skip("workspace-cache-state-invalid", source_id)
                    continue

                target_archive.parent.mkdir(parents=True, exist_ok=True)
                if (target_archive.is_symlink() or target_state_path.is_symlink()
                        or target_lock_path.is_symlink()):
                    skip("persistent-cache-path-is-symlink", source_id)
                    continue
                with target_lock_path.open("a+") as target_lock:
                    fcntl.flock(target_lock.fileno(), fcntl.LOCK_EX)
                    target_state = target_cache._read_state(target_state_path)
                    target_valid = target_cache._state_artifact_is_valid(target_archive, target_state)
                    if (target_valid and target_state is not None
                            and target_state.get("sha256") == expected_sha
                            and target_state.get("size") == expected_size):
                        current = dict(source_state)
                        current["fileIdentity"] = target_cache._file_identity(target_archive)
                        if current != target_state:
                            target_cache._write_state(target_state_path, current)
                            summary["metadataUpdated"] = int(summary["metadataUpdated"]) + 1
                            status = "metadata-updated"
                        else:
                            summary["unchanged"] = int(summary["unchanged"]) + 1
                            status = "unchanged"
                        emit_event("PASS", operation="persist-raw-cache", stage="incremental-preflight",
                                   provider_id=source_id, elapsed_seconds=time.monotonic() - started,
                                   details={"status": status, "bytesCopied": 0})
                        continue

                allocated = source_archive.stat().st_blocks * 512
                if source_archive.stat().st_dev != target_archive.parent.stat().st_dev:
                    skip("cache-promotion-cross-filesystem", source_id)
                    continue
                free = free_bytes(destination if destination.exists() else destination.parent)
                copied_before = int(summary["bytesCopied"])
                if (already_allocated_bytes + copied_before + allocated > maximum_additional_bytes
                        or free - allocated < minimum_free_bytes):
                    skip("disk-budget", source_id)
                    continue

                state_url = source_state.get("url")
                target_cache.resolve(
                    source_id, str(source_archive),
                    source_version=source_state.get("sourceVersion")
                    if isinstance(source_state.get("sourceVersion"), dict) else None,
                    state_url=state_url if isinstance(state_url, str) else None,
                    metadata_probe=False,
                    force_download=True,
                )
                with target_lock_path.open("a+") as target_lock:
                    fcntl.flock(target_lock.fileno(), fcntl.LOCK_EX)
                    promoted_state = target_cache._read_state(target_state_path)
                    if (promoted_state is None or promoted_state.get("sha256") != expected_sha
                            or promoted_state.get("size") != expected_size):
                        skip("workspace-cache-changed-during-promotion", source_id)
                        continue
                    current = dict(source_state)
                    current["fileIdentity"] = target_cache._file_identity(target_archive)
                    target_cache._write_state(target_state_path, current)
                summary["promoted"] = int(summary["promoted"]) + 1
                summary["bytesCopied"] = copied_before + allocated
                emit_event("PASS", operation="persist-raw-cache", stage="incremental-preflight",
                           provider_id=source_id, elapsed_seconds=time.monotonic() - started,
                           details={"status": "promoted", "bytesCopied": allocated})
            except (OSError, ValueError, zipfile.BadZipFile) as error:
                skip("promotion-failed:" + type(error).__name__, source_id, error)

    if int(summary["skipped"]):
        summary["status"] = "PARTIAL"
    emit_event("PASS" if summary["status"] == "PASS" else "PROGRESS",
               operation="persist-raw-cache", stage="incremental-preflight",
               details={key: value for key, value in summary.items() if key != "reasons"}
               | {"skipReasons": summary["reasons"]})
    return summary


def require_online_configuration(args) -> None:
    artifact_sources = load_artifact_source_registry(REPO)
    required = ("GTFS_URL", "SWEDEN_GTFS_URL")
    missing = [key for key in required if not os.environ.get(key)]
    for row in artifact_sources.values():
        try:
            artifact_source_url(row)
        except ValueError:
            missing.append(row["urlEnvironment"])
    if missing:
        raise ValueError(f"online verification requires environment variables: {', '.join(missing)}")
    if not args.mvo_env or not args.mvo_env.is_file():
        raise ValueError("online verification requires a readable --mvo-env for Austrian feeds")


def artifact_source_url(config: dict) -> str:
    environment_name = config["urlEnvironment"]
    value = os.environ.get(environment_name) or config.get("defaultURL")
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{environment_name} is not configured")
    return value.strip()


def collect_online(args, workspace: Path) -> dict:
    # The existing launchers also run as standalone scripts.
    sys.path.append(str(REPO / "scripts"))
    from prepare_custom_gtfs_artifacts import resolve_source
    from gtfs_source_cache import GTFSArtifactCache

    inputs = workspace / "inputs"
    inputs.mkdir()
    cache = workspace / "cache"
    if args.seed_cache:
        configured = configured_inputs(REPO)
        cache_ids = set(configured)
        for source_id, config in configured.items():
            dynamic = config.get("source", config).get("dynamicResource") or {}
            if dynamic.get("calendarBundle"):
                cache_ids.add(f"{source_id}-previous")
                cache_ids.update(f"{source_id}-part-{index}" for index in range(24))
            if isinstance(config.get("components"), list):
                cache_ids.update(
                    f"{source_id}-{component}"
                    for component in config["components"]
                    if isinstance(component, str)
                )
        cache_seed(args.seed_cache, cache, cache_ids)
    kyiv_cache = workspace / "kyiv-cache"
    if args.seed_kyiv_cache:
        kyiv_cache.mkdir()
        for item in args.seed_kyiv_cache.glob("*.json"):
            if not item.is_symlink() and item.is_file():
                shutil.copyfile(item, kyiv_cache / item.name)
    os.environ["KYIV_OPEN_DATA_CACHE_ROOT"] = str(kyiv_cache)
    os.environ["HALTEWECKER_KYIV_STALE_CACHE_ROOT"] = str(cache)
    os.environ["HALTEWECKER_GTFS_EARLY_VALIDATION"] = "1"
    os.environ["HALTEWECKER_UPSTREAM_VERIFICATION"] = "1"
    os.environ["HALTEWECKER_UPSTREAM_VALID_FROM"] = args.valid_from
    os.environ["HALTEWECKER_UPSTREAM_VALID_THROUGH"] = args.valid_through
    artifact_reference = getattr(args, "artifact_reference_date", None)
    if artifact_reference is not None:
        os.environ["HALTEWECKER_UPSTREAM_ARTIFACT_REFERENCE_DATE"] = artifact_reference.isoformat()
    isolate_provider_failures = os.environ.get("HALTEWECKER_INCREMENTAL_INPUT_ISOLATION") == "1"
    austrian_command = [
        sys.executable, "-B", str(REPO / "scripts/download_austrian_gtfs.py"),
        "--env-file", str(args.mvo_env), "--registry", str(REPO / "config/austrian-sources.json"),
        "--output", str(workspace / "austria"), "--cache-root", str(cache),
        "--window-start", args.valid_from, "--window-through", args.valid_through,
        "--output-json", str(inputs / "austrian-artifacts.json"),
    ]
    subprocess.run(austrian_command, check=True)
    prepare = [
        "--gtfs-url", os.environ["GTFS_URL"], "--swiss-gtfs-url", os.environ["SWISS_GTFS_URL"],
        "--nl-gtfs-url", os.environ["NL_GTFS_URL"], "--cache-root", str(cache),
        "--external-sources", str(REPO / "config/external-gtfs-sources.json"),
        "--release-root", str(inputs), "--output", str(inputs / "gtfs-artifacts.json"),
    ]
    if os.environ.get("SWEDEN_GTFS_URL"):
        prepare.extend(("--external-gtfs-url", f"sweden={os.environ['SWEDEN_GTFS_URL']}"))
    if isolate_provider_failures:
        prepare.append("--isolate-provider-failures")
    launcher = str(REPO / "scripts/prepare_gtfs_artifacts.py")
    previous_argv = sys.argv
    try:
        sys.argv = [launcher, *prepare]
        runpy.run_path(launcher, run_name="__main__")
    finally:
        sys.argv = previous_argv
    artifact_registry = load_artifact_source_registry(REPO)
    custom = {}
    for key, config in artifact_registry.items():
        if config["artifactAdapter"] not in {"rnv-network-overlay", "vbb-network-index"}:
            continue
        try:
            custom[key] = resolve_source(GTFSArtifactCache(cache), key, artifact_source_url(config))
        except (
            ValueError, KeyError, OSError, zipfile.BadZipFile, URLError,
            HTTPException, TimeoutError, ConnectionError,
        ) as error:
            if not isolate_provider_failures:
                raise
            custom[key] = {
                "sourceID": key,
                "status": "skipped-unavailable",
                "classification": "preserved",
                "reason": f"incremental-provider-failure:{type(error).__name__}",
            }
    (inputs / "custom-gtfs-artifacts.json").write_text(json.dumps({"sources": custom}), encoding="utf-8")
    source_configs = configured_inputs(REPO)
    systems_id = adapter_source_ids(REPO, {"kyiv-systems"})["kyiv-systems"]
    catalog_id = adapter_source_ids(REPO, {"kyiv-supplemental-stop-catalog"})[
        "kyiv-supplemental-stop-catalog"
    ]
    systems_path = inputs / source_configs[systems_id]["source"]["inputFile"]
    stale_systems = False
    try:
        build_kyiv_systems_artifact(
            repository_root=REPO, output=systems_path, cache_root=workspace / "kyiv-cache",
        )
    except KyivOpenDataError:
        previous = args.baseline / "stop-data/transit/kyiv-systems.json"
        copy_validated_kyiv_systems_artifact(previous, systems_path)
        stale_systems = True
    records = collect_local(inputs)
    if "rnv" in records:
        from scripts.build_stop_packages import BKG_MUNICIPALITIES_URL, load_municipalities

        bkg_cache = cache / "bkg"
        bkg_name = "municipalities-" + hashlib.sha256(
            BKG_MUNICIPALITIES_URL.encode("utf-8"),
        ).hexdigest() + ".json"
        cached_path = bkg_cache / bkg_name
        before = cached_path.stat().st_mtime_ns if cached_path.is_file() else None
        try:
            municipalities = load_municipalities(
                BKG_MUNICIPALITIES_URL, cache_root=bkg_cache,
            )
            after = cached_path.stat().st_mtime_ns if cached_path.is_file() else None
            records["rnv"]["rnvDependencyEvidence"] = rnv_dependency_evidence(
                municipalities, os.environ.get("RNV_GATEWAY_URL", ""),
            )
            records["rnv"]["rnvDependencyStatus"] = (
                "verified" if before is None or after != before else "preserved-stale"
            )
        except (OSError, ValueError, KeyError, TypeError):
            records["rnv"]["rnvDependencyStatus"] = "unverified"
    records[systems_id]["artifactSha256"] = artifact_provenance(systems_path)[0]
    resource_cache = KyivResourceCache(kyiv_cache)
    systems_specs = read_object(REPO / "config/kyiv-systems-resources.json")["resources"]
    if stale_systems or any(used_catalog_cache(resource_cache, spec) for spec in systems_specs.values()):
        records[systems_id]["status"] = "preserved-stale"
    catalog_spec = source_configs[catalog_id]["source"]
    if used_catalog_cache(resource_cache, catalog_spec):
        records[catalog_id]["status"] = "preserved-stale"
    for key, entry in records.items():
        attach_transport(entry, cache / key)
        attach_transport(entry, cache / "austria" / key)
        for component in entry.get("componentSources", []):
            attach_transport(component, cache / f'{key}-{component["componentID"]}')
    return records


def used_catalog_cache(cache: KyivResourceCache, spec: dict) -> bool:
    return cache.path_for(spec).with_suffix(".verification-fallback").is_file()


def attach_transport(entry: dict, directory: Path) -> None:
    receipt = directory / "verification.json"
    if not receipt.is_file():
        return
    observed = read_object(receipt)
    if observed.get("sha256") == entry.get("sha256") and observed.get("status") == entry.get("status"):
        entry.update(transport(observed), cacheDecision=observed["cacheDecision"])
        if observed.get("reason"):
            entry["reason"] = observed["reason"]


def collect_offline_cached(inputs: Path, workspace: Path, seed_cache: Path) -> dict:
    """Resolve an isolated set of local GTFS inputs through the normal raw cache."""
    from scripts.gtfs_source_cache import GTFSArtifactCache

    inputs = inputs.resolve(strict=True)
    cache_root = workspace / "cache"
    cache_seed(seed_cache, cache_root)
    cache = GTFSArtifactCache(cache_root)
    records = collect_local(inputs)
    manifest_root = workspace / "inputs"
    manifest_root.mkdir()

    def resolve_entry(source_id, entry):
        path = semantic_input_path(entry.get("path"), inputs).resolve(strict=True)
        if not path.is_relative_to(inputs) or not path.is_file():
            raise ValueError("offline input must be a regular file below its input root")
        expected = entry.get("sha256")
        result = cache.resolve(source_id, str(path), source_version={"sha256": expected},
                               metadata_probe=False, allow_stale=False)
        if result.state.get("sha256") != expected or result.state.get("size") != entry.get("size"):
            raise ValueError("offline archive differs from supplied provenance")
        emit_event("PASS", operation="offline-cache-resolve", stage="incremental-preflight",
                   provider_id=source_id, details={"cacheDecision": result.status})
        return entry | {"path": str(result.path), "validation": "passed", "status": "verified",
                        "fileIdentity": result.state.get("fileIdentity"), "cacheDecision": result.status}

    for source_id, record in sorted(records.items()):
        if record.get("status") == "skipped-unavailable":
            continue
        original = dict(record)
        try:
            record = resolve_entry(source_id, record)
            if original.get("componentSources"):
                record["componentSources"] = [resolve_entry(f"{source_id}-{component['componentID']}", component)
                                              for component in original["componentSources"]]
            records[source_id] = record
        except (OSError, ValueError, zipfile.BadZipFile) as error:
            records[source_id] = {"status": "skipped-unavailable", "classification": "preserved",
                                  "reason": f"incremental-provider-failure:{type(error).__name__}"}
    (manifest_root / "gtfs-artifacts.json").write_text(json.dumps({"sources": records}), encoding="utf-8")
    return records


def collect_local(inputs: Path) -> dict:
    records = accepted_records(inputs)
    artifact_sources = configured_artifact_sources(REPO, source_registry(REPO))
    for source_id, config in artifact_sources.items():
        filename = config.get("source", {}).get("inputFile") if isinstance(config.get("source"), dict) else None
        if not isinstance(filename, str):
            continue
        path = inputs / filename
        if path.is_file():
            checksum, size, status = verify_catalog(source_id, path, artifact_sources)
            raw_sha, raw_size = artifact_provenance(path)
            records[source_id] = records.get(source_id, {}) | {
                "path": str(path), "sha256": checksum, "size": size,
                "rawArtifactSHA256": raw_sha, "rawArtifactSize": raw_size,
                "status": "preserved-stale" if status == "preserved-stale" else "verified",
            }
    return records


def verify_catalog(source_id: str, path: Path, configs: dict) -> tuple[str, int, str]:
    config = configs[source_id]
    adapter = adapter_for_source(source_id, config)
    if adapter is not None and adapter.adapter_id == "kyiv-systems":
        systems = validate_kyiv_systems_artifact(path)
        fields = systems["source"]
        status = "preserved-stale" if fields.get("provenanceStatus") == "preserved-stale" else "verified"
        return fields["contentDigest"], fields["contentSize"], status
    settings = config["source"]
    payload = json.loads(path.read_text(encoding="utf-8"))
    validate_kyiv_supplemental_catalog(payload, settings)
    identity = ":".join(str(settings.get(key, "")) for key in ("resourceID", "downloadURL"))
    checksum, size = canonical_content_provenance(payload, identity=identity)
    return checksum, size, "verified"


def artifact_validation_cities(adapter_id: str, repository: Path) -> tuple[list[dict], object]:
    from scripts.external_gtfs import matching_external_cities
    from scripts.build_stop_packages import load_cities, nl_city_ids, transit_radar_configurations

    if adapter_id == "netherlands-stop-packages":
        cities = load_cities(repository / "config/cities.json")
        selected = set(nl_city_ids(cities))
        return [city for city in cities if str(city["id"]) in selected], matching_external_cities
    if adapter_id == "swiss-departure-index":
        return load_cities(repository / "config/swiss-cities.json"), matching_external_cities
    if adapter_id == "vbb-network-index":
        cities = load_cities(repository / "config/cities.json")
        selected = []
        for city in cities:
            radar = city.get("transitRadar")
            if not isinstance(radar, dict):
                continue
            if any(row.get("adapter") == "vbb" for row in transit_radar_configurations(radar)):
                selected.append(city)

        def find_vbb_city(latitude, longitude, values):
            matches = []
            for city in values:
                radar = city.get("transitRadar", {})
                for row in transit_radar_configurations(radar):
                    if row.get("adapter") != "vbb":
                        continue
                    region = row.get("region", {})
                    if (region.get("minimumLatitude", 91) <= latitude <= region.get("maximumLatitude", -91)
                            and region.get("minimumLongitude", 181) <= longitude <= region.get("maximumLongitude", -181)):
                        matches.append(city)
                        break
            return tuple(matches)

        return selected, find_vbb_city
    if adapter_id == "kyiv-external-package":
        return [], matching_external_cities
    return [], matching_external_cities


def verify_archive(
    path: Path,
    entry: dict,
    *,
    include_semantic_fingerprints: bool = False,
) -> tuple[str, int] | tuple[str, int, dict[str, object]]:
    expected_sha = entry.get("sha256")
    expected_size = entry.get("size")
    identity = entry.get("fileIdentity")
    if (
        entry.get("validation") == "passed"
        and isinstance(expected_sha, str)
        and isinstance(expected_size, int)
        and isinstance(identity, dict)
    ):
        try:
            observed = path.stat(follow_symlinks=True)
            same_file = identity == {
                "device": observed.st_dev,
                "inode": observed.st_ino,
                "size": observed.st_size,
                "mtimeNs": observed.st_mtime_ns,
                "ctimeNs": observed.st_ctime_ns,
            }
        except OSError:
            same_file = False
        if same_file and expected_size == observed.st_size:
            if include_semantic_fingerprints:
                return expected_sha, expected_size, unverified_semantic_fingerprints(
                    expected_sha, {}, "semantic fingerprints are not required for provider selection",
                )
            return expected_sha, expected_size
    semantic = None
    if path.is_dir():
        checksum, size = artifact_provenance(path)
        if include_semantic_fingerprints:
            semantic = fingerprint_gtfs_directory(
                path, raw_artifact_sha256=checksum,
            )
    elif include_semantic_fingerprints:
        checksum, size, semantic = validate_gtfs_archive(
            path, include_semantic_fingerprints=True,
        )
    else:
        checksum, size = validate_gtfs_archive(path)
    if expected_sha != checksum or expected_size != size:
        raise ValueError("archive receipt checksum or size mismatch")
    if semantic is not None:
        return checksum, size, semantic
    return checksum, size


def semantic_input_path(value: object, root: Path) -> Path:
    if not isinstance(value, str) or not value.strip():
        raise ValueError("verified source has no raw input path")
    path = Path(value)
    return path if path.is_absolute() else root / path


def compose_semantic_fingerprints(
    primary: dict[str, object],
    components: dict[str, dict[str, object]],
    dependencies: dict[str, str],
) -> dict[str, object]:
    return combine_semantic_fingerprints(
        primary,
        components,
        provider_dependencies_fingerprint=digest(
            dependencies, "semantic-provider-dependencies",
        ),
    )


def semantic_change(previous, current: dict[str, object], dependencies: dict[str, str]):
    if previous is None:
        return classify_source_presence(False, True)
    previous_fingerprints = previous.semantic_fingerprints
    if not isinstance(previous_fingerprints, dict):
        return {"classification": "UNVERIFIED", "changedGroups": [],
                "reason": "published baseline has no semantic fingerprint evidence"}
    dependencies_unchanged = (
        previous.dependencies == dependencies
        and previous_fingerprints.get("providerDependenciesFingerprint")
        == current.get("providerDependenciesFingerprint")
    )
    return classify_semantic_change(
        previous_fingerprints, current,
        dependencies_unchanged=dependencies_unchanged,
    )


def transport(entry: dict) -> dict:
    result = {}
    for key in ("etag", "lastModified"):
        value = entry.get(key)
        if isinstance(value, str) and value.strip() and value.strip().lower() != "none":
            result[key] = value
    if entry.get("httpStatus") in (200, 304):
        result["httpStatus"] = entry["httpStatus"]
    identity = entry.get("fileIdentity")
    if isinstance(identity, dict):
        result["fileIdentity"] = identity
    return result


def outage_reason(entry: dict, *, fallback=False) -> str:
    reason = entry.get("reason", "")
    match = re.search(r"\bHTTP [45][0-9]{2}\b", reason) if isinstance(reason, str) else None
    if match:
        failure = match.group()
    elif isinstance(reason, str) and "timed out" in reason.lower():
        failure = "upstream timeout"
    else:
        failure = "upstream validation or download failed"
    disposition = "using verified cache" if fallback else "no suitable verified cache"
    return f"{failure}; {disposition}"


def cache_status(entry: dict) -> str:
    decisions = {"HTTP 304", "checksum", "downloaded", "remote metadata", "source-version",
                 "local artifact", "updated", "unchanged", "preserved-stale", "snapshot"}
    value = entry.get("cacheDecision", entry.get("status"))
    return value if isinstance(value, str) and value in decisions else "local"


def merge_group_fields(source_id: str, configs: dict) -> dict:
    config = configs.get(source_id, {})
    source = config.get("source", {})
    group = config.get("mergeGroup")
    if not isinstance(group, str) or not group.strip():
        group = source.get("mergeGroup") if isinstance(source, dict) else None
    if not isinstance(group, str) or not group.strip():
        return {"mergeGroup": None, "mergeGroupMembers": []}
    members = sorted(
        key for key, config in configs.items()
        if config.get("mergeGroup") == group
        or isinstance(config.get("source"), dict)
        and config["source"].get("mergeGroup") == group
    )
    return {"mergeGroup": group, "mergeGroupMembers": members}


def verify_source(key, entry, configs, root, window, previous, dependencies, *, output_window=None):
    config = configs[key]
    options = config.get("source", {})
    role, expects_sql = source_role(key, config)
    path = Path(entry["path"])
    if not path.is_absolute():
        path = root / path
    components = {}
    current_semantics = None
    evidence = None
    extra_provenance = {}
    status = "preserved-stale" if entry.get("status") == "preserved-stale" else "verified"
    adapter = adapter_for_source(key, config)
    if adapter is not None and adapter.adapter_id in {"kyiv-systems", "kyiv-supplemental-stop-catalog"}:
        raw_checksum, raw_size = artifact_provenance(path)
        if adapter.adapter_id == "kyiv-systems":
            recorded_raw = entry.get("rawArtifactSHA256")
            legacy_raw = entry.get("artifactSha256")
            if ((recorded_raw is not None and recorded_raw != raw_checksum)
                    or (legacy_raw is not None and legacy_raw != raw_checksum)):
                raise ValueError("Kyiv systems file differs from its verified artifact fingerprint")
            artifact_payload = read_object(path)
            extra_provenance.update({
                "rawArtifactSHA256": raw_checksum,
                "rawArtifactSize": raw_size,
                "calendarSemantics": "RECURRING_SCHEDULE",
                "scheduleFingerprint": recurring_schedule_fingerprint(
                    path, read_object(REPO / "config/kyiv-systems-resources.json"),
                ),
            })
        else:
            artifact_payload = json.loads(path.read_text(encoding="utf-8"))
            if entry.get("rawArtifactSHA256", raw_checksum) != raw_checksum:
                raise ValueError("Kyiv supplemental catalog differs from its verified artifact fingerprint")
        checksum, size, catalog_status = verify_catalog(key, path, configs)
        if entry.get("sha256", checksum) != checksum or entry.get("size", size) != size:
            raise ValueError("catalog provenance mismatch")
        if catalog_status == "preserved-stale":
            status = catalog_status
        source_configuration = configs[key].get("source", configs[key])
        current_semantics = unverified_semantic_fingerprints(
            checksum, dependencies, "semantic fingerprints are not required for provider selection",
        )
    else:
        checksum, size = verify_archive(path, entry)
        primary_semantics = unverified_semantic_fingerprints(
            checksum, dependencies, "semantic fingerprints are not required for provider selection",
        )
        entries = entry.get("componentSources", [])
        expected = set(config.get("components", []))
        austrian_inventory_verified = False
        if config.get("kind") == "austria":
            component_ids = {
                item.get("componentID") for item in entries if isinstance(item, dict)
            }
            if entries:
                if (not isinstance(entries, list) or len(component_ids) != len(entries)
                        or any(not isinstance(item, dict)
                           or not isinstance(item.get("componentID"), str)
                           or not item["componentID"].isdigit() or len(item["componentID"]) != 4
                           or str(item.get("year")) != item["componentID"] for item in entries)):
                    raise ValueError("annual Austrian component inventory is invalid")
                expected = component_ids
                austrian_inventory_verified = True
        if {item.get("componentID") for item in entries} != expected or len(entries) != len(expected):
            raise ValueError("component inventory differs from provider configuration")
        component_semantics_by_id = {}
        verified_component_paths = []
        for item in entries:
            component_path = semantic_input_path(item.get("path"), root)
            component_checksum, component_size = verify_archive(component_path, item)
            if config.get("kind") == "austria":
                if item.get("validation") != "passed":
                    validate_austrian_component(component_path)
                verified_component_paths.append(component_path)
            component_semantics = unverified_semantic_fingerprints(
                component_checksum, dependencies,
                "semantic fingerprints are not required for provider selection",
            )
            component_semantics.pop("components", None)
            component_semantics_by_id[item["componentID"]] = component_semantics
            components[item["componentID"]] = {
                "sha256": component_checksum, "size": component_size,
                "status": "preserved-stale" if item.get("status") == "preserved-stale" else "verified",
                "semanticFingerprints": component_semantics,
                "fileIdentity": item.get("fileIdentity"),
                **transport(item),
                **({"reason": outage_reason(item, fallback=True)} if item.get("status") == "preserved-stale" else {}),
            }
        days = (window.end - window.start).days + 1
        adapter = adapter_for_source(key, config)
        if adapter is not None and adapter.adapter_id in {
            "netherlands-stop-packages", "swiss-departure-index", "vbb-network-index",
        }:
            cities, city_matcher = artifact_validation_cities(adapter.adapter_id, REPO)
        elif options and options.get("cities"):
            cities = load_external_cities(options, REPO)
            city_matcher = lambda latitude, longitude, items: matching_external_cities(
                latitude, longitude, items, exclusive=bool(options.get("exclusiveCityPartition")),
            )
        else:
            cities, city_matcher = [], matching_external_cities
        if config.get("kind") == "austria" and austrian_inventory_verified:
            max_offset = entry.get("maximumStopTimeDayOffset")
            cached_calendar = entry.get("calendarEvidence")
            cached_service = entry.get("serviceCalendarEvidence")
            expected_window = {
                "validFrom": window.start.isoformat(),
                "validThrough": window.end.isoformat(),
            }
            if (isinstance(max_offset, int) and max_offset >= 0
                    and isinstance(cached_calendar, dict)
                    and cached_calendar.get("requiredWindow") == expected_window
                    and isinstance(cached_service, dict)):
                evidence = cached_calendar
                service_evidence = cached_service
            else:
                max_offset = max_stop_time_day_offset(verified_component_paths)
                service_start = window.start - timedelta(days=max_offset)
                evidence = calendar_window_evidence(verified_component_paths, window.start, window.end)
                service_evidence = calendar_window_evidence(verified_component_paths, service_start, window.end)
            entry["calendarEvidence"] = evidence
            entry["serviceCalendarEvidence"] = service_evidence
            current_semantics = unverified_semantic_fingerprints(
                checksum, dependencies, "semantic fingerprints are not required for provider selection",
            )
        elif config.get("kind") == "austria":
            evidence = None
            extra_provenance["calendarCoverageStatus"] = "unverified"
            extra_provenance["calendarCoverageReason"] = (
                "published Austrian baseline has no independently proven annual components"
            )
            current_semantics = unverified_semantic_fingerprints(
                checksum, dependencies,
                "published Austrian baseline has no independently proven annual components",
            )
        else:
            cached_validation = entry.get("earlyValidation")
            source_scope = options if options.get("validateStaticWindow") is True \
                and options.get("routeTypes") is not None else None
            validation_contract_sha = validation_contract(
                config.get("timezone", "Europe/Zurich" if key == "swiss" else
                           "Europe/Amsterdam" if key == "netherlands" else "Europe/Berlin"),
                cities, str(options.get("agencyID") or "").strip(), source_scope,
            )
            cached_services = (
                cached_validation.get("scheduledServiceIDs")
                if isinstance(cached_validation, dict) else None
            )
            if (isinstance(cached_validation, dict)
                    and cached_validation.get("validationContractSHA256") == validation_contract_sha
                    and isinstance(cached_services, list)
                    and all(isinstance(item, str) and item for item in cached_services)):
                evidence = validate_calendar_window(
                    path,
                    days=[window.start + timedelta(days=offset) for offset in range(days)],
                    scheduled_service_ids=cached_services,
                )
            else:
                evidence = validate_timetable(
                    path, timezone_name=config.get("timezone", "Europe/Zurich" if key == "swiss" else
                                                   "Europe/Amsterdam" if key == "netherlands" else "Europe/Berlin"),
                    cities=cities,
                    find_cities=city_matcher,
                    agency_id=options.get("agencyID") or "",
                    today=window.start, days=days, source_scope=source_scope,
                )
                evidence["validationContractSHA256"] = validation_contract_sha
            current_semantics = unverified_semantic_fingerprints(
                checksum, dependencies, "semantic fingerprints are not required for provider selection",
            )
    adapter = adapter_for_source(key, config)
    if adapter is not None and adapter.adapter_id == "rnv-network-overlay":
        dependency_evidence = entry.get("rnvDependencyEvidence")
        if validate_rnv_dependency_evidence(dependency_evidence):
            dependency_fingerprint = dependency_evidence["fingerprint"]
            current_semantics["rnvDependencyFingerprint"] = dependency_fingerprint
            current_semantics["rnvDependencyEvidence"] = dependency_evidence
            current_semantics["providerSpecificFingerprint"] = digest({
                "base": current_semantics.get("providerSpecificFingerprint"),
                "rnvDependencyFingerprint": dependency_fingerprint,
            }, "rnv-provider-dependencies")
            dependency_status = entry.get("rnvDependencyStatus", "verified")
            if dependency_status not in {"verified", "preserved-stale"}:
                dependency_status = "unverified"
            extra_provenance["rnvDependencyEvidence"] = dependency_evidence
            extra_provenance["rnvDependencyStatus"] = dependency_status
            if dependency_status == "preserved-stale":
                status = "preserved-stale"
            elif dependency_status == "unverified":
                current_semantics["status"] = "unverified"
                current_semantics.setdefault("unsupportedDependencies", []).append(
                    "BKG municipality/gateway dependency is not current"
                )
        else:
            current_semantics["status"] = "unverified"
            current_semantics.setdefault("unsupportedDependencies", []).append(
                "BKG municipality/gateway dependency evidence is missing or invalid"
            )
            extra_provenance["rnvDependencyStatus"] = "unverified"
    scheduled = evidence is not None and not (
        adapter is not None and adapter.calendar_mode in {"STATIC_CATALOG", "RECURRING_SCHEDULE"}
    )
    required = {"validFrom": window.start.isoformat(), "validThrough": window.end.isoformat()} if scheduled else None
    covered_dates = set(evidence.get("coverageDates", ())) if scheduled else set()
    expected_dates = {
        (window.start + timedelta(days=offset)).isoformat()
        for offset in range(days)
    } if scheduled else set()
    coverage = required if scheduled and covered_dates == expected_dates else None
    calendar_evidence = None
    if scheduled:
        calendar_evidence = evidence | {
            "schemaVersion": 1,
            "rawSHA256": checksum,
            "requiredWindow": required,
            "timezone": config.get("timezone", "Europe/Zurich" if key == "swiss" else
                                   "Europe/Amsterdam" if key == "netherlands" else "Europe/Berlin"),
            "complete": coverage is not None,
        }
    if any(component["status"] == "preserved-stale" for component in components.values()):
        status = "preserved-stale"
    changed = previous is None or previous.archive.sha256 != checksum
    if previous is not None and components:
        changed |= {name: item["sha256"] for name, item in components.items()} != {
            name: item.sha256 for name, item in previous.components.items()
        }
    reason = (
        outage_reason(entry, fallback=True) if status == "preserved-stale"
        else "new-source" if previous is None
        else "input-checksum-changed" if changed
        else "configuration-or-build-dependencies-changed" if dependencies != previous.dependencies
        else "verified-input-checksum-unchanged"
    )
    input_fingerprint = digest({
        "sha256": checksum,
        "components": {name: item["sha256"] for name, item in components.items()},
        "dependencies": dependencies,
    }, "verified-upstream-input")
    change_classification = semantic_change(previous, current_semantics, dependencies)
    return {
        "sourceID": key, "sourceRole": role, "expectsSqlTripOwnership": expects_sql,
        **merge_group_fields(key, configs),
        "inputFingerprint": input_fingerprint,
        "status": status, "sha256": checksum, "size": size, "components": components,
        "dependencies": dependencies, "configurationFingerprint": dependencies["config"],
        "semanticFingerprints": current_semantics,
        **({"rnvDependencyEvidence": extra_provenance["rnvDependencyEvidence"]}
           if "rnvDependencyEvidence" in extra_provenance else {}),
        **({"rnvDependencyStatus": extra_provenance["rnvDependencyStatus"]}
           if "rnvDependencyStatus" in extra_provenance else {}),
        **({"rawArtifactSHA256": extra_provenance["rawArtifactSHA256"],
            "rawArtifactSize": extra_provenance["rawArtifactSize"]}
           if "rawArtifactSHA256" in extra_provenance else {}),
        "semanticChange": change_classification,
        "requiredWindow": required, "coverage": coverage, "calendarEvidence": calendar_evidence,
        **({"artifactOutputWindow": {"validFrom": output_window.start.isoformat(),
                                     "validThrough": output_window.end.isoformat()}} if output_window else {}),
        "validation": "passed",
        "fileIdentity": entry.get("fileIdentity"),
        "cacheReuseStatus": cache_status(entry),
        "reason": reason, **extra_provenance, **({} if components else transport(entry)),
    }


def required_calendar_metadata_gaps(records: dict, configs: dict, root: Path, window: Window) -> dict:
    """Find impossible coverage before scanning large timetable tables.

    A missing gap is not proof of coverage. Complex or oversized calendars are
    left to the full validator.
    """
    days = [window.start + timedelta(days=i) for i in range((window.end - window.start).days + 1)]
    gaps = {}
    for key, entry in sorted(records.items()):
        config = configs[key]
        options = config.get("source", {})
        adapter = adapter_for_source(key, config)
        if (config.get("kind") != "external" or options.get("classification") == "optional"
                or adapter and adapter.calendar_mode in {"STATIC_CATALOG", "RECURRING_SCHEDULE"}
                or entry.get("componentSources") or entry.get("status") == "skipped-unavailable"):
            continue
        try:
            path = Path(entry["path"])
            if not path.is_absolute():
                path = root / path
            with zipfile.ZipFile(path) as archive:
                if any(archive.getinfo(name).file_size > 8 * 1024**2
                       for name in ("calendar.txt", "calendar_dates.txt", "feed_info.txt")
                       if name in archive.namelist()):
                    continue
                periods, service_ids = {}, set()
                service_date_masks(archive, days, periods=periods, calendar_service_ids=service_ids)
                feed_window = feed_info_window(archive)
                mask = 0
                for period in periods.values():
                    mask |= period
                missing = [day.isoformat() for i, day in enumerate(days) if not mask & (1 << i)
                           and not (service_ids and feed_window and feed_window[0] <= day <= feed_window[1])]
                if missing:
                    gaps[key] = missing
        except (KeyError, OSError, ValueError, zipfile.BadZipFile):
            # The full validator handles malformed or unavailable inputs.
            continue
    return gaps


def build_manifest(
    args,
    workspace: Path,
    *,
    records: dict | None = None,
    preserve_required_source_failures: bool = False,
    recovered_baseline: Manifest | None = None,
) -> dict:
    release_id, published_inventory, previous = load_baseline(args.baseline)
    if recovered_baseline is not None:
        if previous is not None or set(recovered_baseline.sources) != published_inventory:
            raise ValueError("recovered upstream baseline no longer matches published inventory")
        previous = recovered_baseline
    if previous is None:
        from scripts.incremental_unified_sqlite import open_readonly, schema

        database = args.baseline / "departures.sqlite"
        with closing(open_readonly(database)) as connection:
            database_schema = digest(schema(connection), "sqlite-schema")
        previous_sources = {}
        previous_skipped = {}
        previous_ownership_verified = False
    else:
        database_schema = previous.database_schema
        previous_sources = previous.sources
        previous_skipped = previous.skipped_sources
        previous_ownership_verified = getattr(previous, "ownership_verified", False)
    window = Window.parse({"validFrom": args.valid_from, "validThrough": args.valid_through})
    if (window.end - window.start).days >= 31:
        raise ValueError("verification window is limited to 31 days")
    configs = configured_inputs(REPO)
    root = args.offline_inputs or workspace / "inputs"
    if records is not None:
        records = dict(records)
    elif args.offline_inputs:
        records = collect_local(root)
    else:
        require_online_configuration(args)
        records = collect_online(args, workspace)
    extra = records.keys() - configs.keys()
    missing = configs.keys() - records.keys()
    if preserve_required_source_failures:
        previously_skipped = set(previous_skipped)
        for key in sorted(missing):
            if key not in published_inventory | previously_skipped:
                continue
            records[key] = {
                "status": "skipped-unavailable",
                "classification": "preserved",
                "reason": "incremental-provider-collector-did-not-return-input",
            }
        missing = configs.keys() - records.keys()
    if extra or missing:
        raise ValueError(f"upstream inventory mismatch: unexpected={sorted(extra)} missing={sorted(missing)}")
    calendar_gaps = required_calendar_metadata_gaps(records, configs, root, window)
    for key, dates in calendar_gaps.items():
        emit_event("PROGRESS", operation="provider-calendar-preflight", stage="incremental-preflight",
                   provider_id=key, details={"status": "incomplete", "uncoveredDates": dates,
                                             "action": "preserve-published-provider"})
    generators = fingerprints(GENERATORS, REPO / "scripts")
    sql_generators = fingerprints(SQL_GENERATORS, REPO / "scripts")
    importers = fingerprints(IMPORTER, REPO / "scripts")
    sources, skipped = {}, {}
    preservable_sources = published_inventory | set(previous_skipped)

    def preserve_required_failure(key: str, reason: str, *, calendar_evidence=None) -> bool:
        if not preserve_required_source_failures or key not in preservable_sources:
            return False
        skipped[key] = {
            "sourceID": key,
            "sourceRole": source_role(key, configs[key])[0],
            **merge_group_fields(key, configs),
            "status": "skipped-unavailable",
            "classification": "preserved",
            "validation": "unavailable",
            "reason": reason[:400],
            **({"calendarEvidence": calendar_evidence} if calendar_evidence is not None else {}),
        }
        emit_event(
            "PROGRESS",
            operation="preserve-published-provider",
            stage="incremental-preflight",
            provider_id=key,
            details={"status": "PRESERVED_STALE", "reason": reason[:160]},
        )
        return True

    for index, (key, entry) in enumerate(sorted(records.items())):
        emit_event("PROGRESS", operation="verify-upstream-source", stage="incremental-preflight",
                   provider_id=key, details={"processedSources": index, "totalSources": len(records)})
        optional = configs[key].get("source", {}).get("classification") == "optional"
        if entry.get("status") == "skipped-unavailable":
            reported_reason = entry.get("reason", "")
            if not isinstance(reported_reason, str) or not re.fullmatch(
                r"incremental-provider-(collector-did-not-return-input|unavailable|failure:[A-Za-z0-9_]+)",
                reported_reason,
            ):
                reported_reason = outage_reason(entry)
            if not optional and not preserve_required_failure(
                key,
                reported_reason,
                calendar_evidence=entry.get("calendarEvidence"),
            ):
                raise ValueError(f"{key}: only configured optional inputs may be unavailable")
            if optional:
                skipped[key] = {
                    "sourceID": key, "sourceRole": source_role(key, configs[key])[0],
                    **merge_group_fields(key, configs),
                    "status": "skipped-unavailable", "classification": "optional",
                    "validation": "unavailable", "reason": outage_reason(entry),
                    "semanticFingerprints": {
                        "schemaVersion": SEMANTIC_FINGERPRINT_SCHEMA_VERSION,
                        "status": "unverified",
                        "unsupportedDependencies": [{
                            "name": "source", "reason": "no verified input was available",
                        }],
                    },
                    "semanticChange": {
                        "classification": "UNVERIFIED",
                        "changedGroups": [],
                        "reason": "source unavailable; no current input can be compared",
                    },
                }
            continue
        dependencies = source_dependencies(
            configs[key], REPO, sql_generators, importers, database_schema, source_id=key,
        )
        try:
            with OperationMonitor("verify-upstream-source", stage="incremental-preflight", provider_id=key):
                source_window = window
                output_window = None
                adapter = adapter_for_source(key, configs[key])
                reference = getattr(args, "artifact_reference_date", None)
                if adapter is not None and reference is not None:
                    from scripts.artifact_only_operations import artifact_calendar_windows

                    ranges = artifact_calendar_windows(adapter, reference)
                    if ranges is not None:
                        output_window = Window(*ranges[0])
                        source_window = Window(*ranges[1])
                window_options = {"output_window": output_window} if output_window else {}
                verified = verify_source(key, entry, configs, root, source_window,
                                         previous_sources.get(key), dependencies, **window_options)
        except CalendarCoverageUnproven as error:
            if not optional:
                reason = f"preserved-stale-calendar-{error.coverage_status}"
                if preserve_required_failure(key, reason, calendar_evidence={
                    "schemaVersion": 1,
                    "coverageStatus": error.coverage_status,
                    "calendarMetadata": error.calendar_metadata,
                    "timezone": configs[key].get("timezone"),
                }):
                    continue
                emit_event("FAIL", operation="verify-required-calendar-coverage", stage="incremental-preflight",
                           provider_id=key, details={"reason": "calendar-coverage-unproven",
                                                     "coverageStatus": error.coverage_status if error.coverage_status in
                                                     {"partial", "expired", "future", "unknown"} else "unknown"})
                raise ValueError(f"{key}: calendar coverage {error.coverage_status}") from None
            prefix = "preserved-stale-calendar" if entry.get("status") == "preserved-stale" else "optional-calendar"
            skipped[key] = {
                "sourceID": key, "sourceRole": source_role(key, configs[key])[0],
                **merge_group_fields(key, configs),
                "status": "skipped-unavailable", "classification": "optional",
                "validation": "calendar-unavailable",
                "reason": f"{prefix}-{error.coverage_status}",
                "calendarEvidence": {
                    "schemaVersion": 1,
                    "coverageStatus": error.coverage_status,
                    "calendarMetadata": error.calendar_metadata,
                    "timezone": configs[key].get("timezone"),
                },
                "semanticFingerprints": {
                    "schemaVersion": SEMANTIC_FINGERPRINT_SCHEMA_VERSION,
                    "status": "unverified",
                    "unsupportedDependencies": [{
                        "name": "calendar", "reason": "preserved archive does not cover the requested window",
                    }],
                },
                "semanticChange": {
                    "classification": "UNVERIFIED", "changedGroups": ["calendar"],
                    "reason": "optional preserved archive has no usable calendar window",
                },
            }
            continue
        except (ValueError, KeyError, OSError, zipfile.BadZipFile) as error:
            reason = str(error) if isinstance(error, ValueError) else type(error).__name__
            if not optional and preserve_required_failure(
                key, f"incremental-provider-validation-failed:{type(error).__name__}"
            ):
                continue
            raise ValueError(f"{key}: verification failed ({reason})") from None
        calendar_evidence = verified.get("calendarEvidence")
        if verified.get("requiredWindow") is not None and verified.get("coverage") is None:
            status = (calendar_evidence or {}).get("coverageStatus", "unknown")
            if not optional:
                if preserve_required_failure(
                    key,
                    f"preserved-stale-calendar-{status}",
                    calendar_evidence=calendar_evidence,
                ):
                    continue
                safe_status = status if status in {"partial", "expired", "future", "unknown"} else "unknown"
                emit_event("FAIL", operation="verify-required-calendar-coverage", stage="incremental-preflight",
                           provider_id=key, details={"reason": "calendar-coverage-unproven",
                                                     "coverageStatus": safe_status})
                raise ValueError(f"{key}: required calendar coverage is {status}")
            skipped[key] = {
                "sourceID": key, "sourceRole": verified["sourceRole"],
                **merge_group_fields(key, configs),
                "status": "skipped-unavailable", "classification": "optional",
                "validation": "calendar-unavailable",
                "reason": f"optional-calendar-coverage-{status}",
                "calendarEvidence": calendar_evidence,
                "semanticFingerprints": {
                    "schemaVersion": SEMANTIC_FINGERPRINT_SCHEMA_VERSION,
                    "status": "unverified",
                    "unsupportedDependencies": [{
                        "name": "calendar", "reason": "calendar evidence does not cover the required window",
                    }],
                },
                "semanticChange": {
                    "classification": "UNVERIFIED", "changedGroups": ["calendar"],
                    "reason": "optional input calendar does not cover the required window",
                },
            }
            continue
        sources[key] = verified
        sources[key]["provenance"] = {
            "mode": "offline-replay" if args.offline_inputs else "online-verification",
            "sourceID": key,
        }
        if key in previous_skipped:
            sources[key]["reason"] = "optional-source-recovered"
        adapter = adapter_for_source(key, configs[key])
        if adapter is not None:
            sources[key]["artifactAdapter"] = adapter.adapter_id
            sources[key]["artifactDependencies"] = source_dependency_fingerprint(
                adapter.adapter_id, REPO, configs[key],
            )
            artifact_group = configs[key].get("artifactGroup")
            if artifact_group is None and isinstance(configs[key].get("source"), dict):
                artifact_group = configs[key]["source"].get("artifactGroup")
            if artifact_group is not None:
                sources[key]["artifactGroup"] = artifact_group
    for key, entry in sorted(skipped.items()):
        # Every skip path must retain the adapter identity so the planner can
        # distinguish published artifact preservation from missing inputs.
        adapter = adapter_for_source(key, configs[key])
        if adapter is not None:
            entry["artifactAdapter"] = adapter.adapter_id
            entry["artifactDependencies"] = source_dependency_fingerprint(
                adapter.adapter_id, REPO, configs[key],
            )
        emit_event(
            "PROGRESS", operation="source-skip-decision", stage="incremental-preflight",
            provider_id=key, details={
                "reason": entry.get("reason"),
                "publishedInputPresent": key in published_inventory,
                "classification": entry.get("classification"),
                "coverageStatus": (entry.get("calendarEvidence") or {}).get("coverageStatus"),
            },
        )
    payload = {
        "schemaVersion": 1, "baselineReleaseID": release_id,
        "semanticFingerprintSchemaVersion": SEMANTIC_FINGERPRINT_SCHEMA_VERSION,
        "requiredCalendarWindow": {
            "validFrom": window.start.isoformat(),
            "validThrough": window.end.isoformat(),
        },
        "verifiedAt": datetime.now(timezone.utc).isoformat(),
        "ownershipVerified": previous_ownership_verified,
        "ownershipEvidence": "published-baseline-only",
        "databaseSchemaFingerprint": database_schema,
        "importerFingerprint": digest(importers, "importer"),
        "sharedInputsFingerprint": digest({
            "generators": sql_generators,
            "sharedConfig": fingerprints(("cities.json", "swiss-cities.json", "city-id-aliases.json"), REPO / "config"),
        }, "shared-inputs"),
        "sources": sources, "skippedSources": skipped,
    }
    Manifest.parse(payload, baseline=False)
    geometry_contract_path = getattr(args, "external_geometry_contract", None)
    if geometry_contract_path is not None:
        from scripts.external_geometry_compatibility import planner_evidence

        report = planner_evidence(
            read_object(geometry_contract_path),
            Manifest.parse(payload, baseline=False),
        )
        payload["externalGeometryEvidenceSchemaVersion"] = 1
        payload["externalGeometryRegistrySHA256"] = report.get("registrySHA256")
        for provider_id, evidence in report.get("providers", {}).items():
            binding = evidence.get("upstreamBinding", {})
            source_id = binding.get("sourceID") if isinstance(binding, dict) else None
            source = sources.get(source_id)
            if source is None:
                continue
            compact = {
                key: value for key, value in evidence.items()
                if key in {
                    "status", "classification", "referenceArchiveSHA256", "candidateArchiveSHA256",
                    "referenceFingerprints", "candidateFingerprints", "indexCompatibility",
                    "geometryOperation", "runtimeIndexOperation", "geometryReuseAllowed",
                    "indexReuseAllowed", "candidateReadiness", "upstreamBinding", "reason",
                }
            }
            source.setdefault("externalGeometryEvidence", {})[provider_id] = compact
        Manifest.parse(payload, baseline=False)
    return payload


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--offline-inputs", type=Path)
    mode.add_argument("--online", action="store_true")
    parser.add_argument("--baseline", required=True, type=Path)
    parser.add_argument("--valid-from", required=True, help="first requested service date (YYYY-MM-DD)")
    parser.add_argument("--valid-through", required=True)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--workspace-parent", required=True, type=Path)
    parser.add_argument("--seed-cache", type=Path)
    parser.add_argument("--seed-kyiv-cache", type=Path)
    parser.add_argument("--mvo-env", type=Path)
    parser.add_argument(
        "--external-geometry-contract", type=Path,
        help="optional registry-backed RouteRecall index evidence contract",
    )
    parser.add_argument("--maximum-workspace-gib", type=int, default=70, choices=range(1, 71), metavar="1..70")
    return parser.parse_args(argv)


def acquire_workspace_lock(workspace: Path) -> int:
    lock_path = workspace / WORKSPACE_LOCK
    nofollow = getattr(os, "O_NOFOLLOW", 0)
    lock_fd = os.open(lock_path, os.O_CREAT | os.O_EXCL | os.O_RDWR | nofollow, 0o600)
    try:
        fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        marker_path = workspace / WORKSPACE_MARKER
        marker_fd = os.open(marker_path, os.O_CREAT | os.O_EXCL | os.O_WRONLY | nofollow, 0o600)
        with os.fdopen(marker_fd, "w", encoding="utf-8") as marker:
            json.dump({
                "schemaVersion": WORKSPACE_SCHEMA_VERSION,
                "workspaceName": workspace.name,
                "ownerPID": os.getpid(),
            }, marker, sort_keys=True)
            marker.flush()
            os.fsync(marker.fileno())
        return lock_fd
    except BaseException:
        os.close(lock_fd)
        raise


def cleanup_orphaned_workspaces(parent: Path) -> tuple[str, ...]:
    """Remove only this tool's marked workspaces whose advisory lock is free."""
    parent = parent.resolve()
    removed = []
    for workspace in parent.iterdir():
        try:
            workspace_stat = workspace.lstat()
        except OSError:
            continue
        if (not workspace.name.startswith(WORKSPACE_PREFIX)
                or not stat.S_ISDIR(workspace_stat.st_mode)
                or workspace.is_symlink()):
            continue

        marker_path = workspace / WORKSPACE_MARKER
        lock_path = workspace / WORKSPACE_LOCK
        try:
            marker_stat = marker_path.lstat()
            lock_stat = lock_path.lstat()
            if (not stat.S_ISREG(marker_stat.st_mode)
                    or not stat.S_ISREG(lock_stat.st_mode)
                    or marker_stat.st_size > 4096):
                continue
            marker = json.loads(marker_path.read_text(encoding="utf-8"))
        except (OSError, ValueError, TypeError):
            continue
        if (not isinstance(marker, dict)
                or marker.get("schemaVersion") != WORKSPACE_SCHEMA_VERSION
                or marker.get("workspaceName") != workspace.name
                or not isinstance(marker.get("ownerPID"), int)
                or marker["ownerPID"] <= 0):
            continue

        lock_fd = None
        try:
            lock_fd = os.open(lock_path, os.O_RDWR | getattr(os, "O_NOFOLLOW", 0))
            if not stat.S_ISREG(os.fstat(lock_fd).st_mode):
                continue
            try:
                fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError as error:
                if error.errno in (errno.EACCES, errno.EAGAIN, errno.EWOULDBLOCK):
                    continue
                raise
            current_stat = workspace.lstat()
            if (not stat.S_ISDIR(current_stat.st_mode)
                    or (current_stat.st_dev, current_stat.st_ino)
                    != (workspace_stat.st_dev, workspace_stat.st_ino)
                    or workspace.parent.resolve() != parent):
                continue
            shutil.rmtree(workspace)
            removed.append(workspace.name)
        finally:
            if lock_fd is not None:
                os.close(lock_fd)
    return tuple(removed)


def worker(workspace_name: str, argv: list[str], supervisor_pid: int | None = None):
    workspace = Path(workspace_name)
    os.environ["HALTEWECKER_GTFS_VALIDATION_WORKSPACE"] = str(workspace)
    os.environ["TMPDIR"] = str(workspace)
    os.environ["SQLITE_TMPDIR"] = str(workspace)
    os.environ["HALTEWECKER_GTFS_FAILURE_EVENT"] = str(workspace / "validation-event.json")
    args = parse_args(argv)
    os.environ["HALTEWECKER_UPSTREAM_VALID_FROM"] = args.valid_from
    os.environ["HALTEWECKER_UPSTREAM_VALID_THROUGH"] = args.valid_through
    try:
        owner_pid = os.getppid() if supervisor_pid is None else supervisor_pid
        with supervised_worker(owner_pid):
            payload = build_manifest(args, workspace)
            (workspace / "manifest.json").write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
    except Exception as error:
        # Existing network exceptions may include credential-bearing URLs.
        detail = str(error) if isinstance(error, ValueError) else type(error).__name__
        print(f"upstream verification failed: {detail}", file=sys.stderr)
        raise SystemExit(1) from None


def _run(args):
    output_path = args.output.resolve()
    for protected in (args.baseline, args.offline_inputs, args.seed_cache, args.seed_kyiv_cache):
        if protected is not None and output_path.is_relative_to(protected.resolve()):
            raise SystemExit("output must be outside baseline, input and seed-cache directories")
        if protected is not None and args.workspace_parent.resolve().is_relative_to(protected.resolve()):
            raise SystemExit("workspace must be outside baseline, input and seed-cache directories")
    if output_path.exists():
        raise SystemExit("output already exists")
    removed = cleanup_orphaned_workspaces(args.workspace_parent)
    for workspace_name in removed:
        print(f"[VerifiedUpstreamWorkspaceCleanup] removed={workspace_name}", flush=True)
    with tempfile.TemporaryDirectory(prefix=WORKSPACE_PREFIX, dir=args.workspace_parent) as name:
        workspace = Path(name)
        lock_fd = acquire_workspace_lock(workspace)
        available = free_bytes(workspace)
        command = [
            sys.executable, "-B", "-c",
            "import sys; from scripts.verified_upstream_manifest import worker; worker(sys.argv[1], sys.argv[3:], int(sys.argv[2]))",
            name, str(os.getpid()), *sys.argv[1:],
        ]
        try:
            status = run_guarded(
                command,
                workspace,
                minimum_available_bytes=available - args.maximum_workspace_gib * GIB,
                pass_fds=(lock_fd,),
            )
        finally:
            os.close(lock_fd)
        if status:
            raise SystemExit(status)
        # Exclusive output creation protects previous reports and existing files.
        with tempfile.NamedTemporaryFile(
            mode="w", encoding="utf-8", prefix=".upstream-manifest-", dir=args.output.parent,
        ) as output:
            output.write((workspace / "manifest.json").read_text(encoding="utf-8"))
            output.flush()
            os.link(output.name, args.output)


def main():
    args = parse_args()
    with operation_context(args.workspace_parent):
        return _run(args)


if __name__ == "__main__":
    main()
