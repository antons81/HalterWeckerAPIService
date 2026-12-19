"""Persistent release state and fail-closed activation inspection."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import sqlite3
import stat
import subprocess
import sys
import tempfile
from dataclasses import dataclass
from datetime import date, datetime, timezone
from pathlib import Path
from typing import TYPE_CHECKING, Mapping

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

if TYPE_CHECKING:
    from scripts.transaction_file_seal import TransactionFileSeal

if __package__:
    from .artifact_provenance import artifact_provenance, stop_data_artifact_provenance
    from .gtfs_failure_report import _window_dates, verify_preflight_checkpoint
    from .ireland_artifact_snapshot import validate_ireland_release_snapshot
    from .pipeline_observability import OperationMonitor, ProgressReporter
    from .transaction_file_seal import TransactionFileSeal
else:
    from scripts.artifact_provenance import artifact_provenance, stop_data_artifact_provenance
    from scripts.gtfs_failure_report import _window_dates, verify_preflight_checkpoint
    from scripts.ireland_artifact_snapshot import validate_ireland_release_snapshot
    from scripts.pipeline_observability import OperationMonitor, ProgressReporter
    from scripts.transaction_file_seal import TransactionFileSeal


STATE_FILE_NAME = "release-state.json"
STATE_SCHEMA_VERSION = 1
STAGES = (
    "build",
    "candidate-validation",
    "static-departures",
    "handoff-readiness",
    "commit",
)
STAGE_ORDER = {stage: index for index, stage in enumerate(STAGES)}
NEXT_STAGE = {
    "build": "candidate-validation",
    "candidate-validation": "static-departures",
    "static-departures": "handoff-readiness",
    "handoff-readiness": "commit",
    "commit": "commit",
}
RELEASE_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")
SAFE_RESUME_CODE_PATHS = frozenset({
    "scripts/bootstrap_incremental_baseline.py",
    "scripts/release_state.py",
    "scripts/scoped_provider_operations.py",
    "tests/test_bootstrap_incremental_baseline.py",
    "tests/test_release_state.py",
    "tests/test_scoped_provider_operations.py",
})

REQUIRED_DIRECTORIES = (
    "stops",
    "routes",
    "departures",
    "trips",
    "transit",
    "radar",
    "swiss-static",
    "provenance",
)
REQUIRED_FILES = (
    "manifest.json",
    "transit-radar-cities.json",
    "swiss-static/manifest.json",
    "provenance/input-artifacts.json",
)
INTEGRITY_SCHEMA_VERSION = 2
INTEGRITY_BASE_PATHS = (
    "stop-data",
    "gtfs-artifacts.json",
    "custom-gtfs-artifacts.json",
    "release-metadata.json",
)
INTEGRITY_OPTIONAL_PATHS = (
    "austrian-artifacts.json",
    "gtfs-early-validation.json",
    "kyiv-supplemental-stop-catalog.json",
)
INTEGRITY_STATIC_PATHS = ("departures.sqlite",)
RUNTIME_MUTABLE_STOP_DATA_PATHS = frozenset({
    "transit-radar-cities.json",
    "manifest/transit-radar-cities.json",
})


class ResumeError(ValueError):
    """Raised when a release cannot be resumed safely."""


@dataclass(frozen=True)
class ResumeInfo:
    status: str
    completed_stage: str
    next_stage: str


def _validate_release_id(release_id: str) -> None:
    if not RELEASE_ID_PATTERN.fullmatch(release_id):
        raise ResumeError(f"invalid release ID: {release_id!r}")


def _read_object(path: Path) -> dict[str, object]:
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ResumeError(f"cannot read JSON artifact {path}: {type(error).__name__}") from error
    if not isinstance(payload, dict):
        raise ResumeError(f"JSON artifact is not an object: {path}")
    return payload


def _fsync_directory(path: Path) -> None:
    try:
        descriptor = os.open(path, os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def _filesystem_entry_type(path: Path) -> str:
    mode = path.lstat().st_mode
    if stat.S_ISREG(mode):
        return "regular file"
    if stat.S_ISDIR(mode):
        return "directory"
    if stat.S_ISLNK(mode):
        return "symlink"
    if stat.S_ISFIFO(mode):
        return "FIFO"
    if stat.S_ISSOCK(mode):
        return "socket"
    if stat.S_ISBLK(mode):
        return "block device"
    if stat.S_ISCHR(mode):
        return "character device"
    return "special filesystem object"


def _validate_integrity_tree(path: Path, *, total_size_out: list[int] | None = None) -> str:
    try:
        root_stat = path.lstat()
    except OSError as error:
        raise ResumeError(f"cannot inspect integrity entry {path}") from error
    if not stat.S_ISDIR(root_stat.st_mode):
        raise ResumeError(
            f"unsupported filesystem entry in integrity scope: {path} ({_filesystem_entry_type(path)})"
        )

    identity = hashlib.sha256()
    total_size = 0

    def record(relative: str, entry_stat: os.stat_result, entry_type: str) -> None:
        if entry_type == "directory":
            filesystem_fields = [
                entry_stat.st_dev,
                entry_stat.st_ino,
                entry_stat.st_mode,
            ]
        else:
            filesystem_fields = [
                entry_stat.st_dev,
                entry_stat.st_ino,
                entry_stat.st_size,
                entry_stat.st_mode,
                entry_stat.st_mtime_ns,
                entry_stat.st_ctime_ns,
            ]
        payload = json.dumps(
            [relative, entry_type, *filesystem_fields],
            separators=(",", ":"),
        ).encode("utf-8")
        identity.update(len(payload).to_bytes(8, "big"))
        identity.update(payload)

    record(".", root_stat, "directory")
    pending = [path]
    while pending:
        current = pending.pop()
        try:
            children = sorted(current.iterdir(), key=lambda item: item.name)
        except OSError as error:
            raise ResumeError(f"cannot inspect integrity directory {current}") from error
        for child in children:
            try:
                child_stat = child.lstat()
            except OSError as error:
                raise ResumeError(f"cannot inspect integrity entry {child}") from error
            if stat.S_ISDIR(child_stat.st_mode):
                child_type = "directory"
                pending.append(child)
            elif stat.S_ISREG(child_stat.st_mode):
                child_type = "regular file"
            else:
                child_type = _filesystem_entry_type(child)
            relative = child.relative_to(path).as_posix()
            if child_type == "regular file" and relative not in RUNTIME_MUTABLE_STOP_DATA_PATHS:
                total_size += child_stat.st_size
            if (
                relative not in RUNTIME_MUTABLE_STOP_DATA_PATHS
                and not (relative == "manifest" and child_type == "directory")
            ):
                record(relative, child_stat, child_type)
            if child_type not in {"directory", "regular file"}:
                raise ResumeError(
                    "unsupported filesystem entry in integrity scope: "
                    f"{child} ({child_type})"
                )
    if total_size_out is not None:
        total_size_out.append(total_size)
    return identity.hexdigest()


def _integrity_paths(release_dir: Path, completed_stage: str) -> tuple[str, ...]:
    paths = list(INTEGRITY_BASE_PATHS)
    paths.extend(
        relative
        for relative in INTEGRITY_OPTIONAL_PATHS
        if (release_dir / relative).exists() or (release_dir / relative).is_symlink()
    )
    if STAGE_ORDER[completed_stage] >= STAGE_ORDER["static-departures"]:
        paths.extend(INTEGRITY_STATIC_PATHS)
    return tuple(paths)


def _candidate_integrity_evidence(
    release_dir: Path,
    completed_stage: str,
    *,
    database_seal: TransactionFileSeal | None = None,
    reuse_verified_files: Mapping[str, Mapping[str, object]] | None = None,
    file_overrides: Mapping[str, Mapping[str, object]] | None = None,
    expected_stop_data_identity: str | None = None,
    stop_data_identity_out: dict[str, str] | None = None,
) -> dict[str, object]:
    files: dict[str, dict[str, object]] = {}
    for relative in _integrity_paths(release_dir, completed_stage):
        path = release_dir / relative
        if relative == "stop-data":
            if path.is_symlink() or not path.is_dir():
                raise ResumeError("candidate stop-data directory is missing or unsafe")
            cached = (reuse_verified_files or {}).get(relative)
            cached_identity = cached.get("treeIdentity") if isinstance(cached, Mapping) else None
            if isinstance(cached_identity, str):
                tree_identity = cached_identity
                tree_size_value = cached.get("size")
                if type(tree_size_value) is not int or tree_size_value <= 0:
                    raise ResumeError("cached stop-data identity is invalid")
                tree_size = [tree_size_value]
            else:
                tree_size = []
                tree_identity = _validate_integrity_tree(path, total_size_out=tree_size)
            if stop_data_identity_out is not None:
                stop_data_identity_out[relative] = tree_identity
            if expected_stop_data_identity is not None and tree_identity != expected_stop_data_identity:
                raise ResumeError("candidate integrity tree changed during bootstrap")
            for directory in REQUIRED_DIRECTORIES:
                directory_path = path / directory
                try:
                    directory_type = _filesystem_entry_type(directory_path)
                except OSError as error:
                    raise ResumeError(
                        f"required integrity directory is missing: {directory_path}"
                    ) from error
                if directory_type != "directory":
                    raise ResumeError(
                        "unsupported filesystem entry in integrity scope: "
                        f"{directory_path} ({directory_type})"
                    )
            files[relative] = {"treeIdentity": tree_identity, "size": tree_size[0]}
            continue
        else:
            try:
                entry_type = _filesystem_entry_type(path)
            except OSError as error:
                raise ResumeError(f"cannot inspect integrity entry {path}") from error
            if entry_type != "regular file":
                raise ResumeError(
                    "unsupported filesystem entry in integrity scope: "
                    f"{path} ({entry_type})"
                )
            valid = True
        if not valid:
            raise ResumeError(f"integrity artifact is missing: {path}")
        try:
            progress = ProgressReporter(
                "candidate-integrity-hash",
                stage=f"checkpoint-{completed_stage}",
                release_id=release_dir.name,
                artifact=relative,
            )
            override = (file_overrides or {}).get(relative)
            cached = (reuse_verified_files or {}).get(relative)
            if relative == "departures.sqlite" and database_seal is None:
                database_seal = TransactionFileSeal.capture_identity(path)
            if relative == "departures.sqlite" and database_seal is not None:
                record = database_seal.record(path)
                files[relative] = record
                continue
            elif override is not None:
                digest, size = override.get("sha256"), override.get("size")
                if (
                    not isinstance(digest, str)
                    or not re.fullmatch(r"[0-9a-f]{64}", digest)
                    or not isinstance(size, int)
                    or isinstance(size, bool)
                    or size <= 0
                ):
                    raise ResumeError(f"prepared integrity evidence is invalid: {relative}")
            else:
                digest, size = artifact_provenance(path, progress=progress)
        except (OSError, ValueError) as error:
            raise ResumeError(f"cannot fingerprint integrity artifact {path}") from error
        files[relative] = {"sha256": digest, "size": size}
    return {"schemaVersion": INTEGRITY_SCHEMA_VERSION, "files": files}


def _validated_integrity_payload(
    payload: object,
    completed_stage: str,
) -> dict[str, object]:
    if not isinstance(payload, Mapping):
        raise ResumeError("release state candidateIntegrity is missing or invalid")
    schema_version = payload.get("schemaVersion")
    if schema_version not in {1, INTEGRITY_SCHEMA_VERSION}:
        raise ResumeError("release state candidateIntegrity schema is unsupported")
    files = payload.get("files")
    if not isinstance(files, Mapping):
        raise ResumeError("release state candidateIntegrity files are invalid")

    required = set(INTEGRITY_BASE_PATHS)
    if STAGE_ORDER[completed_stage] >= STAGE_ORDER["static-departures"]:
        required.update(INTEGRITY_STATIC_PATHS)
    allowed = required | set(INTEGRITY_OPTIONAL_PATHS)
    if not required.issubset(files) or not set(files).issubset(allowed):
        raise ResumeError("release state candidateIntegrity file set is invalid")

    normalized_files: dict[str, dict[str, object]] = {}
    for relative, entry in files.items():
        if not isinstance(relative, str) or not isinstance(entry, Mapping):
            raise ResumeError("release state candidateIntegrity entry is invalid")
        digest = entry.get("sha256")
        size = entry.get("size")
        identity = entry.get("fileIdentity")
        if isinstance(identity, Mapping):
            expected_keys = {"device", "inode", "size", "mtimeNs", "ctimeNs", "links"}
            if (set(identity) != expected_keys
                    or any(type(identity.get(key)) is not int for key in expected_keys)
                    or identity.get("size") != size or identity.get("links") != 1
                    or type(size) is not int or size <= 0):
                raise ResumeError(f"release state file identity is invalid: {relative}")
            normalized_files[relative] = {"fileIdentity": dict(identity), "size": size}
            continue
        tree_identity = entry.get("treeIdentity")
        if tree_identity is not None and (
            relative != "stop-data"
            or not isinstance(tree_identity, str)
            or not re.fullmatch(r"[0-9a-f]{64}", tree_identity)
        ):
            raise ResumeError(f"release state tree identity is invalid: {relative}")
        if type(size) is not int or size <= 0:
            raise ResumeError(
                f"release state candidateIntegrity entry is invalid: {relative}"
            )
        if relative == "stop-data" and schema_version >= 2 and tree_identity is not None:
            normalized_files[relative] = {"treeIdentity": tree_identity, "size": size}
        else:
            if not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest):
                raise ResumeError(
                    f"release state candidateIntegrity entry is invalid: {relative}"
                )
            normalized_files[relative] = {"sha256": digest, "size": size}
        if tree_identity is not None:
            normalized_files[relative]["treeIdentity"] = tree_identity
    return {"schemaVersion": schema_version, "files": normalized_files}


def _ensure_integrity_compatible(
    previous: dict[str, object],
    current: dict[str, object],
) -> None:
    previous_files = previous["files"]
    current_files = current["files"]
    if not isinstance(previous_files, dict) or not isinstance(current_files, dict):
        raise ResumeError("candidate integrity file set is invalid")
    allowed_new = {"departures.sqlite"}
    if not set(current_files) - set(previous_files) <= allowed_new:
        raise ResumeError("candidate integrity file set changed during resume")
    for relative, entry in previous_files.items():
        current_entry = current_files.get(relative)
        if relative == "stop-data" and isinstance(entry, dict) and isinstance(current_entry, dict):
            previous_tree = entry.get("treeIdentity")
            current_tree = current_entry.get("treeIdentity")
            if entry.get("size") == current_entry.get("size") and (
                previous_tree is None or current_tree is None or previous_tree == current_tree
            ):
                continue
        if current_entry != entry:
            raise ResumeError(f"candidate integrity evidence mismatch: {relative}")


def _verify_candidate_integrity(
    release_dir: Path,
    completed_stage: str,
    state: Mapping[str, object],
    *,
    database_seal: TransactionFileSeal | None = None,
) -> None:
    stored = _validated_integrity_payload(
        state.get("candidateIntegrity"),
        completed_stage,
    )
    stored_files = stored["files"]
    database_entry = stored_files.get("departures.sqlite") if isinstance(stored_files, dict) else None
    if isinstance(database_entry, dict) and isinstance(database_entry.get("fileIdentity"), dict):
        seal = database_seal or TransactionFileSeal.capture_identity(release_dir / "departures.sqlite")
        current_files = dict(stored_files)
        current_files["departures.sqlite"] = seal.record(release_dir / "departures.sqlite")
        for relative, expected in stored_files.items():
            path = release_dir / relative
            if relative in {"stop-data", "departures.sqlite"}:
                continue
            try:
                actual = artifact_provenance(path)
            except (OSError, ValueError) as error:
                raise ResumeError(f"cannot verify release artifact {relative}") from error
            if expected != {"sha256": actual[0], "size": actual[1]}:
                raise ResumeError(f"candidate integrity evidence mismatch: {relative}")
        stop_data = release_dir / "stop-data"
        if not stop_data.is_dir() or stop_data.is_symlink():
            raise ResumeError("candidate stop-data directory is missing or unsafe")
        stop_data_entry = stored_files.get("stop-data")
        tree_identity = _validate_integrity_tree(stop_data)
        if isinstance(stop_data_entry, dict) and isinstance(stop_data_entry.get("treeIdentity"), str):
            if tree_identity != stop_data_entry["treeIdentity"]:
                raise ResumeError("candidate integrity evidence mismatch: stop-data")
        manifest = _read_object(stop_data / "manifest.json")
        if manifest.get("releaseID") != release_dir.name:
            raise ResumeError("candidate stop-data release identity changed")
        for relative in (
            "transit-radar-cities.json",
            "manifest/transit-radar-cities.json",
        ):
            runtime_manifest = stop_data / relative
            if runtime_manifest.exists() or runtime_manifest.is_symlink():
                if runtime_manifest.is_symlink() or not runtime_manifest.is_file():
                    raise ResumeError(f"candidate transit manifest is unsafe: {relative}")
                _read_object(runtime_manifest)
        if current_files != stored_files:
            raise ResumeError("candidate integrity evidence mismatch")
        return
    current = _candidate_integrity_evidence(release_dir, completed_stage, database_seal=database_seal)
    if stored != current:
        raise ResumeError("candidate integrity evidence mismatch")


def verify_candidate_stop_data(release_dir: Path, *, verify_checksum: bool = True) -> None:
    """Check the published stop-data manifest without rescanning sealed package contents."""
    state = read_state(release_dir, release_dir.name)
    stage = str(state["completedStage"])
    if STAGE_ORDER[stage] < STAGE_ORDER["static-departures"]:
        raise ResumeError("stop-data preflight requires a completed static-departures checkpoint")
    path = release_dir / "stop-data"
    if path.is_symlink() or not path.is_dir():
        raise ResumeError("candidate stop-data directory is missing or unsafe")
    manifest_path = path / "manifest.json"
    if manifest_path.is_symlink() or not manifest_path.is_file():
        raise ResumeError("candidate stop-data manifest is missing or unsafe")
    manifest = _read_object(manifest_path)
    if manifest.get("releaseID") != release_dir.name:
        raise ResumeError("stop-data release identity changed")
    if not verify_checksum:
        return
    integrity = state.get("candidateIntegrity", {})
    files = integrity.get("files", {}) if isinstance(integrity, dict) else {}
    expected = files.get("stop-data") if isinstance(files, dict) else None
    if not isinstance(expected, dict) or not (
        isinstance(expected.get("treeIdentity"), str)
        or isinstance(expected.get("sha256"), str)
    ):
        raise ResumeError("candidate stop-data checkpoint is missing")
    expected_tree_identity = expected.get("treeIdentity")
    if isinstance(expected_tree_identity, str):
        tree_identity = _validate_integrity_tree(path)
        if tree_identity != expected_tree_identity:
            raise ResumeError("candidate integrity evidence mismatch: stop-data")
    elif isinstance(expected.get("sha256"), str):
        digest, size = stop_data_artifact_provenance(path)
        if size != expected.get("size"):
            raise ResumeError("candidate integrity evidence mismatch: stop-data")
        if digest != expected["sha256"]:
            # Older releases used pathlib ordering rather than relative POSIX paths.
            digest, size = stop_data_artifact_provenance(path, legacy_path_order=True)
            if digest != expected["sha256"] or size != expected.get("size"):
                raise ResumeError("candidate integrity evidence mismatch: stop-data")


def _accept_austrian_import_receipts(release_dir, previous, current):
    """Prove the original manifest before sealing the importer's added receipts."""
    relative = "austrian-artifacts.json"
    original = previous["files"].get(relative)
    observed = current["files"].get(relative)
    if original is None or observed is None or original == observed:
        return previous

    def unique_fields(pairs):
        fields = {}
        for key, value in pairs:
            if key in fields:
                raise ValueError(f"duplicate field {key}")
            fields[key] = value
        return fields

    def evidence(data):
        return {"sha256": hashlib.sha256(data).hexdigest(), "size": len(data)}

    try:
        raw = (release_dir / relative).read_bytes()
        if evidence(raw) != observed:
            raise ValueError("manifest changed while checking receipts")
        document = json.loads(raw, object_pairs_hook=unique_fields)
        sources = set()
        added = 0
        for entry in document["sources"]:
            source = entry["source"]
            if not isinstance(source, str) or not source or source in sources:
                raise ValueError("invalid or duplicate source")
            sources.add(source)
            if "rolloverPreparationEvidence" not in entry:
                continue
            receipt = entry.pop("rolloverPreparationEvidence")
            components = entry.get("componentSources") or [entry]
            expected_inputs = [
                {"componentID": str(item.get("componentID", item["year"])),
                 "year": int(item["year"]), "sha256": item["sha256"], "size": item["size"]}
                for item in sorted(components, key=lambda item: int(item["year"]))
            ]
            prepared = receipt["preparedArchive"]
            if (receipt["schemaVersion"] != 1
                    or receipt["inputComponents"] != expected_inputs
                    or not re.fullmatch(r"[a-f0-9]{64}", prepared["sha256"])
                    or type(prepared["size"]) is not int or prepared["size"] <= 0):
                raise ValueError(f"invalid rollover receipt for {source}")
            added += 1
        reconstructed = json.dumps(document, ensure_ascii=False, indent=2).encode("utf-8")
        if not added or evidence(reconstructed) != original:
            raise ValueError("original manifest does not match checkpoint")
    except (OSError, ValueError, TypeError, KeyError) as error:
        raise ResumeError(f"candidate integrity evidence mismatch: {relative} ({error})") from error
    return {**previous, "files": {**previous["files"], relative: observed}}


def _bootstrap_transition(
    release_dir: Path,
    repository: Path,
    previous: dict[str, object],
    *,
    reuse_cached_semantics: bool = False,
    publish_metadata: bool = True,
    metadata_bytes_out: dict[str, bytes] | None = None,
    provider_ids: set[str] | None = None,
) -> dict[str, object]:
    if __package__:
        from .bootstrap_incremental_baseline import bootstrap
        from .incremental_build_planner import Manifest
    else:
        from scripts.bootstrap_incremental_baseline import bootstrap
        from scripts.incremental_build_planner import Manifest

    stage = str(previous.get("completedStage"))
    if stage not in {"candidate-validation", "commit"}:
        raise ResumeError("bootstrap requires a validated candidate or an active committed release")
    output_stage = "static-departures" if stage == "candidate-validation" else "commit"
    stored = _validated_integrity_payload(previous.get("candidateIntegrity"), stage)
    stop_data_identity: dict[str, str] = {}
    database = release_dir / "departures.sqlite"
    # The full build and candidate validation have already sealed SQLite. Bootstrap
    # records its immutable file identity here instead of hashing tens of GiB again.
    database_seal = TransactionFileSeal.capture_identity(database)
    current_inputs = _candidate_integrity_evidence(
        release_dir,
        stage,
        database_seal=database_seal,
            reuse_verified_files=stored["files"],
            expected_stop_data_identity=(
                stored["files"].get("stop-data", {}).get("treeIdentity")
                if isinstance(stored["files"].get("stop-data"), dict)
                else None
            ),
        stop_data_identity_out=stop_data_identity,
    )
    stored = _accept_austrian_import_receipts(release_dir, stored, current_inputs)
    if stored != current_inputs:
        _ensure_integrity_compatible(stored, current_inputs)
        raise ResumeError("candidate integrity file set changed before bootstrap")
    relative = "release-metadata.json"
    path = release_dir / relative
    original = path.read_bytes()
    if stored["files"][relative] != {
        "sha256": hashlib.sha256(original).hexdigest(),
        "size": len(original),
    }:
        raise ResumeError(f"candidate integrity evidence mismatch: {relative}")
    metadata = json.loads(original)
    if not isinstance(metadata, dict) or "incrementalBuild" in metadata:
        raise ResumeError("bootstrap requires original metadata without incrementalBuild")
    stop_manifest_path = release_dir / "stop-data" / "manifest.json"
    if stop_manifest_path.is_symlink() or not stop_manifest_path.is_file():
        raise ResumeError("candidate stop-data manifest is missing or unsafe")
    stop_manifest_seal = artifact_provenance(stop_manifest_path)

    evidence = bootstrap(
        release_dir,
        repository,
        verified_candidate_integrity=current_inputs,
        reuse_cached_semantics=reuse_cached_semantics,
        database_seal=database_seal,
        publish_metadata=publish_metadata,
        provider_ids=provider_ids,
    )
    if artifact_provenance(stop_manifest_path) != stop_manifest_seal:
        raise ResumeError("bootstrap changed stop-data manifest")
    Manifest.parse(evidence, baseline=True)
    metadata["incrementalBuild"] = evidence
    expected = (json.dumps(metadata, sort_keys=True, indent=2) + "\n").encode("utf-8")
    expected_entry = {"sha256": hashlib.sha256(expected).hexdigest(), "size": len(expected)}
    if metadata_bytes_out is not None:
        metadata_bytes_out["release-metadata.json"] = expected
    current = _candidate_integrity_evidence(
        release_dir,
        output_stage,
        database_seal=database_seal,
        reuse_verified_files={
            "stop-data": current_inputs["files"]["stop-data"],
        },
        file_overrides=None if publish_metadata else {relative: expected_entry},
        expected_stop_data_identity=stop_data_identity.get("stop-data"),
    )
    if current["files"]["departures.sqlite"] != evidence["artifactDigests"]["departures.sqlite"]:
        raise ResumeError("bootstrap SQLite evidence does not match the candidate database")
    if current["files"][relative] != expected_entry:
        raise ResumeError("bootstrap changed metadata outside the expected incrementalBuild addition")

    previous_files = dict(stored["files"])
    previous_files[relative] = expected_entry
    _ensure_integrity_compatible({**stored, "files": previous_files}, current)
    return current


def _configured_incremental_provider_ids() -> set[str] | None:
    raw = os.environ.get("HALTEWECKER_INCREMENTAL_PROVIDER_IDS")
    if raw is None:
        return None
    values = [item.strip() for item in raw.split(",")]
    if not values or any(not item for item in values) or len(set(values)) != len(values):
        raise ResumeError("HALTEWECKER_INCREMENTAL_PROVIDER_IDS must contain unique nonempty source IDs")
    return set(values)


_ACTIVE_RESEAL_SCHEMA = 1
_RESEAL_FILES = (
    "original-release-metadata.json",
    "original-release-state.json",
    "prepared-release-metadata.json",
    "prepared-release-state.json",
    "journal.json",
    "journal.json.next",
)


def _file_sha256_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def _write_private_file(path: Path, value: bytes, *, mode: int = 0o600) -> None:
    descriptor = os.open(
        path,
        os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0),
        mode,
    )
    try:
        info = os.fstat(descriptor)
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise ResumeError(f"unsafe transaction file: {path.name}")
        with os.fdopen(descriptor, "wb", closefd=False) as output:
            output.write(value)
            output.flush()
            os.fsync(descriptor)
    finally:
        os.close(descriptor)


def _atomic_journal_write(directory: Path, payload: Mapping[str, object]) -> None:
    target = directory / "journal.json"
    temporary = directory / "journal.json.next"
    if temporary.exists() or temporary.is_symlink():
        _remove_owned_reseal_file(temporary, directory)
    encoded = (json.dumps(payload, sort_keys=True, separators=(",", ":")) + "\n").encode()
    _write_private_file(temporary, encoded)
    os.replace(temporary, target)
    _fsync_directory(directory)


def _owned_reseal_directory(directory: Path, parent: Path) -> None:
    info = directory.lstat()
    if (
        not stat.S_ISDIR(info.st_mode)
        or info.st_uid != os.getuid()
        or info.st_dev != parent.stat().st_dev
        or directory.parent.resolve(strict=True) != parent
    ):
        raise ResumeError("active baseline recovery directory is unsafe")


def _remove_owned_reseal_file(path: Path, directory: Path) -> None:
    try:
        info = path.lstat()
    except FileNotFoundError:
        return
    if (
        not stat.S_ISREG(info.st_mode)
        or info.st_uid != os.getuid()
        or info.st_nlink != 1
        or info.st_dev != directory.stat().st_dev
    ):
        raise ResumeError(f"active baseline recovery file is unsafe: {path.name}")
    path.unlink()


def _read_reseal_release_file(release_dir: Path, name: str) -> bytes:
    path = release_dir / name
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_size > 32 * 1024 * 1024:
        raise ResumeError(f"active release recovery file is unsafe: {name}")
    return path.read_bytes()


def _remove_reseal_directory(directory: Path, parent: Path) -> None:
    _owned_reseal_directory(directory, parent)
    paths = sorted(directory.iterdir(), key=lambda item: item.name == "journal.json")
    for path in paths:
        if path.name not in _RESEAL_FILES:
            raise ResumeError(f"unexpected file in active baseline recovery directory: {path.name}")
        _remove_owned_reseal_file(path, directory)
    directory.rmdir()
    _fsync_directory(parent)


def _atomic_publish_reseal_file(release_dir: Path, name: str, value: bytes) -> None:
    target = release_dir / name
    source_info = target.lstat()
    if not stat.S_ISREG(source_info.st_mode) or source_info.st_nlink != 1:
        raise ResumeError(f"active release file cannot be resealed safely: {name}")
    temporary = release_dir / f".bootstrap-reseal-{release_dir.name}-{name}.tmp"
    if temporary.exists() or temporary.is_symlink():
        raise ResumeError(f"stale active baseline publication file exists: {temporary.name}")
    descriptor = os.open(
        temporary,
        os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0),
        stat.S_IMODE(source_info.st_mode),
    )
    try:
        with os.fdopen(descriptor, "wb", closefd=False) as output:
            output.write(value)
            output.flush()
            os.fsync(descriptor)
        os.replace(temporary, target)
        _fsync_directory(release_dir)
    finally:
        os.close(descriptor)
        try:
            temporary.unlink()
        except FileNotFoundError:
            pass


def _reseal_pointer_target(data_root: Path, release_id: str) -> Path:
    releases_root = data_root / "releases"
    release_dir = releases_root / release_id
    current_release = data_root / "current-release"
    if release_dir.is_symlink() or not release_dir.is_dir():
        raise ResumeError("requested release is not a real release directory")
    if current_release.is_symlink():
        target = current_release.resolve(strict=True)
    elif current_release.is_dir():
        target = current_release.resolve(strict=True)
    else:
        raise ResumeError("active current-release pointer is missing")
    if target != release_dir.resolve(strict=True) or target.parent != releases_root.resolve(strict=True):
        raise ResumeError("requested release is not the active current-release target")
    return release_dir.resolve(strict=True)


def _recover_active_reseal(data_root: Path, release_id: str, release_dir: Path) -> bool:
    temporary_root = data_root / "temp"
    if temporary_root.is_symlink() or not temporary_root.is_dir():
        raise ResumeError("active release temp directory is missing or unsafe")
    directory = temporary_root / f".bootstrap-reseal-{release_id}"
    if not directory.exists() and not directory.is_symlink():
        return False
    _owned_reseal_directory(directory, temporary_root.resolve(strict=True))
    journal_path = directory / "journal.json"
    if not journal_path.exists() and not journal_path.is_symlink():
        metadata = json.loads(_read_reseal_release_file(release_dir, "release-metadata.json"))
        state = read_state(release_dir, release_id)
        if "incrementalBuild" in metadata or state.get("completedStage") != "commit":
            raise ResumeError("active release changed during incomplete baseline preparation")
        _remove_reseal_directory(directory, temporary_root.resolve(strict=True))
        return False
    if journal_path.is_symlink() or not journal_path.is_file():
        raise ResumeError("active baseline recovery journal is unsafe")
    journal_info = journal_path.lstat()
    if (
        not stat.S_ISREG(journal_info.st_mode)
        or journal_info.st_uid != os.getuid()
        or journal_info.st_nlink != 1
        or journal_info.st_size > 64 * 1024
    ):
        raise ResumeError("active baseline recovery journal is unsafe")
    journal = _read_object(journal_path)
    if journal.get("schemaVersion") != _ACTIVE_RESEAL_SCHEMA or journal.get("releaseID") != release_id:
        raise ResumeError("active baseline recovery journal does not match the release")

    def read_payload(name: str, digest_key: str) -> bytes:
        path = directory / name
        if path.is_symlink() or not path.is_file():
            raise ResumeError(f"active baseline recovery payload is missing: {name}")
        info = path.lstat()
        if info.st_uid != os.getuid() or not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise ResumeError(f"active baseline recovery payload is unsafe: {name}")
        value = path.read_bytes()
        if _file_sha256_bytes(value) != journal.get(digest_key):
            raise ResumeError(f"active baseline recovery payload checksum mismatch: {name}")
        return value

    phase = journal.get("phase")
    if phase not in {"building", "ready", "committed"}:
        raise ResumeError("active baseline recovery phase is invalid")
    prepared = phase in {"ready", "committed"}
    if phase == "committed":
        if journal.get("sqliteIdentity") != _sqlite_identity(release_dir / "departures.sqlite"):
            raise ResumeError("active SQLite identity changed during baseline reseal")
        if (
            _file_sha256_bytes(_read_reseal_release_file(release_dir, "release-metadata.json"))
            != journal.get("preparedMetadataSHA256")
            or _file_sha256_bytes(_read_reseal_release_file(release_dir, STATE_FILE_NAME))
            != journal.get("preparedStateSHA256")
        ):
            raise ResumeError("committed active baseline no longer matches its recovery journal")
    elif phase == "ready":
        original_metadata = read_payload("original-release-metadata.json", "originalMetadataSHA256")
        original_state = read_payload("original-release-state.json", "originalStateSHA256")
        new_metadata = read_payload("prepared-release-metadata.json", "preparedMetadataSHA256")
        new_state = read_payload("prepared-release-state.json", "preparedStateSHA256")
        if journal.get("sqliteIdentity") != _sqlite_identity(release_dir / "departures.sqlite"):
            raise ResumeError("active SQLite identity changed during baseline reseal")
        current_metadata = _read_reseal_release_file(release_dir, "release-metadata.json")
        current_state = _read_reseal_release_file(release_dir, STATE_FILE_NAME)
        allowed_metadata = {_file_sha256_bytes(original_metadata), _file_sha256_bytes(new_metadata)}
        allowed_state = {_file_sha256_bytes(original_state), _file_sha256_bytes(new_state)}
        if _file_sha256_bytes(current_metadata) not in allowed_metadata:
            raise ResumeError("active release metadata changed during baseline recovery")
        if _file_sha256_bytes(current_state) not in allowed_state:
            raise ResumeError("active release state changed during baseline recovery")
        if current_metadata != new_metadata:
            temporary = release_dir / f".bootstrap-reseal-{release_id}-release-metadata.json.tmp"
            if temporary.exists() or temporary.is_symlink():
                _remove_owned_reseal_file(temporary, release_dir)
            _atomic_publish_reseal_file(release_dir, "release-metadata.json", new_metadata)
        if current_state != new_state:
            temporary = release_dir / f".bootstrap-reseal-{release_id}-{STATE_FILE_NAME}.tmp"
            if temporary.exists() or temporary.is_symlink():
                _remove_owned_reseal_file(temporary, release_dir)
            _atomic_publish_reseal_file(release_dir, STATE_FILE_NAME, new_state)
    else:
        original_metadata = read_payload("original-release-metadata.json", "originalMetadataSHA256")
        original_state = read_payload("original-release-state.json", "originalStateSHA256")
        current_metadata = _read_reseal_release_file(release_dir, "release-metadata.json")
        current_state = _read_reseal_release_file(release_dir, STATE_FILE_NAME)
        if current_metadata != original_metadata or current_state != original_state:
            raise ResumeError("active release changed during incomplete baseline preparation")

    if phase == "ready":
        journal["phase"] = "committed"
        _atomic_journal_write(directory, journal)
    for name in ("release-metadata.json", STATE_FILE_NAME):
        temporary = release_dir / f".bootstrap-reseal-{release_id}-{name}.tmp"
        if temporary.exists() or temporary.is_symlink():
            _remove_owned_reseal_file(temporary, release_dir)
    _remove_reseal_directory(directory, temporary_root.resolve(strict=True))
    return prepared


def _sqlite_identity(path: Path) -> dict[str, int]:
    info = path.stat(follow_symlinks=False)
    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
        raise ResumeError("active SQLite file identity is unsafe")
    return {
        "device": info.st_dev,
        "inode": info.st_ino,
        "size": info.st_size,
        "mtimeNs": info.st_mtime_ns,
        "ctimeNs": info.st_ctime_ns,
    }


def bootstrap_active_release(
    data_root: Path,
    release_id: str,
    repository: Path,
    *,
    provider_ids: set[str] | None = None,
) -> str:
    from scripts.disk_budget import MINIMUM_FREE_GIB, operation_context

    _validate_release_id(release_id)
    data_root = data_root.resolve(strict=True)
    repository = repository.resolve(strict=True)
    try:
        with operation_context(data_root, minimum_gib=MINIMUM_FREE_GIB):
            release_dir = _reseal_pointer_target(data_root, release_id)
            if _recover_active_reseal(data_root, release_id, release_dir):
                return "recovered-and-published"
            temporary_root = data_root / "temp"
            transaction_dir = temporary_root / f".bootstrap-reseal-{release_id}"
            state = read_state(release_dir, release_id)
            if state.get("completedStage") != "commit":
                raise ResumeError("active baseline bootstrap requires a committed release")
            original_state = _read_reseal_release_file(release_dir, STATE_FILE_NAME)
            original_metadata = _read_reseal_release_file(release_dir, "release-metadata.json")
            metadata = json.loads(original_metadata)
            if not isinstance(metadata, dict):
                raise ResumeError("active release metadata is not an object")
            if "incrementalBuild" in metadata:
                raise ResumeError("active release already contains an incremental baseline")
            sqlite_identity = _sqlite_identity(release_dir / "departures.sqlite")
            transaction_dir.mkdir(mode=0o700)
            _write_private_file(transaction_dir / "original-release-metadata.json", original_metadata)
            _write_private_file(transaction_dir / "original-release-state.json", original_state)
            journal: dict[str, object] = {
                "schemaVersion": _ACTIVE_RESEAL_SCHEMA,
                "releaseID": release_id,
                "phase": "building",
                "sqliteIdentity": sqlite_identity,
                "originalMetadataSHA256": _file_sha256_bytes(original_metadata),
                "originalStateSHA256": _file_sha256_bytes(original_state),
            }
            _atomic_journal_write(transaction_dir, journal)
            prepared_metadata: dict[str, bytes] = {}
            try:
                with OperationMonitor(
                    "bootstrap-active-release",
                    stage="baseline-bootstrap",
                    release_id=release_id,
                ):
                    integrity = _bootstrap_transition(
                        release_dir,
                        repository,
                        state,
                        reuse_cached_semantics=False,
                        publish_metadata=False,
                        metadata_bytes_out=prepared_metadata,
                        provider_ids=provider_ids,
                    )
                if _sqlite_identity(release_dir / "departures.sqlite") != sqlite_identity:
                    raise ResumeError("active SQLite changed during baseline bootstrap")
                new_metadata = prepared_metadata.get("release-metadata.json")
                if not isinstance(new_metadata, bytes):
                    raise ResumeError("active baseline metadata was not prepared")
                next_state = json.loads(original_state)
                next_state["candidateIntegrity"] = integrity
                next_state["updatedAt"] = datetime.now(timezone.utc).isoformat(
                    timespec="seconds"
                ).replace("+00:00", "Z")
                new_state = (json.dumps(next_state, ensure_ascii=False, indent=2) + "\n").encode()
                _write_private_file(transaction_dir / "prepared-release-metadata.json", new_metadata)
                _write_private_file(transaction_dir / "prepared-release-state.json", new_state)
                journal.update({
                    "phase": "ready",
                    "preparedMetadataSHA256": _file_sha256_bytes(new_metadata),
                    "preparedStateSHA256": _file_sha256_bytes(new_state),
                })
                _atomic_journal_write(transaction_dir, journal)
            except BaseException:
                if transaction_dir.exists() and (transaction_dir / "journal.json").is_file():
                    current_journal = _read_object(transaction_dir / "journal.json")
                    if current_journal.get("phase") != "ready":
                        _remove_reseal_directory(transaction_dir, temporary_root.resolve(strict=True))
                raise
            _recover_active_reseal(data_root, release_id, release_dir)
            committed = read_state(release_dir, release_id)
            if "incrementalBuild" not in json.loads(
                _read_reseal_release_file(release_dir, "release-metadata.json")
            ):
                raise ResumeError("active baseline metadata was not published")
            if committed.get("candidateIntegrity") != integrity:
                raise ResumeError("active baseline state was not resealed")
            return "published"
    except ResumeError:
        raise
    except (OSError, ValueError, RuntimeError) as error:
        raise ResumeError(f"active baseline bootstrap failed: {error}") from error


def write_state(
    release_dir: Path,
    *,
    release_id: str,
    completed_stage: str,
    build_fingerprint: str,
    bootstrap_repository: Path | None = None,
) -> None:
    _validate_release_id(release_id)
    if completed_stage not in STAGE_ORDER:
        raise ResumeError(f"invalid completed stage: {completed_stage!r}")
    if not build_fingerprint or build_fingerprint == "unknown":
        raise ResumeError("build fingerprint is unavailable")
    if not release_dir.is_dir():
        raise ResumeError(f"release directory is missing: {release_dir}")
    state_path = release_dir / STATE_FILE_NAME
    previous: dict[str, object] | None = None
    if state_path.exists() or state_path.is_symlink():
        previous = read_state(release_dir, release_id)
        if previous["buildFingerprint"] != build_fingerprint:
            raise ResumeError("existing release state fingerprint does not match")
        if STAGE_ORDER[str(previous["completedStage"])] > STAGE_ORDER[completed_stage]:
            raise ResumeError("release state cannot move backwards")

    candidate_integrity = None
    if bootstrap_repository is not None:
        if (completed_stage != "static-departures" or previous is None
                or previous["completedStage"] != "candidate-validation"):
            raise ResumeError("bootstrap requires the candidate-validation to static-departures transition")
        with OperationMonitor(
            "bootstrap-baseline-transition",
            stage="baseline-bootstrap",
            release_id=release_id,
        ):
            candidate_integrity = _bootstrap_transition(
                release_dir,
                bootstrap_repository,
                previous,
                provider_ids=_configured_incremental_provider_ids(),
            )
    elif STAGE_ORDER[completed_stage] >= STAGE_ORDER["candidate-validation"]:
        reuse_files: dict[str, dict[str, object]] = {}
        expected_tree_identity = None
        if previous is not None:
            try:
                prior_integrity = _validated_integrity_payload(
                    previous.get("candidateIntegrity"),
                    str(previous["completedStage"]),
                )
            except ResumeError:
                prior_integrity = None
            prior_files = prior_integrity.get("files") if isinstance(prior_integrity, dict) else None
            prior_stop_data = prior_files.get("stop-data") if isinstance(prior_files, dict) else None
            if isinstance(prior_stop_data, dict) and isinstance(prior_stop_data.get("treeIdentity"), str):
                reuse_files["stop-data"] = prior_stop_data
                expected_tree_identity = str(prior_stop_data["treeIdentity"])
        candidate_integrity = _candidate_integrity_evidence(
            release_dir,
            completed_stage,
            reuse_verified_files=reuse_files or None,
            expected_stop_data_identity=expected_tree_identity,
        )
        if previous is not None:
            previous_stage = str(previous["completedStage"])
            if STAGE_ORDER[previous_stage] >= STAGE_ORDER["candidate-validation"]:
                previous_integrity = _validated_integrity_payload(
                    previous.get("candidateIntegrity"),
                    previous_stage,
                )
                if previous_stage == "candidate-validation" and completed_stage == "static-departures":
                    previous_integrity = _accept_austrian_import_receipts(
                        release_dir, previous_integrity, candidate_integrity,
                    )
                _ensure_integrity_compatible(previous_integrity, candidate_integrity)

    payload: dict[str, object] = {
        "schemaVersion": STATE_SCHEMA_VERSION,
        "releaseID": release_id,
        "completedStage": completed_stage,
        "buildFingerprint": build_fingerprint,
        "updatedAt": datetime.now(timezone.utc).isoformat(timespec="seconds").replace(
            "+00:00", "Z"
        ),
    }
    if completed_stage == "build" and (release_dir / "gtfs-early-validation.json").is_file():
        receipt = release_dir / "gtfs-early-validation.json"
        if receipt.is_symlink():
            raise ResumeError("GTFS preflight receipt is a symlink")
        payload["buildIntegrity"] = {
            "preflightSHA256": artifact_provenance(receipt)[0],
            "stopDataTreeIdentity": _validate_integrity_tree(release_dir / "stop-data"),
        }
    if candidate_integrity is not None:
        payload["candidateIntegrity"] = candidate_integrity
    descriptor, temporary_name = tempfile.mkstemp(
        prefix=".release-state-",
        suffix=".tmp",
        dir=release_dir,
    )
    temporary_path = Path(temporary_name)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8") as output:
            json.dump(payload, output, ensure_ascii=False, indent=2)
            output.write("\n")
            output.flush()
            os.fsync(output.fileno())
        os.replace(temporary_path, release_dir / STATE_FILE_NAME)
        _fsync_directory(release_dir)
    except Exception:
        temporary_path.unlink(missing_ok=True)
        raise


def read_state(release_dir: Path, release_id: str) -> dict[str, object]:
    _validate_release_id(release_id)
    path = release_dir / STATE_FILE_NAME
    if path.is_symlink() or not path.is_file():
        raise ResumeError(f"release state is missing: {path}")
    payload = _read_object(path)
    if payload.get("schemaVersion") != STATE_SCHEMA_VERSION:
        raise ResumeError("release state schema is unsupported")
    if payload.get("releaseID") != release_id:
        raise ResumeError("release state release ID does not match requested release")
    completed_stage = payload.get("completedStage")
    if completed_stage not in STAGE_ORDER:
        raise ResumeError("release state completedStage is invalid")
    build_fingerprint = payload.get("buildFingerprint")
    if not isinstance(build_fingerprint, str) or not build_fingerprint or build_fingerprint == "unknown":
        raise ResumeError("release state buildFingerprint is invalid")
    updated_at = payload.get("updatedAt")
    if not isinstance(updated_at, str) or not updated_at:
        raise ResumeError("release state updatedAt is invalid")
    try:
        timestamp = datetime.fromisoformat(updated_at.replace("Z", "+00:00"))
    except ValueError as error:
        raise ResumeError("release state updatedAt is invalid") from error
    if timestamp.tzinfo is None:
        raise ResumeError("release state updatedAt must include a timezone")
    result: dict[str, object] = {
        "schemaVersion": STATE_SCHEMA_VERSION,
        "releaseID": release_id,
        "completedStage": completed_stage,
        "buildFingerprint": build_fingerprint,
        "updatedAt": updated_at,
    }
    if "buildIntegrity" in payload:
        integrity = payload["buildIntegrity"]
        if (completed_stage != "build" or not isinstance(integrity, dict)
                or set(integrity) not in (
                    {"preflightSHA256", "stopDataSHA256"},
                    {"preflightSHA256", "stopDataTreeIdentity"},
                )
                or any(not isinstance(value, str) or not re.fullmatch(r"[a-f0-9]{64}", value)
                       for value in integrity.values())):
            raise ResumeError("build checkpoint integrity is invalid")
        result["buildIntegrity"] = integrity
    if STAGE_ORDER[str(completed_stage)] >= STAGE_ORDER["candidate-validation"]:
        result["candidateIntegrity"] = _validated_integrity_payload(
            payload.get("candidateIntegrity"),
            str(completed_stage),
        )
    return result


def _validate_required_artifacts(release_dir: Path) -> dict[str, object]:
    stop_data = release_dir / "stop-data"
    if not stop_data.is_dir():
        raise ResumeError(f"stop-data directory is missing: {stop_data}")
    for relative in REQUIRED_DIRECTORIES:
        path = stop_data / relative
        if not path.is_dir():
            raise ResumeError(f"required stop-data directory is missing: {path}")
    for relative in REQUIRED_FILES:
        path = stop_data / relative
        if not path.is_file() or path.stat().st_size == 0:
            raise ResumeError(f"required stop-data artifact is missing or empty: {path}")
        _read_object(path)
    manifest = _read_object(stop_data / "manifest.json")
    cities = manifest.get("cities")
    if not isinstance(cities, list) or not cities:
        raise ResumeError("candidate manifest has no cities")
    for city in cities:
        if not isinstance(city, Mapping):
            raise ResumeError("candidate manifest contains an invalid city entry")
        raw_url = city.get("url")
        if not isinstance(raw_url, str) or not raw_url.startswith("stops/"):
            raise ResumeError("candidate manifest contains an invalid city package URL")
        package_path = stop_data / raw_url
        try:
            package_path.resolve().relative_to(stop_data.resolve())
        except ValueError as error:
            raise ResumeError("candidate city package escapes stop-data") from error
        if not package_path.is_file() or package_path.stat().st_size == 0:
            raise ResumeError(f"candidate city package is missing or empty: {package_path}")
        try:
            json.loads(package_path.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError) as error:
            raise ResumeError(f"candidate city package is invalid: {package_path}") from error
    artifacts_path = release_dir / "gtfs-artifacts.json"
    if not artifacts_path.is_file() or artifacts_path.stat().st_size == 0:
        raise ResumeError(f"GTFS artifact manifest is missing: {artifacts_path}")
    custom_path = release_dir / "custom-gtfs-artifacts.json"
    if not custom_path.is_file() or custom_path.stat().st_size == 0:
        raise ResumeError(f"custom GTFS artifact manifest is missing: {custom_path}")
    return manifest


def _validate_artifact_manifest(
    release_dir: Path,
    repository_root: Path,
    payload: Mapping[str, object],
) -> None:
    sys.path.insert(0, str(repository_root / "scripts"))
    from release_integrity import validate_artifact_entry

    found = 0
    for group in ("sources", "external"):
        entries = payload.get(group)
        if not isinstance(entries, Mapping):
            continue
        for source_id, entry in entries.items():
            if not isinstance(entry, Mapping) or not entry.get("path"):
                continue
            try:
                if str(source_id) == "ireland":
                    validate_ireland_release_snapshot(entry, release_dir)
                validate_artifact_entry(
                    str(source_id),
                    entry,
                    base_dir=release_dir,
                )
            except (OSError, ValueError) as error:
                raise ResumeError(str(error)) from error
            found += 1
    if found == 0:
        raise ResumeError("GTFS artifact manifest contains no usable provenance")

    custom_path = release_dir / "custom-gtfs-artifacts.json"
    if custom_path.is_file():
        custom = _read_object(custom_path)
        custom_sources = custom.get("sources")
        if not isinstance(custom_sources, Mapping) or set(custom_sources) != {"vbb", "rnv"}:
            raise ResumeError("custom GTFS provenance must contain exactly vbb and rnv")
        for source_id, entry in custom_sources.items():
            if not isinstance(entry, Mapping):
                raise ResumeError(f"custom GTFS provenance is invalid for {source_id}")
            try:
                validate_artifact_entry(str(source_id), entry, base_dir=release_dir)
            except (OSError, ValueError) as error:
                raise ResumeError(str(error)) from error

    austrian_path = release_dir / "austrian-artifacts.json"
    if austrian_path.is_file():
        austrian = _read_object(austrian_path)
        entries = austrian.get("sources")
        if not isinstance(entries, list) or not entries:
            raise ResumeError("Austrian provenance is invalid")
        for entry in entries:
            if not isinstance(entry, Mapping):
                raise ResumeError("Austrian provenance contains an invalid entry")
            source_id = str(entry.get("source", ""))
            if not source_id:
                raise ResumeError("Austrian provenance entry has no source")
            try:
                validate_artifact_entry(source_id, entry, base_dir=release_dir)
                components = entry.get("componentSources", [])
                if components:
                    if not isinstance(components, list):
                        raise ValueError(f"Austrian component provenance is invalid for {source_id}")
                    component_ids = set()
                    for component in components:
                        if not isinstance(component, Mapping):
                            raise ValueError(f"Austrian component provenance is invalid for {source_id}")
                        component_id = component.get("componentID")
                        if not isinstance(component_id, str) or not component_id or component_id in component_ids:
                            raise ValueError(f"Austrian component identity is invalid for {source_id}")
                        component_ids.add(component_id)
                        validate_artifact_entry(f"{source_id}-{component_id}", component, base_dir=release_dir)
            except (OSError, ValueError) as error:
                raise ResumeError(str(error)) from error


def _validate_candidate(
    release_dir: Path,
    release_id: str,
    repository_root: Path,
    state: Mapping[str, object],
    *,
    current_fingerprint: str,
    validation_stage: str,
    allow_current_calendar_window_resume: bool = False,
) -> None:
    if state.get("buildFingerprint") != current_fingerprint:
        raise ResumeError("build fingerprint does not match current pipeline")

    try:
        verify_preflight_checkpoint(release_dir, repository_root)
    except (OSError, ValueError, subprocess.SubprocessError) as error:
        if (
            allow_current_calendar_window_resume
            and STAGE_ORDER[validation_stage] >= STAGE_ORDER["candidate-validation"]
        ):
            _verify_candidate_integrity(release_dir, validation_stage, state)
            artifacts_path = release_dir / "gtfs-artifacts.json"
            artifacts = _read_object(artifacts_path)
            _validate_artifact_manifest(release_dir, repository_root, artifacts)
            if _current_calendar_window_resume_is_safe(
                release_dir,
                repository_root,
                validation_stage=validation_stage,
                current_fingerprint=current_fingerprint,
            ):
                print(
                    "[StopData] resume=true preflight=STALE_ACCEPTED "
                    "reason=sealed-candidate-covers-current-service-date",
                    file=sys.stderr,
                )
                return
        raise ResumeError(str(error)) from error

    if STAGE_ORDER[validation_stage] >= STAGE_ORDER["candidate-validation"]:
        _verify_candidate_integrity(release_dir, validation_stage, state)
        artifacts_path = release_dir / "gtfs-artifacts.json"
        artifacts = _read_object(artifacts_path)
        _validate_artifact_manifest(release_dir, repository_root, artifacts)
        return

    build_integrity = state.get("buildIntegrity")
    if build_integrity is not None:
        receipt = release_dir / "gtfs-early-validation.json"
        if receipt.is_symlink() or not receipt.is_file():
            raise ResumeError("build checkpoint GTFS preflight receipt is missing or unsafe")
        _validate_integrity_tree(release_dir / "stop-data")
        expected_preflight = artifact_provenance(receipt)[0]
        expected_tree = build_integrity.get("stopDataTreeIdentity")
        if (build_integrity.get("preflightSHA256") != expected_preflight
                or (isinstance(expected_tree, str)
                    and _validate_integrity_tree(release_dir / "stop-data") != expected_tree)):
            raise ResumeError("build checkpoint integrity evidence mismatch")
    _validate_required_artifacts(release_dir)
    artifacts_path = release_dir / "gtfs-artifacts.json"
    artifacts = _read_object(artifacts_path)
    _validate_artifact_manifest(release_dir, repository_root, artifacts)

    return


def _current_calendar_window_resume_is_safe(
    release_dir: Path,
    repository_root: Path,
    *,
    validation_stage: str,
    current_fingerprint: str,
) -> bool:
    """Allow an explicit resume only when sealed output still serves today."""
    if STAGE_ORDER[validation_stage] < STAGE_ORDER["candidate-validation"]:
        return False

    receipt_path = release_dir / "gtfs-early-validation.json"
    if receipt_path.is_symlink() or not receipt_path.is_file():
        return False
    receipt = _read_object(receipt_path)
    original_sha = receipt.get("gitSHA")
    if not isinstance(original_sha, str) or not re.fullmatch(r"(?:[a-f0-9]{40}|[a-f0-9]{64})", original_sha):
        return False

    try:
        head = subprocess.check_output(
            ["git", "-C", str(repository_root), "rev-parse", "HEAD"],
            text=True,
            stderr=subprocess.DEVNULL,
        ).strip()
        subprocess.run(
            ["git", "-C", str(repository_root), "merge-base", "--is-ancestor", original_sha, head],
            check=True,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        dirty = subprocess.check_output(
            ["git", "-C", str(repository_root), "status", "--porcelain", "--untracked-files=all"],
            text=True,
            stderr=subprocess.DEVNULL,
        ).strip()
        changed_paths = set(subprocess.check_output(
            ["git", "-C", str(repository_root), "diff", "--name-only", f"{original_sha}..{head}"],
            text=True,
            stderr=subprocess.DEVNULL,
        ).splitlines())
    except (OSError, subprocess.SubprocessError):
        return False
    if dirty or not changed_paths.issubset(SAFE_RESUME_CODE_PATHS):
        return False

    original_dates = receipt.get("localBuildDates")
    if not isinstance(original_dates, Mapping):
        return False
    try:
        current_dates = _window_dates(repository_root, datetime.now(timezone.utc).timestamp())
    except (OSError, ValueError, KeyError, TypeError):
        return False
    if set(original_dates) != set(current_dates):
        return False
    try:
        for zone, current_value in current_dates.items():
            original_value = date.fromisoformat(str(original_dates[zone]))
            current_value_date = date.fromisoformat(current_value)
            if original_value > current_value_date:
                return False
    except (TypeError, ValueError):
        return False

    metadata_path = release_dir / "release-metadata.json"
    if metadata_path.is_symlink() or not metadata_path.is_file():
        return False
    metadata = _read_object(metadata_path)
    if (
        metadata.get("releaseID") != release_dir.name
        or metadata.get("buildFingerprint") != current_fingerprint
    ):
        return False

    database_path = release_dir / "departures.sqlite"
    if database_path.is_symlink() or not database_path.is_file():
        return False
    current_service_date = date.fromisoformat(current_dates["Europe/Berlin"])
    connection = None
    try:
        connection = sqlite3.connect(
            f"file:{database_path.resolve().as_posix()}?mode=ro",
            uri=True,
            timeout=5,
        )
        connection.execute("PRAGMA query_only=ON")
        database_metadata = dict(connection.execute(
            "SELECT key, value FROM metadata WHERE key IN "
            "('releaseID', 'validFrom', 'validThrough')"
        ))
        if database_metadata.get("releaseID") != release_dir.name:
            return False
        valid_from = date.fromisoformat(database_metadata["validFrom"])
        valid_through = date.fromisoformat(database_metadata["validThrough"])
        if not valid_from <= current_service_date <= valid_through:
            return False
        active_service_count = connection.execute(
            "SELECT count(*) FROM active_services WHERE service_date=?",
            (current_service_date.strftime("%Y%m%d"),),
        ).fetchone()[0]
        return active_service_count > 0
    except (KeyError, OSError, sqlite3.Error, TypeError, ValueError):
        return False
    finally:
        if connection is not None:
            connection.close()


def _pointer_kind(
    path: Path,
    *,
    releases_root: Path,
    candidate_release_dir: Path,
    suffix: str,
    allow_dangling_release_pointer: bool = False,
) -> tuple[str, str | None]:
    if not path.is_symlink():
        if path.exists():
            return "invalid", None
        return "absent", None

    candidate_keys = _candidate_release_keys(releases_root, candidate_release_dir)
    resolved = Path(os.path.realpath(path))
    if not resolved.exists():
        if allow_dangling_release_pointer:
            try:
                relative = resolved.relative_to(releases_root.resolve())
            except ValueError:
                return "invalid", None
            release_key = _release_key_from_pointer_path(relative, suffix)
            if release_key is None:
                return "invalid", None
            release_dir = releases_root / release_key
            if not release_dir.is_dir():
                return "absent", None
        return "invalid", None
    candidate_target = candidate_release_dir / suffix if suffix else candidate_release_dir
    if resolved == candidate_target.resolve():
        try:
            candidate_key = candidate_release_dir.resolve().relative_to(releases_root.resolve())
        except ValueError:
            return "invalid", None
        return "candidate", candidate_key.as_posix()

    try:
        relative = resolved.relative_to(releases_root.resolve())
    except ValueError:
        return "invalid", None
    release_key = _release_key_from_pointer_path(relative, suffix)
    if release_key is None or not (releases_root / release_key).is_dir():
        return "invalid", None
    if release_key in candidate_keys:
        return "candidate", release_key
    return "other", release_key


def _candidate_release_keys(releases_root: Path, candidate_release_dir: Path) -> set[str]:
    try:
        candidate_key = candidate_release_dir.resolve().relative_to(releases_root.resolve()).as_posix()
    except ValueError:
        return set()
    keys = {candidate_key}
    # Incremental assembly publishes a second, immutable view of the same
    # candidate. Resume state remains in releases/<id>, while production
    # pointers target releases/incremental/<id>.
    assembled = releases_root / "incremental" / candidate_release_dir.name
    manifest_path = assembled / "release.json"
    if assembled.is_dir() and not assembled.is_symlink() and manifest_path.is_file():
        try:
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            manifest = {}
        if isinstance(manifest, dict) and manifest.get("releaseID") == candidate_release_dir.name:
            keys.add(assembled.relative_to(releases_root).as_posix())
    return keys


def _release_key_from_pointer_path(relative: Path, suffix: str) -> str | None:
    """Return the canonical release path for either supported release layout."""
    parts = relative.parts
    if suffix:
        if len(parts) == 2 and parts[1] == suffix:
            release_parts = parts[:1]
        elif len(parts) == 3 and parts[0] == "incremental" and parts[2] == suffix:
            release_parts = parts[:2]
        else:
            return None
    elif len(parts) == 1:
        release_parts = parts
    elif len(parts) == 2 and parts[0] == "incremental":
        release_parts = parts
    else:
        return None

    if not release_parts[-1] or any(part in (".", "..") for part in release_parts):
        return None
    return Path(*release_parts).as_posix()


def _release_identity(release_key: str) -> str:
    """Normalize legacy and incremental paths for the same release ID."""
    return Path(release_key).name


def detect_activation_state(
    *,
    releases_root: Path,
    candidate_release_dir: Path,
    current: Path,
    current_release: Path,
    static_departures_release: Path,
    departures_current: Path,
    previous: Path,
) -> str:
    specs = {
        "current-release": (current_release, ""),
        "current": (current, "stop-data"),
        "static-departures-release": (static_departures_release, ""),
        "departures-current.sqlite": (departures_current, "departures.sqlite"),
        "previous": (previous, "stop-data"),
    }
    states = {
        name: _pointer_kind(
            path,
            releases_root=releases_root,
            candidate_release_dir=candidate_release_dir,
            suffix=suffix,
            allow_dangling_release_pointer=name == "previous",
        )
        for name, (path, suffix) in specs.items()
    }
    invalid = [name for name, (kind, _) in states.items() if kind == "invalid"]
    if invalid:
        raise ResumeError("invalid or unsafe canonical pointer: " + ", ".join(invalid))

    primary_names = ("current-release", "current", "departures-current.sqlite")
    primary = [states[name] for name in primary_names]
    required_primary = [states[name] for name in ("current-release", "current")]
    departures_pointer = states["departures-current.sqlite"]
    static_kind, static_release = states["static-departures-release"]
    previous_kind, previous_release = states["previous"]

    if all(kind == "candidate" for kind, _ in primary) and static_kind == "candidate":
        if previous_kind == "candidate":
            raise ResumeError("previous pointer also targets candidate during activation")
        return "already-active"

    if any(kind == "candidate" for kind, _ in primary) or static_kind == "candidate":
        raise ResumeError("partial activation detected in canonical pointers")

    primary_releases = {
        _release_identity(release)
        for kind, release in required_primary
        if kind == "other" and release is not None
    }
    primary_absent = all(kind == "absent" for kind, _ in primary)
    required_primary_coherent = len(primary_releases) == 1 and all(
        kind == "other" for kind, _ in required_primary
    )
    departures_pointer_coherent = departures_pointer[0] == "absent" or (
        departures_pointer[0] == "other"
        and departures_pointer[1] is not None
        and _release_identity(departures_pointer[1]) in primary_releases
    )
    primary_coherent = required_primary_coherent and departures_pointer_coherent
    if not (primary_absent or primary_coherent):
        raise ResumeError("canonical pointers are inconsistent before resume")

    if static_kind == "other":
        if (
            not primary_coherent
            or static_release is None
            or _release_identity(static_release) not in primary_releases
        ):
            raise ResumeError("static-departures handoff is inconsistent before resume")
    elif static_kind != "absent":
        raise ResumeError("static-departures handoff is unsafe before resume")
    if previous_kind == "candidate":
        raise ResumeError("previous pointer targets candidate before activation")
    candidate_key = candidate_release_dir.resolve().relative_to(releases_root.resolve()).as_posix()
    if (
        previous_kind == "other"
        and previous_release is not None
        and _release_identity(previous_release) == _release_identity(candidate_key)
    ):
        raise ResumeError("previous pointer targets candidate before activation")

    return "candidate-not-activated"


def inspect_resume(
    *,
    releases_root: Path,
    release_id: str,
    repository_root: Path,
    current_fingerprint: str,
    current: Path,
    current_release: Path,
    static_departures_release: Path,
    departures_current: Path,
    previous: Path,
    allow_current_calendar_window_resume: bool = False,
) -> ResumeInfo:
    _validate_release_id(release_id)
    release_dir = releases_root / release_id
    if release_dir.is_symlink() or not release_dir.is_dir():
        raise ResumeError(f"release directory is missing: {release_dir}")
    state = read_state(release_dir, release_id)
    completed_stage = str(state["completedStage"])
    _validate_candidate(
        release_dir,
        release_id,
        repository_root,
        state,
        current_fingerprint=current_fingerprint,
        validation_stage=completed_stage,
        allow_current_calendar_window_resume=allow_current_calendar_window_resume,
    )
    status = detect_activation_state(
        releases_root=releases_root,
        candidate_release_dir=release_dir,
        current=current,
        current_release=current_release,
        static_departures_release=static_departures_release,
        departures_current=departures_current,
        previous=previous,
    )
    if status == "already-active":
        if STAGE_ORDER[completed_stage] < STAGE_ORDER["handoff-readiness"]:
            raise ResumeError("already-active release state is before handoff-readiness")
        return ResumeInfo(status, completed_stage, "already-active")
    if completed_stage == "commit":
        raise ResumeError("commit state exists but release is not fully active")
    return ResumeInfo(status, completed_stage, NEXT_STAGE[completed_stage])


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser()
    subparsers = parser.add_subparsers(dest="command", required=True)

    write_parser = subparsers.add_parser("write-state")
    write_parser.add_argument("--release-dir", type=Path, required=True)
    write_parser.add_argument("--release-id", required=True)
    write_parser.add_argument("--completed-stage", choices=STAGES, required=True)
    write_parser.add_argument("--build-fingerprint", required=True)

    write_parser.add_argument("--bootstrap-repository", type=Path)

    inspect_parser = subparsers.add_parser("inspect-resume")
    inspect_parser.add_argument("--releases-root", type=Path, required=True)
    inspect_parser.add_argument("--release-id", required=True)
    inspect_parser.add_argument("--repository", type=Path, required=True)
    inspect_parser.add_argument("--current-fingerprint", required=True)
    inspect_parser.add_argument("--current", type=Path, required=True)
    inspect_parser.add_argument("--current-release", type=Path, required=True)
    inspect_parser.add_argument("--static-departures-release", type=Path, required=True)
    inspect_parser.add_argument("--departures-current", type=Path, required=True)
    inspect_parser.add_argument("--previous", type=Path, required=True)
    inspect_parser.add_argument(
        "--allow-current-calendar-window-resume",
        action="store_true",
        help="allow a sealed stale preflight only when the exact GTFS build inputs are unchanged and the candidate covers today",
    )
    inspect_parser.add_argument("--format", choices=("json", "tsv"), default="json")

    bootstrap_active_parser = subparsers.add_parser("bootstrap-active")
    bootstrap_active_parser.add_argument("--data-root", type=Path, required=True)
    bootstrap_active_parser.add_argument("--release-id", required=True)
    bootstrap_active_parser.add_argument("--repository", type=Path, required=True)
    bootstrap_active_parser.add_argument(
        "--provider-ids",
        help="comma-separated sources that require detailed incremental capability evidence",
    )
    return parser


def main() -> int:
    parser = _build_parser()
    args = parser.parse_args()
    try:
        if args.command == "write-state":
            if args.bootstrap_repository is not None:
                sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
            write_state(
                args.release_dir,
                release_id=args.release_id,
                completed_stage=args.completed_stage,
                build_fingerprint=args.build_fingerprint,
                bootstrap_repository=args.bootstrap_repository,
            )
            return 0

        if args.command == "bootstrap-active":
            sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
            provider_ids = None
            if args.provider_ids is not None:
                values = [item.strip() for item in args.provider_ids.split(",")]
                if not values or any(not item for item in values) or len(set(values)) != len(values):
                    parser.error("--provider-ids must contain unique nonempty source IDs")
                provider_ids = set(values)
            result = bootstrap_active_release(
                args.data_root,
                args.release_id,
                args.repository,
                provider_ids=provider_ids,
            )
            print(json.dumps({"releaseID": args.release_id, "baseline": result}, separators=(",", ":")))
            return 0

        resume_override = os.environ.get("HALTEWECKER_RESUME_ALLOW_CURRENT_CALENDAR_WINDOW", "0")
        if resume_override not in {"0", "1"}:
            parser.error("HALTEWECKER_RESUME_ALLOW_CURRENT_CALENDAR_WINDOW must be 0 or 1")
        info = inspect_resume(
            releases_root=args.releases_root,
            release_id=args.release_id,
            repository_root=args.repository,
            current_fingerprint=args.current_fingerprint,
            current=args.current,
            current_release=args.current_release,
            static_departures_release=args.static_departures_release,
            departures_current=args.departures_current,
            previous=args.previous,
            allow_current_calendar_window_resume=(
                args.allow_current_calendar_window_resume or resume_override == "1"
            ),
        )
        if args.format == "tsv":
            print(f"{info.status}\t{info.completed_stage}\t{info.next_stage}")
        else:
            print(
                json.dumps(
                    {
                        "status": info.status,
                        "completedStage": info.completed_stage,
                        "nextStage": info.next_stage,
                    },
                    separators=(",", ":"),
                )
            )
        return 0
    except ResumeError as error:
        print(f"[StopData] ERROR: resume refused: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
