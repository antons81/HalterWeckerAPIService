"""Persistent cache for validated raw GTFS source artifacts."""

from __future__ import annotations

import argparse
import errno
import fcntl
import gzip
import hashlib
import json
import os
import re
import socket
import shutil
import stat
import tempfile
import time
import urllib.error
import urllib.request
import zipfile
import zlib
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from functools import wraps
from typing import Callable, Mapping
from urllib.parse import urlsplit


try:
    from .gtfs_early_validation import UnusableGTFS, validation_enabled
    from .gtfs_failure_report import record_source_failure
    from .pipeline_observability import OperationMonitor
except ImportError:
    from gtfs_early_validation import UnusableGTFS, validation_enabled
    from gtfs_failure_report import record_source_failure
    from pipeline_observability import OperationMonitor


def default_cache_root(environ: Mapping[str, str] | None = None) -> Path:
    values = os.environ if environ is None else environ
    override = values.get("GTFS_CACHE_ROOT")
    if override:
        return Path(override)
    data_root = Path(values.get("DATA_ROOT", "/srv/haltewecker/data"))
    return data_root / "cache" / "gtfs"


DEFAULT_CACHE_ROOT = default_cache_root()
REQUIRED_GTFS_FILES = {"stops.txt", "routes.txt", "trips.txt", "stop_times.txt"}
DEFAULT_REQUEST_HEADERS = {"User-Agent": "HalteWeckerStopPipeline/1.0"}
SAFE_SOURCE_ID = re.compile(r"^[A-Za-z0-9_-]+$")
HASH_ZIP_NAME = re.compile(r"^[0-9a-f]{64}\.zip$")
DOWNLOAD_TEMP_NAME = re.compile(r"^\.download-[^/]+\.zip$")
DEFAULT_ORPHAN_TEMP_MAX_AGE_SECONDS = 24 * 60 * 60
SEMANTIC_EVIDENCE_STATE_SCHEMA_VERSION = 1
TRANSIENT_HTTP_STATUS_CODES = {429, 500, 502, 503, 504}
TRANSIENT_ERRNOS = {
    error_number
    for error_number in (
        errno.EAGAIN,
        errno.ECONNABORTED,
        errno.ECONNREFUSED,
        errno.ECONNRESET,
        errno.EHOSTUNREACH,
        errno.ENETUNREACH,
        errno.ETIMEDOUT,
    )
    if errno is not None
}


@dataclass(frozen=True)
class ArtifactResult:
    source_id: str
    path: Path
    status: str
    reason: str = ""
    state: dict[str, object] | None = None


@dataclass(frozen=True)
class CacheCleanupResult:
    source_id: str
    status: str
    reason: str = ""
    kept: tuple[str, ...] = ()
    removed: tuple[str, ...] = ()
    orphan_temp_removed: tuple[str, ...] = ()
    reclaimed_bytes: int = 0


def _now() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def _fingerprint_matches(state: Mapping[str, object], headers: Mapping[str, str]) -> bool:
    etag = headers.get("etag", "")
    last_modified = headers.get("last-modified", "")
    content_length = headers.get("content-length", "")
    if etag:
        return state.get("etag") == etag
    if last_modified and state.get("lastModified") == last_modified:
        previous_length = state.get("contentLength")
        return not content_length or str(previous_length) == content_length
    return False


def _headers(response: object) -> dict[str, str]:
    raw = getattr(response, "headers", {})
    return {
        key.lower(): str(value).strip()
        for key, value in raw.items()
        if value is not None
    }


def _state_url(url: str, explicit_url: str | None) -> str:
    """Keep cache metadata free of query-string credentials and signed tokens."""
    if explicit_url is not None:
        return explicit_url
    parsed = urlsplit(url)
    if parsed.scheme and parsed.netloc:
        safe_netloc = parsed.netloc.rsplit("@", 1)[-1]
        return parsed._replace(netloc=safe_netloc, query="", fragment="").geturl()
    return url


def _is_transient_error(error: BaseException) -> bool:
    if isinstance(error, urllib.error.HTTPError):
        return error.code in TRANSIENT_HTTP_STATUS_CODES
    if isinstance(error, urllib.error.URLError):
        reason = error.reason
        if isinstance(reason, BaseException):
            return _is_transient_error(reason)
        reason_text = str(reason).casefold()
        return any(
            marker in reason_text
            for marker in ("timeout", "temporar", "connection reset", "refused")
        )
    if isinstance(error, (TimeoutError, socket.timeout, ConnectionError)):
        return True
    return isinstance(error, OSError) and getattr(error, "errno", None) in TRANSIENT_ERRNOS


class GTFSArchiveError(ValueError):
    """The downloaded archive is missing a required ZIP or table property."""


def _error_summary(error: BaseException) -> str:
    if isinstance(error, (GTFSArchiveError, UnusableGTFS)):
        return str(error)
    if isinstance(error, urllib.error.HTTPError):
        return f"HTTP {error.code}"
    if isinstance(error, urllib.error.URLError):
        return _error_summary(error.reason) if isinstance(error.reason, BaseException) else "network error"
    if isinstance(error, (TimeoutError, socket.timeout)):
        return "timeout"
    if isinstance(error, ConnectionError):
        return "connection failure"
    return type(error).__name__


def _copy_http_body(
    response: object,
    output: object,
    headers: Mapping[str, str],
    digest_builder: object | None = None,
) -> None:
    """Persist the decoded HTTP representation, not the wire encoding."""

    def copy_chunks(source: object) -> None:
        while chunk := source.read(1024 * 1024):
            output.write(chunk)
            if digest_builder is not None:
                digest_builder.update(chunk)

    content_encoding = headers.get("content-encoding", "").strip().casefold()
    if not content_encoding or content_encoding == "identity":
        if digest_builder is None:
            shutil.copyfileobj(response, output)
        else:
            copy_chunks(response)
        return

    encodings = [item.strip().casefold() for item in content_encoding.split(",") if item.strip()]
    if encodings != ["gzip"]:
        raise GTFSArchiveError("Unsupported HTTP Content-Encoding for GTFS artifact")

    try:
        with gzip.GzipFile(fileobj=response, mode="rb") as decoded:
            if digest_builder is None:
                shutil.copyfileobj(decoded, output)
            else:
                copy_chunks(decoded)
    except (EOFError, gzip.BadGzipFile, zlib.error) as error:
        raise GTFSArchiveError("Invalid gzip HTTP Content-Encoding for GTFS artifact") from error


def validate_gtfs_archive(
    path: Path,
    validator: Callable[[Path], None] | None = None,
    *,
    precomputed_sha256: str | None = None,
    include_semantic_fingerprints: bool = False,
    semantic_temporary_root: Path | None = None,
    max_semantic_temporary_bytes: int | None = None,
) -> tuple[str, int] | tuple[str, int, dict[str, object]]:
    if not path.is_file() or path.stat().st_size == 0:
        raise GTFSArchiveError("GTFS artifact is missing or empty")
    with zipfile.ZipFile(path) as archive:
        semantic_fingerprints = None
        if include_semantic_fingerprints:
            try:
                try:
                    from .normalized_provider_artifact import (
                        SemanticFingerprintError,
                        fingerprint_gtfs_archive,
                    )
                except ImportError:
                    from normalized_provider_artifact import (
                        SemanticFingerprintError,
                        fingerprint_gtfs_archive,
                    )
                semantic_fingerprints = fingerprint_gtfs_archive(
                    archive,
                    raw_zip_sha256="pending",
                    temporary_root=semantic_temporary_root,
                    maximum_temporary_bytes=max_semantic_temporary_bytes,
                )
            except (SemanticFingerprintError, zlib.error, NotImplementedError, RuntimeError) as error:
                raise GTFSArchiveError("GTFS artifact cannot be fingerprinted safely") from error
        else:
            try:
                bad_member = archive.testzip()
            except (zlib.error, NotImplementedError, RuntimeError) as error:
                raise GTFSArchiveError("GTFS artifact cannot decode a ZIP member") from error
            if bad_member is not None:
                raise GTFSArchiveError("GTFS artifact has a corrupt ZIP member")
        names = set(archive.namelist())
        missing = REQUIRED_GTFS_FILES - names
        if missing:
            raise GTFSArchiveError(
                f"GTFS artifact is missing required files: {', '.join(sorted(missing))}"
            )
        for name in REQUIRED_GTFS_FILES:
            if archive.getinfo(name).file_size == 0:
                raise GTFSArchiveError(f"GTFS artifact contains empty file: {name}")
    if validator is not None:
        validator(path)
    if precomputed_sha256 is not None:
        if len(precomputed_sha256) != 64 or any(
            character not in "0123456789abcdef" for character in precomputed_sha256
        ):
            raise ValueError("precomputed GTFS checksum is invalid")
        digest = precomputed_sha256
    else:
        digest_builder = hashlib.sha256()
        with path.open("rb") as source:
            for chunk in iter(lambda: source.read(1024 * 1024), b""):
                digest_builder.update(chunk)
        digest = digest_builder.hexdigest()
    if semantic_fingerprints is not None:
        semantic_fingerprints["rawZipSHA256"] = digest
        return digest, path.stat().st_size, semantic_fingerprints
    return digest, path.stat().st_size


class OutsideRequestedWindow(Exception):
    """A valid download excluded by the caller before cache publication."""


def monitor_source_resolution(method):
    """Report source progress without exposing request URLs or credentials."""
    @wraps(method)
    def monitored(self, source_id, *args, **kwargs):
        with OperationMonitor("gtfs-source-resolution", stage="gtfs-cache-resolve", provider_id=source_id):
            return method(self, source_id, *args, **kwargs)
    return monitored


class GTFSArtifactCache:
    def __init__(self, root: Path | str = DEFAULT_CACHE_ROOT) -> None:
        self.root = Path(root)

    def _paths(self, source_id: str) -> tuple[Path, Path, Path]:
        if not SAFE_SOURCE_ID.fullmatch(source_id):
            raise ValueError(f"Invalid GTFS source id: {source_id!r}")
        directory = self.root / source_id
        return directory / "current.zip", directory / "state.json", directory / ".lock"

    def _read_state(self, path: Path) -> dict[str, object] | None:
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError, TypeError):
            return None
        return payload if isinstance(payload, dict) else None

    @staticmethod
    def _file_identity(path: Path) -> dict[str, int]:
        value = path.stat(follow_symlinks=False)
        if not stat.S_ISREG(value.st_mode):
            raise ValueError("cached GTFS artifact is not a regular file")
        return {
            "device": value.st_dev,
            "inode": value.st_ino,
            "size": value.st_size,
            "mtimeNs": value.st_mtime_ns,
            "ctimeNs": value.st_ctime_ns,
        }

    def _checked_result(
        self, source_id, artifact, status, reason, state, *, http_status=None,
    ) -> ArtifactResult:
        result = ArtifactResult(source_id, artifact, status, reason, state)
        if os.environ.get("HALTEWECKER_UPSTREAM_VERIFICATION") == "1":
            evidence = {
                "sha256": state.get("sha256"),
                "etag": state.get("etag"),
                "lastModified": state.get("lastModified"),
                "status": status,
                "cacheDecision": status if status == "preserved-stale" else reason,
                "httpStatus": http_status,
                "reason": reason if status == "preserved-stale" else None,
            }
            (artifact.parent / "verification.json").write_text(json.dumps(evidence), encoding="utf-8")
        return result

    def state(self, source_id: str) -> dict[str, object] | None:
        """Return persisted provenance without performing a source request."""
        _, state_path, _ = self._paths(source_id)
        return self._read_state(state_path)

    def validate_cached_archive(self, source_id: str) -> bool:
        """Trust the stored digest only while the validated file identity is unchanged."""
        artifact, state_path, lock_path = self._paths(source_id)
        if not lock_path.is_file():
            return False
        with lock_path.open("r") as lock:
            fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
            state = self._read_state(state_path)
            return self._state_artifact_is_valid(artifact, state)

    @staticmethod
    def _compact_semantic_fingerprints(value: object) -> dict[str, object] | None:
        if not isinstance(value, dict):
            return None
        schema_version = value.get("schemaVersion")
        status = value.get("status")
        if type(schema_version) is not int or status not in {"verified", "unverified"}:
            return None
        fields = (
            "memberSetFingerprint",
            "contentFingerprint",
            "structureFingerprint",
            "scheduleFingerprint",
            "calendarFingerprint",
            "geometryFingerprint",
            "metadataFingerprint",
            "providerSpecificFingerprint",
        )
        compact: dict[str, object] = {
            "schemaVersion": schema_version,
            "status": status,
        }
        for field in fields:
            fingerprint = value.get(field)
            if not isinstance(fingerprint, str) or not re.fullmatch(r"[0-9a-f]{64}", fingerprint):
                return None
            compact[field] = fingerprint
        unsupported = value.get("unsupportedDependencies", [])
        if not isinstance(unsupported, list):
            return None
        compact["unsupportedDependencies"] = unsupported
        return compact

    def semantic_fingerprints(
        self,
        source_id: str,
        archive_path: Path,
        *,
        raw_sha256: str,
        archive_size: int,
        temporary_root: Path | None = None,
        maximum_temporary_bytes: int | None = None,
    ) -> tuple[dict[str, object], str]:
        """Return semantic evidence bound to a validated raw cache archive.

        Only compact fingerprints are persisted in the existing source state.
        The evidence describes archive contents; callers must still bind their
        own provider configuration and output dependency contract into keys.
        """
        if not re.fullmatch(r"[0-9a-f]{64}", raw_sha256) or archive_size <= 0:
            raise ValueError("semantic evidence requires a valid raw digest and size")
        try:
            from .normalized_provider_artifact import (
                SEMANTIC_FINGERPRINT_SCHEMA_VERSION,
                fingerprint_gtfs_archive,
            )
        except ImportError:
            from normalized_provider_artifact import (
                SEMANTIC_FINGERPRINT_SCHEMA_VERSION,
                fingerprint_gtfs_archive,
            )

        artifact, state_path, lock_path = self._paths(source_id)
        try:
            cache_archive = archive_path.samefile(artifact)
        except OSError:
            cache_archive = False

        def compute() -> dict[str, object]:
            with zipfile.ZipFile(archive_path) as archive:
                computed = fingerprint_gtfs_archive(
                    archive,
                    raw_zip_sha256=raw_sha256,
                    temporary_root=temporary_root,
                    maximum_temporary_bytes=maximum_temporary_bytes,
                )
            compact = self._compact_semantic_fingerprints(computed)
            if (
                compact is None
                or compact["schemaVersion"] != SEMANTIC_FINGERPRINT_SCHEMA_VERSION
            ):
                raise ValueError("semantic fingerprint evidence is incomplete")
            return compact

        if not cache_archive:
            return compute(), "computed-ephemeral"

        lock_path.parent.mkdir(parents=True, exist_ok=True)
        with lock_path.open("a+") as lock:
            fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
            state = self._read_state(state_path)
            cache_state_matches = (
                cache_archive
                and state is not None
                and state.get("validated") is True
                and state.get("artifact") == "current.zip"
                and state.get("sha256") == raw_sha256
                and state.get("size") == archive_size
                and artifact.is_file()
                and not artifact.is_symlink()
            )
            if cache_state_matches:
                stored = state.get("semanticEvidence")
                if isinstance(stored, dict):
                    compact = self._compact_semantic_fingerprints(stored.get("fingerprints"))
                    if (
                        stored.get("evidenceSchemaVersion") == SEMANTIC_EVIDENCE_STATE_SCHEMA_VERSION
                        and stored.get("rawZipSHA256") == raw_sha256
                        and stored.get("archiveSize") == archive_size
                        and compact is not None
                        and compact["schemaVersion"] == SEMANTIC_FINGERPRINT_SCHEMA_VERSION
                        and stored.get("semanticFingerprintSchemaVersion")
                        == SEMANTIC_FINGERPRINT_SCHEMA_VERSION
                    ):
                        return compact, "state-hit"
            compact = compute()

            if cache_state_matches and state is not None:
                updated = dict(state)
                updated["semanticEvidence"] = {
                    "evidenceSchemaVersion": SEMANTIC_EVIDENCE_STATE_SCHEMA_VERSION,
                    "rawZipSHA256": raw_sha256,
                    "archiveSize": archive_size,
                    "semanticFingerprintSchemaVersion": compact["schemaVersion"],
                    "fingerprints": compact,
                }
                self._write_state(state_path, updated)
            return compact, "computed-and-stored" if cache_state_matches else "computed-ephemeral"

    def _state_artifact_is_valid(
        self,
        artifact: Path,
        state: Mapping[str, object] | None,
        validator: Callable[[Path], None] | None = None,
    ) -> bool:
        if not state or state.get("validated") is not True:
            return False
        try:
            identity = self._file_identity(artifact)
        except (OSError, ValueError):
            return False
        if identity["size"] <= 0 or identity["size"] != state.get("size"):
            return False
        if state.get("fileIdentity") == identity:
            if validator is not None:
                try:
                    cached_validation = getattr(validator, "validate_cached", None)
                    if callable(cached_validation):
                        cached_validation(artifact, state.get("earlyValidation"))
                    else:
                        validator(artifact)
                except (OSError, ValueError, zipfile.BadZipFile):
                    return False
            return True
        else:
            try:
                digest, size = validate_gtfs_archive(artifact, validator=validator)
            except (OSError, ValueError, zipfile.BadZipFile):
                return False
            if digest != state.get("sha256") or size != state.get("size"):
                return False
        return True

    def _write_state(self, path: Path, state: dict[str, object]) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        fd, temporary_name = tempfile.mkstemp(prefix=".state-", suffix=".json", dir=path.parent)
        temporary = Path(temporary_name)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as output:
                json.dump(state, output, ensure_ascii=False, indent=2)
                output.write("\n")
                output.flush()
                os.fsync(output.fileno())
            os.replace(temporary, path)
            self._fsync_directory(path.parent)
        finally:
            temporary.unlink(missing_ok=True)

    def _mark_source_checked(
        self,
        state_path: Path,
        state: Mapping[str, object],
        headers: Mapping[str, str],
    ) -> dict[str, object]:
        checked = dict(state)
        checked["sourceCheckedAt"] = _now()
        checked["sourceCheckStatus"] = "success"
        downloaded_at = checked.get("downloadedAt") or checked.get("validatedAt")
        checked["downloadedAt"] = downloaded_at if isinstance(downloaded_at, str) and downloaded_at else _now()
        if headers.get("etag"):
            checked["etag"] = headers["etag"]
        if headers.get("last-modified"):
            checked["lastModified"] = headers["last-modified"]
        if headers.get("content-length", "").isdigit():
            checked["contentLength"] = int(headers["content-length"])
        self._write_state(state_path, checked)
        return checked

    @staticmethod
    def _fsync_directory(directory: Path) -> None:
        try:
            fd = os.open(directory, os.O_RDONLY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
        except OSError:
            pass

    def _activate_candidate(
        self,
        candidate: Path,
        artifact: Path,
        state_path: Path,
        state: dict[str, object],
        previous_state: Mapping[str, object] | None = None,
    ) -> None:
        fd = os.open(candidate, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
        previous = None
        if previous_state is not None:
            digest = previous_state.get("sha256")
            if not isinstance(digest, str) or not HASH_ZIP_NAME.fullmatch(f"{digest}.zip"):
                raise ValueError("invalid last known good checksum")
            previous = artifact.with_name(f"{digest}.zip")
            if not os.path.lexists(previous):
                os.link(artifact, previous)
                self._fsync_directory(artifact.parent)
            elif previous.is_symlink() or not previous.is_file() or not previous.samefile(artifact):
                raise ValueError("last known good cache alias is inconsistent")
        os.replace(candidate, artifact)
        self._fsync_directory(artifact.parent)
        try:
            state["fileIdentity"] = self._file_identity(artifact)
            self._write_state(state_path, state)
        except BaseException:
            if previous is not None and self._read_state(state_path) == previous_state:
                self._restore_archive(previous, artifact)
            raise

    def _restore_archive(self, previous, artifact):
        with tempfile.TemporaryDirectory(prefix=".recover-", dir=artifact.parent) as temp:
            temporary = Path(temp) / "current.zip"
            os.link(previous, temporary)
            os.replace(temporary, artifact)
        self._fsync_directory(artifact.parent)

    def _recover_validated_archive(self, artifact, state, validator):
        digest = (state or {}).get("sha256")
        if not isinstance(digest, str) or not HASH_ZIP_NAME.fullmatch(f"{digest}.zip"):
            return False
        previous = artifact.with_name(f"{digest}.zip")
        if previous.is_symlink() or not previous.is_file():
            return False
        if not self._state_artifact_is_valid(previous, state, validator):
            return False
        self._restore_archive(previous, artifact)
        return True

    @staticmethod
    def _inode(path: Path) -> tuple[int, int]:
        metadata = path.stat()
        return metadata.st_dev, metadata.st_ino

    def _cleanup_source_locked(
        self,
        source_id: str,
        artifact: Path,
        state_path: Path,
        *,
        dry_run: bool = False,
        orphan_temp_max_age_seconds: int = DEFAULT_ORPHAN_TEMP_MAX_AGE_SECONDS,
    ) -> CacheCleanupResult:
        directory = artifact.parent
        if not artifact.is_file() or artifact.is_symlink():
            return CacheCleanupResult(source_id, "skipped", "current-missing-or-nonregular")
        if not state_path.is_file() or state_path.is_symlink():
            return CacheCleanupResult(source_id, "skipped", "state-missing-or-nonregular")

        state = self._read_state(state_path)
        digest = state.get("sha256") if state else None
        size = state.get("size") if state else None
        if (
            not state
            or state.get("validated") is not True
            or state.get("artifact") != "current.zip"
            or not isinstance(digest, str)
            or HASH_ZIP_NAME.fullmatch(f"{digest}.zip") is None
            or not isinstance(size, int)
            or size <= 0
        ):
            return CacheCleanupResult(source_id, "skipped", "state-invalid")

        try:
            current_metadata = artifact.stat()
        except OSError:
            return CacheCleanupResult(source_id, "skipped", "current-stat-failed")
        if current_metadata.st_size <= 0 or current_metadata.st_size != size:
            return CacheCleanupResult(source_id, "skipped", "current-state-size-mismatch")

        current_inode = (current_metadata.st_dev, current_metadata.st_ino)
        expected_hash = directory / f"{digest}.zip"
        if expected_hash.exists() or expected_hash.is_symlink():
            if expected_hash.is_symlink() or not expected_hash.is_file():
                return CacheCleanupResult(source_id, "skipped", "current-hash-nonregular")
            try:
                if self._inode(expected_hash) != current_inode:
                    return CacheCleanupResult(source_id, "skipped", "state-hash-inode-mismatch")
            except OSError:
                return CacheCleanupResult(source_id, "skipped", "current-hash-stat-failed")

        kept = ["current.zip", "state.json", ".lock"]
        removed: list[str] = []
        orphan_temp_removed: list[str] = []
        reclaimed_bytes = 0
        now = time.time()
        for entry in sorted(directory.iterdir(), key=lambda item: item.name):
            name = entry.name
            if name in {"current.zip", "state.json", ".lock"}:
                continue
            if entry.is_symlink() or not entry.is_file():
                continue

            if HASH_ZIP_NAME.fullmatch(name):
                try:
                    metadata = entry.stat()
                except OSError:
                    continue
                if (metadata.st_dev, metadata.st_ino) == current_inode:
                    kept.append(name)
                    continue
                bytes_to_reclaim = metadata.st_size if metadata.st_nlink == 1 else 0
                if not dry_run:
                    try:
                        entry.unlink()
                    except FileNotFoundError:
                        continue
                removed.append(name)
                reclaimed_bytes += bytes_to_reclaim
                continue

            if DOWNLOAD_TEMP_NAME.fullmatch(name):
                try:
                    metadata = entry.stat()
                except OSError:
                    continue
                age_seconds = now - metadata.st_mtime
                if age_seconds < orphan_temp_max_age_seconds or age_seconds < 0:
                    continue
                bytes_to_reclaim = metadata.st_size if metadata.st_nlink == 1 else 0
                if not dry_run:
                    try:
                        entry.unlink()
                    except FileNotFoundError:
                        continue
                orphan_temp_removed.append(name)
                reclaimed_bytes += bytes_to_reclaim

        return CacheCleanupResult(
            source_id,
            "cleaned",
            kept=tuple(sorted(kept)),
            removed=tuple(removed),
            orphan_temp_removed=tuple(orphan_temp_removed),
            reclaimed_bytes=reclaimed_bytes,
        )

    def _cleanup_after_activation(
        self,
        source_id: str,
        artifact: Path,
        state_path: Path,
    ) -> None:
        try:
            self._cleanup_source_locked(
                source_id,
                artifact,
                state_path,
                orphan_temp_max_age_seconds=0,
            )
        except OSError as error:
            print(
                f"[GTFSCache] source={source_id} stage=retention "
                f"status=skipped reason={type(error).__name__}"
            )

    def cleanup_source(
        self,
        source_id: str,
        *,
        dry_run: bool = False,
        orphan_temp_max_age_seconds: int = DEFAULT_ORPHAN_TEMP_MAX_AGE_SECONDS,
    ) -> CacheCleanupResult:
        if orphan_temp_max_age_seconds < 0:
            raise ValueError("orphan_temp_max_age_seconds must not be negative")
        artifact, state_path, lock_path = self._paths(source_id)
        if not lock_path.is_file() or lock_path.is_symlink():
            return CacheCleanupResult(source_id, "skipped", "lock-missing-or-nonregular")
        try:
            with lock_path.open("a+") as lock:
                try:
                    fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                except OSError as error:
                    if error.errno in {errno.EACCES, errno.EAGAIN}:
                        return CacheCleanupResult(source_id, "skipped", "lock-held-active-update")
                    raise
                return self._cleanup_source_locked(
                    source_id,
                    artifact,
                    state_path,
                    dry_run=dry_run,
                    orphan_temp_max_age_seconds=orphan_temp_max_age_seconds,
                )
        except OSError as error:
            return CacheCleanupResult(source_id, "skipped", f"lock-open-failed:{type(error).__name__}")

    def cleanup_root(
        self,
        *,
        dry_run: bool = False,
        orphan_temp_max_age_seconds: int = DEFAULT_ORPHAN_TEMP_MAX_AGE_SECONDS,
    ) -> tuple[CacheCleanupResult, ...]:
        if not self.root.is_dir() or self.root.is_symlink():
            return ()
        results: list[CacheCleanupResult] = []
        for directory in sorted(self.root.iterdir(), key=lambda item: item.name):
            if not directory.is_dir() or directory.is_symlink():
                continue
            if SAFE_SOURCE_ID.fullmatch(directory.name) is None:
                results.append(
                    CacheCleanupResult(directory.name, "skipped", "invalid-source-directory")
                )
                continue
            results.append(
                self.cleanup_source(
                    directory.name,
                    dry_run=dry_run,
                    orphan_temp_max_age_seconds=orphan_temp_max_age_seconds,
                )
            )
        return tuple(results)

    def last_known_good(self, source_id, *, validator, reason):
        """Use a verified cache without treating a metadata failure as a new download."""
        artifact, state_path, lock_path = self._paths(source_id)
        if not lock_path.is_file():
            record_source_failure(source_id, reason=reason, fallback="unavailable")
            raise UnusableGTFS("no previously validated GTFS cache")
        with lock_path.open("r") as lock:
            fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
            state = self._read_state(state_path)
            coverage = None

            def check(path):
                nonlocal coverage
                coverage = validator(path)

            def check_cached(path, previous):
                nonlocal coverage
                cached_validation = getattr(validator, "validate_cached", None)
                coverage = cached_validation(path, previous) if callable(cached_validation) else validator(path)
                return coverage

            check.validate_cached = check_cached

            valid = self._state_artifact_is_valid(artifact, state, check)
            if not valid:
                valid = self._recover_validated_archive(artifact, state, check)
            record_source_failure(
                source_id, cache_sha=(state or {}).get("sha256"), reason=reason,
                fallback="preserved-stale" if valid else "unavailable", coverage=coverage,
            )
            if not valid:
                raise UnusableGTFS("previous GTFS cache is missing or unusable")
            return self._checked_result(source_id, artifact, "preserved-stale", reason, state)

    @monitor_source_resolution
    def resolve(
        self,
        source_id: str,
        url: str,
        *,
        headers: Mapping[str, str] | None = None,
        source_version: Mapping[str, object] | None = None,
        allow_stale: bool = False,
        defer_stale_http_statuses: tuple[int, ...] = (),
        seed_path: Path | None = None,
        seed_state: Mapping[str, object] | None = None,
        state_url: str | None = None,
        minimum_size: int | None = None,
        metadata_probe: bool = True,
        force_download: bool = False,
        retry_attempts: int = 1,
        validator: Callable[[Path], None] | None = None,
        admit_download: Callable[[Path], bool] | None = None,
        http_response_observer: Callable[[str, int, str | None], None] | None = None,
    ) -> ArtifactResult:
        if not isinstance(retry_attempts, int) or not 1 <= retry_attempts <= 5:
            raise ValueError("retry_attempts must be an integer between 1 and 5")
        artifact, state_path, lock_path = self._paths(source_id)
        artifact.parent.mkdir(parents=True, exist_ok=True)
        request_headers = dict(DEFAULT_REQUEST_HEADERS)
        request_headers.update(
            {str(key): str(value) for key, value in (headers or {}).items()}
        )
        parsed = urlsplit(url)
        started = time.monotonic()

        def observe_http_response(stage: str, response: object) -> None:
            if http_response_observer is None:
                return
            status = getattr(response, "status", None)
            if status is None:
                status = getattr(response, "code", 200)
            http_response_observer(
                stage, int(status), _headers(response).get("content-disposition"),
            )

        with lock_path.open("a+") as lock:
            fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
            state = self._read_state(state_path)
            def check(path):
                nonlocal coverage
                coverage = validator(path)
                return coverage

            def check_cached(path, previous):
                nonlocal coverage
                cached_validation = getattr(validator, "validate_cached", None)
                coverage = cached_validation(path, previous) if callable(cached_validation) else validator(path)
                return coverage

            check.validate_cached = check_cached

            coverage = None
            check_input = check if validator is not None else None
            valid_cache = self._state_artifact_is_valid(artifact, state, check_input)
            if not valid_cache and validation_enabled():
                valid_cache = self._recover_validated_archive(artifact, state, check_input)
            cache_coverage = coverage if valid_cache else None
            previous_coverage = state.get("earlyValidation") if isinstance(state, dict) else None
            comparable_previous = (
                {key: value for key, value in previous_coverage.items() if key != "elapsedSeconds"}
                if isinstance(previous_coverage, dict) else previous_coverage
            )
            comparable_current = (
                {key: value for key, value in cache_coverage.items() if key != "elapsedSeconds"}
                if isinstance(cache_coverage, dict) else cache_coverage
            )
            if (valid_cache and isinstance(cache_coverage, dict) and isinstance(state, dict)
                    and comparable_previous != comparable_current):
                state = dict(state)
                state["earlyValidation"] = cache_coverage
                self._write_state(state_path, state)

            def report_failure(error, candidate=None):
                if not validation_enabled():
                    return
                digest = None
                if candidate is not None and candidate.is_file() and candidate.stat().st_size:
                    with candidate.open("rb") as stream:
                        digest = hashlib.file_digest(stream, "sha256").hexdigest()
                reason = _error_summary(error)
                record_source_failure(
                    source_id, candidate_sha=digest,
                    cache_sha=(state or {}).get("sha256") if (state or {}).get("validated") is True else None,
                    reason=reason,
                    fallback="preserved-stale" if (
                        valid_cache and allow_stale
                        and not (isinstance(error, urllib.error.HTTPError)
                                 and error.code in defer_stale_http_statuses)
                    ) else "unavailable",
                    coverage=cache_coverage,
                )

            if not valid_cache and seed_path is not None and seed_path.is_file():
                fd, temporary_name = tempfile.mkstemp(prefix=".seed-", suffix=".zip", dir=artifact.parent)
                os.close(fd)
                candidate = Path(temporary_name)
                try:
                    shutil.copyfile(seed_path, candidate)
                    digest, size = validate_gtfs_archive(candidate, validator=check_input)
                    if minimum_size is not None and size < max(1024, minimum_size // 2):
                        raise ValueError(f"GTFS artifact is smaller than expected for {source_id}")
                    if seed_state is not None:
                        expected_digest = seed_state.get("sha256")
                        expected_size = seed_state.get("size")
                        if (
                            seed_state.get("validated") is not True
                            or expected_digest != digest
                            or expected_size != size
                        ):
                            raise ValueError(f"invalid seed state for {source_id}")
                        new_state = dict(seed_state)
                        new_state.update(
                            {
                                "sourceID": source_id,
                                "url": _state_url(url, state_url),
                                "artifact": "current.zip",
                                "sha256": digest,
                                "size": size,
                                "validated": True,
                                "seededFromLegacyCache": True,
                            }
                        )
                    else:
                        new_state = self._state(
                            source_id,
                            _state_url(url, state_url),
                            source_version,
                            {},
                            digest,
                            size,
                        )
                    if isinstance(coverage, dict):
                        new_state["earlyValidation"] = coverage
                    self._activate_candidate(
                        candidate, artifact, state_path, new_state,
                        previous_state=state if valid_cache and validation_enabled() else None,
                    )
                    valid_cache = True
                    state = new_state
                    self._cleanup_after_activation(
                        source_id,
                        artifact,
                        state_path,
                    )
                except Exception:
                    if seed_state is not None:
                        raise
                finally:
                    candidate.unlink(missing_ok=True)

            if valid_cache and source_version is not None and not force_download:
                previous_version = state.get("sourceVersion") if state else None
                if previous_version == dict(source_version) and state.get("url") == _state_url(url, state_url):
                    return self._checked_result(source_id, artifact, "unchanged", "source-version", state)

            if parsed.scheme in ("", "file"):
                local_path = Path(parsed.path if parsed.scheme == "file" else url)
                if not local_path.is_file():
                    report_failure(FileNotFoundError())
                    if valid_cache and allow_stale:
                        return ArtifactResult(source_id, artifact, "preserved-stale", "local source unavailable", state)
                    raise FileNotFoundError(local_path)
                if valid_cache and local_path.resolve() == artifact.resolve():
                    return ArtifactResult(source_id, artifact, "unchanged", "local artifact", state)
                fd, temporary_name = tempfile.mkstemp(prefix=".download-", suffix=".zip", dir=artifact.parent)
                os.close(fd)
                candidate = Path(temporary_name)
                try:
                    shutil.copyfile(local_path, candidate)
                    digest, size = validate_gtfs_archive(candidate, validator=check_input)
                    new_state = self._state(source_id, _state_url(url, state_url), source_version, {}, digest, size)
                    if isinstance(coverage, dict):
                        new_state["earlyValidation"] = coverage
                    self._activate_candidate(
                        candidate, artifact, state_path, new_state,
                        previous_state=state if valid_cache and validation_enabled() else None,
                    )
                    self._cleanup_after_activation(
                        source_id,
                        artifact,
                        state_path,
                    )
                    return ArtifactResult(source_id, artifact, "updated", f"local source ({time.monotonic() - started:.2f}s)", new_state)
                except Exception as error:
                    report_failure(error, candidate)
                    if valid_cache and allow_stale:
                        return ArtifactResult(source_id, artifact, "preserved-stale",
                                              _error_summary(error), state)
                    raise
                finally:
                    candidate.unlink(missing_ok=True)

            if metadata_probe and not force_download:
                try:
                    metadata_request = urllib.request.Request(url, headers=request_headers, method="HEAD")
                    with urllib.request.urlopen(metadata_request, timeout=30) as response:
                        observe_http_response("metadata", response)
                        metadata = _headers(response)
                    if valid_cache and (state or {}).get("url") == _state_url(url, state_url):
                        if _fingerprint_matches(state or {}, metadata):
                            state = self._mark_source_checked(state_path, state or {}, metadata)
                            return self._checked_result(source_id, artifact, "unchanged", "remote metadata", state)
                except urllib.error.HTTPError as error:
                    observe_http_response("metadata", error)
                    with error:
                        if error.code == 304 and valid_cache:
                            state = self._mark_source_checked(state_path, state or {}, _headers(error))
                            return self._checked_result(source_id, artifact, "unchanged", "HTTP 304", state, http_status=304)
                    metadata = {}
                except (OSError, ValueError):
                    metadata = {}
            else:
                metadata = {}

            if valid_cache and not force_download:
                request_headers.update(
                    {
                        key: value.strip()
                        for key, value in {
                            "If-None-Match": (state or {}).get("etag"),
                            "If-Modified-Since": (state or {}).get("lastModified"),
                        }.items()
                        if isinstance(value, str)
                        and value.strip()
                        and value.strip().casefold() != "none"
                    }
                )
            fd, temporary_name = tempfile.mkstemp(prefix=".download-", suffix=".zip", dir=artifact.parent)
            os.close(fd)
            candidate = Path(temporary_name)
            try:
                last_error: BaseException | None = None
                for attempt in range(1, retry_attempts + 1):
                    try:
                        with candidate.open("wb") as output:
                            request = urllib.request.Request(url, headers=request_headers)
                            try:
                                response = urllib.request.urlopen(request, timeout=180)
                            except urllib.error.HTTPError as error:
                                observe_http_response("download", error)
                                if error.code != 304 or not valid_cache or force_download:
                                    raise
                                response = error
                            with response:
                                digest_builder = hashlib.sha256()
                                status = int(getattr(response, "status", 200))
                                if not isinstance(response, urllib.error.HTTPError):
                                    observe_http_response("download", response)
                                if status in TRANSIENT_HTTP_STATUS_CODES:
                                    raise urllib.error.HTTPError(
                                        url,
                                        status,
                                        f"HTTP {status}",
                                        getattr(response, "headers", {}),
                                        None,
                                    )
                                if status >= 400:
                                    raise urllib.error.HTTPError(
                                        url,
                                        status,
                                        f"HTTP {status}",
                                        getattr(response, "headers", {}),
                                        None,
                                    )
                                response_headers = _headers(response)
                                if status == 304 and valid_cache and not force_download:
                                    state = self._mark_source_checked(
                                        state_path,
                                        state or {},
                                        response_headers,
                                    )
                                    return self._checked_result(source_id, artifact, "unchanged", "HTTP 304", state, http_status=304)
                                _copy_http_body(
                                    response, output, response_headers, digest_builder,
                                )
                            output.flush()
                            os.fsync(output.fileno())
                        if minimum_size is not None and candidate.stat().st_size < max(1024, minimum_size // 2):
                            raise ValueError(f"GTFS artifact is smaller than expected for {source_id}")
                        if admit_download is not None and not admit_download(candidate):
                            raise OutsideRequestedWindow(source_id)
                        digest = digest_builder.hexdigest()
                        size = candidate.stat().st_size
                        if (
                            valid_cache
                            and isinstance(state, dict)
                            and state.get("validated") is True
                            and digest == state.get("sha256")
                            and size == state.get("size")
                        ):
                            state = self._mark_source_checked(
                                state_path,
                                state,
                                response_headers,
                            )
                            return self._checked_result(
                                source_id, artifact, "unchanged", "checksum", state,
                                http_status=status,
                            )
                        # Rejected windows are never published; validate admitted archives fully.
                        digest, size = validate_gtfs_archive(
                            candidate,
                            validator=check_input,
                            precomputed_sha256=digest,
                        )
                        new_state = self._state(
                            source_id,
                            _state_url(url, state_url),
                            source_version,
                            response_headers,
                            digest,
                            size,
                            source_checked_at=_now(),
                        )
                        if candidate.parent != artifact.parent:
                            raise RuntimeError("GTFS candidate and cache artifact are on different filesystems")
                        if isinstance(coverage, dict):
                            new_state["earlyValidation"] = coverage
                        self._activate_candidate(
                            candidate, artifact, state_path, new_state,
                            previous_state=state if valid_cache and validation_enabled() else None,
                        )
                        self._cleanup_after_activation(
                            source_id,
                            artifact,
                            state_path,
                        )
                        return self._checked_result(source_id, artifact, "updated", "downloaded", new_state, http_status=status)
                    except OutsideRequestedWindow:
                        raise
                    except Exception as error:
                        last_error = error
                        if not _is_transient_error(error) or attempt == retry_attempts:
                            report_failure(error, candidate)
                        candidate.unlink(missing_ok=True)
                        if not _is_transient_error(error) or attempt == retry_attempts:
                            break
                        print(
                            f"[GTFSCache] source={source_id} attempt={attempt} "
                            f"failed: {_error_summary(error)}"
                        )
                        time.sleep(min(0.5 * attempt, 2.0))
                defer_stale = (
                    isinstance(last_error, urllib.error.HTTPError)
                    and last_error.code in defer_stale_http_statuses
                )
                if valid_cache and allow_stale and not defer_stale:
                    reason = _error_summary(last_error) if last_error else "download failure"
                    return self._checked_result(source_id, artifact, "preserved-stale", reason, state)
                if last_error is not None:
                    raise last_error
                raise RuntimeError(f"GTFS download failed for {source_id}")
            finally:
                candidate.unlink(missing_ok=True)

    @staticmethod
    def _state(
        source_id: str,
        url: str,
        source_version: Mapping[str, object] | None,
        headers: Mapping[str, str],
        digest: str,
        size: int,
        source_checked_at: str | None = None,
    ) -> dict[str, object]:
        downloaded_at = _now()
        return {
            "schemaVersion": 1,
            "sourceID": source_id,
            "url": url,
            "artifact": "current.zip",
            "etag": headers.get("etag") or None,
            "lastModified": headers.get("last-modified") or None,
            "contentLength": int(headers["content-length"]) if headers.get("content-length", "").isdigit() else None,
            "sourceVersion": dict(source_version) if source_version is not None else None,
            "sha256": digest,
            "size": size,
            "validated": True,
            "validatedAt": downloaded_at,
            "downloadedAt": downloaded_at,
            "sourceCheckedAt": source_checked_at,
            "sourceCheckStatus": "success" if source_checked_at else "not-checked",
        }


def _run_cleanup_command(arguments: argparse.Namespace) -> int:
    cache = GTFSArtifactCache(arguments.cache_root)
    results = cache.cleanup_root(
        dry_run=arguments.dry_run,
        orphan_temp_max_age_seconds=int(arguments.orphan_temp_max_age_hours * 3600),
    )
    cleaned_sources = 0
    skipped_sources = 0
    removed_files = 0
    orphan_temp_removed = 0
    reclaimed_bytes = 0
    for result in results:
        if result.status == "skipped":
            skipped_sources += 1
            print(
                f"[GTFSCacheCleanup] source={result.source_id} "
                f"status=skipped reason={result.reason}"
            )
            continue
        cleaned_sources += 1
        removed_files += len(result.removed)
        orphan_temp_removed += len(result.orphan_temp_removed)
        reclaimed_bytes += result.reclaimed_bytes
        for name in result.removed:
            action = "WOULD_DELETE" if arguments.dry_run else "DELETE"
            print(f"[GTFSCacheCleanup] source={result.source_id} {action} file={name} kind=hash")
        for name in result.orphan_temp_removed:
            action = "WOULD_DELETE" if arguments.dry_run else "DELETE"
            print(f"[GTFSCacheCleanup] source={result.source_id} {action} file={name} kind=orphan-temp")
        print(
            f"[GTFSCacheCleanup] source={result.source_id} status=ok "
            f"kept={len(result.kept)} removed={len(result.removed)} "
            f"orphan_temp_removed={len(result.orphan_temp_removed)} "
            f"reclaimed_bytes={result.reclaimed_bytes}"
        )
    print(
        "[GTFSCacheCleanup] summary "
        f"sources={len(results)} cleaned_sources={cleaned_sources} "
        f"skipped_sources={skipped_sources} removed={removed_files} "
        f"orphan_temp_removed={orphan_temp_removed} reclaimed_bytes={reclaimed_bytes}"
    )
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="Inspect and clean persistent GTFS source caches.")
    subparsers = parser.add_subparsers(dest="command", required=True)
    cleanup = subparsers.add_parser("cleanup", help="remove obsolete hash artifacts and orphan downloads")
    cleanup.add_argument("--cache-root", default=str(DEFAULT_CACHE_ROOT))
    cleanup.add_argument("--dry-run", action="store_true")
    cleanup.add_argument(
        "--orphan-temp-max-age-hours",
        type=float,
        default=DEFAULT_ORPHAN_TEMP_MAX_AGE_SECONDS / 3600,
    )
    arguments = parser.parse_args()
    if arguments.orphan_temp_max_age_hours < 0:
        parser.error("--orphan-temp-max-age-hours must not be negative")
    if arguments.command == "cleanup":
        return _run_cleanup_command(arguments)
    parser.error(f"unsupported command: {arguments.command}")
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
