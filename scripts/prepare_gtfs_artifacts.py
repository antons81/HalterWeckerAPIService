#!/usr/bin/env python3
"""Resolve configured raw GTFS feeds to validated persistent local artifacts."""

from __future__ import annotations

import argparse
import csv
from functools import partial
from http.client import HTTPException
import hashlib
import io
import json
import os
import re
import time
import zipfile
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from urllib.error import URLError
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo

from artifact_provenance import artifact_provenance, immutable_file_path
from austrian_rollover import AustrianCalendarCoverageError, calendar_window_evidence
from external_gtfs import (
    authenticated_external_request,
    configured_external_url,
    external_gtfs_resilience_policy,
    load_external_gtfs_sources,
    load_external_cities,
    load_kyiv_supplemental_catalog,
    matching_external_cities,
    parse_external_gtfs_url_args,
    source_classification,
    validate_kyiv_gtfs_archive,
)
from dynamic_resource_resolver import DynamicResourceError, resolve_gtfs_resource
from gtfs_source_cache import (
    DEFAULT_CACHE_ROOT,
    ArtifactResult,
    GTFSArtifactCache,
    GTFSArchiveError,
    validate_gtfs_archive,
)
from ireland_artifact_snapshot import (
    capture_ireland_archive_snapshot,
    capture_ireland_snapshot,
)
from gtfs_early_validation import UnusableGTFS, make_validator, validation_enabled
from gtfs_failure_report import atomic_json, record_source_failure
from kyiv_open_data import KyivResourceCache
from release_integrity import SKIPPED_UNAVAILABLE
from raw_snapshot import load_raw_snapshot_manifest, validate_raw_snapshot_entry


KYIV_SOURCE_ID = "kyiv"
GTFS_PRIMARY_KEYS = {
    "agency.txt": ("agency_id",),
    "routes.txt": ("route_id",),
    "stops.txt": ("stop_id",),
    "trips.txt": ("trip_id",),
    "stop_times.txt": ("trip_id", "stop_sequence"),
    "calendar.txt": ("service_id",),
    "calendar_dates.txt": ("service_id", "date"),
    "shapes.txt": ("shape_id", "shape_pt_sequence"),
    "frequencies.txt": ("trip_id", "start_time"),
    "fare_attributes.txt": ("fare_id",),
    "transfers.txt": ("from_stop_id", "to_stop_id", "from_route_id", "to_route_id", "from_trip_id", "to_trip_id"),
    "feed_info.txt": ("_single_record_",),
}
REQUIRED_BUNDLE_TABLES = frozenset(
    {"agency.txt", "routes.txt", "stops.txt", "trips.txt", "stop_times.txt"}
)


class ExpiredSourceCalendarRefreshError(ValueError):
    """An expired feed could not be refreshed; the valid artifact remains usable."""

    def __init__(
        self,
        *,
        source_id: str,
        artifact: ArtifactResult,
        service_through: date,
        checked_on: date,
        reason: str,
    ) -> None:
        self.source_id = source_id
        self.artifact = artifact
        self.service_through = service_through
        self.checked_on = checked_on
        self.reason = reason
        super().__init__(
            f"source={source_id} calendar expired on {service_through}; "
            f"preserving the valid archive: {reason}"
        )

    def manifest_entry(self) -> dict[str, str]:
        return {
            "status": "warning",
            "calendarStatus": "expired",
            "serviceThrough": self.service_through.isoformat(),
            "checkedOn": self.checked_on.isoformat(),
            "reason": self.reason,
        }


def gtfs_calendar_horizon(path: Path) -> date | None:
    """Return the last service date represented by a GTFS archive."""
    horizons: list[date] = []
    with zipfile.ZipFile(path) as archive:
        members = {Path(name).name: name for name in archive.namelist() if not name.endswith("/")}
        calendar_name = members.get("calendar.txt")
        if calendar_name:
            with archive.open(calendar_name) as raw, io.TextIOWrapper(raw, encoding="utf-8-sig", newline="") as text:
                reader = csv.DictReader(text)
                for row in reader:
                    if not any(str(row.get(day, "0")).strip() == "1" for day in (
                        "monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday",
                    )):
                        continue
                    value = str(row.get("end_date", "")).strip()
                    if re.fullmatch(r"\d{8}", value):
                        horizons.append(datetime.strptime(value, "%Y%m%d").date())
        dates_name = members.get("calendar_dates.txt")
        if dates_name:
            with archive.open(dates_name) as raw, io.TextIOWrapper(raw, encoding="utf-8-sig", newline="") as text:
                for row in csv.DictReader(text):
                    value = str(row.get("date", "")).strip()
                    if str(row.get("exception_type", "")).strip() == "1" and re.fullmatch(r"\d{8}", value):
                        horizons.append(datetime.strptime(value, "%Y%m%d").date())
    return max(horizons) if horizons else None


def merge_gtfs_feed_bundle(feed_paths: list[Path], output_path: Path) -> None:
    """Merge same-schema GTFS feeds, deduplicating identical primary keys."""
    if len(feed_paths) < 2:
        raise ValueError("GTFS feed bundle requires at least two component feeds")
    output_path.parent.mkdir(parents=True, exist_ok=True)
    temporary = output_path.with_name(f".{output_path.name}.tmp")
    try:
        with zipfile.ZipFile(temporary, "w", compression=zipfile.ZIP_DEFLATED, allowZip64=True) as output:
            with zipfile.ZipFile(feed_paths[0]) as first:
                member_names = sorted(
                    {Path(name).name for name in first.namelist() if name.lower().endswith(".txt")}
                )
            if not REQUIRED_BUNDLE_TABLES <= set(member_names):
                raise ValueError("GTFS bundle component is missing required tables")
            for component in feed_paths:
                with zipfile.ZipFile(component) as archive:
                    names = [Path(name).name for name in archive.namelist() if name.lower().endswith(".txt")]
                    if len(names) != len(set(names)):
                        raise ValueError(f"GTFS bundle component has duplicate table basenames: {component.name}")
                    if not REQUIRED_BUNDLE_TABLES <= set(names):
                        raise ValueError(f"GTFS bundle component is missing required tables: {component.name}")

            for table in member_names:
                headers: list[str] = []
                table_members: list[tuple[Path, str]] = []
                for component in feed_paths:
                    with zipfile.ZipFile(component) as archive:
                        match = next((name for name in archive.namelist()
                                      if not name.endswith("/") and Path(name).name == table), None)
                        if match is None:
                            continue
                        table_members.append((component, match))
                        with archive.open(match) as raw, io.TextIOWrapper(raw, encoding="utf-8-sig", newline="") as text:
                            reader = csv.reader(text)
                            row_headers = next(reader, None)
                        if not row_headers or len(row_headers) != len(set(row_headers)):
                            raise ValueError(f"GTFS bundle table has invalid headers: {component.name}/{table}")
                        for field in row_headers:
                            if field not in headers:
                                headers.append(field)
                if not headers:
                    continue
                key_fields = GTFS_PRIMARY_KEYS.get(table, ())
                if key_fields and key_fields != ("_single_record_",) and not set(key_fields) <= set(headers):
                    raise ValueError(f"GTFS bundle table lacks primary-key columns: {table}")
                seen: dict[tuple[str, ...], str] = {}
                with output.open(table, "w") as binary:
                    text_output = io.TextIOWrapper(binary, encoding="utf-8", newline="")
                    writer = csv.writer(text_output, lineterminator="\n")
                    writer.writerow(headers)
                    try:
                        for component, member in table_members:
                            with zipfile.ZipFile(component) as archive, archive.open(member) as raw, io.TextIOWrapper(raw, encoding="utf-8-sig", newline="") as text:
                                reader = csv.DictReader(text)
                                for row in reader:
                                    values = tuple(str(row.get(field, "") or "") for field in headers)
                                    if key_fields == ("_single_record_",):
                                        key = ("feed-info",)
                                    elif key_fields and all(str(row.get(field, "") or "") for field in key_fields):
                                        key = tuple(str(row.get(field, "") or "") for field in key_fields)
                                    else:
                                        key = values
                                    digest = hashlib.sha256("\0".join(values).encode("utf-8")).hexdigest()
                                    previous = seen.get(key)
                                    if previous is not None:
                                        if previous != digest:
                                            raise ValueError(f"GTFS bundle has conflicting duplicate key in {table}: {key}")
                                        continue
                                    seen[key] = digest
                                    writer.writerow(values)
                        text_output.flush()
                    finally:
                        text_output.detach()
        validate_gtfs_archive(temporary)
        os.replace(temporary, output_path)
    finally:
        temporary.unlink(missing_ok=True)


def source_calendar_local_date(timezone_name: str) -> date:
    return datetime.now(ZoneInfo(timezone_name)).date()


def resolve_ckan_calendar_source(cache, source, catalog_url, timezone_name, validator):
    source_id = str(source["id"])
    timestamp = int(os.environ.get("HALTEWECKER_GTFS_VALIDATION_STARTED", str(int(time.time()))))
    start = datetime.fromtimestamp(timestamp, ZoneInfo(timezone_name)).date()
    days = int(os.environ.get("HALTEWECKER_STATIC_WINDOW_DAYS", "15"))
    if not 1 <= days <= 31:
        raise ValueError("invalid CKAN GTFS calendar window length")
    through = start + timedelta(days=days - 1)
    if os.environ.get("HALTEWECKER_UPSTREAM_VERIFICATION") == "1":
        start = date.fromisoformat(os.environ["HALTEWECKER_UPSTREAM_VALID_FROM"])
        through = date.fromisoformat(os.environ["HALTEWECKER_UPSTREAM_VALID_THROUGH"])
        if not 0 <= (through - start).days < 31:
            raise ValueError("invalid upstream verification window")

    def check_archive(path):
        try:
            evidence = calendar_window_evidence([path], start, through)
        except AustrianCalendarCoverageError as error:
            raise UnusableGTFS(f"CKAN archive does not cover {start} through {through}") from error
        if validator is not None:
            verified = validator(path)
            if not isinstance(verified, dict) or set(verified.get("coverageDates", ())) != set(evidence["coverageDates"]):
                raise UnusableGTFS(f"CKAN archive lacks verified GTFS coverage for {start} through {through}")
        return {key: evidence[key] for key in ("requiredWindow", "coverageStatus", "coverageDates")}

    if source["dynamicResource"].get("calendarBundle"):
        from gzm_calendar_bundle import resolve_bundle
        return resolve_bundle(cache, source, catalog_url, start, through, check_archive)

    selected = None

    def accept(resource):
        nonlocal selected
        if urlsplit(resource.url).hostname != urlsplit(catalog_url).hostname:
            return False
        try:
            selected = cache.resolve(
                source_id, resource.url, state_url=catalog_url,
                source_version={"dynamicVersion": resource.version},
                allow_stale=False, metadata_probe=False, force_download=True,
                validator=check_archive,
            )
        except (UnusableGTFS, GTFSArchiveError, zipfile.BadZipFile, URLError,
                HTTPException, TimeoutError, ConnectionError) as error:
            print(f"[GTFSCache] source={source_id} stage=calendar-selection "
                  f"resource={resource.metadata['resourceID']} status=rejected "
                  f"reason={safe_error_reason(error)}", flush=True)
            return False
        print(f"[GTFSCache] source={source_id} stage=calendar-selection "
              f"resource={resource.metadata['resourceID']} status={selected.status} "
              f"valid_from={start} valid_through={through}", flush=True)
        return True

    try:
        resolve_gtfs_resource(source, accept=accept)
    except DynamicResourceError as error:
        if not source.get("allowStale", True):
            raise UnusableGTFS(str(error)) from error
        try:
            return cache.last_known_good(source_id, validator=check_archive, reason=str(error))
        except UnusableGTFS as stale_error:
            raise UnusableGTFS(f"{error}; no verified cached archive covers {start} through {through}") from stale_error
    if selected is None:
        raise UnusableGTFS(f"No validated CKAN archive for {source_id}")
    return selected


def _public_source_url(url: str) -> str:
    parsed = urlsplit(url)
    return f"{parsed.scheme}://{parsed.netloc}{parsed.path}"


def ensure_current_source_calendar(
    cache: GTFSArtifactCache,
    result: ArtifactResult,
    *,
    source_id: str,
    url: str,
    timezone_name: str,
    allow_stale: bool,
    headers: dict[str, str] | None = None,
    state_url: str | None = None,
    metadata_probe: bool = True,
    retry_attempts: int = 1,
    validator=None,
) -> ArtifactResult:
    """Force an unconditional refresh when cached service dates have expired."""
    if result.path.is_dir():
        return result
    today = source_calendar_local_date(timezone_name)
    horizon = gtfs_calendar_horizon(result.path)
    if horizon is None:
        return result
    if horizon >= today:
        return result
    if result.status in {"updated", "snapshot", "local"}:
        raise ExpiredSourceCalendarRefreshError(
            source_id=source_id,
            artifact=result,
            service_through=horizon,
            checked_on=today,
            reason=(
                "upstream supplied an expired calendar; "
                f"configured upstream={_public_source_url(url) if url else result.path}"
            ),
        )
    if not url:
        raise ExpiredSourceCalendarRefreshError(
            source_id=source_id,
            artifact=result,
            service_through=horizon,
            checked_on=today,
            reason=f"no refresh URL is configured; local artifact={result.path}",
        )
    try:
        refreshed = resolve_one(
            cache, source_id, url, allow_stale=False, headers=headers,
            state_url=state_url, metadata_probe=metadata_probe,
            retry_attempts=retry_attempts, validator=validator,
            force_download=True,
        )
    except Exception as error:
        raise ExpiredSourceCalendarRefreshError(
            source_id=source_id,
            artifact=result,
            service_through=horizon,
            checked_on=today,
            reason=(
                f"fresh download failed from {_public_source_url(url)}: "
                f"{type(error).__name__}: {safe_error_reason(error)}"
            ),
        ) from error
    refreshed_horizon = gtfs_calendar_horizon(refreshed.path)
    if refreshed_horizon is None or refreshed_horizon < today:
        horizon_text = refreshed_horizon.isoformat() if refreshed_horizon else "no active service dates"
        raise ExpiredSourceCalendarRefreshError(
            source_id=source_id,
            artifact=refreshed,
            service_through=refreshed_horizon or horizon,
            checked_on=today,
            reason=(
                f"upstream {_public_source_url(url)} still serves an expired GTFS calendar "
                f"through {horizon_text} (today={today})"
            ),
        )
    return refreshed


def ensure_source_calendar_for_candidate(
    cache: GTFSArtifactCache,
    result: ArtifactResult,
    *,
    source_id: str,
    url: str,
    timezone_name: str,
    allow_stale: bool,
    **kwargs,
) -> tuple[ArtifactResult, dict[str, str] | None]:
    """Keep valid source data when its calendar is expired or has no active dates."""
    if validation_enabled():
        # The pre-activation validator has already witnessed usable service.
        return result, None
    if not result.path.is_dir():
        horizon = gtfs_calendar_horizon(result.path)
        today = source_calendar_local_date(timezone_name)
        if horizon is None:
            refresh_status = {
                "status": "warning",
                "calendarStatus": "no-active-service",
                "serviceThrough": "",
                "checkedOn": today.isoformat(),
                "reason": "GTFS archive contains no active service dates",
            }
            print(
                f"[GTFSCache] source={source_id} stage=calendar status=warning "
                "calendar=no-active-service"
            )
            return result, refresh_status
    try:
        return (
            ensure_current_source_calendar(
                cache,
                result,
                source_id=source_id,
                url=url,
                timezone_name=timezone_name,
                allow_stale=allow_stale,
                **kwargs,
            ),
            None,
        )
    except ExpiredSourceCalendarRefreshError as error:
        print(
            f"[GTFSCache] source={source_id} stage=calendar status=warning "
            f"serviceThrough={error.service_through.isoformat()} refresh=failed "
            f"reason={error.reason}"
        )
        return error.artifact, error.manifest_entry()


def _with_source_refresh_status(
    payload: dict[str, object],
    refresh_status: dict[str, str] | None,
) -> dict[str, object]:
    if refresh_status is not None:
        payload["sourceRefresh"] = refresh_status
    return payload


def _kyiv_stale_cache_seed(
    cache_root: Path,
) -> tuple[Path | None, dict[str, object] | None]:
    """Return a validated legacy-root Kyiv seed when the canonical cache is empty."""
    canonical_dir = cache_root / KYIV_SOURCE_ID
    canonical_current = canonical_dir / "current.zip"
    canonical_state = canonical_dir / "state.json"
    if canonical_current.exists() or canonical_state.exists():
        return None, None

    fallback_root = Path(
        os.environ.get("HALTEWECKER_KYIV_STALE_CACHE_ROOT", str(DEFAULT_CACHE_ROOT))
    )
    if fallback_root.resolve() == cache_root.resolve():
        return None, None

    fallback_dir = fallback_root / KYIV_SOURCE_ID
    seed_path = fallback_dir / "current.zip"
    state_path = fallback_dir / "state.json"
    if not seed_path.exists() and not state_path.exists():
        return None, None
    if not seed_path.is_file() or not state_path.is_file():
        raise ValueError("Kyiv stale cache is incomplete")

    try:
        state = json.loads(state_path.read_text(encoding="utf-8"))
    except (OSError, ValueError, TypeError) as error:
        raise ValueError("Kyiv stale cache manifest is unreadable") from error
    if not isinstance(state, dict):
        raise ValueError("Kyiv stale cache manifest is invalid")

    digest, size = artifact_provenance(seed_path)
    if (
        state.get("sourceID") != KYIV_SOURCE_ID
        or state.get("artifact") != "current.zip"
        or state.get("validated") is not True
        or state.get("sha256") != digest
        or state.get("size") != size
    ):
        raise ValueError("Kyiv stale cache provenance mismatch")
    validate_kyiv_gtfs_archive(seed_path)
    return seed_path, state


def safe_error_reason(error: BaseException) -> str:
    code = getattr(error, "code", None)
    if isinstance(code, int):
        return f"HTTP {code}"
    if isinstance(error, TimeoutError):
        return "timeout"
    return type(error).__name__


def artifact_payload(
    result: ArtifactResult,
    *,
    release_root: Path | None = None,
) -> dict[str, object]:
    snapshot = None
    if result.source_id == "ireland" and result.path.is_dir():
        if release_root is None:
            raise ValueError(
                "Ireland local directory requires a release-local snapshot root"
            )
        snapshot = capture_ireland_snapshot(result.path, release_root)
        result_path = snapshot.path
        digest = snapshot.sha256
        size = snapshot.size
    elif result.source_id == "ireland" and result.path.is_file():
        if release_root is None:
            raise ValueError(
                "Ireland GTFS archive requires a release-local snapshot root"
            )
        snapshot = capture_ireland_archive_snapshot(result.path, release_root)
        result_path = snapshot.path
        digest = snapshot.sha256
        size = snapshot.size
    else:
        result_path = result.path
        digest = None
        size = None
    state = result.state or {}
    if digest is None:
        digest = state.get("sha256")
        size = state.get("size")
    if result_path.is_dir() or not isinstance(digest, str) or not digest:
        digest, size = artifact_provenance(result_path)
    if not isinstance(digest, str) or not digest:
        raise ValueError(
            f"GTFS artifact {result.source_id} has no validated SHA-256 provenance."
        )
    if not isinstance(size, int) or size <= 0:
        raise ValueError(
            f"GTFS artifact {result.source_id} has no validated size provenance."
        )
    published_path = (
        result_path
        if result.source_id == "ireland"
        else immutable_file_path(result_path, digest)
    )
    payload = {
        "path": str(published_path),
        "status": result.status,
        "sha256": digest,
        "size": size,
        "validation": "passed" if state.get("validated") is True else "unknown",
        "fileIdentity": state.get("fileIdentity"),
        "earlyValidation": state.get("earlyValidation"),
    }
    return payload


def resolve_one(
    cache: GTFSArtifactCache,
    source_id: str,
    url: str,
    *,
    allow_stale: bool,
    headers: dict[str, str] | None = None,
    source_version: dict[str, object] | None = None,
    state_url: str | None = None,
    metadata_probe: bool = True,
    retry_attempts: int = 1,
    validator=None,
    force_download: bool = False,
    seed_path: Path | None = None,
    seed_state: dict[str, object] | None = None,
) -> ArtifactResult:
    started = time.monotonic()
    try:
        result = cache.resolve(
            source_id,
            url,
            headers=headers,
            source_version=source_version,
            allow_stale=allow_stale,
            state_url=state_url,
            metadata_probe=metadata_probe,
            retry_attempts=retry_attempts,
            validator=validator,
            force_download=force_download,
            seed_path=seed_path,
            seed_state=seed_state,
        )
    except Exception as error:
        duration = time.monotonic() - started
        print(
            f"[GTFSCache] source={source_id} stage=resolve "
            f"status=failed duration={duration:.2f}s reason={safe_error_reason(error)}"
        )
        print(
            f"[GTFSCache] source={source_id} stage=download "
            f"status=failed duration={duration:.2f}s"
        )
        raise
    duration = time.monotonic() - started
    print(
        f"[GTFSCache] source={source_id} stage=resolve "
        f"status={result.status} duration={duration:.2f}s"
        + (f" reason={result.reason}" if result.reason else "")
    )
    if source_id == KYIV_SOURCE_ID and result.status == "preserved-stale":
        downloaded_at = (result.state or {}).get("downloadedAt")
        cache_age = "unknown"
        if isinstance(downloaded_at, str):
            try:
                downloaded = datetime.fromisoformat(downloaded_at.replace("Z", "+00:00"))
                cache_age = f"{max(0, int((datetime.now(timezone.utc) - downloaded).total_seconds()))}s"
            except ValueError:
                pass
        print(
            f"[GTFSCache] provider=kyiv upstream_status=unavailable "
            f"source=cached stale=true cache_age={cache_age} "
            "status=PASS_WITH_STALE_CACHE"
        )
    download_status = "skipped" if result.status == "unchanged" else result.status
    print(
        f"[GTFSCache] source={source_id} stage=download "
        f"status={download_status} duration={duration:.2f}s"
    )
    return result


def attach_transformed_cache_evidence(
    cache: GTFSArtifactCache,
    artifacts: dict[str, object],
) -> None:
    """Compute cache-key evidence once while the validated input archive is open to the build."""
    try:
        from .external_build_cache import TRANSFORMED_CACHE_PROVIDER_IDS
        from .external_gtfs import _semantic_fingerprint_temporary_budget
    except ImportError:
        from external_build_cache import TRANSFORMED_CACHE_PROVIDER_IDS
        from external_gtfs import _semantic_fingerprint_temporary_budget

    configured = os.environ.get("HALTEWECKER_EXTERNAL_BUILD_CACHE_PROVIDERS", "")
    provider_ids = tuple(item.strip() for item in configured.split(",") if item.strip())
    if not provider_ids:
        return
    if len(provider_ids) != len(set(provider_ids)) or set(provider_ids) - TRANSFORMED_CACHE_PROVIDER_IDS:
        raise ValueError("transformed cache allowlist contains duplicate or unsupported providers")
    if not validation_enabled():
        return

    external = artifacts.get("external")
    if not isinstance(external, dict):
        return
    for provider_id in provider_ids:
        entry = external.get(provider_id)
        if not isinstance(entry, dict):
            continue
        raw_path_value = entry.get("path")
        raw_sha = entry.get("sha256")
        raw_size = entry.get("size")
        if (
            not isinstance(raw_path_value, str)
            or not isinstance(raw_sha, str)
            or len(raw_sha) != 64
            or type(raw_size) is not int
            or raw_size <= 0
        ):
            print(
                f"[GTFSCache] source={provider_id} stage=semantic-fingerprint "
                "status=unavailable reason=raw-provenance-missing",
                flush=True,
            )
            continue
        path = Path(raw_path_value)
        if not path.is_file() or not zipfile.is_zipfile(path) or path.stat().st_size != raw_size:
            print(
                f"[GTFSCache] source={provider_id} stage=semantic-fingerprint "
                "status=unavailable reason=validated-archive-unavailable",
                flush=True,
            )
            continue
        started = time.monotonic()
        try:
            fingerprints, evidence_status = cache.semantic_fingerprints(
                provider_id,
                path,
                raw_sha256=raw_sha,
                archive_size=raw_size,
                maximum_temporary_bytes=_semantic_fingerprint_temporary_budget(),
            )
        except Exception as error:
            print(
                f"[GTFSCache] source={provider_id} stage=semantic-fingerprint "
                f"status=unavailable reason={type(error).__name__} "
                f"duration={time.monotonic() - started:.2f}s",
                flush=True,
            )
            continue
        status = str(fingerprints.get("status", "unverified"))
        if status == "verified" and fingerprints.get("unsupportedDependencies") == []:
            entry["semanticFingerprints"] = dict(fingerprints) | {"rawZipSHA256": raw_sha}
            entry["semanticEvidenceStatus"] = evidence_status
        print(
            f"[GTFSCache] source={provider_id} stage=semantic-fingerprint "
            f"status={evidence_status if status == 'verified' else 'unverified'} "
            f"evidence={status} duration={time.monotonic() - started:.2f}s",
            flush=True,
        )


def validate_local_gtfs_path(source_id: str, path: Path) -> str:
    if not path.exists():
        raise ValueError(
            f"Local external GTFS source {source_id} is missing: {path}"
        )
    if path.is_file():
        if path.stat().st_size == 0:
            raise ValueError(
                f"Local external GTFS source {source_id} is empty: {path}"
            )
        try:
            with zipfile.ZipFile(path) as archive:
                corrupt_member = archive.testzip()
        except (OSError, RuntimeError, zipfile.BadZipFile) as error:
            raise ValueError(
                f"Local external GTFS source {source_id} is invalid: {path}"
            ) from error
        if corrupt_member:
            raise ValueError(
                f"Local external GTFS source {source_id} is corrupt: {path}"
            )
        return "file"
    if path.is_dir():
        return "directory"
    raise ValueError(
        f"Local external GTFS source {source_id} is not a file or directory: {path}"
    )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--cache-root", default=os.environ.get("GTFS_CACHE_ROOT", str(DEFAULT_CACHE_ROOT)))
    parser.add_argument("--gtfs-url", required=True)
    parser.add_argument("--swiss-gtfs-url", required=True)
    parser.add_argument("--nl-gtfs-url", default="")
    parser.add_argument("--austrian-gtfs-url", default="")
    parser.add_argument("--external-sources", default="config/external-gtfs-sources.json")
    parser.add_argument("--external-gtfs-url", action="append", default=[])
    parser.add_argument("--output", required=True)
    parser.add_argument(
        "--release-root",
        type=Path,
        help="Release directory used for the Ireland local-source snapshot.",
    )
    parser.add_argument(
        "--raw-snapshot-manifest",
        type=Path,
        help="Use immutable pinned raw inputs for the listed external providers.",
    )
    parser.add_argument(
        "--isolate-provider-failures",
        action="store_true",
        help="Preserve the active provider data when an incremental input cannot be verified.",
    )
    args = parser.parse_args()
    if args.isolate_provider_failures and (
        not validation_enabled()
        or os.environ.get("HALTEWECKER_INCREMENTAL_INPUT_ISOLATION") != "1"
    ):
        raise ValueError("provider failure isolation is restricted to incremental preflight")

    cache = GTFSArtifactCache(args.cache_root)
    result: dict[str, object] = {"sources": {}, "external": {}, "nlFailure": None}

    primary_sources = [
        ("germany", args.gtfs_url, "Europe/Berlin"),
        ("swiss", args.swiss_gtfs_url, "Europe/Zurich"),
    ]
    if args.austrian_gtfs_url.strip():
        primary_sources.append(("austria", args.austrian_gtfs_url, "Europe/Vienna"))
    for source_id, url, timezone_name in primary_sources:
        allow_stale = True
        validator = make_validator(source_id, timezone_name=timezone_name) if validation_enabled() else None
        try:
            artifact = resolve_one(cache, source_id, url, allow_stale=allow_stale, validator=validator)
            artifact, refresh_status = ensure_source_calendar_for_candidate(
                cache, artifact, source_id=source_id, url=url,
                timezone_name=timezone_name,
                allow_stale=allow_stale,
            )
            result["sources"][source_id] = _with_source_refresh_status(
                artifact_payload(artifact), refresh_status
            )
        except (
            ValueError, OSError, URLError, HTTPException, TimeoutError,
            ConnectionError, zipfile.BadZipFile,
        ) as error:
            if not args.isolate_provider_failures:
                raise
            result["sources"][source_id] = {
                "status": SKIPPED_UNAVAILABLE,
                "classification": "preserved",
                "reason": f"incremental-provider-failure:{type(error).__name__}",
            }
            print(
                f"[GTFSCache] source={source_id} stage=resolve "
                f"status=PRESERVED_STALE reason={type(error).__name__}",
                flush=True,
            )

    if args.nl_gtfs_url.strip():
        try:
            artifact = resolve_one(cache, "netherlands", args.nl_gtfs_url, allow_stale=True,
                                   validator=make_validator("netherlands", timezone_name="Europe/Amsterdam") if validation_enabled() else None)
            artifact, refresh_status = ensure_source_calendar_for_candidate(
                cache, artifact, source_id="netherlands", url=args.nl_gtfs_url,
                timezone_name="Europe/Amsterdam", allow_stale=True,
            )
            result["sources"]["netherlands"] = _with_source_refresh_status(
                artifact_payload(artifact), refresh_status
            )
        except (
            ValueError, OSError, URLError, HTTPException, TimeoutError,
            ConnectionError, zipfile.BadZipFile,
        ) as error:
            if not args.isolate_provider_failures:
                raise
            result["sources"]["netherlands"] = {
                "status": SKIPPED_UNAVAILABLE,
                "classification": "preserved",
                "reason": f"incremental-provider-failure:{type(error).__name__}",
            }
            print(
                f"[GTFSCache] source=netherlands stage=resolve "
                f"status=PRESERVED_STALE reason={type(error).__name__}",
                flush=True,
            )

    external_urls = parse_external_gtfs_url_args(args.external_gtfs_url)
    raw_snapshot = (
        load_raw_snapshot_manifest(args.raw_snapshot_manifest)
        if args.raw_snapshot_manifest is not None
        else {}
    )
    def prepare_external_source(source):
        source_id = str(source["id"])
        classification = source_classification(source)
        timezone_name = str(source.get("timezone") or "Europe/Berlin")
        resilience_policy = external_gtfs_resilience_policy(source)
        extra = (validate_kyiv_gtfs_archive if resilience_policy is not None
                 and bool(resilience_policy["requireDataRows"]) else None)
        validator = extra
        if validation_enabled():
            validator = make_validator(
                source_id, timezone_name=timezone_name,
                cities=load_external_cities(source, Path(args.external_sources).resolve().parent.parent),
                find_cities=partial(matching_external_cities, exclusive=bool(source.get("exclusiveCityPartition"))),
                agency_id=str(source.get("agencyID") or "").strip(), extra=extra,
                **({"days": int(os.environ.get("HALTEWECKER_STATIC_WINDOW_DAYS", "15")),
                    "require_complete": True,
                    "source_scope": source if source.get("routeTypes") is not None else None}
                   if source.get("validateStaticWindow") is True else {}),
            )
        supplemental = source.get("supplementalStopCatalog")
        if validation_enabled() and supplemental is not None:
            if source_id != KYIV_SOURCE_ID or not args.release_root:
                raise ValueError(f"No early catalog validation contract for {source_id}")
            resource_root = os.environ.get("KYIV_OPEN_DATA_CACHE_ROOT")
            if not resource_root:
                raise ValueError("Kyiv supplemental catalog cache root is unset")
            try:
                payload = load_kyiv_supplemental_catalog(supplemental, cache=KyivResourceCache(Path(resource_root)))
            except Exception as error:
                catalog_source_id = supplemental.get("sourceID", f"{source_id}:supplemental-stop-catalog")
                record_source_failure(
                    catalog_source_id, reason=safe_error_reason(error),
                    fallback="unavailable",
                )
                raise
            catalog_path = args.release_root / str(
                supplemental.get("inputFile", "kyiv-supplemental-stop-catalog.json")
            )
            # This input is not a report and has its own normal resource size.
            temporary = catalog_path.with_suffix(".tmp")
            try:
                temporary.write_text(json.dumps(payload, ensure_ascii=False))
                os.replace(temporary, catalog_path)
            finally:
                temporary.unlink(missing_ok=True)
        if source_id in raw_snapshot:
            pinned_path, _ = validate_raw_snapshot_entry(
                source_id,
                raw_snapshot[source_id],
            )
            if validation_enabled():
                validator(pinned_path)
            if not validation_enabled() and source.get("buildDepartures") is True and pinned_path.is_file():
                horizon = gtfs_calendar_horizon(pinned_path)
                timezone_name = str(source.get("timezone") or "Europe/Berlin")
                today = source_calendar_local_date(timezone_name)
                if horizon is None:
                    refresh_status = {
                        "status": "warning",
                        "calendarStatus": "no-active-service",
                        "serviceThrough": "",
                        "checkedOn": today.isoformat(),
                        "reason": "pinned GTFS archive contains no active service dates",
                    }
                    print(
                        f"[GTFSCache] source={source_id} stage=calendar status=warning "
                        "calendar=no-active-service source=pinned-snapshot"
                    )
                elif horizon < today:
                    refresh_status = {
                        "status": "warning",
                        "calendarStatus": "expired",
                        "serviceThrough": horizon.isoformat(),
                        "checkedOn": today.isoformat(),
                        "reason": "immutable raw snapshot cannot be refreshed",
                    }
                    print(
                        f"[GTFSCache] source={source_id} stage=calendar "
                        f"status=warning serviceThrough={horizon.isoformat()} "
                        "reason=immutable-raw-snapshot"
                    )
                else:
                    refresh_status = None
            else:
                refresh_status = None
            result["external"][source_id] = _with_source_refresh_status(
                artifact_payload(
                    ArtifactResult(
                        source_id,
                        pinned_path,
                        "snapshot",
                        "immutable raw snapshot",
                    )
                ),
                refresh_status,
            )
            print(
                f"[GTFSCache] source={source_id} stage=resolve "
                f"status=pinned-snapshot path={pinned_path}"
            )
            return
        local_path = str(source.get("localPath") or "").strip()
        configured_url = configured_external_url(source)
        dynamic_configuration = source.get("dynamicResource")
        if not configured_url and isinstance(dynamic_configuration, dict):
            configured_url = str(dynamic_configuration.get("metadataURL") or "").strip()
        url = external_urls.get(source_id, configured_url)
        feed_bundle = source.get("feedBundle") if source_id not in external_urls else None
        if isinstance(feed_bundle, list):
            if len(feed_bundle) < 2 or not args.release_root:
                raise ValueError(f"Required GTFS feed bundle {source_id} is incomplete or has no release root.")
            component_results: list[ArtifactResult] = []
            component_payloads: list[dict[str, object]] = []
            timezone_name = str(source.get("timezone") or "Europe/Berlin")
            for component in feed_bundle:
                if not isinstance(component, dict):
                    raise ValueError(f"Invalid GTFS feed bundle entry for {source_id}.")
                component_id = str(component.get("id") or "").strip()
                component_url = str(component.get("url") or "").strip()
                if not component_id or not component_url:
                    raise ValueError(f"GTFS feed bundle {source_id} has a component without ID or URL.")
                cache_id = f"{source_id}-{component_id}"
                artifact = resolve_one(
                    cache, cache_id, component_url, allow_stale=True,
                    validator=make_validator(cache_id, timezone_name=timezone_name) if validation_enabled() else None,
                )
                artifact, refresh_status = ensure_source_calendar_for_candidate(
                    cache, artifact, source_id=cache_id, url=component_url,
                    timezone_name=timezone_name, allow_stale=True,
                )
                component_results.append(artifact)
                component_payload = _with_source_refresh_status(
                    artifact_payload(artifact), refresh_status
                )
                component_payloads.append(
                    component_payload
                    | {"componentID": component_id, "sourceURL": _public_source_url(component_url),
                       "serviceThrough": (gtfs_calendar_horizon(artifact.path).isoformat()
                                          if gtfs_calendar_horizon(artifact.path) else None)}
                )
            bundle_path = args.release_root / "source-bundles" / f"{source_id}.zip"
            try:
                merge_gtfs_feed_bundle([item.path for item in component_results], bundle_path)
            except ValueError as error:
                if not validation_enabled():
                    raise
                raise UnusableGTFS("GTFS bundle has inconsistent component tables") from error
            if validation_enabled():
                validator(bundle_path)
            status = "preserved-stale" if any(item.status == "preserved-stale" for item in component_results) else "updated"
            bundle = artifact_payload(ArtifactResult(source_id, bundle_path, status, "merged official GTFS feeds"))
            bundle["componentSources"] = component_payloads
            calendar_warnings = [
                {"componentID": item["componentID"], **item["sourceRefresh"]}
                for item in component_payloads
                if isinstance(item.get("sourceRefresh"), dict)
            ]
            if calendar_warnings:
                bundle["sourceRefresh"] = {
                    "status": "warning",
                    "calendarStatus": "expired",
                    "reason": json.dumps(calendar_warnings, ensure_ascii=False, sort_keys=True),
                }
            result["external"][source_id] = bundle
            print(
                f"[GTFSCache] source={source_id} stage=feed-bundle status=updated "
                f"components={len(component_results)}"
            )
            return
        if local_path and source_id not in external_urls and not url:
            path = Path(local_path)
            try:
                local_kind = validate_local_gtfs_path(source_id, path)
            except ValueError:
                if not validation_enabled() or classification != "optional":
                    raise
                artifact = cache.last_known_good(
                    source_id, validator=validator, reason="local GTFS unavailable or invalid",
                )
                result["external"][source_id] = artifact_payload(artifact, release_root=args.release_root)
                return
            refresh_status = None
            if not validation_enabled() and source.get("buildDepartures") is True and local_kind == "file":
                horizon = gtfs_calendar_horizon(path)
                today = source_calendar_local_date(str(source.get("timezone") or "Europe/Berlin"))
                if horizon is None:
                    refresh_status = {
                        "status": "warning",
                        "calendarStatus": "no-active-service",
                        "serviceThrough": "",
                        "checkedOn": today.isoformat(),
                        "reason": f"local GTFS archive contains no active service dates: {path}",
                    }
                    print(
                        f"[GTFSCache] source={source_id} stage=calendar status=warning "
                        "calendar=no-active-service source=local"
                    )
                elif horizon < today:
                    refresh_status = {
                        "status": "warning",
                        "calendarStatus": "expired",
                        "serviceThrough": horizon.isoformat(),
                        "checkedOn": today.isoformat(),
                        "reason": f"no refresh URL is configured; local artifact={path}",
                    }
                    print(
                        f"[GTFSCache] source={source_id} stage=calendar "
                        f"status=warning serviceThrough={horizon.isoformat()} "
                        "reason=no-refresh-url"
                    )
            if validation_enabled() and local_kind == "file":
                resolved = resolve_one(
                    cache, source_id, str(path), allow_stale=classification == "optional",
                    validator=validator,
                )
                payload = artifact_payload(resolved, release_root=args.release_root)
            else:
                payload = artifact_payload(
                    ArtifactResult(source_id, path, "local", f"local path ({local_kind})"),
                    release_root=args.release_root,
                )
                if validation_enabled():
                    try:
                        validator(Path(payload["path"]))
                    except UnusableGTFS:
                        if classification != "optional":
                            raise
                        resolved = cache.last_known_good(
                            source_id, validator=validator, reason="local GTFS directory is unusable",
                        )
                        payload = artifact_payload(resolved, release_root=args.release_root)
            result["external"][source_id] = _with_source_refresh_status(payload, refresh_status)
            print(
                f"[GTFSCache] source={source_id} stage=resolve "
                f"status=local path={local_kind}"
            )
            return
        if not url:
            reason = f"no URL or localPath configured for {source_id}"
            if classification == "required":
                raise ValueError(f"Required external GTFS source {source_id} has {reason}.")
            result["external"][source_id] = {
                "path": "",
                "status": "skipped",
                "classification": classification,
                "reason": reason,
            }
            print(
                f"[GTFSCache] source={source_id} stage=resolve status=skipped "
                f"classification={classification} reason={reason}"
            )
            return
        dynamic_resource = None
        if (source_id not in external_urls and isinstance(dynamic_configuration, dict)
                and dynamic_configuration.get("calendarWindowSelection") is True):
            calendar_validator = make_validator(
                source_id, timezone_name=timezone_name,
                days=int(os.environ.get("HALTEWECKER_STATIC_WINDOW_DAYS", "15")),
                cities=load_external_cities(source, Path(args.external_sources).resolve().parent.parent),
                find_cities=partial(matching_external_cities, exclusive=bool(source.get("exclusiveCityPartition"))),
                agency_id=str(source.get("agencyID") or "").strip(), extra=extra,
            )
            artifact = resolve_ckan_calendar_source(cache, source, url, timezone_name, calendar_validator)
            result["external"][source_id] = artifact_payload(artifact, release_root=args.release_root)
            return
        allow_stale = (bool(resilience_policy["allowStale"]) if resilience_policy is not None
                       else bool(source.get("allowStale", True)))
        if validation_enabled() and classification == "optional":
            allow_stale = True
        if source_id not in external_urls and isinstance(dynamic_configuration, dict):
            try:
                dynamic_resource = resolve_gtfs_resource(source)
            except DynamicResourceError as error:
                if not validation_enabled() or not allow_stale:
                    raise
                try:
                    artifact = cache.last_known_good(
                        source_id, validator=validator, reason=f"metadata unavailable ({safe_error_reason(error)})",
                    )
                except UnusableGTFS as cache_error:
                    raise UnusableGTFS("upstream metadata unavailable and no usable cached GTFS") from cache_error
                result["external"][source_id] = artifact_payload(artifact, release_root=args.release_root)
                print(f"[GTFSCache] source={source_id} stage=resolve status=preserved-stale reason=metadata unavailable")
                return
        request_url = dynamic_resource.url if dynamic_resource is not None else url
        try:
            request_url, headers = authenticated_external_request(
                source_id, request_url, environ=os.environ
            )
        except ValueError:
            if validation_enabled() and allow_stale:
                try:
                    artifact = cache.last_known_good(
                        source_id, validator=validator, reason="authentication unavailable",
                    )
                except UnusableGTFS as cache_error:
                    raise UnusableGTFS("upstream authentication unavailable and no usable cached GTFS") from cache_error
                result["external"][source_id] = artifact_payload(artifact, release_root=args.release_root)
                print(f"[GTFSCache] source={source_id} stage=resolve status=preserved-stale reason=authentication unavailable")
                return
            if classification == "required" or not bool(source.get("allowStale", True)):
                raise
            cached_path = Path(args.cache_root) / source_id / "current.zip"
            artifact = cache.resolve(
                source_id,
                str(cached_path),
                allow_stale=True,
                metadata_probe=False,
                validator=validator,
            )
            if source.get("buildDepartures") is True and artifact.path.is_file():
                artifact, refresh_status = ensure_source_calendar_for_candidate(
                    cache, artifact, source_id=source_id, url=url,
                    timezone_name=str(source.get("timezone") or "Europe/Berlin"),
                    allow_stale=True,
                )
            else:
                refresh_status = None
            print(
                f"[GTFSCache] source={source_id} stage=resolve "
                "status=preserved-stale reason=authentication unavailable"
            )
            result["external"][source_id] = _with_source_refresh_status(
                artifact_payload(
                    artifact,
                    release_root=args.release_root,
                ) | {"reason": "authentication unavailable"},
                refresh_status,
            )
            return
        preflight = str(source.get("preflight", "head"))
        seed_path = None
        seed_state = None
        if source_id == KYIV_SOURCE_ID:
            seed_path, seed_state = _kyiv_stale_cache_seed(Path(args.cache_root))
        artifact = resolve_one(
            cache,
            source_id,
            request_url,
            headers=headers,
            allow_stale=allow_stale,
            state_url=url,
            source_version=(
                {"dynamicVersion": dynamic_resource.version}
                if dynamic_resource is not None
                else None
            ),
            metadata_probe=(
                bool(resilience_policy["metadataProbe"])
                if resilience_policy is not None
                else preflight == "head"
            ),
            retry_attempts=(
                int(resilience_policy["retryAttempts"])
                if resilience_policy is not None
                else 1
            ),
            validator=validator,
            seed_path=seed_path,
            seed_state=seed_state,
        )
        if source.get("buildDepartures") is True:
            artifact, refresh_status = ensure_source_calendar_for_candidate(
                cache, artifact, source_id=source_id, url=request_url,
                timezone_name=str(source.get("timezone") or "Europe/Berlin"),
                allow_stale=(bool(resilience_policy["allowStale"])
                             if resilience_policy is not None
                             else bool(source.get("allowStale", True))),
                headers=headers, state_url=url,
                metadata_probe=(bool(resilience_policy["metadataProbe"])
                                if resilience_policy is not None
                                else preflight == "head"),
                retry_attempts=(int(resilience_policy["retryAttempts"])
                                if resilience_policy is not None else 1),
                validator=validator,
            )
        else:
            refresh_status = None
        result["external"][source_id] = _with_source_refresh_status(
            artifact_payload(
                artifact,
                release_root=args.release_root,
            ),
            refresh_status,
        )

    for source in load_external_gtfs_sources(Path(args.external_sources)):
        try:
            prepare_external_source(source)
        except (
            ValueError, OSError, URLError, HTTPException, TimeoutError,
            ConnectionError, zipfile.BadZipFile, UnicodeDecodeError,
        ) as error:
            classification = source_classification(source)
            if not validation_enabled() or (
                classification != "optional" and not args.isolate_provider_failures
            ):
                raise
            source_id = str(source["id"])
            preserved_required = classification == "required" and args.isolate_provider_failures
            reason = (
                f"incremental-provider-failure:{type(error).__name__}"
                if preserved_required
                else str(error) if isinstance(error, (UnusableGTFS, GTFSArchiveError))
                else safe_error_reason(error)
            )
            result["external"][source_id] = {
                "status": SKIPPED_UNAVAILABLE,
                "classification": "preserved" if preserved_required else "optional",
                "reason": reason[:400],
            }
            if args.release_root:
                # The persistent failure report reads this record before candidate cleanup.
                outages = {key: entry for key, entry in result["external"].items()
                           if entry.get("status") == SKIPPED_UNAVAILABLE}
                # Every outage is also logged and retained in the complete artifact manifest.
                report_limit = 12
                atomic_json(args.release_root / ".gtfs-unavailable.json", {
                    "total": len(outages),
                    "sources": {key: entry | {"reason": entry["reason"][:160]}
                                for key, entry in list(outages.items())[-report_limit:]},
                })
            print(f"[GTFSCache] source={source_id} status={SKIPPED_UNAVAILABLE} reason={reason[:400]}", flush=True)

    output = Path(args.output)
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")


if __name__ == "__main__":
    main()
