#!/usr/bin/env python3
"""Download and atomically activate the currently active MVO GTFS versions."""

from __future__ import annotations

import argparse
import csv
from email.message import Message
import hashlib
import io
import json
import os
import re
import shutil
import ssl
import time
import tempfile
import urllib.error
import urllib.parse
import urllib.request
import zipfile
from datetime import date, timedelta
from pathlib import Path

from austrian_sources import DEFAULT_REGISTRY, load_austrian_sources
from gtfs_early_validation import UnusableGTFS, make_validator, validation_enabled
from gtfs_source_cache import DEFAULT_CACHE_ROOT, OutsideRequestedWindow, ArtifactResult, GTFSArchiveError, GTFSArtifactCache, validate_gtfs_archive
from artifact_provenance import artifact_provenance, immutable_file_path
try:
    from .pipeline_observability import OperationMonitor
except ImportError:
    from pipeline_observability import OperationMonitor
try:
    from .austrian_rollover import (
        AustrianCalendarCoverageError, calendar_window_evidence, component_calendar_validity, component_overlaps_window,
        max_stop_time_day_offset, select_effective_austrian_components,
        validate_austrian_component,
    )
except ImportError:
    from austrian_rollover import (
        AustrianCalendarCoverageError, calendar_window_evidence, component_calendar_validity, component_overlaps_window,
        max_stop_time_day_offset, select_effective_austrian_components,
        validate_austrian_component,
    )
from prepare_gtfs_artifacts import gtfs_calendar_horizon, source_calendar_local_date


DEFAULT_ENV_FILE = Path("/srv/haltewecker/data/austria/.env")
MVO_INTERMEDIATE_CERTIFICATE = (
    Path(__file__).resolve().parents[1] / "config" / "tls" / "godaddy-g2-intermediate.pem"
)
# Published DER fingerprint: https://certs.godaddy.com/repository/
MVO_INTERMEDIATE_SHA256 = "973a41276ffd01e027a2aad49e34c37846d3e976ff6a620b6712e33832041aa6"


def mvo_tls_context() -> ssl.SSLContext:
    """Complete MVO's missing intermediate while retaining trusted-root verification."""
    context = ssl.create_default_context()
    try:
        import certifi
    except ImportError:
        pass
    else:
        context.load_verify_locations(cafile=certifi.where())
    pem = MVO_INTERMEDIATE_CERTIFICATE.read_text(encoding="ascii")
    fingerprint = hashlib.sha256(ssl.PEM_cert_to_DER_cert(pem)).hexdigest()
    if fingerprint != MVO_INTERMEDIATE_SHA256:
        raise RuntimeError("MVO intermediate certificate fingerprint mismatch")
    context.load_verify_locations(cadata=pem)
    # An intermediate must complete a chain to a trusted root, never become its own anchor.
    context.verify_flags &= ~ssl.VERIFY_X509_PARTIAL_CHAIN
    return context


def configure_mvo_https() -> None:
    # This dedicated downloader process shares verified TLS for catalog, token and cache HEAD/GET.
    opener = urllib.request.build_opener(urllib.request.HTTPSHandler(context=mvo_tls_context()))
    urllib.request.install_opener(opener)


def read_env(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    if not path.exists():
        return values
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        values[key.strip()] = value.strip().strip('"').strip("'")
    return values


def request_json(url: str, headers: dict[str, str] | None = None, data: bytes | None = None) -> object:
    for attempt in range(1, 4):
        request = urllib.request.Request(url, headers=headers or {}, data=data, method="POST" if data else "GET")
        try:
            with urllib.request.urlopen(request, timeout=30) as response:
                if not 200 <= response.status < 300:
                    raise urllib.error.HTTPError(url, response.status, "MVO request failed", response.headers, None)
                return json.load(response)
        except (urllib.error.URLError, TimeoutError, ConnectionError) as error:
            if not mvo_source_unavailable(error) or attempt == 3:
                raise
            print(f"[GTFSCache] source=austria stage=request status=WARN attempt={attempt} "
                  f"reason={mvo_error_reason(error)}", flush=True)
            time.sleep(attempt)
    raise AssertionError("MVO request attempts exhausted")


def mvo_source_unavailable(error: BaseException) -> bool:
    if isinstance(error, urllib.error.HTTPError):
        return error.code in {429, 500, 502, 503, 504}
    return isinstance(error, (urllib.error.URLError, TimeoutError, ConnectionError))


def mvo_error_reason(error: BaseException) -> str:
    # Do not include request headers, credentials or token response bodies in reports.
    if isinstance(error, urllib.error.HTTPError):
        return f"HTTP {error.code}"
    return f"network unavailable ({type(error).__name__})"


def token(env: dict[str, str]) -> str:
    body = urllib.parse.urlencode({
        "grant_type": "password",
        "username": env["MVO_USERNAME"],
        "password": env["MVO_PASSWORD"],
        "client_id": env.get("MVO_CLIENT_ID", "dbp-public-ui"),
    }).encode()
    payload = request_json(env["MVO_TOKEN_URL"], {"Content-Type": "application/x-www-form-urlencoded", "Accept": "application/json"}, body)
    if not isinstance(payload, dict) or not isinstance(payload.get("access_token"), str):
        raise RuntimeError("MVO token response did not contain access_token")
    return payload["access_token"]


def active_version(dataset: dict[str, object]) -> tuple[int, dict[str, object] | None]:
    candidates: list[int] = []
    version_by_year: dict[int, dict[str, object]] = {}
    versions = dataset.get("activeVersions")
    if isinstance(versions, list):
        for version in versions:
            value = version.get("year") if isinstance(version, dict) else version
            try:
                year = int(value)
                candidates.append(year)
                if isinstance(version, dict):
                    version_by_year[year] = version
            except (TypeError, ValueError):
                pass
    try:
        candidates.append(int(dataset.get("year")))
    except (TypeError, ValueError):
        pass
    if not candidates:
        raise RuntimeError(f"MVO dataset {dataset.get('id')} has no active year")
    year = max(candidates)
    return year, version_by_year.get(year)


class NoCurrentVORService(ValueError):
    """The archive has no usable scheduled departure on the Vienna build date."""


def require_vor_service(path: Path, service_date: date) -> None:
    """Validate actual trip coverage, including GTFS weekday and date exceptions."""
    day = service_date.strftime("%Y%m%d")
    missing_service = f"VOR has no scheduled departures on {service_date.isoformat()}"
    weekday = ("monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday")[service_date.weekday()]
    with zipfile.ZipFile(path) as archive:
        def rows(name):
            if name not in archive.namelist():
                return
            with archive.open(name) as stream, io.TextIOWrapper(stream, encoding="utf-8-sig", newline="") as text:
                yield from csv.DictReader(text)

        active = {
            row["service_id"] for row in rows("calendar.txt")
            if row.get(weekday) == "1" and row.get("start_date", "") <= day <= row.get("end_date", "")
        }
        additions, removals = set(), set()
        for row in rows("calendar_dates.txt"):
            if row.get("date") == day:
                if row.get("exception_type") == "1":
                    additions.add(row["service_id"])
                elif row.get("exception_type") == "2":
                    removals.add(row["service_id"])
        active = (active | additions) - removals
        if not active:
            raise NoCurrentVORService(missing_service)
        trips = {row["trip_id"] for row in rows("trips.txt") if row.get("service_id") in active}
        if not trips:
            raise NoCurrentVORService(missing_service)
        for row in rows("stop_times.txt"):
            if row.get("trip_id") in trips and row.get("stop_id") and row.get("departure_time"):
                return
    raise NoCurrentVORService(missing_service)


def timetable_validator(source, *, days=7):
    from external_gtfs import matching_external_cities

    registry = Path(__file__).resolve().parents[1] / "config" / "cities.json"
    cities = tuple(city for city in json.loads(registry.read_text())
                   if city.get("packageMode") == "austrian" and city["id"] in source.get("cities", []))
    return make_validator(f"austria:{source['id']}", timezone_name="Europe/Vienna", days=days,
                          cities=cities, find_cities=matching_external_cities)


def version_metadata(source: dict[str, object], year: int, version: dict[str, object]) -> dict[str, object]:
    """Read MVO's nested file descriptor while supporting older catalog responses."""
    data_version = version.get("dataSetVersion")
    data_version = data_version if isinstance(data_version, dict) else version
    file_metadata = data_version.get("file")
    file_metadata = file_metadata if isinstance(file_metadata, dict) else version
    return {
        "datasetId": int(source["datasetId"]), "year": year,
        "versionId": data_version.get("id"), "created": data_version.get("created"),
        "originalName": file_metadata.get("originalName") or f"{source['id']}-{year}.zip",
        "size": file_metadata.get("size"),
    }


def _content_disposition_filename(headers: dict[str, str]) -> str | None:
    value = headers.get("content-disposition")
    if not value:
        return None
    message = Message()
    message["Content-Disposition"] = value
    filename = message.get_filename()
    if not filename:
        return None
    name = Path(str(filename).replace("\\", "/")).name
    return re.sub(r"[^A-Za-z0-9._-]", "_", name)[:128] or None


def _log_mvo_component(
    source: dict[str, object], metadata: dict[str, object], *, stage: str,
    archive_version: str, http_status: int | None = None, status: str | None = None,
    detail: str | None = None,
) -> None:
    archive_version = Path(str(archive_version).replace("\\", "/")).name
    archive_version = re.sub(r"[^A-Za-z0-9._-]", "_", archive_version)[:128] or "unlisted"
    version_id = re.sub(r"[^A-Za-z0-9._-]", "_", str(metadata.get("versionId") or "unlisted"))[:64]
    fields = [
        f"provider=austria:{source['id']}",
        f"dataset_id={source['datasetId']}",
        f"year={metadata['year']}",
        f"version_id={version_id}",
        f"archive_version={archive_version}",
        f"stage={stage}",
        f"http_status={http_status if http_status is not None else 'none'}",
    ]
    if status:
        fields.append(f"status={status}")
    if detail:
        fields.append(f"detail={detail}")
    print("[MVO] " + " ".join(fields), flush=True)


def _resolve_mvo_component(
    source: dict[str, object], metadata: dict[str, object], url: str,
    env: dict[str, str], cache: GTFSArtifactCache, *, token_value: str,
    token_state: dict[str, str] | None, archive_version: str, force_download: bool,
    seed_path: Path | None = None, seed_state: dict[str, object] | None = None,
    requested_window: tuple[date, date] | None = None,
) -> ArtifactResult:
    def admit(path: Path) -> bool:
        if requested_window is None:
            return True
        start, end = requested_window
        if component_overlaps_window(path, start, end):
            return True
        offset = max_stop_time_day_offset([path])
        return component_overlaps_window(path, start - timedelta(days=offset), end)

    current_archive_version = archive_version

    def observe_response(stage: str, http_status: int, content_disposition: str | None) -> None:
        nonlocal current_archive_version
        filename = _content_disposition_filename(
            {"content-disposition": content_disposition} if content_disposition else {},
        )
        if filename:
            current_archive_version = filename
        _log_mvo_component(
            source, metadata, stage=stage, archive_version=current_archive_version,
            http_status=http_status,
        )

    for attempt in range(2 if token_state is not None else 1):
        active_token = token_state["value"] if token_state is not None else token_value
        _log_mvo_component(
            source, metadata, stage="download-start", archive_version=current_archive_version,
            status=f"attempt-{attempt + 1}",
        )
        try:
            result = cache.resolve(
                f"{source['id']}-{metadata['year']}", url,
                headers={"Authorization": f"Bearer {active_token}", "Accept": "application/zip"},
                # Let the caller refresh an expired token before considering stale data.
                source_version=metadata, allow_stale=True,
                defer_stale_http_statuses=(401,) if token_state is not None and attempt == 0 else (),
                force_download=force_download,
                seed_path=seed_path,
                seed_state=seed_state,
                minimum_size=int(metadata["size"]) if metadata.get("size") is not None else None,
                validator=validate_austrian_component,
                http_response_observer=observe_response,
                admit_download=admit,
            )
        except urllib.error.HTTPError as error:
            if error.code == 401 and token_state is not None and attempt == 0:
                _log_mvo_component(
                    source, metadata, stage="authorization", archive_version=current_archive_version,
                    http_status=401, status="refresh-and-retry",
                )
                token_state["value"] = token(env)
                continue
            raise
        except (urllib.error.URLError, TimeoutError, ConnectionError) as error:
            _log_mvo_component(
                source, metadata, stage="download", archive_version=current_archive_version,
                status="FAIL", detail=mvo_error_reason(error),
            )
            raise
        except (GTFSArchiveError, UnusableGTFS, zipfile.BadZipFile, ValueError) as error:
            _log_mvo_component(
                source, metadata, stage="validation", archive_version=current_archive_version,
                status="FAIL", detail=type(error).__name__,
            )
            raise
        _log_mvo_component(
            source, metadata, stage="validation", archive_version=current_archive_version,
            status="PASS",
        )
        return result
    raise AssertionError("MVO annual component retry exhausted")


def download_calendar_valid_source(
    source: dict[str, object], dataset: dict[str, object], token_value: str,
    target_dir: Path, env: dict[str, str], cache: GTFSArtifactCache,
    window_start: date | None = None, window_through: date | None = None,
    token_state: dict[str, str] | None = None,
) -> dict[str, object]:
    """Resolve every annual feed component needed for the requested database window."""
    if window_start is None and window_through is None:
        return download_single_calendar_valid_source(source, dataset, token_value, target_dir, env, cache)
    if window_start is None or window_through is None:
        raise ValueError("Austrian rollover verification requires both requested window boundaries")
    if window_through < window_start:
        raise ValueError("Austrian database window ends before it begins")
    versions: dict[int, dict[str, object]] = {}
    try:
        versions[int(dataset["year"])] = dataset
    except (KeyError, TypeError, ValueError):
        pass
    for key in ("activeVersions", "latestVersions"):
        for version in dataset.get(key) or []:
            if not isinstance(version, dict):
                continue
            nested = version.get("dataSetVersion") or {}
            if isinstance(nested, dict) and nested.get("deleted"):
                continue
            try:
                versions[int(version["year"])] = version
            except (KeyError, TypeError, ValueError):
                continue
    # MVO's annual package can start in December of the preceding calendar year.
    possible_years = set(range(window_start.year - 1, window_through.year + 2))
    listed_years = possible_years & versions.keys()
    # The official catalogue is authoritative; probe unlisted annual endpoints
    # only if listed components cannot prove the requested window.
    years = sorted(listed_years, reverse=True) + sorted(possible_years - listed_years, reverse=True)
    components: list[tuple[ArtifactResult, int, dict[str, object], str]] = []
    unavailable = None
    selection: tuple[list[Path], int] | None = None
    coverage_error: AustrianCalendarCoverageError | None = None

    for year_index, year in enumerate(years):
        metadata = version_metadata(source, year, versions.get(year, {}))
        catalog_listed = year in versions
        archive_version = str(metadata.get("originalName") or "unlisted") if catalog_listed else "unlisted"
        cache_id = f"{source['id']}-{year}"
        state = cache.state(cache_id)
        legacy_state = cache.state(str(source["id"]))
        legacy_path = cache.root / str(source["id"]) / "current.zip"
        seed_path = None
        seed_state = None
        if (state is None and legacy_path.is_file() and isinstance(legacy_state, dict)
                and isinstance(legacy_state.get("sourceVersion"), dict)
                and legacy_state["sourceVersion"].get("year") == year):
            seed_path, seed_state = legacy_path, legacy_state
        previous = (state or {}).get("sourceVersion")
        # A year/filename alone is not a publication fingerprint. Never let it
        # suppress retrieval of a newer archive at the same yearly endpoint.
        force_download = not metadata["created"] or previous != metadata
        url = f"{env['MVO_API_BASE'].rstrip('/')}/data-sets/{source['datasetId']}/{year}/file"
        try:
            result = _resolve_mvo_component(
                source, metadata, url, env, cache,
                token_value=token_value,
                token_state=token_state,
                archive_version=archive_version,
                requested_window=(window_start, window_through),
                force_download=force_download,
                seed_path=seed_path,
                seed_state=seed_state,
            )
        except OutsideRequestedWindow:
            _log_mvo_component(source, metadata, stage="calendar", archive_version=archive_version,
                               status="outside-window")
            continue
        except (UnusableGTFS, GTFSArchiveError, zipfile.BadZipFile, ValueError):
            continue
        except (urllib.error.URLError, TimeoutError, ConnectionError) as error:
            if isinstance(error, urllib.error.HTTPError) and error.code == 404:
                continue
            if not mvo_source_unavailable(error):
                raise
            unavailable = error
            continue
        actual = (result.state or {}).get("sourceVersion") or metadata
        if int(actual.get("year", -1)) != year:
            continue
        components.append((result, year, actual, url))
        components.sort(key=lambda item: item[1])

        # Prefer the newest annual input first. Older years are only fetched
        # when the verified components leave a calendar or overnight gap.
        try:
            selection = select_effective_austrian_components(
                [item[0].path for item in components], window_start, window_through,
            )
        except AustrianCalendarCoverageError as error:
            coverage_error = error
            continue

        for unused_year in years[year_index + 1:]:
            print(
                f"[AustrianRollover] source={source['id']} stage=component-selection "
                f"year={unused_year} status=SKIPPED reason=selected-components-prove-window",
                flush=True,
            )
        break

    if selection is None:
        if not components and unavailable is not None:
            raise unavailable
        if coverage_error is not None:
            raise UnusableGTFS(
                f"No usable MVO annual component overlaps {window_start}..{window_through} "
                f"for {source['id']}: {coverage_error}"
            ) from coverage_error
        raise UnusableGTFS(f"No usable MVO annual component overlaps {window_start}..{window_through} for {source['id']}")

    all_components = list(components)
    selected_paths, maximum_offset = selection
    selected_path_set = {path.resolve() for path in selected_paths}
    components = [
        item for item in components if item[0].path.resolve() in selected_path_set
    ]
    service_window_start = window_start - timedelta(days=maximum_offset)
    selected_years = {item[1] for item in components}
    for _result, year, _version, _source_url in all_components:
        if year not in selected_years:
            print(
                f"[AustrianRollover] source={source['id']} stage=component-selection "
                f"year={year} status=SUPERSEDED reason=no-effective-calendar-days-in-window",
                flush=True,
            )
    paths = [item[0].path for item in components]
    evidence = calendar_window_evidence(paths, window_start, window_through)
    service_evidence = calendar_window_evidence(paths, service_window_start, window_through)
    published_components = []
    for result, year, version, source_url in components:
        published = publish_source_artifact(
            source, result, target_dir, year,
            str(version.get("originalName") or f"{source['id']}-{year}.zip"),
            gtfs_calendar_horizon(result.path), source_url=source_url,
            source_version=version,
        )
        published["componentID"] = str(year)
        published["calendarValidity"] = component_calendar_validity(result.path)
        published_components.append(published)
    primary = dict(published_components[-1])
    status = (
        "preserved-stale" if any(item[0].status == "preserved-stale" for item in components)
        else "updated" if any(item[0].status == "updated" for item in components)
        else "unchanged"
    )
    primary.update({
        "status": status,
        "componentSources": published_components,
        "componentSchemaVersion": 1,
        "calendarEvidence": evidence,
        "serviceCalendarEvidence": service_evidence,
        "maximumStopTimeDayOffset": maximum_offset,
        "sourceVersion": primary.get("feedVersion"),
    })
    return primary


def download_single_calendar_valid_source(
    source: dict[str, object], dataset: dict[str, object], token_value: str,
    target_dir: Path, env: dict[str, str], cache: GTFSArtifactCache,
) -> dict[str, object]:
    """Retain the legacy single-day selector for older direct callers."""
    today = source_calendar_local_date("Europe/Vienna")
    versions: dict[int, dict[str, object]] = {}
    try:
        versions[int(dataset["year"])] = dataset
    except (KeyError, TypeError, ValueError):
        pass
    for key in ("activeVersions", "latestVersions"):
        for version in dataset.get(key) or []:
            if not isinstance(version, dict):
                continue
            nested = version.get("dataSetVersion") or {}
            if isinstance(nested, dict) and nested.get("deleted"):
                continue
            try:
                versions[int(version["year"])] = version
            except (KeyError, TypeError, ValueError):
                continue
    years = list(dict.fromkeys([today.year, today.year + 1, today.year - 1, *sorted(versions, reverse=True)]))
    strict = validation_enabled()
    validator = timetable_validator(source, days=1) if strict else lambda path: require_vor_service(path, today)
    for year in years:
        metadata = version_metadata(source, year, versions.get(year, {}))
        previous = (cache.state(str(source["id"])) or {}).get("sourceVersion")
        force_download = not metadata["created"] or previous != metadata
        url = f"{env['MVO_API_BASE'].rstrip('/')}/data-sets/{source['datasetId']}/{year}/file"
        try:
            result = cache.resolve(
                str(source["id"]), url,
                headers={"Authorization": f"Bearer {token_value}", "Accept": "application/zip"},
                source_version=metadata, allow_stale=not strict, force_download=force_download,
                minimum_size=int(metadata["size"]) if metadata["size"] is not None else None,
                validator=validator,
            )
        except (NoCurrentVORService, UnusableGTFS, GTFSArchiveError, zipfile.BadZipFile):
            continue
        except (urllib.error.URLError, TimeoutError, ConnectionError) as error:
            if isinstance(error, urllib.error.HTTPError) and error.code == 404:
                continue
            if not mvo_source_unavailable(error):
                raise
            if strict:
                raise
            continue
        actual = (result.state or {}).get("sourceVersion") or metadata
        if result.status == "preserved-stale" and int(actual["year"]) != year:
            continue
        if not strict:
            require_vor_service(result.path, today)
        return publish_source_artifact(
            source, result, target_dir, int(actual["year"]),
            str(actual["originalName"]), gtfs_calendar_horizon(result.path),
        )
    message = f"No available Austrian archive for {source['id']} covers {today.isoformat()}"
    if source.get("id") == "vor" and not strict:
        raise NoCurrentVORService(message)
    raise UnusableGTFS(message)


def download_source(
    source: dict[str, object],
    catalog: list[dict[str, object]],
    token_value: str,
    target_dir: Path,
    env: dict[str, str],
    cache: GTFSArtifactCache,
    window_start: date | None = None,
    window_through: date | None = None,
    token_state: dict[str, str] | None = None,
) -> dict[str, object]:
    dataset = next((item for item in catalog if int(item.get("id", -1)) == int(source["datasetId"])), None)
    if window_start is not None or window_through is not None:
        return download_calendar_valid_source(
            source, dataset or {}, token_value, target_dir, env, cache, window_start, window_through,
            token_state,
        )
    if validation_enabled() or source["id"] == "vor":
        return download_single_calendar_valid_source(
            source, dataset or {}, token_value, target_dir, env, cache,
        )
    if dataset is None:
        raise RuntimeError(f"MVO dataset {source['datasetId']} is absent from catalog")
    year, version = active_version(dataset)
    version = version or dataset
    metadata = version_metadata(source, year, version)
    original_name = str(metadata["originalName"])
    expected_size = metadata["size"]
    url = f"{env['MVO_API_BASE'].rstrip('/')}/data-sets/{source['datasetId']}/{year}/file"
    target_dir.mkdir(parents=True, exist_ok=True)
    target = target_dir / f"{source['id']}-{year}.zip"
    cache_arguments = dict(
        headers={"Authorization": f"Bearer {token_value}", "Accept": "application/zip"},
        source_version=metadata,
        seed_path=target,
        minimum_size=int(expected_size) if expected_size is not None else None,
    )
    result = cache.resolve(
        str(source["id"]),
        url,
        allow_stale=True,
        **cache_arguments,
    )
    today = source_calendar_local_date("Europe/Vienna")
    horizon = gtfs_calendar_horizon(result.path)
    if horizon is None or horizon < today:
        if result.status not in {"updated", "local", "snapshot", "preserved-stale"}:
            result = cache.resolve(
                str(source["id"]), url, allow_stale=False,
                force_download=True, **cache_arguments,
            )
            horizon = gtfs_calendar_horizon(result.path)
        if horizon is None or horizon < today:
            horizon_text = horizon.isoformat() if horizon else "no active service dates"
            print(f"[GTFSCache] source=austria:{source['id']} stage=calendar status=WARN "
                  f"serviceThrough={horizon_text} today={today}", flush=True)
    return publish_source_artifact(source, result, target_dir, year, original_name, horizon)


def publish_source_artifact(
    source: dict[str, object], result: ArtifactResult, target_dir: Path,
    year: int, original_name: str, horizon: date | None,
    *, source_url: str = "", source_version: dict[str, object] | None = None,
) -> dict[str, object]:
    target_dir.mkdir(parents=True, exist_ok=True)
    target = target_dir / f"{source['id']}-{year}.zip"
    digest = str((result.state or {}).get("sha256") or "")
    if not digest:
        digest, _size = artifact_provenance(result.path)
    immutable_path = immutable_file_path(result.path, digest)
    temporary_link = target.with_name(f".{target.name}.next")
    temporary_link.unlink(missing_ok=True)
    try:
        temporary_link.symlink_to(immutable_path)
        os.replace(temporary_link, target)
    finally:
        temporary_link.unlink(missing_ok=True)
    artifact_size = (result.state or {}).get("size")
    if not isinstance(artifact_size, int) or artifact_size <= 0:
        artifact_size = immutable_path.stat().st_size
    return {
        "source": source["id"],
        "datasetId": source["datasetId"],
        "year": year,
        "originalName": original_name,
        "size": artifact_size,
        "sha256": digest,
        "immutablePath": str(immutable_path),
        "path": str(target),
        "status": result.status,
        "reason": result.reason,
        "validation": "passed" if (result.state or {}).get("validated") is True else "unknown",
        "fileIdentity": (result.state or {}).get("fileIdentity"),
        "earlyValidation": (result.state or {}).get("earlyValidation"),
        "serviceThrough": horizon.isoformat() if horizon is not None else "",
        "downloadedAt": (result.state or {}).get("downloadedAt") or (result.state or {}).get("validatedAt"),
        "sourceURL": source_url,
        "feedVersion": source_version or (result.state or {}).get("sourceVersion"),
    }


def preserve_cached_sources(
    sources: list[dict[str, object]], cache: GTFSArtifactCache, target_dir: Path,
    failure: BaseException,
    window_start: date | None = None, window_through: date | None = None,
    *, isolate_unavailable: bool = False,
) -> list[dict[str, object]]:
    """Validate every required cached feed before publishing any fallback links."""
    unavailable = []

    def unavailable_entry(source: dict[str, object], error: BaseException) -> dict[str, object]:
        source_id = str(source["id"])
        entry = {
            "source": source_id,
            "datasetId": source.get("datasetId"),
            "status": "skipped-unavailable",
            "classification": "preserved",
            "reason": f"incremental-provider-failure:{type(error).__name__}",
        }
        print(
            f"[GTFSCache] source=austria:{source_id} stage=refresh "
            f"status=SKIPPED reason={type(error).__name__}",
            flush=True,
        )
        return entry

    if window_start is not None or window_through is not None:
        if window_start is None or window_through is None or window_through < window_start:
            raise ValueError("Austrian cache fallback requires a valid requested calendar window")
        prepared_rollover = []
        errors = []
        reason = "MVO refresh unavailable: " + (
            str(failure) if isinstance(failure, UnusableGTFS) else mvo_error_reason(failure)
        )
        for source in sources:
            source_id = str(source["id"])
            component_entries = []
            cache_ids = {source_id}
            cache_ids.update(
                path.parent.name for path in cache.root.glob(f"{source_id}-????/state.json")
                if path.parent.name[len(source_id) + 1:].isdigit()
            )
            for cache_id in sorted(cache_ids):
                state = cache.state(cache_id)
                if not state or state.get("validated") is not True:
                    continue
                source_version = state.get("sourceVersion")
                if not isinstance(source_version, dict) or source_version.get("datasetId") != source["datasetId"]:
                    continue
                try:
                    year = int(source_version["year"])
                    path = cache.root / cache_id / "current.zip"
                    if not cache.validate_cached_archive(cache_id):
                        raise ValueError("cached archive identity or checksum mismatch")
                    digest, size = state.get("sha256"), state.get("size")
                    if not isinstance(digest, str) or not isinstance(size, int):
                        raise ValueError("cached archive provenance is incomplete")
                    result = ArtifactResult(cache_id, path, "preserved-stale", reason, state)
                    component_entries.append((result, year, source_version, 0))
                except (OSError, ValueError, TypeError, KeyError, zipfile.BadZipFile) as error:
                    errors.append(f"{source_id}: {error}")
            if not component_entries:
                error = ValueError("no valid annual cache covers the requested window")
                if isolate_unavailable:
                    unavailable.append(unavailable_entry(source, error))
                else:
                    errors.append(f"{source_id}: {error}")
                continue
            component_entries.sort(key=lambda item: int(item[1]))
            available_component_entries = list(component_entries)
            try:
                selected_paths, max_offset = select_effective_austrian_components(
                    [item[0].path for item in component_entries], window_start, window_through,
                )
                selected_path_set = {path.resolve() for path in selected_paths}
                component_entries = [
                    item for item in component_entries if item[0].path.resolve() in selected_path_set
                ]
                selected_years = {int(item[1]) for item in component_entries}
                for _result, year, _version, _offset in available_component_entries:
                    if int(year) not in selected_years:
                        print(
                            f"[AustrianRollover] source={source_id} stage=component-selection "
                            f"year={year} status=SUPERSEDED reason=no-effective-calendar-days-in-window",
                            flush=True,
                        )
                service_start = window_start - timedelta(days=max_offset)
                paths = [item[0].path for item in component_entries]
                calendar = calendar_window_evidence(paths, window_start, window_through)
                service_calendar = calendar_window_evidence(paths, service_start, window_through)
            except ValueError as error:
                if isolate_unavailable:
                    unavailable.append(unavailable_entry(source, error))
                else:
                    errors.append(f"{source_id}: {error}")
                continue
            prepared_rollover.append((source, component_entries, calendar, service_calendar, max_offset))
        if errors and not isolate_unavailable:
            raise RuntimeError(reason + "; required Austrian cache is unusable: " + "; ".join(errors)) from failure
        published_sources = []
        for source, component_entries, calendar, service_calendar, max_offset in prepared_rollover:
            published_components = []
            for result, year, source_version, component_offset in component_entries:
                component = publish_source_artifact(
                    source, result, target_dir, year,
                    str(source_version.get("originalName") or f"{source['id']}-{year}.zip"),
                    gtfs_calendar_horizon(result.path),
                    source_url=f"{os.environ.get('MVO_API_BASE', '').rstrip('/')}/data-sets/{source['datasetId']}/{year}/file",
                    source_version=source_version,
                )
                component["componentID"] = str(year)
                component["calendarValidity"] = component_calendar_validity(result.path)
                published_components.append(component)
            entry = dict(published_components[-1])
            entry.update({
                "status": "preserved-stale", "reason": reason,
                "componentSources": published_components, "componentSchemaVersion": 1,
                "calendarEvidence": calendar, "serviceCalendarEvidence": service_calendar,
                "maximumStopTimeDayOffset": max_offset,
            })
            published_sources.append(entry)
            print(f"[GTFSCache] source=austria:{entry['source']} stage=refresh status=WARN "
                  f"artifact=preserved-stale reason={reason} "
                  f"serviceThrough={entry.get('serviceThrough', '')}", flush=True)
        return [*published_sources, *unavailable]
    prepared = []
    errors = []
    reason = "MVO refresh unavailable: " + (
        str(failure) if isinstance(failure, UnusableGTFS) else mvo_error_reason(failure)
    )
    for source in sources:
        source_id = str(source["id"])
        try:
            state = cache.state(source_id)
            version = (state or {}).get("sourceVersion")
            if (not state or state.get("validated") is not True or state.get("sourceID") != source_id
                    or not isinstance(version, dict) or version.get("datasetId") != source["datasetId"]):
                raise ValueError("missing validated cache or dataset ownership mismatch")
            year = int(version["year"])
            if year <= 0:
                raise ValueError("invalid cached dataset year")
            path = cache.root / source_id / "current.zip"
            validator = (timetable_validator(source, days=1)
                         if validation_enabled() else None)
            if not cache.validate_cached_archive(source_id):
                raise ValueError("cached archive identity or checksum mismatch")
            digest, size = state.get("sha256"), state.get("size")
            if not isinstance(digest, str) or not isinstance(size, int):
                raise ValueError("cached archive provenance is incomplete")
            immutable = path.with_name(f"{digest}.zip")
            if immutable.exists() and not immutable.samefile(path):
                if validate_gtfs_archive(immutable) != (digest, size):
                    raise ValueError("immutable cached archive does not match current archive")
            if source_id == "vor" and not validation_enabled():
                require_vor_service(path, source_calendar_local_date("Europe/Vienna"))
            horizon = gtfs_calendar_horizon(path)
            result = ArtifactResult(source_id, path, "preserved-stale", reason, state)
            original_name = str(version.get("originalName") or f"{source_id}-{year}.zip")
            prepared.append((source, result, year, original_name, horizon))
        except (OSError, ValueError, TypeError, KeyError, zipfile.BadZipFile) as error:
            if isolate_unavailable:
                unavailable.append(unavailable_entry(source, error))
            else:
                errors.append(f"{source_id}: {error}")
    if errors and not isolate_unavailable:
        raise RuntimeError(reason + "; required Austrian cache is unusable: " + "; ".join(errors)) from failure
    results = []
    for source, result, year, original_name, horizon in prepared:
        entry = publish_source_artifact(source, result, target_dir, year, original_name, horizon)
        print(f"[GTFSCache] source=austria:{source['id']} stage=refresh status=WARN "
              f"artifact=preserved-stale reason={reason} serviceThrough={entry['serviceThrough']} "
              f"downloadedAt={entry['downloadedAt']}", flush=True)
        results.append(entry)
    return [*results, *unavailable]


def refresh_sources(
    sources: list[dict[str, object]], env: dict[str, str], target_dir: Path, cache: GTFSArtifactCache,
    window_start: date | None = None, window_through: date | None = None,
) -> list[dict[str, object]]:
    isolate_unavailable = os.environ.get("HALTEWECKER_INCREMENTAL_INPUT_ISOLATION") == "1"
    try:
        catalog_payload = request_json(
            f"{env['MVO_API_BASE'].rstrip('/')}/data-sets?tagFilterModeInclusive=true",
            {"Accept": "application/json"},
        )
        catalog = catalog_payload.get("dataSets", catalog_payload) if isinstance(catalog_payload, dict) else catalog_payload
        if not isinstance(catalog, list):
            raise RuntimeError("MVO catalog has no dataset list")
        token_state = {"value": token(env)}
    except (urllib.error.URLError, TimeoutError, ConnectionError) as error:
        if not mvo_source_unavailable(error):
            raise
        return preserve_cached_sources(
            sources, cache, target_dir, error, window_start, window_through,
            isolate_unavailable=isolate_unavailable,
        )
    results = []
    datasets = [item for item in catalog if isinstance(item, dict)]
    for source in sources:
        started = time.monotonic()
        with OperationMonitor(
            "austrian-source-refresh",
            stage="upstream-download",
            provider_id=str(source["id"]),
        ):
            try:
                try:
                    result = download_source(
                        source, datasets, token_state["value"], target_dir, env, cache,
                        window_start, window_through, token_state,
                    )
                except urllib.error.HTTPError as error:
                    if error.code != 401 or window_start is not None or window_through is not None:
                        raise
                    print(f"[GTFSCache] source=austria:{source['id']} stage=authorization status=retry", flush=True)
                    token_state["value"] = token(env)
                    result = download_source(
                        source, datasets, token_state["value"], target_dir, env, cache,
                        window_start, window_through, token_state,
                    )
            except Exception as error:
                unauthorized = isinstance(error, urllib.error.HTTPError) and error.code == 401
                provider_input_error = isolate_unavailable and isinstance(
                    error, (RuntimeError, ValueError, KeyError, zipfile.BadZipFile),
                )
                if not (unauthorized or isinstance(error, (UnusableGTFS, AustrianCalendarCoverageError))
                        or mvo_source_unavailable(error) or provider_input_error):
                    raise
                try:
                    result = preserve_cached_sources(
                        [source], cache, target_dir, error, window_start, window_through,
                        isolate_unavailable=isolate_unavailable,
                    )[0]
                except (
                    OSError, RuntimeError, ValueError, TypeError, KeyError, zipfile.BadZipFile,
                ) as cache_error:
                    if not isolate_unavailable:
                        raise
                    result = {
                        "source": str(source["id"]),
                        "datasetId": source.get("datasetId"),
                        "status": "skipped-unavailable",
                        "classification": "preserved",
                        "reason": f"incremental-provider-failure:{type(cache_error).__name__}",
                    }
                    print(
                        f"[GTFSCache] source=austria:{source['id']} stage=refresh "
                        f"status=SKIPPED reason={type(cache_error).__name__}",
                        flush=True,
                    )
        results.append(result)
        status = "WARN" if result["status"] == "preserved-stale" else result["status"]
        print(f"[GTFSCache] source=austria:{source['id']} stage=artifact status={status} "
              f"artifact={result['status']} duration={time.monotonic() - started:.2f}s "
              f"reason={result['reason']}", flush=True)
    return results


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--registry", type=Path, default=DEFAULT_REGISTRY)
    parser.add_argument("--env-file", type=Path, default=DEFAULT_ENV_FILE)
    parser.add_argument("--output", type=Path, default=Path("/srv/haltewecker/data/austria"))
    parser.add_argument("--cache-root", type=Path, default=Path(os.environ.get("GTFS_CACHE_ROOT", str(DEFAULT_CACHE_ROOT))))
    parser.add_argument("--output-json", type=Path, default=None)
    parser.add_argument("--window-start", type=date.fromisoformat, default=None)
    parser.add_argument("--window-through", type=date.fromisoformat, default=None)
    parser.add_argument("--window-days", type=int, default=15)
    args = parser.parse_args()
    env = read_env(args.env_file)
    required = ("MVO_USERNAME", "MVO_PASSWORD", "MVO_TOKEN_URL", "MVO_API_BASE")
    missing = [key for key in required if not env.get(key)]
    if missing:
        raise RuntimeError(f"Missing MVO configuration: {', '.join(missing)}")
    configure_mvo_https()
    cache = GTFSArtifactCache(args.cache_root / "austria")
    if args.window_days < 1:
        raise ValueError("Austrian requested window must include at least one day")
    window_start = args.window_start or source_calendar_local_date("Europe/Vienna")
    window_through = args.window_through or window_start + timedelta(days=args.window_days - 1)
    if args.window_through is not None and args.window_start is None:
        raise ValueError("--window-through requires --window-start")
    if args.window_start is not None and args.window_through is None:
        window_through = window_start + timedelta(days=args.window_days - 1)
    results = refresh_sources(
        load_austrian_sources(args.registry), env, args.output, cache, window_start, window_through,
    )
    payload = {"sources": results}
    destinations = {args.output / "artifacts.json"}
    if args.output_json is not None:
        destinations.add(args.output_json)
    for destination in sorted(destinations):
        destination.parent.mkdir(parents=True, exist_ok=True)
        temporary = destination.with_name(f".{destination.name}.{os.getpid()}.next")
        try:
            temporary.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
            os.replace(temporary, destination)
        finally:
            temporary.unlink(missing_ok=True)
    print(json.dumps(payload, ensure_ascii=False, separators=(",", ":")))


if __name__ == "__main__":
    main()
