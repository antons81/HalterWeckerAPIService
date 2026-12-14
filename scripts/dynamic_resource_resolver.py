"""Safe resolution of versioned public GTFS resources and manifests."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from html import unescape
from typing import Callable, Mapping
from urllib.parse import urljoin
from urllib.request import Request, urlopen


MAX_METADATA_BYTES = 2 * 1024 * 1024
DEFAULT_TIMEOUT_SECONDS = 30
_DOWNLOAD_LINK = re.compile(
    r"href=[\"'](?P<href>/hdb/download/[0-9]+/)[\"']",
    re.IGNORECASE,
)
_GTFS_ROW = re.compile(r"<tr\b.*?</tr>", re.IGNORECASE | re.DOTALL)
_DATE = re.compile(r"\b(20[0-9]{2}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2})\b")
_MOBILITY_DATABASE_ARCHIVE = re.compile(
    r"https://files\.mobilitydatabase\.org/"
    r"(?P<feed>mdb-[0-9]+)/(?P<archive>mdb-[0-9]+)-(?P<version>[0-9]{12})/"
    r"(?P=archive)-(?P=version)\.zip",
    re.IGNORECASE,
)


class DynamicResourceError(ValueError):
    """A dynamic metadata endpoint did not resolve to a safe resource."""


@dataclass(frozen=True)
class ResolvedResource:
    url: str
    version: str
    metadata: dict[str, object]


def _validate_http_url(value: object, *, field: str) -> str:
    if not isinstance(value, str) or not value.startswith(("https://", "http://")):
        raise DynamicResourceError(f"{field} is not an HTTP(S) URL")
    return value.strip()


def _read_metadata(url: str, *, headers: Mapping[str, str] | None = None) -> bytes:
    request = Request(
        _validate_http_url(url, field="metadata URL"),
        headers={
            "Accept": "application/json, text/html;q=0.9",
            "User-Agent": "HalteWeckerDynamicResourceResolver/1.0",
            **{str(key): str(value) for key, value in (headers or {}).items()},
        },
    )
    try:
        with urlopen(request, timeout=DEFAULT_TIMEOUT_SECONDS) as response:
            content_length = response.headers.get("Content-Length")
            if content_length and int(content_length) > MAX_METADATA_BYTES:
                raise DynamicResourceError("dynamic metadata exceeds size limit")
            body = response.read(MAX_METADATA_BYTES + 1)
    except DynamicResourceError:
        raise
    except Exception as error:
        raise DynamicResourceError("dynamic metadata unavailable") from error
    if len(body) > MAX_METADATA_BYTES:
        raise DynamicResourceError("dynamic metadata exceeds size limit")
    return body


def resolve_ckan_gtfs_zip(
    metadata_url: str,
    *,
    package_id: str,
    accept: Callable[[ResolvedResource], bool] | None = None,
    limit: int = 24,
) -> ResolvedResource:
    """Choose the newest active ZIP that passes the caller's archive check."""
    try:
        payload = json.loads(_read_metadata(metadata_url).decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise DynamicResourceError("CKAN metadata is not valid JSON") from error
    if not isinstance(payload, dict) or payload.get("success") is not True:
        raise DynamicResourceError("CKAN package_show failed")
    result = payload.get("result")
    if not isinstance(result, dict) or str(result.get("id", "")) != package_id:
        raise DynamicResourceError("CKAN package ID mismatch")
    candidates: list[tuple[str, dict[str, object]]] = []
    for resource in result.get("resources", []):
        if not isinstance(resource, dict) or str(resource.get("state", "active")) != "active":
            continue
        resource_url = resource.get("url")
        name = str(resource.get("name", ""))
        fmt = str(resource.get("format", ""))
        if not isinstance(resource_url, str) or not resource_url.lower().split("?", 1)[0].endswith(".zip"):
            continue
        if fmt.upper() != "ZIP" and not name.lower().endswith(".zip"):
            continue
        version = str(resource.get("last_modified") or resource.get("created") or resource.get("id") or "")
        candidates.append((version, resource))
    if not candidates:
        raise DynamicResourceError("CKAN package has no active GTFS ZIP resource")
    ordered = sorted(
        candidates,
        key=lambda item: (item[0], str(item[1].get("id", ""))),
        reverse=True,
    )
    for version, resource in ordered[:limit] if accept is not None else ordered[:1]:
        candidate = ResolvedResource(
            url=_validate_http_url(resource.get("url"), field="CKAN resource URL"),
            version=f"{version}:{resource.get('id', '')}",
            metadata={
                "resolver": "ckanGTFS",
                "packageID": package_id,
                "resourceID": str(resource.get("id", "")),
                "resourceName": str(resource.get("name", "")),
                "license": result.get("license_title"),
            },
        )
        if accept is None or accept(candidate):
            return candidate
    raise DynamicResourceError("CKAN ZIP resources did not prove the requested GTFS calendar window")


def resolve_wroclaw_gtfs_zip(metadata_url: str) -> ResolvedResource:
    """Choose the newest GTFS ZIP link from the official Wrocław HTML catalog."""
    try:
        html = _read_metadata(metadata_url).decode("utf-8")
    except UnicodeDecodeError as error:
        raise DynamicResourceError("Wrocław catalog is not UTF-8") from error
    candidates: list[tuple[str, str, str]] = []
    for row in _GTFS_ROW.findall(html):
        lowered = unescape(row).lower()
        if "gtfs" not in lowered or "zip" not in lowered:
            continue
        date_match = _DATE.search(unescape(row))
        if date_match is None:
            continue
        link_match = _DOWNLOAD_LINK.search(row)
        if link_match is None:
            continue
        candidates.append((date_match.group(1), link_match.group("href"), date_match.group(1)))
    if not candidates:
        raise DynamicResourceError("Wrocław catalog has no valid GTFS ZIP resource")
    version, href, published_at = max(candidates, key=lambda item: item[0])
    return ResolvedResource(
        url=urljoin(metadata_url, href),
        version=version,
        metadata={"resolver": "wroclawGTFS", "publishedAt": published_at},
    )


def resolve_mobility_database_gtfs_zip(
    metadata_url: str,
    *,
    feed_id: str,
) -> ResolvedResource:
    """Choose the newest immutable archive URL listed for a MobilityDatabase feed."""
    if not re.fullmatch(r"mdb-[0-9]+", feed_id):
        raise DynamicResourceError("MobilityDatabase feedID is invalid")
    try:
        html = unescape(_read_metadata(metadata_url).decode("utf-8"))
    except UnicodeDecodeError as error:
        raise DynamicResourceError("MobilityDatabase feed page is not UTF-8") from error

    candidates = [
        match
        for match in _MOBILITY_DATABASE_ARCHIVE.finditer(html)
        if match.group("feed").lower() == feed_id.lower()
    ]
    if not candidates:
        raise DynamicResourceError(
            f"MobilityDatabase page has no archive for feed {feed_id}"
        )
    selected = max(candidates, key=lambda match: match.group("version"))
    version = selected.group("version")
    return ResolvedResource(
        url=selected.group(0),
        version=version,
        metadata={
            "resolver": "mobilityDatabaseGTFS",
            "feedID": feed_id,
            "versionID": version,
        },
    )


def resolve_gtfs_resource(
    source: dict[str, object], *, accept: Callable[[ResolvedResource], bool] | None = None,
) -> ResolvedResource | None:
    """Resolve a source's optional dynamicResource declaration."""
    configuration = source.get("dynamicResource")
    if configuration is None:
        return None
    if not isinstance(configuration, dict):
        raise DynamicResourceError("dynamicResource must be an object")
    kind = str(configuration.get("kind", "")).strip()
    metadata_url = _validate_http_url(
        configuration.get("metadataURL"),
        field="dynamicResource.metadataURL",
    )
    if kind == "ckanGTFS":
        package_id = configuration.get("packageID")
        if not isinstance(package_id, str) or not package_id.strip():
            raise DynamicResourceError("ckanGTFS requires packageID")
        if configuration.get("calendarWindowSelection") is True and accept is None:
            raise DynamicResourceError("CKAN source requires a validated calendar-window selection")
        return resolve_ckan_gtfs_zip(metadata_url, package_id=package_id, accept=accept)
    if kind == "wroclawGTFS":
        return resolve_wroclaw_gtfs_zip(metadata_url)
    if kind == "mobilityDatabaseGTFS":
        feed_id = configuration.get("feedID")
        if not isinstance(feed_id, str) or not feed_id.strip():
            raise DynamicResourceError("mobilityDatabaseGTFS requires feedID")
        return resolve_mobility_database_gtfs_zip(metadata_url, feed_id=feed_id)
    raise DynamicResourceError(f"unsupported dynamicResource kind: {kind}")


def resolve_realtime_manifest(metadata_url: str) -> dict[str, str]:
    """Normalize a provider manifest into stable realtime capability keys."""
    try:
        payload = json.loads(_read_metadata(metadata_url).decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise DynamicResourceError("realtime manifest is not valid JSON") from error
    if not isinstance(payload, dict):
        raise DynamicResourceError("realtime manifest must be an object")
    source = payload.get("GTFS-RT", payload)
    if not isinstance(source, dict):
        raise DynamicResourceError("realtime manifest has no GTFS-RT object")
    result: dict[str, str] = {}
    for raw_key, raw_url in source.items():
        if not isinstance(raw_url, str) or not raw_url.startswith(("https://", "http://")):
            continue
        key = re.sub(r"[^a-z0-9]", "", str(raw_key).lower())
        if key in {"all", "combined"}:
            result["combined"] = raw_url
        elif key in {"tripupdates", "tripupdate"}:
            result["tripUpdates"] = raw_url
        elif key in {"vehiclepositions", "vehicleposition"}:
            result["vehiclePositions"] = raw_url
        elif key in {"servicealerts", "alerts", "alert"}:
            result["alerts"] = raw_url
    if not result:
        raise DynamicResourceError("realtime manifest has no usable endpoints")
    return result
