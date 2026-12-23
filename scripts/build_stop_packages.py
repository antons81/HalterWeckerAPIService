#!/usr/bin/env python3
"""Create static HalteWecker stop packages from a GTFS ZIP feed."""

from __future__ import annotations

try:
    from .austrian_artifacts import resolve_austrian_artifact_components, resolve_austrian_artifacts
    from .austrian_rollover import _merge_annual_identity_row
except ImportError:
    from austrian_artifacts import resolve_austrian_artifact_components, resolve_austrian_artifacts
    from austrian_rollover import _merge_annual_identity_row

import argparse
from contextlib import ExitStack
import gzip
import hashlib
import io
import json
import math
import os
import re
import shutil
import sqlite3
import ssl
import tempfile
import time as monotonic_clock
import unicodedata
import urllib.request
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit
import zipfile
from datetime import date, datetime, time, timedelta
from pathlib import Path
from typing import Iterable
from zoneinfo import ZoneInfo
import resource

try:
    from .artifact_provenance import artifact_provenance, provenance_record, update_input_provenance
    from .pipeline_observability import OperationMonitor
except ImportError:
    from artifact_provenance import artifact_provenance, provenance_record, update_input_provenance
    from pipeline_observability import OperationMonitor

try:
    from .artifact_only_operations import rnv_dependency_evidence
except ImportError:
    from artifact_only_operations import rnv_dependency_evidence

try:
    from .gtfs_source_cache import DEFAULT_CACHE_ROOT, GTFSArtifactCache
except ImportError:
    from gtfs_source_cache import DEFAULT_CACHE_ROOT, GTFSArtifactCache

try:
    from .gtfs_csv import normalized_dict_reader
except ImportError:
    from gtfs_csv import normalized_dict_reader

try:
    from .stop_package_cache import GermanStopPackageCache
except ImportError:
    from stop_package_cache import GermanStopPackageCache

try:
    from .kyiv_open_data import KyivResourceCache
except ImportError:
    from kyiv_open_data import KyivResourceCache

try:
    import certifi
except ImportError:  # pragma: no cover - production images use system CA roots
    certifi = None

TLS_CONTEXT = ssl.create_default_context(
    cafile=certifi.where() if certifi is not None else None
)


def urlopen_with_tls(request: urllib.request.Request, *, timeout: int):
    try:
        return urllib.request.urlopen(request, timeout=timeout, context=TLS_CONTEXT)
    except TypeError:
        return urllib.request.urlopen(request, timeout=timeout)

try:
    from .austrian_sources import load_austrian_sources, public_stop_id, sources_for_city
except ImportError:
    from austrian_sources import load_austrian_sources, public_stop_id, sources_for_city

EARTH_RADIUS_METERS = 6_371_000
AUTO_EFA_RADAR_STOP_LIMIT = 12
CITY_ID_PATTERN = re.compile(r"^[a-z0-9]+(?:-[a-z0-9]+)*$")
BKG_MUNICIPALITIES_URL = (
    "https://sgx.geodatenzentrum.de/wfs_vg250"
    "?service=WFS&version=2.0.0&request=GetFeature"
    "&typeNames=vg250:vg250_gem&srsName=EPSG:4326"
    "&outputFormat=application/json"
)
BKG_PAGE_SIZE = 2_000
NRW_MUNICIPALITIES_URL = (
    "https://www.arcgishostedserver.nrw.de/arcgis/rest/services/Hosted/"
    "VG250_GEM/FeatureServer/0/query"
)
GERMAN_STATE_ABBREVIATIONS = dict(zip(
    (f"{code:02d}" for code in range(1, 17)),
    ("SH", "HH", "NI", "HB", "NW", "HE", "RP", "BW", "BY", "SL", "BE", "BB", "MV", "SN", "ST", "TH"),
))
SPATIAL_GRID_SIZE_DEGREES = 0.25
SUPPORTED_TRANSIT_RADAR_ADAPTERS = {
    "bwTrias",
    "dbRegioBusNRW",
    "ivantoMQTT",
    "ruhrbahn",
    "shgMobil",
    "stadtwerkeMuenster",
    "swu",
    "vagPuls",
    "rnv",
    "vbb",
    "kvvEFA",
    "hvvEFA",
    "vvsEFA",
    "vrrEFA",
    "mvvEFA",
    "vvo",
    "vrs",
    "rmvHafas",
    "avvHafas",
    "oebb",
    "netherlands",
    "sweden",
    "ireland",
    "entur",
    "translink",
    "ttc",
    "bayArea511",
    "kingCounty",
    "mtaNY",
    "ctaChicago",
    "mbta",
    "wmata",
    "kyiv",
    "fintraffic",
    "translinkSEQ",
    "translinkQueensland",
    "adelaideMetro",
    "externalGTFS",
}
SUPPORTED_TRANSIT_RADAR_FEATURES = {
    "liveVehicles",
    "realtimeDepartures",
    "firstDepartures",
    "stopLookup",
    "realtimeDelay",
    "tripUpdates",
    "vehiclePositions",
    "vehicleBearing",
    "stopSequence",
    "alerts",
}
STATIC_TRANSIT_RADAR_PROVIDERS = {
    "rheinbahn-duesseldorf": {
        "cityID": "dusseldorf",
        "features": {
            "realtimeDepartures", "firstDepartures", "stopLookup", "realtimeDelay"
        }
    },
    "wsw-wuppertal": {
        "cityID": "wuppertal",
        "features": {"liveVehicles", "realtimeDelay"}
    },
    "stm-montreal": {
        "cityID": "montreal",
        "features": {
            "liveVehicles", "realtimeDepartures", "firstDepartures",
            "stopLookup", "realtimeDelay", "tripUpdates", "vehiclePositions",
            "stopSequence", "alerts"
        }
    },
}


def normalized(value: str) -> str:
    return value.lower().replace("ä", "ae").replace("ö", "oe").replace("ü", "ue").replace("ß", "ss").strip()


def identifier_component(value: str) -> str:
    folded = unicodedata.normalize("NFKD", normalized(value))
    ascii_value = folded.encode("ascii", "ignore").decode("ascii")
    return re.sub(r"[^a-z0-9]+", "-", ascii_value).strip("-") or "gemeinde"


def distance_meters(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    lat1, lon1, lat2, lon2 = map(math.radians, (lat1, lon1, lat2, lon2))
    return 2 * EARTH_RADIUS_METERS * math.asin(math.sqrt(
        math.sin((lat2 - lat1) / 2) ** 2 + math.cos(lat1) * math.cos(lat2) * math.sin((lon2 - lon1) / 2) ** 2
    ))


class DirectoryGTFSArchive:
    """Small read-only archive facade for an atomically published GTFS directory."""

    def __init__(self, root: Path) -> None:
        self.root = root

    def namelist(self) -> list[str]:
        return [path.name for path in self.root.iterdir() if path.is_file()]

    def open(self, filename: str):
        path = (self.root / filename).resolve()
        try:
            path.relative_to(self.root.resolve())
        except ValueError as error:
            raise FileNotFoundError(filename) from error
        return path.open("rb")

    def close(self) -> None:
        return None


def _rss_kib() -> int:
    """Return current RSS in KiB on Linux, or zero when unavailable."""
    try:
        with Path("/proc/self/status").open(encoding="ascii") as status_file:
            for line in status_file:
                if line.startswith("VmRSS:"):
                    return int(line.split()[1])
    except (OSError, ValueError):
        return _peak_rss_kib()
    return _peak_rss_kib()


def _peak_rss_kib() -> int:
    value = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return int(value if value < 10_000_000 else value / 1024)


class TemporaryZipArchive(zipfile.ZipFile):
    """ZipFile backed by a temporary path that is removed on close."""

    def __init__(self, path: Path) -> None:
        self._temporary_path = path
        super().__init__(path)

    def close(self) -> None:
        try:
            super().close()
        finally:
            self._temporary_path.unlink(missing_ok=True)


def record_input_provenance(
    output: Path,
    source_id: str,
    origin: str,
    archive: zipfile.ZipFile | DirectoryGTFSArchive,
    *,
    generated_cities: set[str] | None = None,
    extra_metadata: dict[str, object] | None = None,
) -> None:
    if isinstance(archive, DirectoryGTFSArchive):
        source_path = archive.root
    elif isinstance(archive, TemporaryZipArchive):
        source_path = archive._temporary_path
    else:
        filename = getattr(archive, "filename", None)
        source_path = Path(filename) if filename else None
    if source_path is None or not source_path.exists():
        return
    digest, size = artifact_provenance(source_path)
    record = provenance_record(
        source_id=source_id,
        path=str(source_path) if not isinstance(archive, TemporaryZipArchive) else origin,
        digest=digest,
        size=size,
        origin=origin,
    )
    if generated_cities is not None:
        record["generatedCities"] = sorted(generated_cities)
    if extra_metadata:
        conflicts = record.keys() & extra_metadata.keys()
        if conflicts:
            raise ValueError(f"input provenance metadata conflicts: {', '.join(sorted(conflicts))}")
        record.update(extra_metadata)
    update_input_provenance(output, sources={source_id: record})


def _download_to_tempfile(url: str, headers: dict[str, str]) -> Path:
    request = urllib.request.Request(url, headers=headers)
    raw_fd, raw_name = tempfile.mkstemp(prefix="haltewecker-gtfs-", suffix=".download")
    os.close(raw_fd)
    raw_path = Path(raw_name)
    try:
        with urlopen_with_tls(request, timeout=180) as response, raw_path.open("wb") as output:
            while True:
                try:
                    chunk = response.read(1024 * 1024)
                except TypeError:  # Small test doubles may expose read() only.
                    chunk = response.read()
                if not chunk:
                    break
                output.write(chunk)

        with raw_path.open("rb") as input_file:
            is_gzip = input_file.read(2) == b"\x1f\x8b"
        if not is_gzip:
            return raw_path

        decompressed_fd, decompressed_name = tempfile.mkstemp(
            prefix="haltewecker-gtfs-", suffix=".zip"
        )
        os.close(decompressed_fd)
        decompressed_path = Path(decompressed_name)
        try:
            with raw_path.open("rb") as input_file, gzip.GzipFile(fileobj=input_file) as compressed, decompressed_path.open("wb") as output:
                shutil.copyfileobj(compressed, output, length=1024 * 1024)
        except Exception:
            decompressed_path.unlink(missing_ok=True)
            raise
        raw_path.unlink(missing_ok=True)
        return decompressed_path
    except Exception:
        raw_path.unlink(missing_ok=True)
        raise


def load_gtfs_archive(
    url: str,
    headers: dict[str, str] | None = None,
) -> zipfile.ZipFile | DirectoryGTFSArchive:
    """Load a GTFS ZIP from a local path or HTTP(S) URL.

    Optional request headers support authenticated external feeds. Response
    bodies that are gzip-compressed (magic 1f 8b) are decompressed before ZIP
    open. Existing callers that pass only a URL keep working.
    """
    parsed_url = urlsplit(url)
    if parsed_url.scheme in ("", "file"):
        path = Path(parsed_url.path if parsed_url.scheme == "file" else url)
        if path.is_dir():
            return DirectoryGTFSArchive(path)
        return zipfile.ZipFile(path)

    request_headers = {"User-Agent": "HalteWeckerStopPipeline/1.0"}
    if headers:
        request_headers.update(headers)
    temporary_path = _download_to_tempfile(url, request_headers)
    try:
        return TemporaryZipArchive(temporary_path)
    except Exception:
        temporary_path.unlink(missing_ok=True)
        raise


def timed_stage(source: str, stage: str, callback):
    started = monotonic_clock.monotonic()
    provider_id = source if source not in {"all", "external"} else None
    with OperationMonitor(
        f"stop-data:{stage}",
        stage="stop-data-generation",
        provider_id=provider_id,
    ):
        result = callback()
    print(
        f"[StopData] source={source} stage={stage} "
        f"duration={monotonic_clock.monotonic() - started:.2f}s "
        f"rss_kib={_rss_kib()} peak_rss_kib={_peak_rss_kib()}"
    )
    return result


def paged_url(url: str, start_index: int) -> str:
    parts = urlsplit(url)
    query = dict(parse_qsl(parts.query, keep_blank_values=True))
    query.update({"count": str(BKG_PAGE_SIZE), "startIndex": str(start_index)})
    return urlunsplit((parts.scheme, parts.netloc, parts.path, urlencode(query), parts.fragment))


def load_municipality_features(source: str) -> list[dict[str, object]]:
    parsed_source = urlsplit(source)
    if parsed_source.scheme in ("", "file"):
        path = Path(parsed_source.path if parsed_source.scheme == "file" else source)
        payload = json.loads(path.read_text(encoding="utf-8"))
        features = payload.get("features", [])
        if not isinstance(features, list):
            raise ValueError("Municipality GeoJSON must contain a features array.")
        return features

    features: list[dict[str, object]] = []
    start_index = 0
    expected_count: int | None = None
    while expected_count is None or start_index < expected_count:
        request = urllib.request.Request(
            paged_url(source, start_index),
            headers={"User-Agent": "HalteWeckerStopPipeline/1.0"}
        )
        with urlopen_with_tls(request, timeout=180) as response:
            payload = json.load(response)

        page = payload.get("features", [])
        if not isinstance(page, list):
            raise ValueError("Municipality WFS response must contain a features array.")
        if expected_count is None:
            expected_count = int(payload.get("numberMatched", len(page)))
        features.extend(page)
        if not page:
            break
        start_index += len(page)

    if expected_count is not None and len(features) != expected_count:
        raise ValueError(
            f"Municipality WFS returned {len(features)} of {expected_count} features."
        )
    return features


def valid_bbox(value: object) -> tuple[float, float, float, float] | None:
    if not isinstance(value, list) or len(value) != 4:
        return None
    try:
        minimum_longitude, minimum_latitude, maximum_longitude, maximum_latitude = (
            float(component) for component in value
        )
    except (TypeError, ValueError):
        return None
    if minimum_longitude > maximum_longitude or minimum_latitude > maximum_latitude:
        return None
    return minimum_longitude, minimum_latitude, maximum_longitude, maximum_latitude


def municipalities_from_features(features: list[dict[str, object]]) -> list[dict[str, object]]:
    municipalities = []
    seen_codes: set[str] = set()
    for feature in features:
        if not isinstance(feature, dict):
            continue
        properties = feature.get("properties")
        geometry = feature.get("geometry")
        bbox = valid_bbox(feature.get("bbox"))
        if not isinstance(properties, dict) or not isinstance(geometry, dict) or bbox is None:
            continue

        code = str(properties.get("ags", "")).strip()
        name = str(properties.get("gen", "")).strip()
        state = str(properties.get("lkz", "")).strip()
        if not code or not name or code in seen_codes:
            continue
        if geometry.get("type") not in ("Polygon", "MultiPolygon"):
            continue

        municipalities.append({
            "code": code,
            "name": name,
            "state": state,
            "bbox": bbox,
            "geometry": geometry
        })
        seen_codes.add(code)

    if not municipalities:
        raise ValueError("No valid German municipalities were loaded from BKG.")
    return municipalities


def municipality_geometry_bbox(geometry: object) -> list[float]:
    """Validate GeoJSON longitude/latitude rings and derive their bounding box."""
    if not isinstance(geometry, dict):
        raise ValueError("Municipality has no geometry.")
    coordinates = geometry.get("coordinates")
    if geometry.get("type") == "Polygon":
        polygons = [coordinates]
    elif geometry.get("type") == "MultiPolygon":
        polygons = coordinates
    else:
        raise ValueError("Municipality geometry must be Polygon or MultiPolygon.")
    if not isinstance(polygons, list) or not polygons:
        raise ValueError("Municipality geometry is empty.")
    minimum_longitude, minimum_latitude = math.inf, math.inf
    maximum_longitude, maximum_latitude = -math.inf, -math.inf
    for polygon in polygons:
        if not isinstance(polygon, list) or not polygon:
            raise ValueError("Municipality polygon is empty.")
        for ring in polygon:
            if not isinstance(ring, list) or len(ring) < 4 or ring[0] != ring[-1]:
                raise ValueError("Municipality polygon has an invalid ring.")
            for point in ring:
                if not isinstance(point, list) or len(point) < 2:
                    raise ValueError("Municipality polygon has an invalid point.")
                longitude, latitude = float(point[0]), float(point[1])
                if not (-180 <= longitude <= 180 and -90 <= latitude <= 90):
                    raise ValueError("Municipality coordinates are not EPSG:4326.")
                minimum_longitude = min(minimum_longitude, longitude)
                minimum_latitude = min(minimum_latitude, latitude)
                maximum_longitude = max(maximum_longitude, longitude)
                maximum_latitude = max(maximum_latitude, latitude)
    return [minimum_longitude, minimum_latitude, maximum_longitude, maximum_latitude]


def load_nrw_municipality_features() -> list[dict[str, object]]:
    """Read the nationwide BKG VG250 copy published on the NRW geoportal."""
    def query(parameters: dict[str, object]) -> dict[str, object]:
        request = urllib.request.Request(
            NRW_MUNICIPALITIES_URL + "?" + urlencode(parameters),
            headers={"User-Agent": "HalteWeckerStopPipeline/1.0"},
        )
        with urlopen_with_tls(request, timeout=180) as response:
            payload = json.load(response)
        if not isinstance(payload, dict) or "error" in payload:
            raise ValueError("NRW municipality query failed.")
        return payload

    # GF=4 selects land geometries, excluding sea/lake variants with the same AGS.
    expected_count = int(query({"where": "gf=4", "returnCountOnly": "true", "f": "json"})["count"])
    if expected_count <= 0:
        raise ValueError("NRW municipality source is empty.")
    features: list[dict[str, object]] = []
    codes: set[str] = set()
    states: set[str] = set()
    while len(features) < expected_count:
        payload = query({
            "where": "gf=4", "outFields": "ags,gen,sn_l", "outSR": 4326,
            "orderByFields": "fid ASC", "resultOffset": len(features),
            "resultRecordCount": BKG_PAGE_SIZE, "returnGeometry": "true", "f": "geojson",
        })
        page = payload.get("features")
        if not isinstance(page, list) or not page:
            raise ValueError("NRW municipality source returned an incomplete page.")
        for feature in page:
            properties = feature.get("properties", {}) if isinstance(feature, dict) else {}
            code = properties.get("ags")
            name = properties.get("gen")
            state = properties.get("sn_l")
            if (not isinstance(code, str) or not re.fullmatch(r"\d{8}", code)
                    or code in codes or not isinstance(name, str) or not name.strip()
                    or state not in GERMAN_STATE_ABBREVIATIONS or not code.startswith(state)):
                raise ValueError("NRW municipality has invalid or duplicate attributes.")
            feature["bbox"] = municipality_geometry_bbox(feature.get("geometry"))
            properties["lkz"] = GERMAN_STATE_ABBREVIATIONS[state]
            features.append(feature)
            codes.add(code)
            states.add(state)
    if len(features) != expected_count or states != set(GERMAN_STATE_ABBREVIATIONS):
        raise ValueError("NRW municipality source is incomplete.")
    return features


def load_municipalities(source: str, *, cache_root: Path | None = None) -> list[dict[str, object]]:
    """Refresh boundaries; retain validated reference data through source outages."""
    is_remote = urlsplit(source).scheme in ("http", "https")
    cache_path = None
    if cache_root is not None and is_remote:
        key = hashlib.sha256(source.encode("utf-8")).hexdigest()
        cache_path = cache_root / f"municipalities-{key}.json"
    origin = "bkg"
    try:
        features = load_municipality_features(source)
        municipalities = municipalities_from_features(features)
    except (OSError, ValueError, TypeError, KeyError) as source_error:
        if not is_remote:
            raise
        if cache_path is not None and cache_path.is_file():
            try:
                cached = json.loads(cache_path.read_text(encoding="utf-8"))
                features = cached["features"]
                encoded = json.dumps(features, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
                if (cached["source"] != source or cached["featureCount"] != len(features)
                        or cached["sha256"] != hashlib.sha256(encoded).hexdigest()):
                    raise ValueError("Municipality cache metadata/checksum mismatch.")
                municipalities = municipalities_from_features(features)
            except (OSError, ValueError, TypeError, KeyError) as cache_error:
                print(f"[StopData] source=bkg status=WARN cache=invalid reason={cache_error}", flush=True)
            else:
                print(
                    f"[StopData] source=bkg status=WARN fallback=validated-cache "
                    f"origin={cached.get('origin', 'unknown')} retrievedAt={cached.get('retrievedAt', 'unknown')} "
                    f"reason={source_error}", flush=True,
                )
                return municipalities
        if source != BKG_MUNICIPALITIES_URL:
            raise
        print(f"[StopData] source=bkg status=WARN fallback=nrw-vg250 reason={source_error}", flush=True)
        features = load_nrw_municipality_features()
        municipalities = municipalities_from_features(features)
        origin = NRW_MUNICIPALITIES_URL
        print(
            "[StopData] source=bkg status=WARN fallback=nrw-vg250 referenceDate=unconfirmed "
            f"municipalities={len(municipalities)}", flush=True,
        )
    if cache_path is not None:
        cache_path.parent.mkdir(parents=True, exist_ok=True)
        encoded = json.dumps(features, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        payload = {
            "source": source, "origin": origin, "retrievedAt": datetime.now().astimezone().isoformat(),
            "featureCount": len(features), "sha256": hashlib.sha256(encoded).hexdigest(), "features": features,
        }
        temporary_path = None
        try:
            with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=cache_path.parent,
                                             prefix=".municipalities-", suffix=".tmp", delete=False) as target:
                temporary_path = Path(target.name)
                json.dump(payload, target, ensure_ascii=False, separators=(",", ":"))
            os.replace(temporary_path, cache_path)
        finally:
            if temporary_path is not None:
                temporary_path.unlink(missing_ok=True)
    return municipalities


def grid_coordinate(value: float) -> int:
    return math.floor(value / SPATIAL_GRID_SIZE_DEGREES)


def municipality_spatial_index(
    municipalities: list[dict[str, object]]
) -> dict[tuple[int, int], list[int]]:
    index: dict[tuple[int, int], list[int]] = {}
    for municipality_index, municipality in enumerate(municipalities):
        minimum_longitude, minimum_latitude, maximum_longitude, maximum_latitude = municipality["bbox"]
        for longitude_cell in range(
            grid_coordinate(float(minimum_longitude)),
            grid_coordinate(float(maximum_longitude)) + 1
        ):
            for latitude_cell in range(
                grid_coordinate(float(minimum_latitude)),
                grid_coordinate(float(maximum_latitude)) + 1
            ):
                index.setdefault((longitude_cell, latitude_cell), []).append(municipality_index)
    return index


def point_is_on_segment(
    longitude: float,
    latitude: float,
    start: list[float],
    end: list[float]
) -> bool:
    start_longitude, start_latitude = float(start[0]), float(start[1])
    end_longitude, end_latitude = float(end[0]), float(end[1])
    cross_product = (
        (latitude - start_latitude) * (end_longitude - start_longitude)
        - (longitude - start_longitude) * (end_latitude - start_latitude)
    )
    if abs(cross_product) > 1e-10:
        return False
    return (
        min(start_longitude, end_longitude) - 1e-10
        <= longitude
        <= max(start_longitude, end_longitude) + 1e-10
        and min(start_latitude, end_latitude) - 1e-10
        <= latitude
        <= max(start_latitude, end_latitude) + 1e-10
    )


def point_is_in_ring(longitude: float, latitude: float, ring: object) -> bool:
    if not isinstance(ring, list) or len(ring) < 4:
        return False

    inside = False
    previous = ring[-1]
    for current in ring:
        if not isinstance(previous, list) or not isinstance(current, list):
            previous = current
            continue
        if len(previous) < 2 or len(current) < 2:
            previous = current
            continue
        if point_is_on_segment(longitude, latitude, previous, current):
            return True

        previous_longitude, previous_latitude = float(previous[0]), float(previous[1])
        current_longitude, current_latitude = float(current[0]), float(current[1])
        crosses_latitude = (current_latitude > latitude) != (previous_latitude > latitude)
        if crosses_latitude:
            intersection = (
                (previous_longitude - current_longitude)
                * (latitude - current_latitude)
                / (previous_latitude - current_latitude)
                + current_longitude
            )
            if longitude < intersection:
                inside = not inside
        previous = current
    return inside


def point_is_in_polygon(longitude: float, latitude: float, polygon: object) -> bool:
    if not isinstance(polygon, list) or not polygon:
        return False
    if not point_is_in_ring(longitude, latitude, polygon[0]):
        return False
    return not any(point_is_in_ring(longitude, latitude, hole) for hole in polygon[1:])


def point_is_in_geometry(longitude: float, latitude: float, geometry: object) -> bool:
    if not isinstance(geometry, dict):
        return False
    coordinates = geometry.get("coordinates")
    if geometry.get("type") == "Polygon":
        return point_is_in_polygon(longitude, latitude, coordinates)
    if geometry.get("type") == "MultiPolygon" and isinstance(coordinates, list):
        return any(point_is_in_polygon(longitude, latitude, polygon) for polygon in coordinates)
    return False


def municipality_for_coordinate(
    latitude: float,
    longitude: float,
    municipalities: list[dict[str, object]],
    spatial_index: dict[tuple[int, int], list[int]]
) -> dict[str, object] | None:
    candidates = spatial_index.get(
        (grid_coordinate(longitude), grid_coordinate(latitude)),
        []
    )
    matches = []
    for candidate_index in candidates:
        municipality = municipalities[candidate_index]
        minimum_longitude, minimum_latitude, maximum_longitude, maximum_latitude = municipality["bbox"]
        if not (
            float(minimum_longitude) <= longitude <= float(maximum_longitude)
            and float(minimum_latitude) <= latitude <= float(maximum_latitude)
        ):
            continue
        if point_is_in_geometry(longitude, latitude, municipality["geometry"]):
            matches.append(municipality)

    if not matches:
        return None
    return min(
        matches,
        key=lambda municipality: (
            float(municipality["bbox"][2]) - float(municipality["bbox"][0])
        ) * (
            float(municipality["bbox"][3]) - float(municipality["bbox"][1])
        )
    )


def load_table(archive: zipfile.ZipFile, filename: str) -> list[dict[str, str]]:
    if filename not in archive.namelist():
        return []
    with archive.open(filename) as file:
        text = io.TextIOWrapper(file, encoding="utf-8-sig")
        return list(normalized_dict_reader(text))


def iter_table(
    archive: zipfile.ZipFile,
    filename: str
) -> Iterable[dict[str, str]]:
    if filename not in archive.namelist():
        return
    with archive.open(filename) as file:
        text = io.TextIOWrapper(file, encoding="utf-8-sig")
        yield from normalized_dict_reader(text)


def canonicalize(rows: list[dict[str, str]]) -> list[dict[str, object]]:
    by_id = {row["stop_id"]: row for row in rows if row.get("stop_id")}
    unique: dict[tuple[str, int, int], dict[str, object]] = {}
    for row in by_id.values():
        source = by_id.get(row.get("parent_station", "")) or row
        try:
            latitude, longitude = float(source["stop_lat"]), float(source["stop_lon"])
        except (KeyError, TypeError, ValueError):
            continue
        name = source.get("stop_name", "").strip()
        if not name:
            continue
        key = normalized(name), round(latitude * 10_000), round(longitude * 10_000)
        unique.setdefault(key, {
            "id": source["stop_id"], "name": name, "latitude": latitude,
            "longitude": longitude, "searchName": normalized(name)
        })
    return list(unique.values())


def swiss_stops(
    rows: Iterable[dict[str, str]],
    statistics: dict[str, int] | None = None
) -> Iterable[dict[str, object]]:
    """Stream valid Swiss GTFS stops without canonicalizing platform IDs."""
    skipped = statistics if statistics is not None else {
        "read": 0,
        "emptyID": 0,
        "emptyName": 0,
        "invalidCoordinate": 0
    }
    for row in rows:
        skipped["read"] = skipped.get("read", 0) + 1
        stop_id = row.get("stop_id", "").strip()
        name = row.get("stop_name", "").strip()
        if not stop_id:
            skipped["emptyID"] = skipped.get("emptyID", 0) + 1
            continue
        if not name:
            skipped["emptyName"] = skipped.get("emptyName", 0) + 1
            continue
        try:
            latitude, longitude = float(row["stop_lat"]), float(row["stop_lon"])
            if not -90 <= latitude <= 90 or not -180 <= longitude <= 180:
                raise ValueError
        except (KeyError, TypeError, ValueError):
            skipped["invalidCoordinate"] = skipped.get("invalidCoordinate", 0) + 1
            continue
        yield {
            "id": stop_id,
            "name": name,
            "latitude": latitude,
            "longitude": longitude,
            "searchName": normalized(name)
        }


def canonical_stop_id_by_stop_id(
    rows: list[dict[str, str]]
) -> dict[str, str]:
    by_id = {row["stop_id"]: row for row in rows if row.get("stop_id")}
    return {
        stop_id: (by_id.get(row.get("parent_station", "")) or row)["stop_id"]
        for stop_id, row in by_id.items()
    }


def line_names(route: dict[str, str]) -> list[str]:
    names = []
    for key in ("route_short_name", "route_long_name"):
        value = route.get(key, "").strip()
        if value and value not in names:
            names.append(value)
    return names


def build_lines_by_stop_id(
    stop_rows: list[dict[str, str]],
    stop_times: Iterable[dict[str, str]],
    trips: list[dict[str, str]],
    routes: list[dict[str, str]],
    included_stop_ids: set[str] | None = None
) -> dict[str, dict[str, dict[str, object]]]:
    canonical_ids = canonical_stop_id_by_stop_id(stop_rows)
    route_by_id = {
        row["route_id"]: row for row in routes if row.get("route_id")
    }
    route_id_by_trip_id = {
        row["trip_id"]: row.get("route_id", "")
        for row in trips if row.get("trip_id")
    }
    lines_by_stop_id: dict[str, dict[str, dict[str, object]]] = {}

    for stop_time in stop_times:
        canonical_stop_id = canonical_ids.get(stop_time.get("stop_id", ""))
        if (
            included_stop_ids is not None
            and canonical_stop_id not in included_stop_ids
        ):
            continue
        route_id = route_id_by_trip_id.get(stop_time.get("trip_id", ""), "")
        route = route_by_id.get(route_id)
        if canonical_stop_id is None or route is None:
            continue

        names = line_names(route)
        if not names:
            continue

        route_type_value = route.get("route_type", "").strip()
        line: dict[str, object] = {
            "routeID": route_id,
            "agencyID": route.get("agency_id", "").strip() or None,
            "names": names
        }
        if route_type_value.isdigit():
            line["routeType"] = int(route_type_value)
        lines_by_stop_id.setdefault(canonical_stop_id, {})[route_id] = line

    return lines_by_stop_id


def build_lines_by_stop_id_noncanonical(
    stop_rows: list[dict[str, str]],
    stop_times: Iterable[dict[str, str]],
    trips: list[dict[str, str]],
    routes: list[dict[str, str]],
    included_stop_ids: set[str] | None = None
) -> dict[str, dict[str, dict[str, object]]]:
    """Variant that preserves raw stop IDs, for feeds where stop packages use raw IDs."""
    route_by_id = {
        row["route_id"]: row for row in routes if row.get("route_id")
    }
    route_id_by_trip_id = {
        row["trip_id"]: row.get("route_id", "")
        for row in trips if row.get("trip_id")
    }
    lines_by_stop_id: dict[str, dict[str, dict[str, object]]] = {}

    for stop_time in stop_times:
        stop_id = stop_time.get("stop_id", "")
        if included_stop_ids is not None and stop_id not in included_stop_ids:
            continue
        route_id = route_id_by_trip_id.get(stop_time.get("trip_id", ""), "")
        route = route_by_id.get(route_id)
        if not stop_id or route is None:
            continue

        names = line_names(route)
        if not names:
            continue

        route_type_value = route.get("route_type", "").strip()
        line: dict[str, object] = {
            "routeID": route_id,
            "agencyID": route.get("agency_id", "").strip() or None,
            "names": names
        }
        if route_type_value.isdigit():
            line["routeType"] = int(route_type_value)
        lines_by_stop_id.setdefault(stop_id, {})[route_id] = line

    return lines_by_stop_id


def load_cities(path: Path) -> list[dict[str, object]]:
    cities = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(cities, list) or not cities:
        raise ValueError("City configuration must contain a non-empty JSON array.")

    seen_ids: set[str] = set()
    for city in cities:
        city_id = city.get("id")
        name = city.get("name")
        aliases = city.get("aliases", [])
        latitude = city.get("latitude")
        longitude = city.get("longitude")
        radius = city.get("radiusMeters")
        transit_radar = city.get("transitRadar")
        package_mode = city.get("packageMode", "german")

        if not isinstance(city_id, str) or not CITY_ID_PATTERN.fullmatch(city_id):
            raise ValueError(f"Invalid city id: {city_id!r}")
        if city_id in seen_ids:
            raise ValueError(f"Duplicate city id: {city_id}")
        if not isinstance(name, str) or not name.strip():
            raise ValueError(f"Invalid city name for {city_id}")
        if not isinstance(aliases, list) or not all(isinstance(alias, str) for alias in aliases):
            raise ValueError(f"Invalid aliases for {city_id}")
        if not isinstance(latitude, (int, float)) or not -90 <= latitude <= 90:
            raise ValueError(f"Invalid latitude for {city_id}")
        if not isinstance(longitude, (int, float)) or not -180 <= longitude <= 180:
            raise ValueError(f"Invalid longitude for {city_id}")
        if not isinstance(radius, (int, float)) or radius <= 0:
            raise ValueError(f"Invalid radius for {city_id}")
        if package_mode not in {"german", "swiss", "austrian", "external"}:
            raise ValueError(f"Invalid package mode for {city_id}: {package_mode!r}")
        if transit_radar is not None:
            validate_transit_radar(city_id, latitude, longitude, transit_radar)

        seen_ids.add(city_id)

    return cities


def validate_transit_radar(
    city_id: str,
    latitude: float,
    longitude: float,
    configuration: object
) -> None:
    configurations = transit_radar_configurations(configuration)
    for provider_configuration in configurations:
        validate_transit_radar_provider(
            city_id,
            latitude,
            longitude,
            provider_configuration
        )


def transit_radar_configurations(configuration: object) -> list[dict[str, object]]:
    if isinstance(configuration, dict):
        return [configuration]
    if isinstance(configuration, list) and configuration and all(
        isinstance(item, dict) for item in configuration
    ):
        return configuration
    raise ValueError("Invalid transit radar configuration")


def validate_transit_radar_provider(
    city_id: str,
    latitude: float,
    longitude: float,
    configuration: dict[str, object]
) -> None:
    if not isinstance(configuration, dict):
        raise ValueError(f"Invalid transit radar configuration for {city_id}")

    adapter = configuration.get("adapter")
    region = configuration.get("region")
    is_enabled = configuration.get("isEnabled", True)
    if adapter is None:
        provider_id = configuration.get("providerID")
        static_provider = STATIC_TRANSIT_RADAR_PROVIDERS.get(provider_id)
        features = configuration.get("features")
        if (
            static_provider is None
            or static_provider["cityID"] != city_id
            or not isinstance(features, list)
            or set(features) != static_provider["features"]
            or configuration.get("region") is not None
        ):
            raise ValueError(f"Invalid static transit radar provider for {city_id}")
        return
    if adapter not in SUPPORTED_TRANSIT_RADAR_ADAPTERS:
        raise ValueError(f"Invalid transit radar adapter for {city_id}")
    explicit_features = configuration.get("features")
    if explicit_features is not None:
        if (
            not isinstance(explicit_features, list)
            or not all(isinstance(feature, str) for feature in explicit_features)
            or len(explicit_features) != len(set(explicit_features))
            or not set(explicit_features).issubset(SUPPORTED_TRANSIT_RADAR_FEATURES)
        ):
            raise ValueError(f"Invalid transit radar features for {city_id}")
    if not isinstance(is_enabled, bool):
        raise ValueError(f"Invalid transit radar availability for {city_id}")

    service_scope_points = configuration.get("serviceScopePoints")
    if service_scope_points is not None:
        if not isinstance(service_scope_points, list):
            raise ValueError(f"Invalid service scope points for {city_id}")
        for point in service_scope_points:
            if not isinstance(point, dict):
                raise ValueError(f"Invalid service scope point for {city_id}")
            if not isinstance(point.get("id"), str) or not point["id"].strip():
                raise ValueError(f"Invalid service scope point ID for {city_id}")
            if not isinstance(point.get("name"), str) or not point["name"].strip():
                raise ValueError(f"Invalid service scope point name for {city_id}")
            for coordinate_key in ("latitude", "longitude", "radiusMeters"):
                coordinate = point.get(coordinate_key)
                if not isinstance(coordinate, (int, float)) or not math.isfinite(coordinate):
                    raise ValueError(f"Invalid service scope point {coordinate_key} for {city_id}")
            if point["radiusMeters"] <= 0:
                raise ValueError(f"Invalid service scope point radius for {city_id}")

    if adapter == "bwTrias":
        if region is not None:
            raise ValueError(f"bwTrias does not use a radar region for {city_id}")
        if configuration.get("radarStops") is not None:
            raise ValueError(f"bwTrias does not use radar stops for {city_id}")
        if configuration.get("efaPath") is not None:
            raise ValueError(f"bwTrias does not use an EFA path for {city_id}")
        return

    if adapter == "stadtwerkeMuenster":
        if city_id != "munster" or region is not None:
            raise ValueError(f"Invalid Stadtwerke Münster configuration for {city_id}")
        return

    if adapter == "swu":
        if city_id != "ulm" or region is not None:
            raise ValueError(f"Invalid SWU configuration for {city_id}")
        return

    if adapter == "shgMobil":
        if city_id != "schaumburg" or region is not None:
            raise ValueError(f"Invalid SHG Mobil configuration for {city_id}")
        return

    if adapter == "rmvHafas":
        if region is not None:
            raise ValueError(f"RMV HAFAS does not use a radar region for {city_id}")
        return
    
    if adapter == "avvHafas":
        if region is not None:
            raise ValueError(f"AVV HAFAS does not use a radar region for {city_id}")
        return

    if adapter == "oebb":
        if region is not None:
            raise ValueError(f"ÖBB does not use a radar region for {city_id}")
        return

    if adapter == "netherlands":
        return

    if adapter == "fintraffic":
        if not isinstance(region, dict):
            raise ValueError(f"Fintraffic requires a geographic region for {city_id}")
        features = configuration.get("features")
        required = {"liveVehicles", "realtimeDepartures", "tripUpdates", "vehiclePositions"}
        if not isinstance(features, list) or not required.issubset(features):
            raise ValueError(f"Fintraffic features are invalid for {city_id}")
        for key in ("realtimeURL", "tripUpdatesURL"):
            value = configuration.get(key)
            if not isinstance(value, str) or not value.startswith("https://"):
                raise ValueError(f"Fintraffic requires an HTTPS {key} for {city_id}")
        return

    if adapter == "externalGTFS":
        provider_id = configuration.get("providerID")
        features = configuration.get("features")
        if isinstance(provider_id, str) and provider_id.startswith("poland-"):
            if (
                not isinstance(features, list)
                or not {"firstDepartures", "stopLookup"}.issubset(features)
                or any(
                    not isinstance(configuration.get(key), str)
                    or not str(configuration[key]).startswith("https://")
                    for key in ("staticBaseURL", "boardURL")
                )
            ):
                raise ValueError(f"Invalid Polish external GTFS configuration for {city_id}")
            has_live_vehicles = "liveVehicles" in features or "vehiclePositions" in features
            if has_live_vehicles:
                region = configuration.get("region")
                if (
                    not isinstance(region, dict)
                    or not isinstance(configuration.get("realtimeURL"), str)
                    or not str(configuration["realtimeURL"]).startswith("https://")
                    or not {"liveVehicles", "vehiclePositions"}.issubset(features)
                    or not region.get("minimumLatitude") < region.get("maximumLatitude")
                    or not region.get("minimumLongitude") < region.get("maximumLongitude")
                    or not region.get("minimumLatitude") <= latitude <= region.get("maximumLatitude")
                    or not region.get("minimumLongitude") <= longitude <= region.get("maximumLongitude")
                ):
                    raise ValueError(f"Invalid Polish live external GTFS configuration for {city_id}")
            elif configuration.get("region") is not None or "realtimeURL" in configuration:
                raise ValueError(f"Invalid Polish static/realtime external GTFS configuration for {city_id}")
            if "tripUpdates" in features and not isinstance(configuration.get("tripUpdatesURL"), str):
                raise ValueError(f"Polish TripUpdates URL is missing for {city_id}")
            return
        if configuration.get("staticOnly") is not True:
            required = {
                "liveVehicles",
                "realtimeDepartures",
                "realtimeDelay",
                "tripUpdates",
                "vehiclePositions",
            }
            valid_realtime_city = (
                provider_id == "australia-transport-nsw"
                and city_id in {"sydney", "newcastle", "wollongong", "central-coast"}
            ) or (
                provider_id == "australia-transport-canberra"
                and city_id == "canberra"
            )
            if (
                not valid_realtime_city
                or not isinstance(configuration.get("region"), dict)
                or not isinstance(features, list)
                or not required.issubset(features)
                or any(
                    not isinstance(configuration.get(key), str)
                    or not str(configuration[key]).startswith("https://")
                    for key in ("staticBaseURL", "boardURL", "realtimeURL", "tripUpdatesURL")
                )
            ):
                raise ValueError(f"Invalid Australian external GTFS configuration for {city_id}")
            return
        if provider_id == "israel-mot":
            if (
                not isinstance(features, list)
                or not {"firstDepartures", "stopLookup"}.issubset(features)
                or configuration.get("region") is not None
                or any(
                    feature in features
                    for feature in (
                        "liveVehicles",
                        "realtimeDepartures",
                        "realtimeDelay",
                        "tripUpdates",
                        "vehiclePositions",
                    )
                )
            ):
                raise ValueError(f"Invalid Israel static-only external GTFS configuration for {city_id}")
            for key in ("staticBaseURL", "boardURL"):
                value = configuration.get(key)
                if not isinstance(value, str) or not value.startswith("https://"):
                    raise ValueError(f"Israel static-only external GTFS requires an HTTPS {key} for {city_id}")
            return
        if (
            not isinstance(provider_id, str)
            or not provider_id.startswith("australia-")
            or configuration.get("staticOnly") is not True
            or not isinstance(features, list)
            or not {"firstDepartures", "stopLookup"}.issubset(features)
            or configuration.get("region") is not None
            or any(
                feature in features
                for feature in (
                    "liveVehicles",
                    "realtimeDepartures",
                    "realtimeDelay",
                    "tripUpdates",
                    "vehiclePositions",
                )
            )
        ):
            raise ValueError(f"Invalid static-only external GTFS configuration for {city_id}")
        for key in ("staticBaseURL", "boardURL"):
            value = configuration.get(key)
            if not isinstance(value, str) or not value.startswith("https://"):
                raise ValueError(f"Static-only external GTFS requires an HTTPS {key} for {city_id}")
        return

    if adapter in {"translinkSEQ", "translinkQueensland", "adelaideMetro"}:
        expected_city_ids = (
            {"brisbane", "gold-coast", "sunshine-coast"}
            if adapter == "translinkSEQ"
            else {"cairns", "bowen", "innisfail", "fraser-coast"}
            if adapter == "translinkQueensland"
            else {"adelaide"}
        )
        if city_id not in expected_city_ids or not isinstance(region, dict):
            raise ValueError(f"Invalid Australia GTFS-RT configuration for {city_id}")
        if adapter == "translinkQueensland":
            provider_id = configuration.get("providerID")
            if not isinstance(provider_id, str) or not provider_id.startswith("australia-translink-"):
                raise ValueError(f"Australia Queensland GTFS-RT requires providerID for {city_id}")
        features = configuration.get("features")
        required = {"liveVehicles", "realtimeDepartures", "tripUpdates", "vehiclePositions"}
        if not isinstance(features, list) or not required.issubset(features):
            raise ValueError(f"Australia GTFS-RT features are invalid for {city_id}")
        for key in ("staticBaseURL", "boardURL", "realtimeURL", "tripUpdatesURL"):
            value = configuration.get(key)
            if not isinstance(value, str) or not value.startswith("https://"):
                raise ValueError(f"Australia GTFS-RT requires an HTTPS {key} for {city_id}")
        return

    if adapter == "kyiv":
        if city_id != "kyiv":
            raise ValueError(f"Invalid Kyiv configuration for {city_id}")
        if not isinstance(region, dict):
            raise ValueError(f"Kyiv requires a geographic region for {city_id}")
        if configuration.get("staticOnly") is not True:
            raise ValueError(f"Kyiv must be configured as static-only for {city_id}")
        for key in ("staticBaseURL", "boardURL", "realtimeURL"):
            value = configuration.get(key)
            if not isinstance(value, str) or not value.startswith("https://"):
                raise ValueError(f"Kyiv requires an HTTPS {key} for {city_id}")
        features = configuration.get("features")
        required = {"liveVehicles", "firstDepartures", "stopLookup", "vehiclePositions", "stopSequence"}
        forbidden = {"realtimeDepartures", "realtimeDelay", "tripUpdates", "vehicleBearing"}
        if not isinstance(features, list) or not required.issubset(features) or forbidden.intersection(features):
            raise ValueError(f"Kyiv features are invalid for {city_id}")
        if configuration.get("tripUpdatesURL") is not None:
            raise ValueError(f"Kyiv does not use TripUpdates for {city_id}")
        return

    if adapter == "mbta":
        if city_id != "boston":
            raise ValueError(f"Invalid MBTA configuration for {city_id}")
        if not isinstance(region, dict):
            raise ValueError(f"MBTA requires a geographic region for {city_id}")
        for key in ("staticBaseURL", "boardURL", "realtimeURL", "tripUpdatesURL"):
            value = configuration.get(key)
            if not isinstance(value, str) or not value.startswith("https://"):
                raise ValueError(f"MBTA requires an HTTPS {key} for {city_id}")
        features = configuration.get("features")
        if not isinstance(features, list) or "liveVehicles" not in features:
            raise ValueError(f"MBTA requires liveVehicles for {city_id}")
        if "vehicleBearing" in features:
            raise ValueError(f"MBTA vehicleBearing is not verified for {city_id}")
        return

    if adapter == "wmata":
        if city_id != "washington-dc":
            raise ValueError(f"Invalid WMATA configuration for {city_id}")
        if not isinstance(region, dict):
            raise ValueError(f"WMATA requires a geographic region for {city_id}")
        for key in ("staticBaseURL", "boardURL", "realtimeURL", "tripUpdatesURL"):
            value = configuration.get(key)
            if not isinstance(value, str) or not value.startswith("https://"):
                raise ValueError(f"WMATA requires an HTTPS {key} for {city_id}")
        features = configuration.get("features")
        if not isinstance(features, list) or "liveVehicles" not in features:
            raise ValueError(f"WMATA requires liveVehicles for {city_id}")
        return

    if adapter == "sweden":
        if configuration.get("radarStops") is not None:
            raise ValueError(f"Sweden does not use radar stops for {city_id}")
        operator = configuration.get("operator")
        if not isinstance(operator, str) or not operator.strip():
            raise ValueError(f"Sweden requires a non-empty operator for {city_id}")
        return

    if adapter == "ireland":
        if not isinstance(region, dict):
            raise ValueError(f"Ireland requires a radar region for {city_id}")
        return

    if adapter == "translink":
        if city_id != "vancouver":
            raise ValueError(f"Invalid TransLink configuration for {city_id}")
        if configuration.get("region") is not None:
            raise ValueError(f"TransLink does not use a radar region for {city_id}")
        if configuration.get("radarStops") is not None:
            raise ValueError(f"TransLink does not use radar stops for {city_id}")
        if configuration.get("gatewayURL") is not None:
            raise ValueError(f"TransLink does not use a gateway URL in the manifest for {city_id}")
        for key in ("staticBaseURL", "realtimeURL"):
            value = configuration.get(key)
            if not isinstance(value, str) or not value.startswith("https://"):
                raise ValueError(f"TransLink requires an HTTPS {key} for {city_id}")
        features = configuration.get("features")
        if isinstance(features, list) and any(
            feature in {"liveVehicles", "vehiclePositions"} for feature in features
        ):
            raise ValueError(f"TransLink Radar is disabled for {city_id}")
        return

    if adapter == "ttc":
        if city_id != "toronto":
            raise ValueError(f"Invalid TTC configuration for {city_id}")
        if configuration.get("region") is not None:
            raise ValueError(f"TTC does not use a radar region for {city_id}")
        if configuration.get("radarStops") is not None:
            raise ValueError(f"TTC does not use radar stops for {city_id}")
        if configuration.get("gatewayURL") is not None:
            raise ValueError(f"TTC does not use a gateway URL in the manifest for {city_id}")
        for key in ("staticBaseURL", "realtimeURL"):
            value = configuration.get(key)
            if not isinstance(value, str) or not value.startswith("https://"):
                raise ValueError(f"TTC requires an HTTPS {key} for {city_id}")
        features = configuration.get("features")
        if isinstance(features, list) and any(
            feature in {"liveVehicles", "vehiclePositions"} for feature in features
        ):
            raise ValueError(f"TTC Radar is disabled for {city_id}")
        return

    if adapter == "kingCounty":
        if city_id != "seattle":
            raise ValueError(f"Invalid King County configuration for {city_id}")
        if configuration.get("radarStops") is not None or configuration.get("gatewayURL") is not None:
            raise ValueError(f"King County does not use radar stops or gateway URL for {city_id}")
        for key in ("staticBaseURL", "boardURL", "realtimeURL", "tripUpdatesURL"):
            value = configuration.get(key)
            if not isinstance(value, str) or not value.startswith("https://"):
                raise ValueError(f"King County requires an HTTPS {key} for {city_id}")
        return

    if adapter == "bayArea511":
        if city_id not in {"san-francisco", "oakland", "berkeley", "san-jose"}:
            raise ValueError(f"Invalid 511 Bay Area configuration for {city_id}")
        if configuration.get("radarStops") is not None:
            raise ValueError(f"511 Bay Area does not use radar stops for {city_id}")
        if configuration.get("gatewayURL") is not None:
            raise ValueError(f"511 Bay Area does not use a gateway URL for {city_id}")
        for key in ("staticBaseURL", "boardURL", "realtimeURL", "tripUpdatesURL"):
            value = configuration.get(key)
            if not isinstance(value, str) or not value.startswith("https://"):
                raise ValueError(f"511 Bay Area requires an HTTPS {key} for {city_id}")
        return

    if adapter == "ctaChicago":
        if city_id != "chicago":
            raise ValueError(f"Invalid CTA Chicago configuration for {city_id}")
        if configuration.get("region") is not None:
            raise ValueError(f"CTA Chicago does not use a radar region for {city_id}")
        if configuration.get("radarStops") is not None:
            raise ValueError(f"CTA Chicago does not use radar stops for {city_id}")
        if configuration.get("gatewayURL") is not None:
            raise ValueError(f"CTA Chicago does not use a gateway URL for {city_id}")
        for key in ("staticBaseURL", "boardURL"):
            value = configuration.get(key)
            if not isinstance(value, str) or not value.startswith("https://"):
                raise ValueError(f"CTA Chicago requires an HTTPS {key} for {city_id}")
        features = configuration.get("features")
        if isinstance(features, list) and any(
            feature in {
                "liveVehicles",
                "vehiclePositions",
                "realtimeDepartures",
                "realtimeDelay",
                "tripUpdates",
            }
            for feature in features
        ):
            raise ValueError(f"CTA Chicago static-only features are invalid for {city_id}")
        return

    if adapter == "entur":
        codespaces = configuration.get("radarCodespaces")
        if not isinstance(codespaces, list) or not codespaces:
            raise ValueError(f"Entur requires radar codespaces for {city_id}")
        if not all(isinstance(code, str) and code.strip() for code in codespaces):
            raise ValueError(f"Invalid Entur radar codespaces for {city_id}")
        if len(codespaces) != len(set(codespaces)):
            raise ValueError(f"Duplicate Entur radar codespaces for {city_id}")
        allowed_vehicle_modes = configuration.get("allowedVehicleModes")
        if allowed_vehicle_modes is not None and (
            not isinstance(allowed_vehicle_modes, list)
            or not allowed_vehicle_modes
            or not all(
                isinstance(mode, str) and mode.strip()
                for mode in allowed_vehicle_modes
            )
        ):
            raise ValueError(f"Invalid Entur allowed vehicle modes for {city_id}")

    if adapter == "vagPuls" and city_id != "nurnberg":
        raise ValueError(f"Invalid VAG PULS configuration for {city_id}")

    if adapter in {"vrrEFA", "kvvEFA", "hvvEFA", "vvsEFA", "mvvEFA"}:
        efa_path = configuration.get("efaPath")
        expected_path = {
            "vrrEFA": "static03",
            "kvvEFA": "sl3-alone",
            "hvvEFA": "efa",
            "vvsEFA": "mngvvs",
            "mvvEFA": "ng"
        }[adapter]
        if efa_path != expected_path:
            raise ValueError(f"Invalid {adapter} configuration for {city_id}")
        radar_stops = configuration.get("radarStops")
        supports_live_vehicles = bool(configuration.get("supportsLiveVehicles", False))
        auto_radar_stops = configuration.get("autoRadarStops", False)
        if not isinstance(auto_radar_stops, bool):
            raise ValueError(f"Invalid automatic EFA radar stops for {city_id}")
        if auto_radar_stops:
            if not supports_live_vehicles or radar_stops is not None or region is not None:
                raise ValueError(f"Invalid automatic EFA radar configuration for {city_id}")
            return
        if supports_live_vehicles:
            validate_efa_radar_stops(city_id, radar_stops, region)
        elif radar_stops is not None:
            raise ValueError(f"Unexpected EFA radar stops for {city_id}")
        if region is None:
            return

    if adapter == "vbb":
        if not isinstance(region, dict):
            raise ValueError(f"Invalid VBB configuration for {city_id}")

    if adapter == "rnv":
        gateway_url = configuration.get("gatewayURL")
        if not isinstance(gateway_url, str) or not gateway_url.startswith("https://"):
            raise ValueError(f"Invalid rnv gateway URL for {city_id}")

    if adapter == "ivantoMQTT":
        agency = configuration.get("agency")
        if agency not in {"evag", "heag", "vku", "wvg"}:
            raise ValueError(f"Invalid Ivanto MQTT agency for {city_id}")

    if not isinstance(region, dict):
        raise ValueError(f"Invalid transit radar region for {city_id}")

    required_bounds = (
        "minimumLongitude",
        "minimumLatitude",
        "maximumLongitude",
        "maximumLatitude"
    )
    if not all(isinstance(region.get(key), (int, float)) for key in required_bounds):
        raise ValueError(f"Invalid transit radar region for {city_id}")
    if not region["minimumLatitude"] < region["maximumLatitude"]:
        raise ValueError(f"Invalid transit radar latitude bounds for {city_id}")
    if not region["minimumLongitude"] < region["maximumLongitude"]:
        raise ValueError(f"Invalid transit radar longitude bounds for {city_id}")
    if region["maximumLatitude"] - region["minimumLatitude"] > 1:
        raise ValueError(f"Transit radar latitude span is too large for {city_id}")
    if region["maximumLongitude"] - region["minimumLongitude"] > 1:
        raise ValueError(f"Transit radar longitude span is too large for {city_id}")
    if not region["minimumLatitude"] <= latitude <= region["maximumLatitude"]:
        raise ValueError(f"Transit radar region misses the center of {city_id}")
    if not region["minimumLongitude"] <= longitude <= region["maximumLongitude"]:
        raise ValueError(f"Transit radar region misses the center of {city_id}")


def validate_efa_radar_stops(
    city_id: str,
    radar_stops: object,
    region: object
) -> None:
    if not isinstance(region, dict):
        raise ValueError(f"Missing EFA radar region for {city_id}")
    if not isinstance(radar_stops, list) or not 1 <= len(radar_stops) <= 24:
        raise ValueError(f"Invalid EFA radar stops for {city_id}")

    stop_ids: set[str] = set()
    for stop in radar_stops:
        if not isinstance(stop, dict):
            raise ValueError(f"Invalid EFA radar stop for {city_id}")
        stop_id = stop.get("id")
        latitude = stop.get("latitude")
        longitude = stop.get("longitude")
        if (
            not isinstance(stop_id, str)
            or not stop_id.strip()
            or stop_id in stop_ids
            or not isinstance(latitude, (int, float))
            or not isinstance(longitude, (int, float))
            or not region["minimumLatitude"] <= latitude <= region["maximumLatitude"]
            or not region["minimumLongitude"] <= longitude <= region["maximumLongitude"]
        ):
            raise ValueError(f"Invalid EFA radar stop for {city_id}")
        stop_ids.add(stop_id)


def automatic_transit_radar_region(
    latitude: float,
    longitude: float,
    radius_meters: float
) -> dict[str, float]:
    latitude_delta = radius_meters / 111_320
    longitude_scale = max(math.cos(math.radians(latitude)), 0.2)
    longitude_delta = radius_meters / (111_320 * longitude_scale)
    return {
        "minimumLongitude": longitude - longitude_delta,
        "minimumLatitude": latitude - latitude_delta,
        "maximumLongitude": longitude + longitude_delta,
        "maximumLatitude": latitude + latitude_delta
    }


def automatic_efa_radar_stops(
    city_id: str,
    city: dict[str, object],
    stops: list[dict[str, object]],
    lines_by_stop_id: dict[str, dict[str, dict[str, object]]]
) -> tuple[dict[str, float], list[dict[str, object]]]:
    latitude = float(city["latitude"])
    longitude = float(city["longitude"])
    radius_meters = float(city["radiusMeters"])
    region = automatic_transit_radar_region(latitude, longitude, radius_meters)
    candidates: list[dict[str, object]] = []
    seen_stop_ids: set[str] = set()

    for stop in stops:
        stop_id = stop.get("id")
        stop_latitude = stop.get("latitude")
        stop_longitude = stop.get("longitude")
        if (
            not isinstance(stop_id, str)
            or not stop_id.strip()
            or stop_id in seen_stop_ids
            or not isinstance(stop_latitude, (int, float))
            or not isinstance(stop_longitude, (int, float))
            or not region["minimumLatitude"] <= stop_latitude <= region["maximumLatitude"]
            or not region["minimumLongitude"] <= stop_longitude <= region["maximumLongitude"]
        ):
            continue
        seen_stop_ids.add(stop_id)
        candidates.append({
            "id": stop_id,
            "latitude": float(stop_latitude),
            "longitude": float(stop_longitude),
            "lineCount": len(lines_by_stop_id.get(stop_id, {})),
            "centerDistance": distance_meters(
                latitude,
                longitude,
                float(stop_latitude),
                float(stop_longitude)
            )
        })

    if not candidates:
        raise ValueError(f"No automatic EFA radar stops found for {city_id}")

    candidates.sort(key=lambda item: (
        -int(item["lineCount"]),
        float(item["centerDistance"]),
        str(item["id"])
    ))
    selected = [candidates.pop(0)]
    while candidates and len(selected) < AUTO_EFA_RADAR_STOP_LIMIT:
        def selection_score(candidate: dict[str, object]) -> tuple[float, int, str]:
            minimum_distance = min(
                distance_meters(
                    float(candidate["latitude"]),
                    float(candidate["longitude"]),
                    float(existing["latitude"]),
                    float(existing["longitude"])
                )
                for existing in selected
            )
            score = (
                minimum_distance
                + int(candidate["lineCount"]) * 1_200
                - float(candidate["centerDistance"]) * 0.08
            )
            return score, int(candidate["lineCount"]), str(candidate["id"])

        next_stop = max(candidates, key=selection_score)
        candidates.remove(next_stop)
        selected.append(next_stop)

    radar_stops = [{
        "id": str(stop["id"]),
        "latitude": float(stop["latitude"]),
        "longitude": float(stop["longitude"])
    } for stop in selected]
    return region, radar_stops


def resolved_transit_radar_configuration(
    city: dict[str, object],
    configuration: dict[str, object],
    package_stops_by_city_id: dict[str, list[dict[str, object]]] | None,
    lines_by_stop_id: dict[str, dict[str, dict[str, object]]] | None
) -> dict[str, object]:
    resolved = dict(configuration)
    if not resolved.pop("autoRadarStops", False):
        return resolved

    city_id = str(city["id"])
    if package_stops_by_city_id is None:
        raise ValueError(f"Missing stop packages for automatic EFA radar in {city_id}")
    region, radar_stops = automatic_efa_radar_stops(
        city_id=city_id,
        city=city,
        stops=package_stops_by_city_id.get(city_id, []),
        lines_by_stop_id=lines_by_stop_id or {}
    )
    resolved["region"] = region
    resolved["radarStops"] = radar_stops
    return resolved


def transit_radar_manifest(
    cities: list[dict[str, object]],
    additional_cities: list[dict[str, object]] | None = None,
    vag_gateway_url: str = "",
    package_stops_by_city_id: dict[str, list[dict[str, object]]] | None = None,
    lines_by_stop_id: dict[str, dict[str, dict[str, object]]] | None = None,
    skip_auto_radar_stops: bool = False,
) -> dict[str, object]:
    radar_cities = []
    for city in cities:
        configuration = city.get("transitRadar")
        if configuration is None:
            continue

        city_id = str(city["id"])
        providers = []
        for raw_provider_configuration in transit_radar_configurations(configuration):
            if skip_auto_radar_stops and raw_provider_configuration.get("autoRadarStops"):
                continue
            provider_configuration = resolved_transit_radar_configuration(
                city=city,
                configuration=raw_provider_configuration,
                package_stops_by_city_id=package_stops_by_city_id,
                lines_by_stop_id=lines_by_stop_id
            )
            validate_transit_radar_provider(
                city_id,
                float(city["latitude"]),
                float(city["longitude"]),
                provider_configuration
            )
            adapter_value = provider_configuration.get("adapter")
            adapter = str(adapter_value) if adapter_value is not None else None
            if adapter is None:
                provider_id = str(provider_configuration["providerID"])
            elif adapter == "dbRegioBusNRW":
                provider_id = f"db-regio-bus-nrw-{city_id}"
            elif adapter == "ivantoMQTT":
                agency = str(provider_configuration["agency"])
                provider_id = (
                    f"ruhrbahn-{city_id}"
                    if agency == "evag"
                    else f"ivanto-{agency}-{city_id}"
                )
            elif adapter == "ruhrbahn":
                provider_id = f"ruhrbahn-{city_id}"
            elif adapter == "shgMobil":
                provider_id = "shg-mobil-schaumburg"
            elif adapter == "stadtwerkeMuenster":
                provider_id = "stadtwerke-muenster"
            elif adapter == "swu":
                provider_id = "swu-ulm"
            elif adapter == "vagPuls":
                provider_id = "vag-puls-nurnberg"
            elif adapter == "rnv":
                provider_id = f"rnv-{city_id}"
            elif adapter == "vbb":
                provider_id = f"vbb-{city_id}"
            elif adapter == "kvvEFA":
                provider_id = f"kvv-efa-{city_id}"
            elif adapter == "hvvEFA":
                provider_id = f"hvv-efa-{city_id}"
            elif adapter == "vvsEFA":
                provider_id = f"vvs-efa-{city_id}"
            elif adapter == "vrrEFA":
                provider_id = f"vrr-efa-{city_id}"
            elif adapter == "mvvEFA":
                provider_id = f"mvv-efa-{city_id}"
            elif adapter == "vvo":
                provider_id = f"vvo-{city_id}"
            elif adapter == "vrs":
                provider_id = f"vrs-{city_id}"
            elif adapter == "rmvHafas":
                provider_id = "rmv-hafas"
            elif adapter == "avvHafas":
                provider_id = "avv-hafas"
            elif adapter == "oebb":
                provider_id = "oebb"
            elif adapter == "netherlands":
                provider_id = f"netherlands-{city_id}"
            elif adapter == "sweden":
                provider_id = f"sweden-{city_id}"
            elif adapter == "ireland":
                provider_id = f"ireland-{city_id}"
            elif adapter == "entur":
                provider_id = f"entur-{city_id}"
            elif adapter == "translink":
                provider_id = f"translink-{city_id}"
            elif adapter == "ttc":
                provider_id = f"ttc-{city_id}"
            elif adapter == "bayArea511":
                provider_id = f"511-bay-area-{city_id}"
            elif adapter == "kingCounty":
                provider_id = "king-county-metro"
            elif adapter == "mtaNY":
                provider_id = "mta-ny"
            elif adapter == "ctaChicago":
                provider_id = "cta-chicago"
            elif adapter == "mbta":
                provider_id = "mbta-boston"
            elif adapter == "wmata":
                provider_id = "wmata"
            elif adapter == "kyiv":
                provider_id = "kyiv"
            elif adapter == "fintraffic":
                provider_id = "fintraffic"
            elif adapter == "externalGTFS":
                provider_id = str(provider_configuration["providerID"])
            elif adapter == "translinkSEQ":
                provider_id = f"australia-translink-seq-{city_id}"
            elif adapter == "translinkQueensland":
                provider_id = str(provider_configuration["providerID"])
            elif adapter == "adelaideMetro":
                provider_id = "australia-adelaide"
            elif adapter == "bwTrias":
                provider_id = "bw-trias"
            else:
                raise ValueError(f"Unsupported transit radar adapter for {city_id}")

            explicit_features = provider_configuration.get("features")
            if adapter == "vbb":
                features = ["firstDepartures", "stopLookup"]
                supports_live_vehicles = False
                supports_departures = True
            elif explicit_features is not None:
                features = list(explicit_features)
                supports_live_vehicles = "liveVehicles" in features
                supports_departures = "realtimeDepartures" in features
            elif adapter is None:
                features = list(provider_configuration["features"])
                supports_live_vehicles = "liveVehicles" in features
                supports_departures = "realtimeDepartures" in features
            else:
                supports_departures = bool(
                    provider_configuration.get(
                        "supportsDepartures",
                        adapter in {"bwTrias", "vrrEFA", "kvvEFA", "hvvEFA", "vvsEFA", "mvvEFA", "vvo", "vrs", "rmvHafas", "avvHafas", "oebb", "netherlands", "sweden", "ireland", "entur", "translink", "ttc", "kingCounty", "mtaNY", "wmata", "kyiv", "fintraffic"}
                    )
                )
                supports_live_vehicles = bool(
                    provider_configuration.get(
                        "supportsLiveVehicles",
                        adapter not in {"bwTrias", "vrrEFA", "vrs", "rmvHafas", "avvHafas", "oebb"}
                    )
                )
                supports_realtime_delay = bool(
                    provider_configuration.get("supportsRealtimeDelay", True)
                )
                features = []
                if supports_live_vehicles:
                    features.append("liveVehicles")
                if supports_departures:
                    features.extend([
                        "realtimeDepartures",
                        "firstDepartures",
                        "stopLookup"
                    ])
                if supports_realtime_delay:
                    features.append("realtimeDelay")

            is_enabled = provider_configuration.get("isEnabled", True)
            provider = {
                "providerID": provider_id,
                "isEnabled": is_enabled,
                "isExperimental": bool(provider_configuration.get("isExperimental", True)),
                "features": features,
                "statusMessage": provider_configuration.get("statusMessage") or (
                    f'Scheduled departures for {city["name"]}'
                    if adapter == "vbb"
                    else
                    f'Live-Radar und Live-Abfahrten für {city["name"]}'
                    if supports_live_vehicles and supports_departures
                    else f'Live-Abfahrten für {city["name"]}'
                    if supports_departures
                    else f'Live-Radar für {city["name"]}'
                )
            }
            if adapter is not None:
                provider["adapter"] = adapter
            region = provider_configuration.get("region")
            if isinstance(region, dict):
                provider["region"] = region
            agency = provider_configuration.get("agency")
            if isinstance(agency, str):
                provider["agency"] = agency
            operator = provider_configuration.get("operator")
            if isinstance(operator, str) and operator.strip():
                provider["operator"] = operator.strip()
            efa_path = provider_configuration.get("efaPath")
            if isinstance(efa_path, str):
                provider["efaPath"] = efa_path
            radar_stops = provider_configuration.get("radarStops")
            if isinstance(radar_stops, list):
                provider["radarStops"] = radar_stops
            supports_coordinate_catalog = provider_configuration.get("supportsCoordinateCatalog")
            if supports_coordinate_catalog is not None:
                provider["supportsCoordinateCatalog"] = supports_coordinate_catalog
            radar_codespaces = provider_configuration.get("radarCodespaces")
            if isinstance(radar_codespaces, list):
                provider["radarCodespaces"] = radar_codespaces
            allowed_vehicle_modes = provider_configuration.get("allowedVehicleModes")
            if isinstance(allowed_vehicle_modes, list):
                provider["allowedVehicleModes"] = allowed_vehicle_modes
            service_scope_region = provider_configuration.get("serviceScopeRegion")
            if isinstance(service_scope_region, dict):
                provider["serviceScopeRegion"] = service_scope_region
            service_scope_route_ids = provider_configuration.get("serviceScopeRouteIDs")
            if isinstance(service_scope_route_ids, list) and all(
                isinstance(value, str) for value in service_scope_route_ids
            ):
                provider["serviceScopeRouteIDs"] = service_scope_route_ids
            service_scope_points = provider_configuration.get("serviceScopePoints")
            if isinstance(service_scope_points, list):
                provider["serviceScopePoints"] = service_scope_points
            gateway_url = provider_configuration.get("gatewayURL")
            if adapter == "vagPuls" and vag_gateway_url:
                gateway_url = vag_gateway_url
            if isinstance(gateway_url, str):
                provider["gatewayURL"] = gateway_url
            static_only = provider_configuration.get("staticOnly")
            if isinstance(static_only, bool):
                provider["staticOnly"] = static_only
            for url_key in ("staticBaseURL", "boardURL", "realtimeURL", "tripUpdatesURL", "alertsURL"):
                configured_url = provider_configuration.get(url_key)
                if isinstance(configured_url, str) and configured_url.strip():
                    provider[url_key] = configured_url.strip()
            for mode_key in ("staticModes", "realtimeDepartureModes", "vehiclePositionModes", "alertModes"):
                configured_modes = provider_configuration.get(mode_key)
                if isinstance(configured_modes, list) and all(isinstance(value, str) for value in configured_modes):
                    provider[mode_key] = configured_modes
            for metadata_key in (
                "sourceName",
                "sourceURL",
                "sourceType",
                "license",
                "attribution",
            ):
                metadata_value = provider_configuration.get(metadata_key)
                if isinstance(metadata_value, str) and metadata_value.strip():
                    provider[metadata_key] = metadata_value.strip()
            for capability_key in (
                "supportsVehiclePositions",
                "supportsTripUpdates",
                "supportsAlerts",
            ):
                capability_value = provider_configuration.get(capability_key)
                if isinstance(capability_value, bool):
                    provider[capability_key] = capability_value
            providers.append(provider)

        if any(p.get("adapter") == "netherlands" for p in providers):
            country_suffix = "nl"
        elif any(p.get("adapter") == "sweden" for p in providers):
            country_suffix = "se"
        elif any(p.get("adapter") == "oebb" for p in providers):
            country_suffix = "at"
        elif any(p.get("adapter") == "entur" for p in providers):
            country_suffix = "no"
        elif any(p.get("adapter") == "ireland" for p in providers):
            country_suffix = "ie"
        elif any(p.get("adapter") == "translink" for p in providers):
            country_suffix = "ca"
        elif any(p.get("adapter") == "ttc" for p in providers):
            country_suffix = "ca"
        elif any(p.get("adapter") in {"bayArea511", "kingCounty", "mtaNY", "wmata"} for p in providers):
            country_suffix = "us"
        elif any(p.get("adapter") == "ctaChicago" for p in providers):
            country_suffix = "us"
        elif any(p.get("adapter") == "kyiv" for p in providers):
            country_suffix = "ua"
        elif any(p.get("adapter") == "fintraffic" for p in providers):
            country_suffix = "fi"
        elif str(city.get("country", "")).upper() == "PL" or any(
            str(p.get("providerID", "")).startswith("poland-") for p in providers
        ):
            country_suffix = "pl"
        elif any(
            p.get("adapter") == "externalGTFS"
            and str(p.get("providerID", "")) == "israel-mot"
            for p in providers
        ) or str(city.get("country", "")).upper() == "IL":
            country_suffix = "il"
        elif any(p.get("adapter") in {"translinkSEQ", "translinkQueensland", "adelaideMetro", "externalGTFS"} for p in providers):
            country_suffix = "au"
        else:
            country_suffix = "de"
        radar_cities.append({
            "cityID": f"{city_id}-{country_suffix}",
            "appCityID": city_id,
            "name": city["name"],
            "center": {
                "latitude": city["latitude"],
                "longitude": city["longitude"]
            },
            "timeZoneIdentifier": city["timezone"] if city.get("timezone") else None,
            "providers": providers
        })

    cities_by_id = {str(city["appCityID"]): city for city in radar_cities}
    for additional_city in additional_cities or []:
        app_city_id = str(additional_city["appCityID"])
        existing = cities_by_id.get(app_city_id)
        if existing is None:
            cities_by_id[app_city_id] = additional_city
            continue
        existing_provider_ids = {
            str(provider["providerID"]) for provider in existing["providers"]
        }
        existing["providers"].extend(
            provider for provider in additional_city["providers"]
            if str(provider["providerID"]) not in existing_provider_ids
        )

    return {
        "schemaVersion": 1,
        "cities": sorted(cities_by_id.values(), key=lambda city: str(city["appCityID"]))
    }


def parse_gtfs_time(value: str) -> int:
    hours, minutes, seconds = (int(part) for part in value.split(":"))
    return hours * 3600 + minutes * 60 + seconds


def build_vbb_city_network_index(
    stops: dict[str, dict[str, str]],
    stop_times: list[dict[str, str]],
    routes: dict[str, dict[str, str]],
    trips: list[dict[str, str]],
    calendar_date_rows: list[dict[str, str]],
    calendar_rows: list[dict[str, str]],
    output: Path,
    city_id: str,
    region: dict[str, object]
) -> None:
    region_stop_ids = set()
    for stop_id, row in stops.items():
        try:
            latitude, longitude = float(row["stop_lat"]), float(row["stop_lon"])
        except (KeyError, ValueError):
            continue
        if (
            float(region["minimumLatitude"]) <= latitude <= float(region["maximumLatitude"])
            and float(region["minimumLongitude"]) <= longitude <= float(region["maximumLongitude"])
        ):
            region_stop_ids.add(stop_id)

    region_trip_ids = {
        row["trip_id"] for row in stop_times
        if row.get("stop_id") in region_stop_ids
    }
    times_by_trip: dict[str, list[dict[str, str]]] = {}
    for row in stop_times:
        trip_id = row.get("trip_id", "")
        if trip_id not in region_trip_ids:
            continue
        times_by_trip.setdefault(trip_id, []).append(row)

    trip_templates = []
    for row in trips:
        trip_id = row.get("trip_id", "")
        trip_times = times_by_trip.get(trip_id)
        if not trip_times:
            continue
        route = routes.get(row.get("route_id", ""), {})
        route_type_value = route.get("route_type", "").strip()
        route_type = int(route_type_value) if route_type_value.isdigit() else None
        trip_times.sort(key=lambda item: int(item.get("stop_sequence", "0")))
        try:
            compact_times = [{
                "stopID": item["stop_id"],
                "stopSequence": int(item.get("stop_sequence", "0")),
                "arrivalSeconds": parse_gtfs_time(item["arrival_time"]),
                "departureSeconds": parse_gtfs_time(item["departure_time"])
            } for item in trip_times]
        except (KeyError, ValueError):
            continue
        service_id = row.get("service_id", "")
        trip_templates.append({
            "id": trip_id,
            "routeID": row.get("route_id", ""),
            "lineName": route.get("route_short_name") or route.get("route_long_name") or row.get("route_id", ""),
            "routeType": route_type,
            "directionName": row.get("trip_headsign", ""),
            "serviceID": service_id,
            "stopTimes": compact_times
        })

    calendar_dates: dict[str, dict[str, list[str]]] = {}
    for row in calendar_date_rows:
        service_id = row.get("service_id", "")
        key = "addedDates" if row.get("exception_type") == "1" else "removedDates"
        calendar_dates.setdefault(service_id, {"addedDates": [], "removedDates": []})[key].append(row.get("date", ""))

    calendar_by_id = {
        row["service_id"]: row for row in calendar_rows if row.get("service_id")
    }

    def service_is_active(service_id: str, service_date: date) -> bool:
        date_key = service_date.strftime("%Y%m%d")
        exceptions = calendar_dates.get(service_id, {"addedDates": [], "removedDates": []})
        if date_key in exceptions["removedDates"]:
            return False
        if date_key in exceptions["addedDates"]:
            return True
        row = calendar_by_id.get(service_id)
        if not row or not row.get("start_date", "") <= date_key <= row.get("end_date", ""):
            return False
        weekday = ("monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday")[service_date.weekday()]
        return row.get(weekday) == "1"

    first_target_date = date.today()
    target_dates = {first_target_date + timedelta(days=offset) for offset in range(3)}
    packages: dict[str, list[dict[str, object]]] = {}
    for day_offset in range(-1, 3):
        service_date = first_target_date + timedelta(days=day_offset)
        service_midnight = datetime.combine(service_date, time.min)
        for template in trip_templates:
            if not service_is_active(str(template["serviceID"]), service_date):
                continue
            trip_stop_times = template["stopTimes"]
            if not trip_stop_times:
                continue
            start = service_midnight + timedelta(seconds=int(trip_stop_times[0]["arrivalSeconds"]))
            end = service_midnight + timedelta(seconds=int(trip_stop_times[-1]["departureSeconds"]))
            hour = start.replace(minute=0, second=0, microsecond=0)
            while hour <= end:
                if hour.date() in target_dates:
                    key = hour.strftime("%Y%m%d-%H")
                    trip = {key: value for key, value in template.items() if key != "serviceID"}
                    trip["serviceDate"] = service_date.strftime("%Y%m%d")
                    packages.setdefault(key, []).append(trip)
                hour += timedelta(hours=1)

    transit_outputs = [output / "transit" / "vbb" / city_id]
    if city_id == "berlin":
        transit_outputs.append(output / "transit" / "vbb")
    for transit_output in transit_outputs:
        transit_output.mkdir(parents=True, exist_ok=True)

    covered_dates = set()
    for service_id in {str(template["serviceID"]) for template in trip_templates}:
        rule = calendar_by_id.get(service_id, {})
        exceptions = calendar_dates.get(service_id, {})
        scheduled_weekday = any(rule.get(name) == "1" for name in (
            "monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday",
        ))
        for day in target_dates:
            stamp = day.strftime("%Y%m%d")
            in_rule = rule.get("start_date", "") <= stamp <= rule.get("end_date", "")
            explicit = stamp in exceptions.get("addedDates", []) and stamp not in exceptions.get("removedDates", [])
            if (in_rule and scheduled_weekday) or explicit:
                covered_dates.add(day.isoformat())
    proof_root = output / "provenance/vbb-calendar"
    proof_root.mkdir(parents=True, exist_ok=True)
    (proof_root / f"{city_id}.json").write_text(json.dumps({
        "schemaVersion": 1, "cityID": city_id, "coveredDates": sorted(covered_dates),
        "hourlyPackages": sorted(packages),
    }), encoding="utf-8")

    for key, trips in packages.items():
        package_stop_ids = {
            stop_time["stopID"] for trip in trips for stop_time in trip["stopTimes"]
        }
        compact_stops = []
        for stop_id in sorted(package_stop_ids):
            row = stops.get(str(stop_id))
            if not row:
                continue
            try:
                compact_stops.append({
                    "id": stop_id,
                    "name": row.get("stop_name", ""),
                    "latitude": float(row["stop_lat"]),
                    "longitude": float(row["stop_lon"])
                })
            except (KeyError, ValueError):
                continue
        service_day = f"{key[:4]}-{key[4:6]}-{key[6:8]}"
        payload = {"version": service_day, "stops": compact_stops, "trips": trips}
        encoded_payload = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
        for transit_output in transit_outputs:
            (transit_output / f"{key}.json").write_text(
                encoded_payload,
                encoding="utf-8"
            )


def build_vbb_network_indexes(
    archive: zipfile.ZipFile,
    output: Path,
    cities: list[dict[str, object]]
) -> None:
    stops = {
        row["stop_id"]: row
        for row in load_table(archive, "stops.txt")
        if row.get("stop_id")
    }
    stop_times = load_table(archive, "stop_times.txt")
    routes = {
        row["route_id"]: row
        for row in load_table(archive, "routes.txt")
        if row.get("route_id")
    }
    trips = load_table(archive, "trips.txt")
    calendar_date_rows = load_table(archive, "calendar_dates.txt")
    calendar_rows = load_table(archive, "calendar.txt")

    for city in cities:
        transit_radar = city.get("transitRadar")
        if transit_radar is None:
            continue
        for configuration in transit_radar_configurations(transit_radar):
            if configuration.get("adapter") != "vbb":
                continue
            build_vbb_city_network_index(
                stops=stops,
                stop_times=stop_times,
                routes=routes,
                trips=trips,
                calendar_date_rows=calendar_date_rows,
                calendar_rows=calendar_rows,
                output=output,
                city_id=str(city["id"]),
                region=configuration["region"]
            )


def _stage_rnv_stops(archive: zipfile.ZipFile, connection: sqlite3.Connection) -> None:
    rows = (
        (
            sequence,
            row.get("stop_id", ""),
            row.get("parent_station", ""),
            row.get("stop_name", ""),
            row.get("stop_lat", ""),
            row.get("stop_lon", "")
        )
        for sequence, row in enumerate(iter_table(archive, "stops.txt"), start=1)
        if row.get("stop_id")
    )
    connection.executemany(
        "INSERT INTO stops VALUES (?, ?, ?, ?, ?, ?)",
        rows
    )
    connection.commit()


def _stage_rnv_routes(archive: zipfile.ZipFile, connection: sqlite3.Connection) -> None:
    rows = []
    for sequence, route in enumerate(iter_table(archive, "routes.txt"), start=1):
        route_id = route.get("route_id", "").strip()
        if not route_id:
            continue
        try:
            route_type = int(route.get("route_type", "3"))
        except ValueError:
            route_type = 3
        rows.append((
            sequence,
            route_id,
            route.get("route_short_name", "").strip(),
            route.get("route_long_name", "").strip(),
            route_type
        ))
        if len(rows) >= 2_000:
            connection.executemany("INSERT INTO routes VALUES (?, ?, ?, ?, ?)", rows)
            rows.clear()
    if rows:
        connection.executemany("INSERT INTO routes VALUES (?, ?, ?, ?, ?)", rows)
    connection.commit()


def _stage_rnv_trips(archive: zipfile.ZipFile, connection: sqlite3.Connection) -> None:
    rows = []
    for sequence, trip in enumerate(iter_table(archive, "trips.txt"), start=1):
        trip_id = trip.get("trip_id", "").strip()
        route_id = trip.get("route_id", "").strip()
        if not trip_id or not route_id:
            continue
        rows.append((
            sequence,
            trip_id,
            route_id,
            trip.get("trip_headsign", "").strip()
        ))
        if len(rows) >= 2_000:
            connection.executemany("INSERT INTO trips VALUES (?, ?, ?, ?)", rows)
            rows.clear()
    if rows:
        connection.executemany("INSERT INTO trips VALUES (?, ?, ?, ?)", rows)
    connection.commit()


def _canonicalize_rnv_stops(connection: sqlite3.Connection) -> None:
    connection.executescript(
        """
        CREATE TABLE latest_stops AS
        SELECT stops.*, latest.first_seq
        FROM stops
        JOIN (
            SELECT stop_id, MAX(seq) AS seq, MIN(seq) AS first_seq
            FROM stops
            GROUP BY stop_id
        ) latest ON latest.stop_id = stops.stop_id AND latest.seq = stops.seq;
        CREATE INDEX latest_stops_by_id ON latest_stops(stop_id);
        CREATE TABLE canonical_stops (
            stop_id TEXT NOT NULL,
            stop_name TEXT NOT NULL,
            latitude REAL NOT NULL,
            longitude REAL NOT NULL,
            search_name TEXT NOT NULL,
            latitude_key INTEGER NOT NULL,
            longitude_key INTEGER NOT NULL,
            UNIQUE(search_name, latitude_key, longitude_key)
        );
        CREATE TABLE city_coordinates (
            seq INTEGER PRIMARY KEY,
            city_id TEXT NOT NULL,
            latitude REAL NOT NULL,
            longitude REAL NOT NULL
        );
        CREATE INDEX city_coordinates_by_city ON city_coordinates(city_id, seq);
        """
    )
    rows = []
    for row in connection.execute(
        """
        SELECT child.stop_id,
               CASE WHEN parent.stop_id IS NOT NULL THEN parent.stop_name ELSE child.stop_name END,
               CASE WHEN parent.stop_id IS NOT NULL THEN parent.stop_lat ELSE child.stop_lat END,
               CASE WHEN parent.stop_id IS NOT NULL THEN parent.stop_lon ELSE child.stop_lon END
        FROM latest_stops child
        LEFT JOIN latest_stops parent ON parent.stop_id = child.parent_station
        ORDER BY child.first_seq
        """
    ):
        try:
            latitude, longitude = float(row[2]), float(row[3])
        except (TypeError, ValueError):
            continue
        name = str(row[1]).strip()
        if not name:
            continue
        rows.append((
            row[0],
            name,
            latitude,
            longitude,
            normalized(name),
            round(latitude * 10_000),
            round(longitude * 10_000)
        ))
        if len(rows) >= 2_000:
            connection.executemany(
                "INSERT OR IGNORE INTO canonical_stops VALUES (?, ?, ?, ?, ?, ?, ?)",
                rows
            )
            rows.clear()
    if rows:
        connection.executemany(
            "INSERT OR IGNORE INTO canonical_stops VALUES (?, ?, ?, ?, ?, ?, ?)",
            rows
        )
    connection.commit()


def _write_rnv_network(connection: sqlite3.Connection, output: Path) -> None:
    rnv_directory = output / "transit" / "rnv"
    rnv_directory.mkdir(parents=True, exist_ok=True)
    network_path = rnv_directory / "network.json"
    with network_path.open("w", encoding="utf-8") as network_file:
        network_file.write('{"version":')
        network_file.write(json.dumps(date.today().isoformat(), ensure_ascii=False))
        network_file.write(',"routes":[')
        first = True
        for route in connection.execute(
            "SELECT route_id, short_name, long_name, route_type FROM routes ORDER BY seq"
        ):
            if not first:
                network_file.write(",")
            first = False
            network_file.write(json.dumps({
                "id": route[0],
                "shortName": route[1],
                "longName": route[2],
                "routeType": route[3]
            }, ensure_ascii=False, separators=(",", ":")))
        network_file.write('],"trips":[')
        first = True
        for trip in connection.execute(
            "SELECT trip_id, route_id, headsign FROM trips ORDER BY seq"
        ):
            if not first:
                network_file.write(",")
            first = False
            network_file.write(json.dumps({
                "id": trip[0],
                "routeID": trip[1],
                "directionName": trip[2]
            }, ensure_ascii=False, separators=(",", ":")))
        network_file.write("]}")


def build_rnv_assets(
    archive: zipfile.ZipFile,
    output: Path,
    manifest: list[dict[str, object]],
    cities: list[dict[str, object]],
    municipalities: list[dict[str, object]],
    gateway_url: str
) -> tuple[list[dict[str, object]], set[str]]:
    """Build RNV assets using disk-backed staging for large GTFS tables."""
    with tempfile.TemporaryDirectory(prefix="haltewecker-rnv-") as staging_directory:
        connection = sqlite3.connect(Path(staging_directory) / "rnv.sqlite3")
        try:
            connection.executescript(
                """
                PRAGMA journal_mode = OFF;
                PRAGMA synchronous = OFF;
                CREATE TABLE stops (
                    seq INTEGER PRIMARY KEY,
                    stop_id TEXT NOT NULL,
                    parent_station TEXT NOT NULL,
                    stop_name TEXT NOT NULL,
                    stop_lat TEXT NOT NULL,
                    stop_lon TEXT NOT NULL
                );
                CREATE INDEX stops_by_id ON stops(stop_id);
                CREATE TABLE routes (
                    seq INTEGER PRIMARY KEY,
                    route_id TEXT NOT NULL,
                    short_name TEXT NOT NULL,
                    long_name TEXT NOT NULL,
                    route_type INTEGER NOT NULL
                );
                CREATE TABLE trips (
                    seq INTEGER PRIMARY KEY,
                    trip_id TEXT NOT NULL,
                    route_id TEXT NOT NULL,
                    headsign TEXT NOT NULL
                );
                """
            )
            timed_stage("rnv", "stops", lambda: _stage_rnv_stops(archive, connection))
            timed_stage("rnv", "routes", lambda: _stage_rnv_routes(archive, connection))
            timed_stage("rnv", "trips", lambda: _stage_rnv_trips(archive, connection))
            timed_stage("rnv", "assembly", lambda: _canonicalize_rnv_stops(connection))
            timed_stage("rnv", "write", lambda: _write_rnv_network(connection, output))

            spatial_index = municipality_spatial_index(municipalities)
            configured_codes = configured_municipality_codes(
                cities, municipalities, spatial_index
            )
            city_ids_in_manifest = {str(city["id"]) for city in manifest}
            city_id_by_code = dict(configured_codes)
            for municipality in municipalities:
                code = str(municipality["code"])
                automatic_city_id = (
                    f'{identifier_component(str(municipality["name"]))}-{code.lower()}'
                )
                if automatic_city_id in city_ids_in_manifest:
                    city_id_by_code[code] = automatic_city_id

            coordinate_bounds: dict[str, list[float | int]] = {}
            coordinate_rows = []
            for sequence, stop in enumerate(connection.execute(
                "SELECT latitude, longitude FROM canonical_stops ORDER BY rowid"
            ), start=1):
                latitude, longitude = float(stop[0]), float(stop[1])
                municipality = municipality_for_coordinate(
                    latitude, longitude, municipalities, spatial_index
                )
                if municipality is None:
                    continue
                city_id = city_id_by_code.get(str(municipality["code"]))
                if city_id is None or city_id not in city_ids_in_manifest:
                    continue
                coordinate_rows.append((sequence, city_id, latitude, longitude))
                if len(coordinate_rows) >= 2_000:
                    connection.executemany(
                        "INSERT INTO city_coordinates VALUES (?, ?, ?, ?)",
                        coordinate_rows
                    )
                    coordinate_rows.clear()
                aggregate = coordinate_bounds.setdefault(
                    city_id, [latitude, longitude, latitude, longitude, 0]
                )
                if aggregate[0] > latitude:
                    aggregate[0] = latitude
                if aggregate[1] > longitude:
                    aggregate[1] = longitude
                if aggregate[2] < latitude:
                    aggregate[2] = latitude
                if aggregate[3] < longitude:
                    aggregate[3] = longitude
                aggregate[4] += 1
            if coordinate_rows:
                connection.executemany(
                    "INSERT INTO city_coordinates VALUES (?, ?, ?, ?)",
                    coordinate_rows
                )
            connection.commit()

            manifest_by_id = {str(city["id"]): city for city in manifest}
            availability_cities = []
            for city_id, aggregate in sorted(coordinate_bounds.items()):
                city = manifest_by_id[city_id]
                padding = 0.015
                latitudes = connection.execute(
                    "SELECT latitude FROM city_coordinates WHERE city_id = ? ORDER BY seq",
                    (city_id,)
                )
                longitudes = connection.execute(
                    "SELECT longitude FROM city_coordinates WHERE city_id = ? ORDER BY seq",
                    (city_id,)
                )
                provider = {
                    "providerID": f"rnv-{city_id}",
                    "adapter": "rnv",
                    "isEnabled": bool(gateway_url),
                    "isExperimental": True,
                    "features": ["liveVehicles", "realtimeDelay"],
                    "statusMessage": f'Live-Radar für {city["name"]}',
                    "region": {
                        "minimumLongitude": aggregate[1] - padding,
                        "minimumLatitude": aggregate[0] - padding,
                        "maximumLongitude": aggregate[3] + padding,
                        "maximumLatitude": aggregate[2] + padding
                    }
                }
                if gateway_url:
                    provider["gatewayURL"] = gateway_url
                availability_cities.append({
                    "cityID": f"{city_id}-de",
                    "appCityID": city_id,
                    "name": city["name"],
                    "center": {
                        "latitude": sum(row[0] for row in latitudes) / aggregate[4],
                        "longitude": sum(row[0] for row in longitudes) / aggregate[4]
                    },
                    "providers": [provider]
                })
            return availability_cities, set(coordinate_bounds)
        finally:
            connection.close()
    availability_cities = []
    for city_id, coordinates in sorted(coordinates_by_city_id.items()):
        city = manifest_by_id[city_id]
        latitudes = [coordinate[0] for coordinate in coordinates]
        longitudes = [coordinate[1] for coordinate in coordinates]
        padding = 0.015
        region = {
            "minimumLongitude": min(longitudes) - padding,
            "minimumLatitude": min(latitudes) - padding,
            "maximumLongitude": max(longitudes) + padding,
            "maximumLatitude": max(latitudes) + padding
        }
        provider = {
            "providerID": f"rnv-{city_id}",
            "adapter": "rnv",
            "isEnabled": bool(gateway_url),
            "isExperimental": True,
            "features": ["liveVehicles", "realtimeDelay"],
            "statusMessage": f'Live-Radar für {city["name"]}',
            "region": region
        }
        if gateway_url:
            provider["gatewayURL"] = gateway_url
        availability_cities.append({
            "cityID": f"{city_id}-de",
            "appCityID": city_id,
            "name": city["name"],
            "center": {
                "latitude": sum(latitudes) / len(latitudes),
                "longitude": sum(longitudes) / len(longitudes)
            },
            "providers": [provider]
        })

    return availability_cities, set(coordinates_by_city_id)


def configured_municipality_codes(
    cities: list[dict[str, object]],
    municipalities: list[dict[str, object]],
    spatial_index: dict[tuple[int, int], list[int]]
) -> dict[str, str]:
    result = {}
    for city in cities:
        municipality = municipality_for_coordinate(
            float(city["latitude"]),
            float(city["longitude"]),
            municipalities,
            spatial_index
        )
        if municipality is None:
            continue

        configured_names = {
            normalized(str(name))
            for name in [city["name"], *city.get("aliases", [])]
        }
        if normalized(str(municipality["name"])) in configured_names:
            result[str(municipality["code"])] = str(city["id"])
    return result


def municipality_stop_packages(
    stops: list[dict[str, object]],
    municipalities: list[dict[str, object]],
    spatial_index: dict[tuple[int, int], list[int]]
) -> tuple[dict[str, list[dict[str, object]]], int]:
    packages: dict[str, list[dict[str, object]]] = {}
    skipped_stop_count = 0
    for stop in stops:
        municipality = municipality_for_coordinate(
            float(stop["latitude"]),
            float(stop["longitude"]),
            municipalities,
            spatial_index
        )
        if municipality is None:
            skipped_stop_count += 1
            continue
        packages.setdefault(str(municipality["code"]), []).append(stop)
    return packages, skipped_stop_count


def write_stop_package(
    packages_directory: Path,
    city_id: str,
    stops: list[dict[str, object]]
) -> str:
    filename = f"{city_id}.json"
    stops.sort(key=lambda stop: (str(stop["searchName"]), str(stop["id"])))
    (packages_directory / filename).write_text(
        json.dumps(stops, ensure_ascii=False, separators=(",", ":")),
        encoding="utf-8"
    )
    return filename


def build_swiss_stop_packages(
    archive: zipfile.ZipFile, cities: list[dict[str, object]], output: Path
) -> list[dict[str, object]]:
    """Build configured Swiss radius packages using the existing JSON writer."""
    for city in cities:
        if city.get("packageMode") != "swiss":
            raise ValueError(f'Swiss package mode is required for {city["id"]}.')

    stops_by_city_id = {str(city["id"]): [] for city in cities}
    for stop in swiss_stops(iter_table(archive, "stops.txt")):
        for city in cities:
            if distance_meters(
                float(stop["latitude"]), float(stop["longitude"]),
                float(city["latitude"]), float(city["longitude"])
            ) <= float(city["radiusMeters"]):
                stops_by_city_id[str(city["id"])].append(stop)

    packages_directory = output / "stops"
    packages_directory.mkdir(parents=True, exist_ok=True)
    manifest = []
    for city in cities:
        city_stops = stops_by_city_id[str(city["id"])]
        if not city_stops:
            raise ValueError(f'No stops found for configured city {city["id"]}.')
        filename = write_stop_package(packages_directory, str(city["id"]), city_stops)
        manifest.append({"id": city["id"], "name": city["name"],
                         "aliases": city.get("aliases", []), "stopCount": len(city_stops),
                         "url": f"stops/{filename}", "country": "CH"})
    return manifest


def build_austrian_stop_packages(
    archive: zipfile.ZipFile, cities: list[dict[str, object]], output: Path
) -> list[dict[str, object]]:
    """Backward-compatible single-feed Austrian package builder."""
    source = {"id": "vor", "identifierPrefix": "vor:", "cities": [str(city["id"]) for city in cities], "preserveStopIDs": True}
    return build_austrian_stop_packages_from_sources({"vor": archive}, cities, output, [source])


def _austrian_component_label(
    archive: zipfile.ZipFile, index: int, component_years: list[int | None],
) -> str:
    if index < len(component_years) and component_years[index] is not None:
        return str(component_years[index])
    archive_name = Path(str(getattr(archive, "filename", ""))).name
    match = re.search(r"(?:^|-)(\d{4})(?:\.zip)?$", archive_name)
    return match.group(1) if match else f"component-{index + 1}"


def _austrian_stop_conflict_classification(
    previous: dict[str, str], incoming: dict[str, str], changed_fields: list[str], reason: str,
) -> str:
    if "parent_station enrichment" in reason and "verified station" in reason:
        return "stop-reference-integrity-conflict"
    try:
        for record in (previous, incoming):
            latitude = float(record.get("stop_lat", ""))
            longitude = float(record.get("stop_lon", ""))
            if not (-90 <= latitude <= 90 and -180 <= longitude <= 180):
                return "stop-location-integrity-conflict"
    except (TypeError, ValueError):
        return "stop-location-integrity-conflict"
    physical_fields = {"stop_lat", "stop_lon", "location_type", "parent_station"}
    if physical_fields.intersection(changed_fields):
        return "physical-identity-conflict"
    return "stop-metadata-conflict"


def _stop_conflict_record(
    source_id: str,
    stop_id: str,
    previous: dict[str, str],
    incoming: dict[str, str],
    previous_component: str,
    incoming_component: str,
    reason: str,
) -> dict[str, object]:
    fields = sorted(
        field for field in set(previous) | set(incoming)
        if previous.get(field, "") != incoming.get(field, "")
    )
    return {
        "provider": source_id,
        "table": "stops.txt",
        "stop_id": stop_id,
        "componentYears": [previous_component, incoming_component],
        "changedFields": fields,
        "values": {
            field: [
                {"componentYear": previous_component, "record": "previous", "value": previous.get(field, "")},
                {"componentYear": incoming_component, "record": "incoming", "value": incoming.get(field, "")},
            ]
            for field in fields
        },
        "classification": _austrian_stop_conflict_classification(previous, incoming, fields, reason),
        "reason": reason,
    }


def _austrian_package_stops(
    archives: list[zipfile.ZipFile], source_id: str,
    component_years: list[int | None] | None = None,
    conflicts: list[dict[str, object]] | None = None,
    resolution_counts: dict[str, int] | None = None,
    changed_field_counts: dict[str, int] | None = None,
) -> Iterable[dict[str, object]]:
    merged = {}
    raw_rows_by_stop: dict[str, dict[str, str]] = {}
    component_by_stop: dict[str, str] = {}
    component_years = component_years or [None] * len(archives)
    conflict_rows = conflicts if conflicts is not None else []
    resolved_counts = resolution_counts if resolution_counts is not None else {}
    field_counts = changed_field_counts if changed_field_counts is not None else {}
    for index, archive in enumerate(archives):
        component_label = _austrian_component_label(archive, index, component_years)
        component = {}
        for raw in iter_table(archive, "stops.txt"):
            row = {key: str(value or "").strip() for key, value in raw.items() if key is not None}
            stop_id = row.get("stop_id", "")
            if not stop_id:
                continue
            if stop_id in component and component[stop_id] != row:
                conflict_rows.append(_stop_conflict_record(
                    source_id, stop_id, component[stop_id], row,
                    component_label, component_label, "duplicate stop_id has different records within one component",
                ))
                continue
            component.setdefault(stop_id, row)
        for stop_id, row in component.items():
            previous = merged.get(stop_id)
            if previous is not None and previous != row:
                previous_raw = raw_rows_by_stop.get(stop_id, previous)
                previous_component = component_by_stop.get(stop_id, "unknown")
                resolved, resolution, changed_fields = _merge_annual_identity_row("stops.txt", previous, row)
                if resolved is None:
                    conflict_rows.append(_stop_conflict_record(
                        source_id, stop_id, previous_raw, row,
                        previous_component, component_label,
                        "annual values cannot be reconciled by the verified stop identity rules",
                    ))
                    continue
                if "parent_station" in changed_fields and row.get("parent_station"):
                    parent = component.get(row["parent_station"])
                    if parent is None or parent.get("location_type") != "1" or parent.get("parent_station"):
                        conflict_rows.append(_stop_conflict_record(
                            source_id, stop_id, previous_raw, row,
                            previous_component, component_label,
                            "parent_station enrichment does not reference a verified station in the same component",
                        ))
                        continue
                resolved_counts[resolution] = resolved_counts.get(resolution, 0) + 1
                for field in changed_fields:
                    field_counts[field] = field_counts.get(field, 0) + 1
                row = resolved
            merged[stop_id] = row
            if previous is None or row is not previous:
                raw_rows_by_stop[stop_id] = dict(component[stop_id])
                component_by_stop[stop_id] = component_label

    if any(item.get("provider") == source_id for item in conflict_rows):
        return

    stops = {str(stop["id"]): stop for stop in swiss_stops(merged.values())}
    for stop_id, stop in stops.items():
        raw = merged[stop_id]
        try:
            location_type = int(raw.get("location_type", "0") or 0)
        except ValueError:
            location_type = 0
        parent_id = raw.get("parent_station", "")
        parent = stops.get(parent_id)
        parent_identity = None
        if parent is not None:
            parent_identity = (
                parent_id,
                str(parent["searchName"]),
                round(float(parent["latitude"]) * 20_000),
                round(float(parent["longitude"]) * 20_000),
            )
        yield {
            **stop,
            "locationType": location_type,
            "platform": raw.get("platform_code", "") or None,
            "parentStations": [parent_id] if parent_id else [],
            "_parentIdentity": parent_identity,
            "sourceStopIDs": [stop_id],
        }


def build_austrian_stop_packages_from_sources(
    archives_by_source: dict[str, zipfile.ZipFile | list[zipfile.ZipFile]],
    cities: list[dict[str, object]],
    output: Path,
    registry: list[dict[str, object]] | None = None,
    component_years_by_source: dict[str, list[int | None]] | None = None,
) -> list[dict[str, object]]:
    """Build Austrian radius packages from all configured regional feeds.

    Verified Linz station and non-platform identities are shared across feeds.
    Annual archives for each provider must be chronological; the newest archive
    supplies updated coordinates for unchanged public stop IDs. Platforms require
    matching platform codes and parent-station identity before they can share a
    package entry; otherwise they retain separate IDs.
    """
    registry = registry or load_austrian_sources()
    source_by_id = {str(source["id"]): source for source in registry}
    austria_cities = [city for city in cities if city.get("packageMode") == "austrian"]
    stops_by_city_id: dict[str, dict[tuple[object, ...], dict[str, object]]] = {
        str(city["id"]): {} for city in austria_cities
    }
    conflicts: list[dict[str, object]] = []
    resolution_counts_by_source: dict[str, dict[str, int]] = {}
    changed_field_counts_by_source: dict[str, dict[str, int]] = {}
    for source_id, raw_archives in archives_by_source.items():
        source = source_by_id[source_id]
        priority = int(source.get("linzPriority", 0))
        archives = raw_archives if isinstance(raw_archives, list) else [raw_archives]
        years = (component_years_by_source or {}).get(source_id, [None] * len(archives))
        if len(years) != len(archives):
            raise ValueError(
                f"Austrian component year provenance does not match archive count for {source_id}"
            )
        resolution_counts_by_source[source_id] = {}
        changed_field_counts_by_source[source_id] = {}
        source_conflict_start = len(conflicts)
        stops = _austrian_package_stops(
            archives, source_id, years, conflicts,
            resolution_counts_by_source[source_id], changed_field_counts_by_source[source_id],
        )
        if len(conflicts) != source_conflict_start:
            continue
        if resolution_counts_by_source[source_id]:
            print(json.dumps({
                "event": "austrian-stop-component-merge-summary",
                "provider": source_id,
                "componentYears": years,
                "resolutionCounts": resolution_counts_by_source[source_id],
                "changedFieldCounts": changed_field_counts_by_source[source_id],
            }, ensure_ascii=False, sort_keys=True), flush=True)
        for stop in stops:
            raw_stop_id = str(stop["id"])
            source_ids = [
                public_stop_id(source, str(stop_id))
                for stop_id in stop.get("sourceStopIDs", [])
            ] or [raw_stop_id]
            stop["id"] = public_stop_id(source, raw_stop_id)
            parent_ids = [
                public_stop_id(source, str(parent_id))
                for parent_id in stop.get("parentStations", [])
                if parent_id
            ]
            stop["parentStations"] = sorted(set(parent_ids))
            stop["parentStation"] = stop["parentStations"][0] if stop["parentStations"] else None
            parent_identity = stop.get("_parentIdentity")
            stop.pop("_parentIdentity", None)
            for city in austria_cities:
                city_id = str(city["id"])
                if city_id not in source.get("cities", []):
                    continue
                if distance_meters(
                    float(stop["latitude"]), float(stop["longitude"]),
                    float(city["latitude"]), float(city["longitude"])
                ) > float(city["radiusMeters"]):
                    continue
                if city_id != "linz":
                    key = (str(stop["id"]),)
                else:
                    normalized_name = normalized(str(stop["name"]))
                    coordinate_bucket = (
                        round(float(stop["latitude"]) * 20),
                        round(float(stop["longitude"]) * 20),
                    )
                    location_type = int(stop.get("locationType") or 0)
                    if location_type == 0 and stop.get("parentStations"):
                        if stop.get("platform") and parent_identity:
                            key = (
                                "platform", normalized_name, parent_identity,
                                str(stop["platform"]).strip().casefold(),
                                round(float(stop["latitude"]) * 20_000),
                                round(float(stop["longitude"]) * 20_000),
                            )
                        else:
                            key = ("unverified-platform", source_id, raw_stop_id)
                    elif location_type == 1:
                        key = ("station", raw_stop_id, normalized_name, coordinate_bucket)
                    else:
                        key = ("stop", raw_stop_id, normalized_name, coordinate_bucket)
                existing = stops_by_city_id[city_id].get(key)
                if existing is None:
                    stops_by_city_id[city_id][key] = dict(
                        stop, sourceStopIDs=source_ids, sourcePriority=priority,
                    )
                    continue
                aliases = list(dict.fromkeys([*existing.get("sourceStopIDs", []), *source_ids]))
                parent_aliases = sorted(set([
                    *existing.get("parentStations", []), *stop.get("parentStations", []),
                ]))
                if priority < int(existing.get("sourcePriority", 0)):
                    stops_by_city_id[city_id][key] = dict(
                        stop, sourceStopIDs=aliases, parentStations=parent_aliases,
                        parentStation=parent_aliases[0] if parent_aliases else None,
                        sourcePriority=priority,
                    )
                else:
                    existing["sourceStopIDs"] = aliases
                    existing["parentStations"] = parent_aliases
                    existing["parentStation"] = parent_aliases[0] if parent_aliases else None

    if conflicts:
        for conflict in conflicts:
            print(json.dumps({"event": "austrian-stop-conflict", **conflict}, ensure_ascii=False,
                             sort_keys=True), flush=True)
        summary = {
            source_id: sum(1 for conflict in conflicts if conflict.get("provider") == source_id)
            for source_id in sorted({str(conflict.get("provider")) for conflict in conflicts})
        }
        raise ValueError(
            "Austrian stop identity validation found conflicts across annual components: "
            + json.dumps(summary, sort_keys=True)
        )

    packages_directory = output / "stops"
    packages_directory.mkdir(parents=True, exist_ok=True)
    manifest = []
    for city in austria_cities:
        city_stops = list(stops_by_city_id[str(city["id"])].values())
        if not city_stops:
            raise ValueError(f'No Austrian GTFS stops found for configured city {city["id"]}.')
        for stop in city_stops:
            stop.pop("sourcePriority", None)
        filename = write_stop_package(packages_directory, str(city["id"]), city_stops)
        manifest.append({"id": city["id"], "name": city["name"],
                         "aliases": city.get("aliases", []), "stopCount": len(city_stops),
                         "url": f"stops/{filename}", "country": "AT"})
    return manifest


def merge_manifest_entries(
    manifest: list[dict[str, object]],
    entries: list[dict[str, object]],
    *,
    source: str,
    sources_by_city_id: dict[str, str],
) -> None:
    """Merge a source branch while preserving one canonical package per city ID."""
    for entry in entries:
        city_id = str(entry.get("id", ""))
        if not city_id:
            raise ValueError(f"Manifest entry from {source} has no city ID.")
        previous_source = sources_by_city_id.get(city_id)
        if previous_source is not None:
            raise ValueError(
                f"Duplicate canonical city ID {city_id!r}: "
                f"{previous_source} and {source}."
            )
        manifest.append(entry)
        sources_by_city_id[city_id] = source


def validate_manifest_city_ids(
    manifest: list[dict[str, object]],
    sources_by_city_id: dict[str, str],
) -> None:
    seen: dict[str, str] = {}
    for entry in manifest:
        city_id = str(entry.get("id", ""))
        source = sources_by_city_id.get(city_id, "an untracked manifest branch")
        if city_id in seen:
            raise ValueError(
                f"Duplicate canonical city ID {city_id!r}: "
                f"{seen[city_id]} and {source}."
            )
        seen[city_id] = source


def city_transit_radar_adapters(city: dict[str, object]) -> set[str]:
    """Return adapter names declared on a city's transitRadar config."""
    configuration = city.get("transitRadar")
    if isinstance(configuration, dict):
        adapter = configuration.get("adapter")
        return {str(adapter)} if isinstance(adapter, str) and adapter else set()
    if isinstance(configuration, list):
        adapters: set[str] = set()
        for provider in configuration:
            if not isinstance(provider, dict):
                continue
            adapter = provider.get("adapter")
            if isinstance(adapter, str) and adapter:
                adapters.add(adapter)
        return adapters
    return set()


def nl_city_ids(cities: list[dict[str, object]]) -> set[str]:
    return {
        str(city["id"])
        for city in cities
        if "netherlands" in city_transit_radar_adapters(city)
    }


# Adapters whose stop packages are built by a non-German feed branch.
# Cities that only appear in shared config/cities.json for these adapters must
# not be registered by the German GTFS branch.
NON_GERMAN_STOP_PACKAGE_ADAPTERS = frozenset({
    "netherlands",
    "oebb",
    "sweden",
    "kingCounty",
})


def is_german_branch_city(city: dict[str, object]) -> bool:
    """True when the German GTFS branch should emit a stop package for this city.

    Shared config/cities.json also lists Netherlands, ÖBB and other non-German
    cities. Those IDs must only be claimed by their own feed branches.
    """
    package_mode = city.get("packageMode", "german")
    if package_mode != "german":
        return False
    adapters = city_transit_radar_adapters(city)
    if adapters & NON_GERMAN_STOP_PACKAGE_ADAPTERS:
        return False
    return True


def german_branch_cities(cities: list[dict[str, object]]) -> list[dict[str, object]]:
    """Configured cities actually processed by the German GTFS branch."""
    return [city for city in cities if is_german_branch_city(city)]


def build_nl_stop_packages(
    archive: zipfile.ZipFile, cities: list[dict[str, object]], output: Path
) -> list[dict[str, object]]:
    nl_ids = nl_city_ids(cities)
    if not nl_ids:
        return []

    nl_cities = [c for c in cities if str(c["id"]) in nl_ids]
    for city in nl_cities:
        if city.get("packageMode") is not None:
            raise ValueError(f'Dutch cities must not set packageMode for {city["id"]}.')

    stops_by_city_id = {str(city["id"]): [] for city in nl_cities}
    for stop in swiss_stops(iter_table(archive, "stops.txt")):
        for city in nl_cities:
            if distance_meters(
                float(stop["latitude"]), float(stop["longitude"]),
                float(city["latitude"]), float(city["longitude"])
            ) <= float(city["radiusMeters"]):
                stops_by_city_id[str(city["id"])].append(stop)

    packages_directory = output / "stops"
    packages_directory.mkdir(parents=True, exist_ok=True)
    manifest = []
    for city in nl_cities:
        city_stops = stops_by_city_id[str(city["id"])]
        if not city_stops:
            raise ValueError(f'No stops found for configured Dutch city {city["id"]}.')
        filename = write_stop_package(packages_directory, str(city["id"]), city_stops)
        manifest.append({
            "id": city["id"],
            "name": city["name"],
            "aliases": city.get("aliases", []),
            "stopCount": len(city_stops),
            "url": f"stops/{filename}",
            "country": "NL"
        })
    return manifest


def build_nl_route_index(
    archive: zipfile.ZipFile, cities: list[dict[str, object]], output: Path
) -> None:
    nl_ids = nl_city_ids(cities)
    if not nl_ids:
        return

    routes = {str(row["route_id"]): row for row in load_table(archive, "routes.txt")
              if row.get("route_id") and row.get("route_short_name")}
    if not routes:
        return

    trip_routes: dict[str, str] = {}
    trip_headsigns: dict[str, tuple[str, str]] = {}
    for trip in iter_table(archive, "trips.txt"):
        rid = str(trip.get("route_id", ""))
        tid = str(trip.get("trip_id", ""))
        if rid in routes and tid:
            trip_routes[tid] = rid
            headsign = str(trip.get("trip_headsign", "") or "")
            dir_id = str(trip.get("direction_id", "0"))
            if headsign:
                trip_headsigns[tid] = (dir_id, headsign)

    stop_route_ids: dict[str, set[str]] = {}
    for st in iter_table(archive, "stop_times.txt"):
        sid = str(st.get("stop_id", ""))
        tid = str(st.get("trip_id", ""))
        rid = trip_routes.get(tid)
        if sid and rid:
            stop_route_ids.setdefault(sid, set()).add(rid)

    nl_cities = [c for c in cities if str(c["id"]) in nl_ids]
    packages_directory = output / "stops"
    routes_directory = output / "routes"
    routes_directory.mkdir(parents=True, exist_ok=True)

    for city in nl_cities:
        city_id = str(city["id"])
        stop_path = packages_directory / f"{city_id}.json"
        if not stop_path.exists():
            continue
        city_stops = json.loads(stop_path.read_text(encoding="utf-8"))
        city_stop_ids = {str(s["id"]) for s in city_stops}

        city_routes: dict[str, dict[str, object]] = {}
        for sid in city_stop_ids:
            for rid in stop_route_ids.get(sid, set()):
                if rid not in city_routes:
                    r = routes[rid]
                    city_routes[rid] = {
                        "short_name": str(r.get("route_short_name", "")),
                        "long_name": str(r.get("route_long_name", "")),
                        "type": str(r.get("route_type", "3")),
                        "agency": str(r.get("agency_id", "")),
                        "headsigns": {},
                    }
        # Populate headsigns from trips
        for tid, (dir_id, headsign) in trip_headsigns.items():
            rid = trip_routes.get(tid)
            if rid and rid in city_routes:
                entry = city_routes[rid]
                if isinstance(entry, dict):
                    hs = entry.setdefault("headsigns", {})
                    if isinstance(hs, dict) and dir_id not in hs:
                        hs[dir_id] = headsign

        (routes_directory / f"{city_id}.json").write_text(
            json.dumps(city_routes, ensure_ascii=False, separators=(",", ":")),
            encoding="utf-8"
        )


def build_nl_departure_index(
    archive: zipfile.ZipFile, cities: list[dict[str, object]], output: Path
) -> None:
    nl_ids = nl_city_ids(cities)
    if not nl_ids:
        return

    if __package__:
        from .gtfs_early_validation import service_date_masks
    else:
        from gtfs_early_validation import service_date_masks

    today = datetime.now(ZoneInfo("Europe/Amsterdam")).date()
    days = tuple(today + timedelta(days=offset) for offset in range(3))
    periods = {}
    service = service_date_masks(archive, days, periods=periods)
    if not any(service.values()):
        print("[NL-Departures] no active service IDs in the package window, skipping")
        return

    routes = {str(row["route_id"]): row for row in load_table(archive, "routes.txt")}
    trip_meta: dict[str, dict[str, object]] = {}
    for trip in iter_table(archive, "trips.txt"):
        sid = str(trip.get("service_id", ""))
        tid = str(trip.get("trip_id", ""))
        active_days = service.get(sid, 0)
        if active_days and tid:
            trip_meta[tid] = {
                "route_id": str(trip.get("route_id", "")),
                "headsign": str(trip.get("trip_headsign", "") or ""),
                "direction_id": str(trip.get("direction_id", "0")),
                "service_dates": tuple(day.isoformat() for i, day in enumerate(days) if active_days & (1 << i)),
                "coverage": periods.get(sid, 0),
            }

    stop_deps: dict[str, list[tuple[str, str]]] = {}
    for st in iter_table(archive, "stop_times.txt"):
        tid = str(st.get("trip_id", ""))
        dep_time = st.get("departure_time", "").strip()
        if tid in trip_meta and dep_time:
            stop_id = str(st.get("stop_id", ""))
            stop_deps.setdefault(stop_id, []).append((dep_time, tid))

    nl_cities = [c for c in cities if str(c["id"]) in nl_ids]
    packages_directory = output / "stops"
    departures_directory = output / "departures"
    departures_directory.mkdir(parents=True, exist_ok=True)

    for city in nl_cities:
        city_id = str(city["id"])
        stop_path = packages_directory / f"{city_id}.json"
        if not stop_path.exists():
            continue
        city_stops = json.loads(stop_path.read_text(encoding="utf-8"))
        city_stop_ids = {str(s["id"]) for s in city_stops}

        departures_by_stop: dict[str, list[dict[str, object]]] = {}
        covered = 0
        for sid in city_stop_ids:
            deps = stop_deps.get(sid, [])
            if not deps:
                continue
            deps.sort(key=lambda x: x[0])
            for _, tid in deps:
                covered |= int(trip_meta[tid]["coverage"])
            departures_by_stop[sid] = [
                {
                    "t": tid,
                    "r": trip_meta[tid]["route_id"],
                    "h": trip_meta[tid]["headsign"],
                    "d": trip_meta[tid]["direction_id"],
                    "p": dep_time,
                    "serviceDate": service_date,
                }
                for dep_time, tid in deps
                for service_date in trip_meta[tid]["service_dates"]
            ]

        payload = {
            "generatedAt": today.strftime("%Y%m%d"),
            "coveredDates": [day.isoformat() for i, day in enumerate(days) if covered & (1 << i)],
            "stops": departures_by_stop,
        }
        (departures_directory / f"{city_id}.json").write_text(
            json.dumps(payload, ensure_ascii=False, separators=(",", ":")),
            encoding="utf-8"
        )


def build_stop_packages(
    stops: list[dict[str, object]],
    cities: list[dict[str, object]],
    municipalities: list[dict[str, object]],
    output: Path
) -> tuple[list[dict[str, object]], int, dict[str, list[dict[str, object]]]]:
    packages_directory = output / "stops"
    packages_directory.mkdir(parents=True, exist_ok=True)
    spatial_index = municipality_spatial_index(municipalities)
    packages_by_code, skipped_stop_count = municipality_stop_packages(
        stops,
        municipalities,
        spatial_index
    )
    configured_codes = configured_municipality_codes(
        cities,
        municipalities,
        spatial_index
    )
    configured_code_by_city_id = {
        city_id: code for code, city_id in configured_codes.items()
    }
    municipalities_by_code = {
        str(municipality["code"]): municipality for municipality in municipalities
    }
    duplicate_name_counts: dict[str, int] = {}
    for code in packages_by_code:
        municipality = municipalities_by_code[code]
        key = normalized(str(municipality["name"]))
        duplicate_name_counts[key] = duplicate_name_counts.get(key, 0) + 1

    manifest = []
    package_stops_by_city_id: dict[str, list[dict[str, object]]] = {}
    for code, municipality_stops in packages_by_code.items():
        if code in configured_codes:
            continue
        municipality = municipalities_by_code[code]
        base_name = str(municipality["name"])
        has_duplicate_name = duplicate_name_counts[normalized(base_name)] > 1
        display_name = (
            f'{base_name} ({municipality["state"]})'
            if has_duplicate_name and municipality["state"]
            else base_name
        )
        aliases = [base_name] if display_name != base_name else []
        city_id = f"{identifier_component(base_name)}-{code.lower()}"
        filename = write_stop_package(packages_directory, city_id, municipality_stops)
        package_stops_by_city_id[city_id] = municipality_stops
        manifest.append({
            "id": city_id,
            "name": display_name,
            "aliases": aliases,
            "stopCount": len(municipality_stops),
            "url": f"stops/{filename}",
            "country": "DE"
        })

    for city in cities:
        city_stops = [
            stop for stop in stops
            if distance_meters(
                float(stop["latitude"]),
                float(stop["longitude"]),
                float(city["latitude"]),
                float(city["longitude"])
            ) <= float(city["radiusMeters"])
        ]
        if not city_stops:
            raise ValueError(f'No stops found for configured city {city["id"]}.')

        city_id = str(city["id"])
        filename = write_stop_package(packages_directory, city_id, city_stops)
        municipality_code = configured_code_by_city_id.get(city_id)
        package_stops_by_city_id[city_id] = (
            packages_by_code.get(municipality_code, city_stops)
            if municipality_code is not None
            else city_stops
        )
        if municipality_code is not None:
            municipality = municipalities_by_code[municipality_code]
            legacy_city_ids = {
                (
                    f'{identifier_component(str(municipality["name"]))}-'
                    f'{municipality_code.lower()}'
                ),
                f'{city_id}-{municipality_code.lower()}'
            }
            for legacy_city_id in legacy_city_ids - {city_id}:
                write_stop_package(
                    packages_directory,
                    legacy_city_id,
                    packages_by_code[municipality_code]
                )
        manifest.append({
            "id": city_id,
            "name": city["name"],
            "aliases": city.get("aliases", []),
            "stopCount": len(city_stops),
            "url": f"stops/{filename}",
            "country": "DE"
        })

    manifest.sort(key=lambda city: (normalized(str(city["name"])), str(city["id"])))
    return manifest, skipped_stop_count, package_stops_by_city_id


def german_stop_package_generator_fingerprint() -> str:
    # Keep cache identity stable across logging and provenance-only edits.
    # Bump this value only when the generated package format or contents change.
    return "3a98cdbc510606e329076bfda03013f11ba78a366f1bef998215681d073e4eb1"


GERMAN_ROUTE_CATALOG_VERSION = 1


def radar_coverage_names(cities: list[dict[str, object]]) -> set[str]:
    result = set()
    for city in cities:
        if city.get("transitRadar") is None:
            continue
        result.update(
            normalized(str(name))
            for name in [city["name"], *city.get("aliases", [])]
        )
    return result


def radar_city_ids(
    manifest: list[dict[str, object]],
    cities: list[dict[str, object]]
) -> set[str]:
    coverage_names = radar_coverage_names(cities)
    result = set()
    for city in manifest:
        names = {normalized(str(city["name"]))}
        names.update(normalized(str(alias)) for alias in city.get("aliases", []))
        if not names.isdisjoint(coverage_names):
            result.add(str(city["id"]))
    return result


def build_city_line_catalogs(
    output: Path,
    manifest: list[dict[str, object]],
    package_stops_by_city_id: dict[str, list[dict[str, object]]],
    lines_by_stop_id: dict[str, dict[str, dict[str, object]]],
    cities: list[dict[str, object]],
    additional_city_ids: set[str] | None = None
) -> None:
    included_city_ids = radar_city_ids(manifest, cities)
    included_city_ids.update(additional_city_ids or set())
    directory = output / "transit" / "city-lines"
    directory.mkdir(parents=True, exist_ok=True)

    for city in manifest:
        if str(city["id"]) not in included_city_ids:
            continue

        lines: dict[str, dict[str, object]] = {}
        for stop in package_stops_by_city_id.get(str(city["id"]), []):
            lines.update(lines_by_stop_id.get(str(stop["id"]), {}))

        sorted_lines = sorted(
            lines.values(),
            key=lambda line: (
                normalized(str(line["names"][0])),
                str(line["routeID"])
            )
        )
        payload = {
            "version": date.today().isoformat(),
            "cityID": city["id"],
            "lines": sorted_lines
        }
        (directory / f'{city["id"]}.json').write_text(
            json.dumps(payload, ensure_ascii=False, separators=(",", ":")),
            encoding="utf-8"
        )


def parse_build_stop_packages_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--gtfs-url",
        default="",
        help="German GTFS ZIP URL or path. Required unless --skip-german is set.",
    )
    parser.add_argument(
        "--gtfs-sha256",
        default="",
        help="SHA-256 already verified by GTFS artifact preparation, used for route-catalog reuse.",
    )
    parser.add_argument(
        "--skip-german",
        action="store_true",
        help=(
            "Skip German GTFS/BKG/rnv/VBB processing. Use with external or other "
            "non-German provider URLs for independent provider builds."
        ),
    )
    parser.add_argument(
        "--vbb-gtfs-url",
        default="https://unternehmen.vbb.de/fileadmin/user_upload/VBB/Dokumente/API-Datensaetze/gtfs-mastscharf/GTFS.zip"
    )
    parser.add_argument(
        "--rnv-gtfs-url",
        default="https://gtfs-sandbox-dds.rnv-online.de/latest/gtfs.zip"
    )
    parser.add_argument("--rnv-gateway-url", default=os.environ.get("RNV_GATEWAY_URL", ""))
    parser.add_argument("--vag-gateway-url", default="")
    parser.add_argument("--cities", default="config/cities.json")
    parser.add_argument("--municipalities-url", default=BKG_MUNICIPALITIES_URL)
    parser.add_argument("--output", default="docs/data")
    parser.add_argument("--swiss-gtfs-url", default="")
    parser.add_argument("--austrian-gtfs-url", default="")
    parser.add_argument("--austrian-artifacts", default="", help="Exact Austrian input manifest from the current download.")
    parser.add_argument(
        "--austrian-gtfs-dir",
        default="",
        help="Directory containing <source-id>-<year>.zip files from the MVO downloader.",
    )
    parser.add_argument(
        "--austrian-sources",
        default="config/austrian-sources.json",
        help="Declarative Austrian source registry.",
    )
    parser.add_argument("--swiss-cities", default="config/swiss-cities.json")
    parser.add_argument("--nl-gtfs-url", default="")
    parser.add_argument(
        "--allow-nl-failure",
        action="store_true",
        help="Keep building other sources and mark NL as unavailable when only the NL branch fails.",
    )
    parser.add_argument("--nl-cities", default="config/cities.json")
    parser.add_argument(
        "--external-gtfs-sources",
        default="config/external-gtfs-sources.json",
    )
    parser.add_argument(
        "--external-gtfs-url",
        action="append",
        default=[],
        help="Repeatable providerID=URL mapping for external GTFS sources.",
    )
    parser.add_argument(
        "--kyiv-cache-root",
        default=os.environ.get("KYIV_OPEN_DATA_CACHE_ROOT", "/srv/haltewecker/cache/kyiv-open-data"),
        help="Persistent cache directory for validated Kyiv Open Data resources.",
    )
    parser.add_argument(
        "--previous-stop-data",
        default="",
        help="Previously published stop-data directory used for a validated Kyiv artifact fallback.",
    )
    parser.add_argument(
        "--gtfs-cache-root",
        default=os.environ.get("GTFS_CACHE_ROOT", str(DEFAULT_CACHE_ROOT)),
        help="Persistent cache directory for validated raw GTFS artifacts.",
    )
    args = parser.parse_args(argv)

    if args.gtfs_sha256 and not re.fullmatch(r"[0-9a-f]{64}", args.gtfs_sha256):
        parser.error("--gtfs-sha256 must be a lowercase SHA-256 digest")

    has_german = bool(args.gtfs_url.strip()) and not args.skip_german
    has_other = bool(
        args.swiss_gtfs_url.strip()
        or args.austrian_gtfs_url.strip()
        or args.austrian_gtfs_dir.strip()
        or args.nl_gtfs_url.strip()
        or args.external_gtfs_url
    )
    if args.skip_german:
        if has_german:
            # Explicit skip wins; ignore accidental --gtfs-url.
            pass
        if not has_other:
            parser.error(
                "--skip-german requires at least one non-German source "
                "(--external-gtfs-url, --swiss-gtfs-url, --austrian-gtfs-url, "
                "or --nl-gtfs-url)."
            )
    elif not args.gtfs_url.strip():
        parser.error("--gtfs-url is required unless --skip-german is set")

    return args


def _austrian_component_years(
    inputs: dict[str, list[Path]], manifest_path: Path | None,
) -> dict[str, list[int | None]]:
    if manifest_path is None:
        return {
            source_id: [
                int(match.group(1)) if (match := re.search(r"(?:^|-)(\d{4})(?:\.zip)?$", path.name)) else None
                for path in paths
            ]
            for source_id, paths in inputs.items()
        }

    try:
        payload = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as error:
        raise ValueError(f"Cannot read Austrian component year provenance: {manifest_path}") from error
    entries = payload.get("sources") if isinstance(payload, dict) else None
    if not isinstance(entries, list):
        raise ValueError(f"Invalid Austrian component year provenance: {manifest_path}")
    by_source = {
        str(entry.get("source")): entry
        for entry in entries if isinstance(entry, dict) and entry.get("source")
    }
    result: dict[str, list[int | None]] = {}
    for source_id, paths in inputs.items():
        entry = by_source.get(source_id)
        if not isinstance(entry, dict):
            raise ValueError(f"Missing Austrian component year provenance for {source_id}")
        components = entry.get("componentSources")
        raw_components = components if isinstance(components, list) and components else [entry]
        years = [component.get("year") if isinstance(component, dict) else None for component in raw_components]
        if any(isinstance(year, bool) or not isinstance(year, int) or year <= 0 for year in years):
            raise ValueError(f"Invalid Austrian component year provenance for {source_id}")
        years = sorted(years)
        if len(years) != len(paths):
            raise ValueError(
                f"Austrian component year provenance count does not match resolved archives for {source_id}"
            )
        result[source_id] = years
    return result


def main(argv: list[str] | None = None) -> None:
    args = parse_build_stop_packages_args(argv)

    try:
        from .external_gtfs import (
            load_external_gtfs_sources,
            parse_external_gtfs_url_args,
            process_external_gtfs_sources,
            validate_external_stop_packages,
        )
    except ImportError:
        from external_gtfs import (
            load_external_gtfs_sources,
            parse_external_gtfs_url_args,
            process_external_gtfs_sources,
            validate_external_stop_packages,
        )

    repository_root = Path(__file__).resolve().parents[1]
    output = Path(args.output)
    output.mkdir(parents=True, exist_ok=True)

    cities: list[dict[str, object]] = []
    if Path(args.cities).exists() and (
        not args.skip_german
        or args.austrian_gtfs_url.strip()
        or args.austrian_gtfs_dir.strip()
        or args.nl_gtfs_url.strip()
    ):
        cities = load_cities(Path(args.cities))

    manifest: list[dict[str, object]] = []
    manifest_sources: dict[str, str] = {}
    package_stops_by_city_id: dict[str, list[dict[str, object]]] = {}
    lines_by_stop_id: dict[str, dict[str, dict[str, object]]] = {}
    skipped_stop_count = 0
    german_stop_count = 0
    rnv_cities: list[dict[str, object]] = []
    rnv_city_ids: set[str] = set()
    nl_archive: zipfile.ZipFile | None = None

    german_archive: zipfile.ZipFile | None = None
    german_stop_rows: list[dict[str, str]] = []
    municipalities: list[dict[str, object]] = []
    kyiv_build_error: Exception | None = None
    package_cache = None

    if not args.skip_german:
        german_archive = load_gtfs_archive(args.gtfs_url)
        german_stop_rows = load_table(german_archive, "stops.txt")
        stops = canonicalize(german_stop_rows)
        german_stop_count = len(stops)
        municipalities = timed_stage("bkg", "fetch", lambda: load_municipalities(
            args.municipalities_url, cache_root=Path(args.gtfs_cache_root) / "bkg"
        ))
        german_cities = german_branch_cities(cities)
        try:
            package_cache = GermanStopPackageCache(
                Path(args.gtfs_cache_root).parent,
                german_stop_package_generator_fingerprint(),
            )
            package_key = package_cache.key(stops, german_cities, municipalities)
        except (OSError, TypeError, ValueError) as error:
            package_key = None
            print(f"[StopPackageCache] source=germany status=MISS reason=unverified-input:{type(error).__name__}", flush=True)
        cached_packages, cache_status = (
            package_cache.load(package_key, output)
            if package_cache is not None and package_key
            else (None, "unverified-input")
        )
        if cached_packages is not None:
            print(f"[StopPackageCache] source=germany status=HIT key={package_key}", flush=True)
            manifest, skipped_stop_count, package_stops_by_city_id = cached_packages
            timed_stage("germany", "packages", lambda: cached_packages)
        else:
            if package_cache is not None and package_key:
                print(
                    f"[StopPackageCache] source=germany status=MISS key={package_key} reason={cache_status}",
                    flush=True,
                )
            package_result = timed_stage(
                "germany", "packages", lambda: build_stop_packages(
                    stops, german_cities, municipalities, output
                )
            )
            manifest, skipped_stop_count, package_stops_by_city_id = package_result
            if package_key:
                try:
                    stored = package_cache.store(
                        package_key, output, manifest, skipped_stop_count, package_stops_by_city_id
                    )
                    print(
                        f"[StopPackageCache] source=germany status={stored.upper()} key={package_key}",
                        flush=True,
                    )
                except (OSError, TypeError, ValueError) as error:
                    print(
                        f"[StopPackageCache] source=germany status=SKIPPED reason=cache-write:{type(error).__name__}",
                        flush=True,
                    )
        manifest_sources = {
            str(entry["id"]): "German GTFS branch (config/cities.json)"
            for entry in manifest
        }

    if args.swiss_gtfs_url.strip():
        swiss_cities = load_cities(Path(args.swiss_cities))
        merge_manifest_entries(
            manifest,
            timed_stage(
                "swiss", "packages",
                lambda: build_swiss_stop_packages(
                    load_gtfs_archive(args.swiss_gtfs_url), swiss_cities, output
                ),
            ),
            source="Swiss GTFS branch (config/swiss-cities.json)",
            sources_by_city_id=manifest_sources,
        )
        manifest.sort(key=lambda city: (normalized(str(city["name"])), str(city["id"])))
    if args.austrian_gtfs_url.strip() or args.austrian_gtfs_dir.strip():
        if not cities:
            cities = load_cities(Path(args.cities))
        austrian_registry = load_austrian_sources(Path(args.austrian_sources))
        if args.austrian_gtfs_dir.strip():
            archives: dict[str, list[zipfile.ZipFile]] = {}
            explicit_manifest = Path(args.austrian_artifacts) if args.austrian_artifacts else None
            automatic_manifest = Path(args.austrian_gtfs_dir) / "artifacts.json"
            selected_manifest = explicit_manifest or (
                automatic_manifest if automatic_manifest.exists() or automatic_manifest.is_symlink() else None
            )
            inputs = resolve_austrian_artifact_components(
                austrian_registry, Path(args.austrian_gtfs_dir),
                explicit_manifest,
            )
            component_years = _austrian_component_years(inputs, selected_manifest)
            with ExitStack() as stack:
                for source_id, paths in inputs.items():
                    opened = [stack.enter_context(load_gtfs_archive(str(path))) for path in paths]
                    archives[source_id] = opened[0] if len(opened) == 1 else opened
                package_entries = timed_stage(
                    "austria", "packages",
                    lambda: build_austrian_stop_packages_from_sources(
                        archives, cities, output, austrian_registry, component_years
                    ),
                )
        else:
            package_entries = timed_stage(
                "austria", "packages",
                lambda: build_austrian_stop_packages(
                    load_gtfs_archive(args.austrian_gtfs_url), cities, output
                ),
            )
        merge_manifest_entries(
            manifest,
            package_entries,
            source="Austrian GTFS branch (config/cities.json)",
            sources_by_city_id=manifest_sources,
        )
        manifest.sort(key=lambda city: (normalized(str(city["name"])), str(city["id"])))
    if args.nl_gtfs_url.strip():
        nl_cities = load_cities(Path(args.nl_cities))
        try:
            nl_archive = load_gtfs_archive(args.nl_gtfs_url)
            merge_manifest_entries(
                manifest,
                build_nl_stop_packages(nl_archive, nl_cities, output),
                source="Netherlands GTFS branch (config/cities.json)",
                sources_by_city_id=manifest_sources,
            )
            timed_stage("netherlands", "routes", lambda: build_nl_route_index(nl_archive, nl_cities, output))
            timed_stage("netherlands", "departures", lambda: build_nl_departure_index(nl_archive, nl_cities, output))
            record_input_provenance(output, "netherlands", args.nl_gtfs_url, nl_archive)
            manifest.sort(key=lambda city: (normalized(str(city["name"])), str(city["id"])))
        except Exception as error:
            if not args.allow_nl_failure:
                raise
            if nl_archive is not None:
                nl_archive.close()
            print(f"[NL] source failed; preserving previous validated assets: {error}")
            (output / ".nl-failure").write_text(str(error), encoding="utf-8")
            nl_archive = None

    external_url_by_provider = parse_external_gtfs_url_args(args.external_gtfs_url)
    (
        external_manifest_entries,
        external_cities,
        external_package_stops,
        external_lines,
    ) = timed_stage(
        "external", "sources",
        lambda: process_external_gtfs_sources(
            repository_root=repository_root,
            sources_path=Path(args.external_gtfs_sources),
            url_by_provider=external_url_by_provider,
            output=output,
            load_gtfs_archive=load_gtfs_archive,
            occupied_city_ids=set(manifest_sources),
            gtfs_cache=GTFSArtifactCache(Path(args.gtfs_cache_root)),
            kyiv_resource_cache=KyivResourceCache(Path(args.kyiv_cache_root)),
            environ=dict(os.environ),
        ),
    )
    if external_manifest_entries:
        validate_external_stop_packages(
            cities=external_cities,
            manifest_entries=external_manifest_entries,
            package_stops_by_city_id=external_package_stops,
            output=output,
        )
        entries_by_source: dict[str, list[dict[str, object]]] = {}
        for entry in external_manifest_entries:
            source_label = str(entry.pop("_source", "External GTFS branch"))
            entries_by_source.setdefault(source_label, []).append(entry)
        for source_label, entries in entries_by_source.items():
            merge_manifest_entries(
                manifest,
                entries,
                source=source_label,
                sources_by_city_id=manifest_sources,
            )
        package_stops_by_city_id.update(external_package_stops)
        manifest.sort(key=lambda city: (normalized(str(city["name"])), str(city["id"])))
        if any(str(city.get("id")) == "kyiv" for city in external_cities):
            try:
                from .kyiv_open_data import (
                    KyivOpenDataError,
                    build_kyiv_systems_artifact,
                    copy_validated_kyiv_systems_artifact,
                )
            except ImportError:
                from kyiv_open_data import (
                    KyivOpenDataError,
                    build_kyiv_systems_artifact,
                    copy_validated_kyiv_systems_artifact,
                )
            try:
                timed_stage(
                    "kyiv", "systems",
                    lambda: build_kyiv_systems_artifact(
                        repository_root=repository_root,
                        output=output / "transit" / "kyiv-systems.json",
                        cache_root=Path(args.kyiv_cache_root),
                    ),
                )
            except KyivOpenDataError as error:
                previous_artifact = (
                    Path(args.previous_stop_data) / "transit" / "kyiv-systems.json"
                    if args.previous_stop_data.strip()
                    else None
                )
                if previous_artifact is not None and previous_artifact.is_file():
                    try:
                        copy_validated_kyiv_systems_artifact(
                            previous_artifact,
                            output / "transit" / "kyiv-systems.json",
                        )
                        print(
                            "[Kyiv] using previous published systems artifact "
                            f"path={previous_artifact.name}"
                        )
                    except KyivOpenDataError as fallback_error:
                        print(
                            "[Kyiv] previous systems artifact is invalid; "
                            f"no validated fallback: {fallback_error}"
                        )
                        kyiv_build_error = error
                else:
                    print("[Kyiv] no validated cache or previous systems artifact available")
                    kyiv_build_error = error

    if not args.skip_german:
        assert german_archive is not None
        rnv_archive = timed_stage(
            "rnv", "download", lambda: load_gtfs_archive(args.rnv_gtfs_url)
        )
        try:
            rnv_cities, rnv_city_ids = timed_stage(
                "rnv", "assets", lambda: build_rnv_assets(
                    archive=rnv_archive,
                    output=output,
                    manifest=manifest,
                    cities=cities,
                    municipalities=municipalities,
                    gateway_url=args.rnv_gateway_url.strip()
                )
            )
            record_input_provenance(output, "rnv", args.rnv_gtfs_url, rnv_archive,
                                    generated_cities=rnv_city_ids,
                                    extra_metadata={
                                        "rnvDependencyEvidence": rnv_dependency_evidence(
                                            municipalities, args.rnv_gateway_url,
                                        ),
                                    })
        finally:
            rnv_archive.close()

    if not manifest:
        raise ValueError(
            "No city packages were produced. Provide a German GTFS source or "
            "at least one non-German provider URL."
        )

    validate_manifest_city_ids(manifest, manifest_sources)
    if args.skip_german:
        radar_cities = list(external_cities)
        if args.swiss_gtfs_url.strip():
            radar_cities.extend(load_cities(Path(args.swiss_cities)))
        if args.austrian_gtfs_url.strip() or args.nl_gtfs_url.strip():
            if not cities:
                cities = load_cities(Path(args.cities))
            radar_cities.extend(cities)
    else:
        radar_cities = list(cities) + list(external_cities)

    if not args.skip_german:
        assert german_archive is not None
        included_city_ids = radar_city_ids(manifest, radar_cities)
        included_city_ids.update(rnv_city_ids)
        included_city_ids.update(str(city["id"]) for city in external_cities)
        included_stop_ids = {
            str(stop["id"])
            for city_id in included_city_ids
            for stop in package_stops_by_city_id.get(city_id, [])
        }
        cached_lines = None
        route_cache_reason = "verified-source-sha-missing"
        if package_cache is not None and args.gtfs_sha256:
            cached_lines, route_cache_reason = package_cache.load_route_catalog(
                args.gtfs_sha256,
                included_stop_ids,
                GERMAN_ROUTE_CATALOG_VERSION,
            )
        if cached_lines is not None:
            cache_key = package_cache.route_catalog_key(
                args.gtfs_sha256,
                included_stop_ids,
                GERMAN_ROUTE_CATALOG_VERSION,
            )
            print(
                f"[StopPackageCache] source=germany operation=line-catalog "
                f"status=HIT key={cache_key}",
                flush=True,
            )
            lines_by_stop_id = cached_lines
        else:
            print(
                f"[StopPackageCache] source=germany operation=line-catalog "
                f"status=MISS reason={route_cache_reason}",
                flush=True,
            )
            lines_by_stop_id = timed_stage(
                "germany", "line-catalog", lambda: build_lines_by_stop_id(
                    stop_rows=german_stop_rows,
                    stop_times=iter_table(german_archive, "stop_times.txt"),
                    trips=load_table(german_archive, "trips.txt"),
                    routes=load_table(german_archive, "routes.txt"),
                    included_stop_ids=included_stop_ids,
                ),
            )
            if package_cache is not None and args.gtfs_sha256:
                cache_status = package_cache.store_route_catalog(
                    args.gtfs_sha256,
                    included_stop_ids,
                    GERMAN_ROUTE_CATALOG_VERSION,
                    lines_by_stop_id,
                )
                print(
                    f"[StopPackageCache] source=germany operation=line-catalog "
                    f"status={cache_status.upper()}",
                    flush=True,
                )

    if nl_archive is not None:
        nl_stop_rows = list(iter_table(nl_archive, "stops.txt"))
        nl_ids = nl_city_ids(load_cities(Path(args.nl_cities)))
        nl_lines = build_lines_by_stop_id_noncanonical(
            stop_rows=nl_stop_rows,
            stop_times=iter_table(nl_archive, "stop_times.txt"),
            trips=load_table(nl_archive, "trips.txt"),
            routes=load_table(nl_archive, "routes.txt"),
            included_stop_ids={str(s["id"]) for s in swiss_stops(nl_stop_rows)}
        )
        lines_by_stop_id.update(nl_lines)
        for city_id in nl_ids:
            stop_path = output / "stops" / f"{city_id}.json"
            if stop_path.exists():
                package_stops = json.loads(stop_path.read_text(encoding="utf-8"))
                package_stops_by_city_id[city_id] = package_stops
                package_stops_by_city_id[f"{city_id}-nl"] = package_stops
    if external_lines:
        lines_by_stop_id.update(external_lines)
    (output / "cities.json").write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
    (output / "manifest.json").write_text(
        json.dumps(
            {"version": date.today().isoformat(), "cities": manifest},
            ensure_ascii=False,
            indent=2
        ),
        encoding="utf-8"
    )
    (output / "transit-radar-cities.json").write_text(
        json.dumps(
            transit_radar_manifest(
                radar_cities,
                additional_cities=rnv_cities,
                vag_gateway_url=args.vag_gateway_url.strip(),
                package_stops_by_city_id=package_stops_by_city_id,
                lines_by_stop_id=lines_by_stop_id
            ),
            ensure_ascii=False,
            indent=2
        ),
        encoding="utf-8"
    )
    attributions = [
        {
            "name": "Bundesamt für Kartographie und Geodäsie (BKG)",
            "license": "Datenlizenz Deutschland – Namensnennung – Version 2.0",
            "url": "https://gdz.bkg.bund.de/index.php/default/open-data/wfs-verwaltungsgebiete-1-250-000-stand-01-01-wfs-vg250.html"
        },
        {
            "name": "Rhein-Neckar-Verkehr GmbH (rnv)",
            "license": "Datenlizenz Deutschland – Namensnennung – Version 2.0",
            "url": "https://www.rnv-online.de/unternehmen/open-data/"
        },
        {
            "name": "Samtrafiken / Trafiklab",
            "license": "Trafiklab API terms",
            "url": "https://www.trafiklab.se/"
        }
    ]
    try:
        external_sources_for_attribution = load_external_gtfs_sources(
            Path(args.external_gtfs_sources)
        )
    except (OSError, ValueError, json.JSONDecodeError):
        external_sources_for_attribution = []
    seen_attribution_names = {str(item["name"]) for item in attributions}
    for source in external_sources_for_attribution:
        name = str(source.get("sourceName") or "").strip()
        license_name = str(source.get("license") or "").strip()
        source_url = str(source.get("sourceURL") or "").strip()
        if not name or not license_name or not source_url or name in seen_attribution_names:
            continue
        attributions.append({
            "name": name,
            "license": license_name,
            "url": source_url,
        })
        seen_attribution_names.add(name)
    (output / "attributions.json").write_text(
        json.dumps(attributions, ensure_ascii=False, indent=2),
        encoding="utf-8"
    )
    external_city_id_set = {str(city["id"]) for city in external_cities}
    build_city_line_catalogs(
        output=output,
        manifest=manifest,
        package_stops_by_city_id=package_stops_by_city_id,
        lines_by_stop_id=lines_by_stop_id,
        cities=radar_cities,
        additional_city_ids=rnv_city_ids | external_city_id_set
    )
    if not args.skip_german:
        vbb_archive = load_gtfs_archive(args.vbb_gtfs_url)
        try:
            timed_stage(
                "vbb",
                "indexes",
                lambda: build_vbb_network_indexes(vbb_archive, output, cities),
            )
            record_input_provenance(output, "vbb", args.vbb_gtfs_url, vbb_archive)
        finally:
            vbb_archive.close()
        print(
            f"Built {len(manifest)} city packages from {german_stop_count} canonical stops; "
            f"skipped {skipped_stop_count} stops outside German municipalities."
        )
    else:
        print(
            f"Built {len(manifest)} city packages in --skip-german mode "
            f"(no German GTFS branch)."
        )
    if kyiv_build_error is not None:
        raise KyivOpenDataError(
            "Kyiv systems artifact could not be refreshed and no validated fallback "
            "was available; the candidate release was not published."
        ) from kyiv_build_error


if __name__ == "__main__":
    main()
