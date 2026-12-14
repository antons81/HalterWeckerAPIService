#!/usr/bin/env python3
"""Read-only static GTFS departure API with automatic SQLite inode reopen."""

from __future__ import annotations

import json
import logging
import math
import os
import re
import resource
import shutil
import sqlite3
import sys
import threading
import time
import unicodedata
from contextlib import contextmanager
from datetime import date, datetime, timedelta
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import MappingProxyType
from typing import Callable, Mapping
from urllib.parse import parse_qs, unquote, urlparse
from zoneinfo import ZoneInfo

from translink_gateway import TransLinkProxy
from ttc_gateway import TTCProxy
from tfl_gateway import TfLProxy
from bay_area_gateway import BayAreaTripUpdatesProxy, BayAreaVehiclePositionsProxy
from king_county_gateway import KingCountyTripUpdatesProxy, KingCountyVehiclePositionsProxy
from mbta_gateway import (
    MBTAAlertsGateway,
    MBTATripUpdatesGateway,
    MBTAVehiclePositionsGateway,
    MBTA_ALERTS_PATH,
    MBTA_TRIP_UPDATES_PATH,
    MBTA_VEHICLE_POSITIONS_PATH,
)
from wmata_gateway import (
    WMATAAlertsGateway,
    WMATATripUpdatesGateway,
    WMATAVehiclePositionsGateway,
    WMATA_ALERTS_PATH,
    WMATA_TRIP_UPDATES_PATH,
    WMATA_VEHICLE_POSITIONS_PATH,
)
from geofox_gateway import GeofoxProxy
from mta_ny_gateway import (
    MtaNYBusVehiclePositionsGateway,
    MtaNYRegistryCache,
    MtaNYTripUpdatesGateway,
    api_key_from_environment,
)
from kyiv_gateway import KyivVehiclePositionsGateway, KYIV_VEHICLE_POSITIONS_PATH
from fintraffic_gateway import (
    FINTRAFFIC_TRIP_UPDATES_PATH,
    FINTRAFFIC_VEHICLE_POSITIONS_PATH,
    FintrafficProviderContext,
    FintrafficTripUpdatesGateway,
    FintrafficVehiclePositionsGateway,
    GTFSRealtimeProviderContext,
    GTFSRealtimeTripUpdatesGateway,
    GTFSRealtimeVehiclePositionsGateway,
    PublicGTFSRealtimeHTTPTransport,
)
from poland_gateway import (
    GdyniaDelaysGateway,
    PolandGTFSRealtimeGateway,
    _CombinedFeedCache,
)
from apple_store_business_events import normalize_notification
from apple_store_notification_store import (
    AppleStoreNotificationStore,
    AppleStoreNotificationStoreError,
)
from apple_store_notifications import AppleStoreNotificationVerificationError, default_verifier
from telegram_sales_notifier import TelegramSalesNotificationError, TelegramSalesNotifier
from stm_gateway import (
    STMRealtimeGateway,
    STMRealtimePoller,
    STM_ALERTS_PATH,
    STM_TRIP_UPDATES_PATH,
    STM_VEHICLE_POSITIONS_PATH,
    STM_NAMESPACE,
)
from gtfs_board_window import BOARD_EPOCH_SQL, board_predicate, departure_instant
from static_departures_runtime import (
    RuntimeUnavailable,
    hybrid_backend_from_environment,
    hybrid_runtime_enabled,
    provider_backend_from_environment,
    provider_runtime_enabled,
    shadow_backend_from_environment,
)
try:
    from native_incremental_transaction import NativeTransactionError, reader_lease
except ImportError:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from scripts.native_incremental_transaction import NativeTransactionError, reader_lease
try:
    from vbb_overlay_provider import normalize_vbb_radar_manifest
except ImportError:
    from services.vbb_overlay_provider import normalize_vbb_radar_manifest


def load_city_id_aliases() -> Mapping[str, str]:
    """Load one immutable compatibility registry for all HTTP entry points."""
    directory = Path(__file__).resolve().parent
    if directory.name == "services":
        directory = directory.parent
    payload = json.loads(
        (directory / "config" / "city-id-aliases.json").read_text(encoding="utf-8")
    )
    pattern = re.compile(r"[a-z0-9]+(?:-[a-z0-9]+)*")
    if not isinstance(payload, dict) or any(
        not isinstance(alias, str)
        or not isinstance(target, str)
        or not pattern.fullmatch(alias)
        or not pattern.fullmatch(target)
        or alias == target
        or target in payload
        for alias, target in payload.items()
    ):
        raise ValueError("City ID aliases must map legacy IDs directly to canonical IDs.")
    return MappingProxyType(payload)


CITY_ID_ALIASES = load_city_id_aliases()

DEFAULT_TIMEZONE = "Europe/Berlin"
MBTA_NAMESPACE = "mbta-boston:"
STM_PROVIDER_ID = "stm-montreal"
STM_CITY_ID = "montreal"
AUSTRALIA_SEQ_PROVIDER_ID = "australia-translink-seq"
AUSTRALIA_ADELAIDE_PROVIDER_ID = "australia-adelaide"
AUSTRALIA_SEQ_TRIP_UPDATES_PATH = "/australia/seq/realtime/trip-updates"
AUSTRALIA_SEQ_VEHICLE_POSITIONS_PATH = "/australia/seq/realtime/vehicle-positions"
AUSTRALIA_ADELAIDE_TRIP_UPDATES_PATH = "/australia/adelaide/realtime/trip-updates"
AUSTRALIA_ADELAIDE_VEHICLE_POSITIONS_PATH = "/australia/adelaide/realtime/vehicle-positions"
AUSTRALIA_NSW_PROVIDER_ID = "australia-transport-nsw"
AUSTRALIA_NSW_TRIP_UPDATES_PATH = "/australia/nsw/realtime/trip-updates"
AUSTRALIA_NSW_VEHICLE_POSITIONS_PATH = "/australia/nsw/realtime/vehicle-positions"
AUSTRALIA_CANBERRA_PROVIDER_ID = "australia-transport-canberra"
AUSTRALIA_CANBERRA_TRIP_UPDATES_PATH = "/australia/canberra/realtime/trip-updates"
AUSTRALIA_CANBERRA_VEHICLE_POSITIONS_PATH = "/australia/canberra/realtime/vehicle-positions"
AUSTRALIA_SEQ_TRIP_UPDATES_UPSTREAM = "https://gtfsrt.api.translink.com.au/api/realtime/SEQ/TripUpdates"
AUSTRALIA_SEQ_VEHICLE_POSITIONS_UPSTREAM = "https://gtfsrt.api.translink.com.au/api/realtime/SEQ/VehiclePositions"
AUSTRALIA_ADELAIDE_TRIP_UPDATES_UPSTREAM = "https://gtfs.adelaidemetro.com.au/v1/realtime/trip_updates"
AUSTRALIA_ADELAIDE_VEHICLE_POSITIONS_UPSTREAM = "https://gtfs.adelaidemetro.com.au/v1/realtime/vehicle_positions"
AUSTRALIA_NSW_TRIP_UPDATES_UPSTREAM = "https://api.transport.nsw.gov.au/v1/gtfs/realtime/buses"
AUSTRALIA_NSW_VEHICLE_POSITIONS_UPSTREAM = "https://api.transport.nsw.gov.au/v1/gtfs/vehiclepos/buses"
AUSTRALIA_CANBERRA_TRIP_UPDATES_UPSTREAM = "https://transport.api.act.gov.au/gtfs/data/gtfs/v2/trip-updates.pb"
AUSTRALIA_CANBERRA_VEHICLE_POSITIONS_UPSTREAM = "https://transport.api.act.gov.au/gtfs/data/gtfs/v2/vehicle-positions-mywayplus.pb"
AUSTRALIA_QUEENSLAND_REALTIME = {
    "australia-translink-cairns": {
        "path_prefix": "/australia/cairns/realtime",
        "trip_updates": "https://gtfsrt.api.translink.com.au/api/realtime/CNS/TripUpdates",
        "vehicle_positions": "https://gtfsrt.api.translink.com.au/api/realtime/CNS/VehiclePositions",
    },
    "australia-translink-bowen": {
        "path_prefix": "/australia/bowen/realtime",
        "trip_updates": "https://gtfsrt.api.translink.com.au/api/realtime/BOW/TripUpdates",
        "vehicle_positions": "https://gtfsrt.api.translink.com.au/api/realtime/BOW/VehiclePositions",
    },
    "australia-translink-innisfail": {
        "path_prefix": "/australia/innisfail/realtime",
        "trip_updates": "https://gtfsrt.api.translink.com.au/api/realtime/INN/TripUpdates",
        "vehicle_positions": "https://gtfsrt.api.translink.com.au/api/realtime/INN/VehiclePositions",
    },
    "australia-translink-fraser-coast": {
        "path_prefix": "/australia/fraser-coast/realtime",
        "trip_updates": "https://gtfsrt.api.translink.com.au/api/realtime/MHB/TripUpdates",
        "vehicle_positions": "https://gtfsrt.api.translink.com.au/api/realtime/MHB/VehiclePositions",
    },
}

def _native_id(value: str) -> str:
    return value[len(MBTA_NAMESPACE):] if value.startswith(MBTA_NAMESPACE) else value

def _native(value: str, namespace: str) -> str:
    return value[len(namespace):] if namespace and value.startswith(namespace) else value
LOGGER = logging.getLogger("haltewecker.static_departures_api")

STATIC_DATA_ROOT = os.environ.get("STATIC_DATA_ROOT", "")
STATIC_DATA_PATH_PREFIXES = (
    "/static-stop-data/",
    "/static-stop-data-dev/",
)
IRELAND_REALTIME_ROOT = Path(
    os.environ.get("IRELAND_REALTIME_ROOT", "/data/ireland/realtime")
)
DEFAULT_APPLE_NOTIFICATION_STORE_PATH = "/data/apple-store-notifications/events.sqlite3"
GTFS_ROUTE_TYPE_TO_MODE = {
    "0": "tram",
    "1": "subway",
    "2": "train",
    "3": "bus",
    "4": "ferry",
    "5": "cableCar",
    "6": "gondola",
    "7": "funicular",
    "11": "trolleybus",
    "12": "monorail",
}


def _rss_kib() -> int:
    """Return current RSS in KiB on Linux, or the process peak elsewhere."""
    try:
        with Path("/proc/self/status").open(encoding="ascii") as status_file:
            for line in status_file:
                if line.startswith("VmRSS:"):
                    return int(line.split()[1])
    except (OSError, ValueError):
        pass
    value = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return int(value / 1024) if sys.platform == "darwin" else int(value)


def log_memory_stage(stage: str, **fields: object) -> None:
    """Log opt-in process memory checkpoints without changing normal startup."""
    enabled = os.environ.get("STATIC_DEPARTURES_MEMORY_INSTRUMENTATION", "").strip().lower()
    if enabled not in {"1", "true", "yes", "on"}:
        return
    details = [f"stage={stage}", f"rss_kib={_rss_kib()}"]
    peak_rss_kib = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    details.append(
        f"peak_rss_kib={int(peak_rss_kib / 1024) if sys.platform == 'darwin' else int(peak_rss_kib)}"
    )
    details.extend(
        f"{key}={value}"
        for key, value in fields.items()
        if value is not None
    )
    print("[StaticDeparturesMemory] " + " ".join(details), flush=True)


class ExternalStaticData:
    """Read-only JSON service for generic external GTFS static packages."""

    NEARBY_GRID_CELL_DEGREES = 0.02

    def __init__(
        self,
        root: str,
        city_id: str = "israel",
        namespace: str = "israel:",
        timezone_name: str = "Asia/Jerusalem",
        now_provider: Callable[[], datetime] | None = None,
        database: Database | None = None,
        provider_id: str | None = None,
    ) -> None:
        self.root = Path(root) if root else None
        self.city_id = city_id
        self.namespace = namespace
        self.timezone_name = timezone_name
        self.provider_id = provider_id
        self.timezone = ZoneInfo(timezone_name)
        self.now_provider = now_provider or (lambda: datetime.now(self.timezone))
        self.database = database
        self.lock = threading.RLock()
        self.signature = None
        self.stops: dict[str, dict[str, object]] = {}
        self.routes: dict[str, dict[str, object]] = {}
        self.departures: dict[str, list[dict[str, object]]] = {}
        self.platforms: dict[str, list[str]] = {}
        self.children_by_parent: dict[str, tuple[str, ...]] = {}
        self.visible_stop_ids: frozenset[str] = frozenset()
        self.nearby_cells: dict[tuple[int, int], tuple[str, ...]] = {}

    def _path(self, directory: str, filename: str) -> Path:
        if self.root is None:
            raise FileNotFoundError("external static data root is not configured")
        return self.root / directory / filename

    @staticmethod
    def _file_signature(path: Path) -> tuple[int, int] | None:
        try:
            stat_result = path.stat()
        except FileNotFoundError:
            return None
        return stat_result.st_mtime_ns, stat_result.st_size

    def _required_departure_dates(self, timezone_name: str) -> tuple[str, ...]:
        zone = ZoneInfo(timezone_name)
        current = self.now_provider()
        if current.tzinfo is None:
            current = current.replace(tzinfo=zone)
        today = current.astimezone(zone).date()
        return tuple(
            (today + timedelta(days=offset)).strftime("%Y%m%d")
            for offset in (-1, 0, 1)
        )

    def _v2_departure_sources(
        self,
    ) -> tuple[Path, str, tuple[Path, ...], str | None] | None:
        if self.root is None:
            raise FileNotFoundError("external static data root is not configured")
        partition_root = self.root / "departures-v2" / self.city_id
        manifest_path = partition_root / "manifest.json"
        if not manifest_path.is_file():
            return None
        try:
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError) as error:
            raise ValueError("invalid departures-v2 manifest") from error
        schema_version = manifest.get("schemaVersion") if isinstance(manifest, dict) else None
        if schema_version not in {2, 3}:
            raise ValueError("unsupported departures schema version")
        if manifest.get("cityID") not in {None, self.city_id}:
            raise ValueError("departures-v2 manifest city mismatch")
        manifest_provider_id = manifest.get("providerID")
        if (
            schema_version == 3
            and self.provider_id is not None
            and manifest_provider_id != self.provider_id
        ):
            raise ValueError("departures-v3 manifest provider mismatch")
        timezone_name = str(manifest.get("timezone") or self.timezone_name)
        try:
            ZoneInfo(timezone_name)
        except Exception as error:
            raise ValueError("invalid departures-v2 timezone") from error
        partitions = manifest.get("partitions")
        if not isinstance(partitions, list):
            raise ValueError("departures-v2 manifest partitions are missing")
        by_date: dict[str, Path] = {}
        for partition in partitions:
            if not isinstance(partition, dict):
                raise ValueError("invalid departures-v2 partition entry")
            service_date = str(partition.get("serviceDate") or "")
            relative_path = partition.get("path")
            if not service_date or not isinstance(relative_path, str):
                raise ValueError("invalid departures-v2 partition metadata")
            relative = Path(relative_path)
            if relative.is_absolute() or ".." in relative.parts:
                raise ValueError("departures-v2 partition path escapes release")
            if Path(relative).name != f"{service_date}.json":
                raise ValueError("departures-v2 partition date/path mismatch")
            if service_date in by_date:
                raise ValueError(f"duplicate departures-v2 partition: {service_date}")
            by_date[service_date] = partition_root / relative
        selection_semantics: str | None = None
        if schema_version == 3:
            selection_semantics = manifest.get("selectionSemantics")
            if selection_semantics != "legacy-active-service-union":
                raise ValueError("unsupported departures-v3 selection semantics")
            effective_date = manifest.get("effectiveDate")
            selected_dates = manifest.get("selectedServiceDates")
            if not isinstance(effective_date, str) or not effective_date:
                raise ValueError("departures-v3 effectiveDate is missing")
            try:
                effective = datetime.strptime(effective_date, "%Y-%m-%d").date()
            except ValueError as error:
                raise ValueError("invalid departures-v3 effectiveDate") from error
            if not isinstance(selected_dates, list) or not selected_dates:
                raise ValueError("departures-v3 selectedServiceDates are missing")
            required_dates = tuple(str(value) for value in selected_dates)
            if len(set(required_dates)) != len(required_dates):
                raise ValueError("duplicate departures-v3 selected service date")
            if any(
                len(value) != 8 or not value.isdigit()
                for value in required_dates
            ):
                raise ValueError("invalid departures-v3 selected service date")
            try:
                for value in required_dates:
                    datetime.strptime(value, "%Y%m%d")
            except ValueError as error:
                raise ValueError("invalid departures-v3 selected service date") from error
            if effective.strftime("%Y%m%d") not in required_dates:
                raise ValueError("effectiveDate is not selected")
        else:
            required_dates = self._required_departure_dates(timezone_name)
        paths: list[Path] = []
        for service_date in required_dates:
            path = by_date.get(service_date)
            if path is None or not path.is_file():
                raise FileNotFoundError(
                    f"missing required departures-v2 partition {self.city_id}/{service_date}"
                )
            paths.append(path)
        return manifest_path, timezone_name, tuple(paths), selection_semantics

    @staticmethod
    def _merge_v2_departures(
        paths: tuple[Path, ...],
        timezone_name: str,
        selection_semantics: str | None = None,
        provider_id: str | None = None,
    ) -> dict[str, object]:
        merged_stops: dict[str, list[dict[str, object]]] = {}
        merged_platforms: dict[str, set[str]] = {}
        generated_at: str | None = None
        for path in paths:
            try:
                payload = json.loads(path.read_text(encoding="utf-8"))
            except (OSError, UnicodeDecodeError, json.JSONDecodeError) as error:
                raise ValueError(f"invalid departures-v2 partition: {path}") from error
            if not isinstance(payload, dict):
                raise ValueError(f"invalid departures-v2 partition: {path}")
            partition_timezone = str(payload.get("timezone") or timezone_name)
            if partition_timezone != timezone_name:
                raise ValueError(f"departures-v2 timezone mismatch: {path}")
            value = payload.get("generatedAt")
            if isinstance(value, str):
                generated_at = max(generated_at or value, value)
            stops = payload.get("stops")
            if not isinstance(stops, dict):
                raise ValueError(f"departures-v2 stops are missing: {path}")
            for stop_id, items in stops.items():
                if not isinstance(stop_id, str) or not isinstance(items, list):
                    raise ValueError(f"invalid departures-v2 stop payload: {path}")
                merged_stops.setdefault(stop_id, []).extend(
                    item for item in items if isinstance(item, dict)
                )
            platforms = payload.get("platforms", {})
            if not isinstance(platforms, dict):
                raise ValueError(f"invalid departures-v2 platforms: {path}")
            for parent_id, child_ids in platforms.items():
                if not isinstance(parent_id, str) or not isinstance(child_ids, list):
                    raise ValueError(f"invalid departures-v2 platform payload: {path}")
                merged_platforms.setdefault(parent_id, set()).update(
                    str(child_id) for child_id in child_ids if child_id
                )

        normalized_stops: dict[str, list[dict[str, object]]] = {}
        for stop_id, items in merged_stops.items():
            unique: dict[object, tuple[str, dict[str, object]]] = {}
            for item in items:
                if selection_semantics == "legacy-active-service-union":
                    identity_fields = ("t", "q", "p")
                    if any(
                        field not in item or item.get(field) in (None, "")
                        for field in identity_fields
                    ):
                        raise ValueError(
                            "legacy-active-service-union departure row identity is incomplete"
                        )
                    identity: object = (
                        provider_id or "",
                        stop_id,
                        str(item["t"]),
                        str(item["q"]),
                        str(item["p"]),
                    )
                else:
                    identity = json.dumps(
                        item,
                        ensure_ascii=False,
                        sort_keys=True,
                        separators=(",", ":"),
                    )
                payload = json.dumps(
                    item,
                    ensure_ascii=False,
                    sort_keys=True,
                    separators=(",", ":"),
                )
                previous = unique.get(identity)
                if previous is not None:
                    if previous[0] != payload:
                        raise ValueError(
                            "conflicting duplicate departure row for "
                            f"stop={stop_id!r}, identity={identity!r}"
                        )
                    continue
                unique[identity] = (payload, item)
            normalized_stops[stop_id] = sorted(
                (value[1] for value in unique.values()),
                key=lambda item: (
                    str(item.get("p", "")),
                    str(item.get("t", "")),
                    str(item.get("r", "")),
                ),
            )
        return {
            "generatedAt": generated_at,
            "timezone": timezone_name,
            "stops": dict(sorted(normalized_stops.items())),
            "platforms": {
                parent_id: sorted(children)
                for parent_id, children in sorted(merged_platforms.items())
            },
        }

    def _load_if_needed(self) -> None:
        stops_path = self._path("stops", f"{self.city_id}.json")
        routes_path = (
            self._path("routes", f"{self.city_id}.json")
            if self.database is None
            else None
        )
        v2_sources = (
            self._v2_departure_sources() if self.database is None else None
        )
        departures_path = (
            self._path("departures", f"{self.city_id}.json")
            if self.database is None and v2_sources is None
            else None
        )
        departure_signature = (
            (
                "v2",
                self._file_signature(v2_sources[0]),
                tuple(self._file_signature(path) for path in v2_sources[2]),
            )
            if v2_sources is not None
            else self._file_signature(departures_path) if departures_path is not None else None
        )
        signature = (
            self._file_signature(stops_path),
            self._file_signature(routes_path) if routes_path is not None else None,
            departure_signature,
        )
        if signature == self.signature:
            return
        if signature[0] is None or (self.database is None and departure_signature is None):
            raise FileNotFoundError("external static package is incomplete")
        log_memory_stage(
            "external-before-load",
            city=self.city_id,
            stops_bytes=signature[0][1],
            routes_bytes=signature[1][1] if signature[1] is not None else 0,
            departures_bytes=signature[2][1] if signature[2] is not None else 0,
            departures_source="sqlite" if self.database is not None else "json",
        )
        stops_payload = json.loads(stops_path.read_text(encoding="utf-8"))
        routes_payload = (
            json.loads(routes_path.read_text(encoding="utf-8"))
            if routes_path is not None and signature[1] is not None
            else {}
        )
        departures_payload = (
            self._merge_v2_departures(
                v2_sources[2],
                v2_sources[1],
                v2_sources[3],
                self.provider_id,
            )
            if v2_sources is not None
            else (
                json.loads(departures_path.read_text(encoding="utf-8"))
                if departures_path is not None
                else {}
            )
        )
        if not isinstance(stops_payload, list) or not isinstance(departures_payload, dict):
            raise ValueError("invalid external static package")
        self.stops = {}
        for item in stops_payload:
            if not isinstance(item, dict) or not item.get("id"):
                continue
            normalized = dict(item)
            normalized["id"] = self._storage_id(str(item["id"]))
            parent_values = item.get("parentStations")
            if isinstance(parent_values, list):
                normalized["parentStations"] = sorted({
                    self._storage_id(str(value)) for value in parent_values if value
                })
            elif item.get("parentStation"):
                normalized["parentStations"] = [self._storage_id(str(item["parentStation"]))]
            else:
                normalized["parentStations"] = []
            normalized["parentStation"] = (
                self._storage_id(str(item["parentStation"]))
                if item.get("parentStation")
                else (normalized["parentStations"][0] if normalized["parentStations"] else "")
            )
            self.stops[normalized["id"]] = normalized
        log_memory_stage(
            "external-after-stops",
            city=self.city_id,
            stop_records=len(self.stops),
            raw_stop_records=len(stops_payload),
        )
        children_by_parent: dict[str, list[str]] = {}
        nearby_cells: dict[tuple[int, int], list[str]] = {}
        for stop_id, stop in self.stops.items():
            if int(stop.get("locationType") or 0) == 0:
                for parent_id in self._parent_ids(stop):
                    children_by_parent.setdefault(parent_id, []).append(stop_id)
            try:
                latitude = float(stop["latitude"])
                longitude = float(stop["longitude"])
            except (KeyError, TypeError, ValueError):
                continue
            if not math.isfinite(latitude) or not math.isfinite(longitude):
                continue
            cell = self._nearby_cell(latitude, longitude)
            nearby_cells.setdefault(cell, []).append(stop_id)
        self.children_by_parent = {
            parent_id: tuple(sorted(child_ids))
            for parent_id, child_ids in children_by_parent.items()
        }
        self.visible_stop_ids = frozenset(
            stop_id
            for stop_id, stop in self.stops.items()
            if int(stop.get("locationType") or 0) != 0
            or not self._has_valid_parent(stop)
        )
        self.nearby_cells = {
            cell: tuple(stop_ids)
            for cell, stop_ids in nearby_cells.items()
        }
        log_memory_stage(
            "external-after-station-indexes",
            city=self.city_id,
            parent_indexes=len(self.children_by_parent),
            child_links=sum(len(child_ids) for child_ids in self.children_by_parent.values()),
            visible_stops=len(self.visible_stop_ids),
            nearby_cells=len(self.nearby_cells),
            nearby_indexed_stops=sum(len(stop_ids) for stop_ids in self.nearby_cells.values()),
        )
        self.routes = (
            {str(key): value for key, value in routes_payload.items() if isinstance(value, dict)}
            if isinstance(routes_payload, dict)
            else {}
        )
        log_memory_stage(
            "external-after-routes",
            city=self.city_id,
            route_records=len(self.routes),
            raw_route_records=len(routes_payload) if isinstance(routes_payload, dict) else 0,
            routes_source="sqlite" if self.database is not None else "json",
            status="not-loaded-by-api" if self.database is not None else "completed",
        )
        log_memory_stage(
            "external-after-trips",
            city=self.city_id,
            trip_records=0,
            status="not-loaded-by-api",
        )
        raw_departures = departures_payload.get("stops", {})
        self.departures = {}
        departure_count = 0
        if isinstance(raw_departures, dict):
            for key, value in raw_departures.items():
                if not isinstance(value, list):
                    continue
                normalized_items = []
                for item in value:
                    if not isinstance(item, dict):
                        continue
                    normalized_item = dict(item)
                    if item.get("s"):
                        normalized_item["s"] = self._storage_id(str(item["s"]))
                    if item.get("parentStation"):
                        normalized_item["parentStation"] = self._storage_id(str(item["parentStation"]))
                    normalized_items.append(normalized_item)
                departure_count += len(normalized_items)
                self.departures[self._storage_id(str(key))] = normalized_items
        log_memory_stage(
            "external-after-departures",
            city=self.city_id,
            departure_stop_keys=len(self.departures),
            departure_records=departure_count,
            raw_departure_stop_keys=len(raw_departures) if isinstance(raw_departures, dict) else 0,
            departures_source="sqlite" if self.database is not None else "json",
        )
        raw_platforms = departures_payload.get("platforms", {})
        self.platforms = {}
        platform_link_count = 0
        if isinstance(raw_platforms, dict):
            for key, value in raw_platforms.items():
                if not isinstance(value, list):
                    continue
                parent_id = self._storage_id(str(key))
                child_ids = self.platforms.setdefault(parent_id, [])
                for child in value:
                    if child:
                        child_id = self._storage_id(str(child))
                        if child_id not in child_ids:
                            child_ids.append(child_id)
                            platform_link_count += 1
        log_memory_stage(
            "external-after-hierarchy-indexes",
            city=self.city_id,
            parent_indexes=len(self.platforms),
            platform_links=platform_link_count,
        )
        self.signature = signature

    def _ensure_loaded(self) -> None:
        with self.lock:
            self._load_if_needed()

    def _storage_id(self, value: str) -> str:
        value = str(value or "").strip()
        if not value or value.startswith(self.namespace):
            return value
        return f"{self.namespace}{value}"

    def _public_id(self, value: str) -> str:
        value = str(value or "")
        return value[len(self.namespace):] if value.startswith(self.namespace) else value

    def _parent_id(self, stop: dict[str, object]) -> str:
        return self._storage_id(str(stop.get("parentStation") or ""))

    def _parent_ids(self, stop: dict[str, object]) -> tuple[str, ...]:
        values = stop.get("parentStations")
        if isinstance(values, list):
            return tuple(sorted({self._storage_id(str(value)) for value in values if value}))
        parent_id = self._parent_id(stop)
        return (parent_id,) if parent_id else ()

    def _nearby_cell(self, latitude: float, longitude: float) -> tuple[int, int]:
        cell_size = self.NEARBY_GRID_CELL_DEGREES
        return math.floor(latitude / cell_size), math.floor(longitude / cell_size)

    def _has_valid_parent(self, stop: dict[str, object]) -> bool:
        return any(
            (parent := self.stops.get(parent_id))
            and int(parent.get("locationType") or 0) == 1
            for parent_id in self._parent_ids(stop)
        )

    def _visible_stops(self) -> list[dict[str, object]]:
        return [self.stops[stop_id] for stop_id in self.visible_stop_ids]

    def _station_payload(self, stop: dict[str, object], include_children: bool = False) -> dict[str, object]:
        stop_id = str(stop["id"])
        payload: dict[str, object] = {
            "id": self._public_id(stop_id),
            "name": stop.get("name", ""),
            "latitude": stop.get("latitude"),
            "longitude": stop.get("longitude"),
            "locationType": int(stop.get("locationType") or 0),
            "parentStation": self._public_id(self._parent_id(stop)) or None,
            "parentStations": [self._public_id(value) for value in self._parent_ids(stop)],
            "platform": stop.get("platform"),
            "floor": stop.get("floor"),
        }
        children = [
            self.stops[child_id]
            for child_id in self.children_by_parent.get(stop_id, ())
            if child_id in self.stops
        ]
        payload["childPlatformCount"] = len(children)
        if include_children:
            payload["platforms"] = [
                self._station_payload(child)
                for child in sorted(children, key=lambda item: str(item.get("id")))
            ]
        return payload

    def nearby(self, latitude: float, longitude: float, radius_meters: float, limit: int) -> list[dict[str, object]]:
        self._ensure_loaded()
        radius_meters = max(float(radius_meters), 0.0)
        cell_size = self.NEARBY_GRID_CELL_DEGREES
        latitude_delta = radius_meters / 111_000.0
        longitude_scale = max(math.cos(math.radians(latitude)), 0.01)
        longitude_delta = radius_meters / (111_000.0 * longitude_scale)
        min_cell = self._nearby_cell(latitude - latitude_delta, longitude - longitude_delta)
        max_cell = self._nearby_cell(latitude + latitude_delta, longitude + longitude_delta)
        candidate_ids = {
            stop_id
            for latitude_cell in range(min_cell[0], max_cell[0] + 1)
            for longitude_cell in range(min_cell[1], max_cell[1] + 1)
            for stop_id in self.nearby_cells.get((latitude_cell, longitude_cell), ())
        }
        matches = []
        for stop_id in candidate_ids:
            if stop_id not in self.visible_stop_ids:
                continue
            stop = self.stops[stop_id]
            try:
                stop_latitude = float(stop["latitude"])
                stop_longitude = float(stop["longitude"])
            except (KeyError, TypeError, ValueError):
                continue
            lat1, lon1, lat2, lon2 = map(math.radians, (latitude, longitude, stop_latitude, stop_longitude))
            distance = 2 * 6371000 * math.asin(math.sqrt(
                math.sin((lat2 - lat1) / 2) ** 2
                + math.cos(lat1) * math.cos(lat2) * math.sin((lon2 - lon1) / 2) ** 2
            ))
            if distance <= radius_meters:
                item = self._station_payload(stop)
                item["distanceMeters"] = round(distance, 1)
                matches.append(item)
        matches.sort(key=lambda item: (float(item["distanceMeters"]), str(item["id"])))
        return matches[:limit]

    def search(self, query: str, limit: int) -> list[dict[str, object]]:
        self._ensure_loaded()
        normalized_query = " ".join(query.casefold().split())
        matches = [
            self._station_payload(stop)
            for stop in self._visible_stops()
            if normalized_query in " ".join(str(stop.get("name", "")).casefold().split())
        ]
        return sorted(matches, key=lambda item: (str(item.get("name", "")).casefold(), str(item["id"])))[:limit]

    def station(self, stop_id: str) -> dict[str, object] | None:
        self._ensure_loaded()
        stop = self.stops.get(self._storage_id(stop_id))
        return self._station_payload(stop, include_children=True) if stop else None

    @staticmethod
    def _departure_seconds(value: object) -> int:
        try:
            hour, minute, second = (int(part) for part in str(value).split(":"))
            return hour * 3600 + minute * 60 + second
        except (TypeError, ValueError):
            return 2**31 - 1

    @staticmethod
    def _item_service_date(item: dict[str, object], fallback: date) -> date:
        value = str(item.get("serviceDate") or "").strip()
        if value:
            for format_string in ("%Y-%m-%d", "%Y%m%d"):
                try:
                    return datetime.strptime(value, format_string).date()
                except ValueError:
                    continue
        return fallback

    def _departure_datetime(
        self,
        item: dict[str, object],
        fallback_service_date: date,
    ) -> datetime | None:
        parts = str(item.get("p") or "").split(":")
        if len(parts) != 3:
            return None
        try:
            hour, minute, second = (int(part) for part in parts)
        except ValueError:
            return None
        if hour < 0 or minute not in range(60) or second not in range(60):
            return None
        service_date = self._item_service_date(item, fallback_service_date)
        service_start = datetime(
            service_date.year,
            service_date.month,
            service_date.day,
            tzinfo=self.timezone,
        )
        return service_start + timedelta(hours=hour, minutes=minute, seconds=second)

    def _now(self) -> datetime:
        value = self.now_provider()
        if value.tzinfo is None:
            value = value.replace(tzinfo=self.timezone)
        return value.astimezone(self.timezone)

    def _raw_departures(self, stop_id: str) -> list[dict[str, object]]:
        requested = self._storage_id(stop_id)
        stop = self.stops.get(requested)
        if stop is None:
            return []
        items = list(self.departures.get(requested, []))
        if int(stop.get("locationType") or 0) == 1 and not items:
            child_ids = list(self.platforms.get(requested, []))
            child_ids.extend(
                child_id
                for child_id in self.children_by_parent.get(requested, ())
                if child_id not in child_ids
            )
            for child_id in child_ids:
                for item in self.departures.get(child_id, []):
                    if isinstance(item, dict) and not item.get("s"):
                        item = dict(item)
                        item["s"] = child_id
                    items.append(item)
        return items

    def departures_for(
        self,
        stop_id: str,
        limit: int,
        from_datetime: datetime | None = None,
    ) -> list[dict[str, object]]:
        self._ensure_loaded()
        if self.database is not None:
            return self.database.external_departures_for(
                self.city_id,
                stop_id,
                limit,
                from_datetime,
                self.timezone_name,
                now_provider=self._now,
            )
        requested = self._storage_id(stop_id)
        stop = self.stops.get(requested)
        if stop is None:
            return []
        if from_datetime is not None and from_datetime.tzinfo is None:
            from_datetime = from_datetime.replace(tzinfo=self.timezone)
        lower_bound = (
            from_datetime.astimezone(self.timezone)
            if from_datetime is not None
            else self._now()
        )
        result: list[tuple[datetime, dict[str, object]]] = []
        for item in self._raw_departures(requested):
            if not isinstance(item, dict):
                continue
            service_dates = [lower_bound.date()]
            if not item.get("serviceDate"):
                service_dates.append(lower_bound.date() + timedelta(days=1))
            for service_date in service_dates:
                absolute_departure = self._departure_datetime(item, service_date)
                if absolute_departure is None or absolute_departure < lower_bound:
                    continue
                route_id = str(item.get("r") or "")
                route = self.routes.get(route_id, {})
                actual_stop_id = str(item.get("s") or requested)
                actual_stop = self.stops.get(actual_stop_id, stop)
                route_type = str(item.get("routeType") or route.get("type") or "")
                mode = GTFS_ROUTE_TYPE_TO_MODE.get(route_type)
                result.append((absolute_departure, {
                    "tripID": self._public_id(str(item.get("t") or "")),
                    "routeID": self._public_id(route_id),
                    "line": route.get("short_name") or route.get("shortName") or self._public_id(route_id),
                    "destination": item.get("h") or None,
                    "directionID": item.get("d") or None,
                    "scheduledTime": item.get("p") or None,
                    "scheduledDeparture": item.get("p") or None,
                    "operatorID": item.get("agencyID") or route.get("agency") or None,
                    "operator": item.get("operator") or route.get("agencyName") or None,
                    "stopID": self._public_id(actual_stop_id),
                    "parentStation": self._public_id(str(item.get("parentStation") or actual_stop.get("parentStation") or "")) or None,
                    "platform": item.get("platform") or actual_stop.get("platform") or None,
                    "floor": item.get("floor") or actual_stop.get("floor") or None,
                    "transportMode": mode or "unknown",
                    "routeType": int(route_type) if route_type.isdigit() else None,
                    "isRealtime": False,
                    "source": "scheduled-static",
                }))
        result.sort(key=lambda entry: (
            entry[0],
            str(entry[1].get("tripID") or ""),
            str(entry[1].get("routeID") or ""),
            str(entry[1].get("stopID") or ""),
        ))
        return [item for _, item in result[:limit]]


class Database:
    @staticmethod
    def _direction_key(route_id: str, direction_id: str | None, destination_stop_id: str | None, destination: str) -> str:
        direction = (direction_id or "").strip()
        terminal = (destination_stop_id or "").strip()
        if terminal:
            return f"{route_id}|direction:{direction}|destination-stop:{terminal}"
        normalized = "".join(
            character for character in unicodedata.normalize("NFKD", destination).casefold()
            if not unicodedata.combining(character)
        )
        return f"{route_id}|direction:{direction}|destination:{' '.join(normalized.split())}"

    def __init__(self, path: str, ttl: float = 2.0) -> None:
        self.path, self.ttl, self.connection, self.identity, self.checked_at = path, ttl, None, None, 0.0
        self.lock = threading.Lock()

    def _connection(self) -> sqlite3.Connection:
        now = time.monotonic()
        stat_result = os.stat(self.path)
        identity = (
            stat_result.st_dev,
            stat_result.st_ino,
            stat_result.st_size,
            stat_result.st_mtime_ns,
            stat_result.st_ctime_ns,
        )
        if self.connection is None or identity != self.identity:
            if self.connection is not None:
                self.connection.close()
            self.connection = sqlite3.connect(f"file:{self.path}?mode=ro", uri=True, check_same_thread=False)
            self.connection.execute("PRAGMA query_only=ON")
            self.identity = identity
            log_memory_stage("after-db-open", database=self.path)
        self.checked_at = now
        return self.connection

    def _read_only_connection(self) -> sqlite3.Connection:
        connection = sqlite3.connect(
            f"file:{self.path}?mode=ro",
            uri=True,
            check_same_thread=False,
        )
        connection.execute("PRAGMA query_only=ON")
        return connection

    def _service_operator_projection(
        self, service_date_sql: str, agency_id: str, agency_name: str,
    ) -> tuple[str, str, str]:
        if not self._table_columns("trip_operator_assignments"):
            return "", agency_id, agency_name
        joins = f"""
            LEFT JOIN trip_operator_assignments AS trip_operator
              ON trip_operator.trip_id=t.trip_id
             AND {service_date_sql} BETWEEN trip_operator.from_date AND trip_operator.through_date
            LEFT JOIN schedule_operators AS scheduled_operator
              ON scheduled_operator.operator_key=trip_operator.operator_key
        """
        return (
            joins,
            f"COALESCE(scheduled_operator.agency_id,{agency_id})",
            f"COALESCE(scheduled_operator.agency_name,{agency_name})",
        )

    def _table_columns(self, table: str) -> set[str]:
        return {
            str(row[1])
            for row in self._connection().execute(f"PRAGMA table_info({table})")
        }

    def meta(self) -> dict[str, str]:
        with self.lock:
            cursor = self._connection().execute("SELECT key, value FROM metadata")
            try:
                metadata = dict(cursor.fetchall())
            finally:
                cursor.close()
            log_memory_stage("after-metadata-load", metadata_entries=len(metadata))
            return metadata

    def close(self) -> None:
        with self.lock:
            if self.connection is not None:
                self.connection.close()
                self.connection = None

    def city_has_stop(self, city_id: str, stop_id: str) -> bool:
        with self.lock:
            cursor = self._connection().execute(
                "SELECT 1 FROM city_stops WHERE city_id=? AND stop_id=?",
                (city_id, stop_id)
            )
            try:
                return cursor.fetchone() is not None
            finally:
                cursor.close()

    def provider_trip_registry(
        self,
        provider_id: str,
    ) -> tuple[set[str], dict[str, str]]:
        """Return internal trip ownership for realtime validation only."""
        with self.lock:
            try:
                rows = self._connection().execute(
                    """
                    SELECT owned.key_1, trips.route_id
                    FROM provider_entities AS owned
                    JOIN trips ON trips.trip_id = owned.key_1
                    WHERE owned.entity_type='trips' AND owned.provider_id=?
                    """,
                    (provider_id,),
                ).fetchall()
            except sqlite3.OperationalError:
                return set(), {}
        return {str(row[0]) for row in rows}, {
            str(row[0]): str(row[1]) for row in rows if row[1]
        }

    def provider_realtime_registry(
        self,
        provider_id: str,
    ) -> tuple[set[str], set[str], dict[str, str]]:
        """Return internal trip/route ownership without exposing it publicly."""
        trips, routes, route_by_trip, _headsigns = self.provider_realtime_metadata(provider_id)
        return trips, routes, route_by_trip

    def provider_realtime_metadata(
        self,
        provider_id: str,
    ) -> tuple[set[str], set[str], dict[str, str], dict[str, str]]:
        """Return owned trips/routes and static trip display metadata."""
        with self.lock:
            try:
                rows = self._connection().execute(
                    """
                    SELECT owned.key_1, trips.route_id, trips.headsign
                    FROM provider_entities AS owned
                    JOIN trips ON trips.trip_id = owned.key_1
                    WHERE owned.entity_type='trips' AND owned.provider_id=?
                    """,
                    (provider_id,),
                ).fetchall()
                route_rows = self._connection().execute(
                    """
                    SELECT key_1 FROM provider_entities
                    WHERE entity_type='routes' AND provider_id=?
                    """,
                    (provider_id,),
                ).fetchall()
            except sqlite3.OperationalError:
                return set(), set(), {}, {}
        trips = {str(row[0]) for row in rows}
        route_by_trip = {str(row[0]): str(row[1]) for row in rows if row[1]}
        headsign_by_trip = {
            str(row[0]): str(row[2] or "")
            for row in rows
            if row[0] is not None
        }
        routes = {str(row[0]) for row in route_rows}
        return trips, routes, route_by_trip, headsign_by_trip

    def provider_route_type_registry(self, provider_id: str) -> dict[str, str]:
        """Return internal route identities and their static GTFS route types."""
        with self.lock:
            try:
                rows = self._connection().execute(
                    """
                    SELECT owned.key_1, routes.route_type
                    FROM provider_entities AS owned
                    JOIN routes ON routes.route_id = owned.key_1
                    WHERE owned.entity_type='routes' AND owned.provider_id=?
                    """,
                    (provider_id,),
                ).fetchall()
            except sqlite3.OperationalError:
                return {}
        return {
            str(route_id): str(route_type)
            for route_id, route_type in rows
            if route_id is not None and route_type is not None
        }

    def provider_route_metadata(self, provider_id: str) -> dict[str, tuple[str, str]]:
        """Return provider-owned route labels and GTFS route types."""
        with self.lock:
            try:
                rows = self._connection().execute(
                    """
                    SELECT owned.key_1, routes.short_name, routes.route_type
                    FROM provider_entities AS owned
                    JOIN routes ON routes.route_id = owned.key_1
                    WHERE owned.entity_type='routes' AND owned.provider_id=?
                    """,
                    (provider_id,),
                ).fetchall()
            except sqlite3.OperationalError:
                return {}
        return {
            str(route_id): (str(short_name or ""), str(route_type or ""))
            for route_id, short_name, route_type in rows
            if route_id is not None
        }

    def city_stop_registry(self, city_id: str) -> set[str]:
        with self.lock:
            try:
                rows = self._connection().execute(
                    "SELECT stop_id FROM city_stops WHERE city_id=?",
                    (city_id,),
                ).fetchall()
            except sqlite3.OperationalError:
                return set()
        return {str(row[0]) for row in rows if row[0] is not None}

    def _legacy_unscoped_germany_context(self, city_id: str) -> dict[str, object] | None:
        """Return a stop-membership-only context for legacy German imports."""
        with self.lock:
            if not self._table_columns("provider_city_stops"):
                return None
            provider_ids = {
                str(row[0])
                for row in self._connection().execute(
                    "SELECT DISTINCT provider_id FROM provider_city_stops WHERE city_id=?",
                    (city_id,),
                ).fetchall()
                if row[0]
            }
        if "germany" not in provider_ids:
            return None
        return {
            "provider_id": "germany",
            "stop_prefix": "",
            "identifier_prefix": "",
            "namespaced": False,
            "ownership_mode": "city-stop-membership",
            "timezone": DEFAULT_TIMEZONE,
        }

    def legacy_city_departures(
        self,
        city_id: str,
        now: datetime | None = None,
    ) -> dict[str, object] | None:
        """Build the legacy all-city departures JSON from the active SQLite."""
        resolved_city = self.resolve_city(city_id)
        stored_stop_ids = self.city_stop_registry(resolved_city)
        if not stored_stop_ids:
            return None

        with self.lock:
            connection = self._connection()
            provider_mode_columns = self._table_columns("provider_city_modes")
            provider_stop_columns = self._table_columns("provider_city_stops")
            provider_entity_columns = self._table_columns("provider_entities")
            if provider_mode_columns:
                provider_modes = connection.execute(
                    """
                    SELECT provider_id, stop_id_prefix, identifier_prefix, timezone
                    FROM provider_city_modes
                    WHERE city_id=?
                    ORDER BY provider_id
                    """,
                    (resolved_city,),
                ).fetchall()
            else:
                provider_modes = []
            timezones = {str(row[3] or "") for row in provider_modes if str(row[3] or "")}
            raw_stop_columns = self._table_columns("raw_stops")
            route_columns = self._table_columns("routes")
            has_agencies = bool(self._table_columns("agencies"))
            canonical_expression = (
                "COALESCE(rs.canonical_stop_id, rs.stop_id)"
                if "canonical_stop_id" in raw_stop_columns
                else "rs.stop_id"
            )
            raw_canonical_expression = (
                "COALESCE(raw.canonical_stop_id, raw.stop_id)"
                if "canonical_stop_id" in raw_stop_columns
                else "raw.stop_id"
            )
            platform_expression = (
                "COALESCE(NULLIF(rs.platform_display,''),NULLIF(rs.platform_code,''))"
                if "platform_display" in raw_stop_columns
                else "rs.platform_code"
            )
            floor_expression = "rs.floor_display" if "floor_display" in raw_stop_columns else "''"
            parent_expression = "rs.parent_station" if "parent_station" in raw_stop_columns else "''"
            child_parent_expression = (
                "child.parent_station" if "parent_station" in raw_stop_columns else "''"
            )
            stop_desc_expression = "rs.stop_desc" if "stop_desc" in raw_stop_columns else "''"
            agency_id_expression = "r.agency_id" if "agency_id" in route_columns else "''"
            agency_join = (
                "LEFT JOIN agencies a ON a.agency_id=r.agency_id"
                if has_agencies and "agency_id" in route_columns
                else ""
            )
            agency_name_expression = "a.agency_name" if agency_join else "''"
            route_type_expression = "r.route_type" if "route_type" in route_columns else "''"

        legacy_germany = self._legacy_unscoped_germany_context(resolved_city)
        if not provider_modes:
            if legacy_germany is None:
                raise RuntimeUnavailable("legacy departures require provider ownership metadata")
            provider_contexts = [legacy_germany]
        else:
            if not provider_stop_columns or not provider_entity_columns:
                raise RuntimeUnavailable("legacy departures require provider ownership metadata")
            provider_contexts = []
        germany_mode_available = any(
            str(row[0]) == "germany" for row in provider_modes
        )
        germany_context_available = any(
            str(context["provider_id"]) == "germany"
            for context in provider_contexts
        )
        if (
            legacy_germany is not None
            and not germany_mode_available
            and not germany_context_available
        ):
            provider_contexts.append(legacy_germany)
            if legacy_germany.get("timezone"):
                timezones.add(str(legacy_germany["timezone"]))
        if len(timezones) > 1:
            raise RuntimeUnavailable("legacy departures have conflicting provider timezones")
        for provider_id, stop_prefix_value, identifier_prefix_value, _timezone in provider_modes:
            stop_prefix = str(stop_prefix_value or "")
            identifier_prefix = str(identifier_prefix_value or "")
            # Namespaced legacy assets keep provider IDs; raw legacy assets do not.
            namespaced = bool(
                stop_prefix
                and any(stop_id.startswith(stop_prefix) for stop_id in stored_stop_ids)
            )
            provider_contexts.append({
                "provider_id": str(provider_id),
                "stop_prefix": stop_prefix,
                "identifier_prefix": identifier_prefix or stop_prefix,
                "namespaced": namespaced,
                "ownership_mode": "provider-entities",
            })

        _, city_timezone, _, _ = self.city_departure_mode(resolved_city)
        timezone_name = next(iter(timezones), city_timezone)
        try:
            timezone = ZoneInfo(timezone_name)
        except (TypeError, ValueError, KeyError):
            raise RuntimeUnavailable("legacy departures have an invalid city timezone") from None
        local_now = now or datetime.now(timezone)
        if local_now.tzinfo is None:
            local_now = local_now.replace(tzinfo=timezone)
        local_today = local_now.astimezone(timezone).date()
        service_dates = tuple(
            (local_today + timedelta(days=offset)).strftime("%Y%m%d")
            for offset in (-1, 0, 1)
        )

        connection = self._read_only_connection()
        try:
            provider_departures = []
            for provider in provider_contexts:
                provider_id = str(provider["provider_id"])
                if provider["ownership_mode"] == "provider-entities":
                    stop_prefix = "COALESCE(provider_mode.stop_id_prefix,'')"
                    normalized_city_stop = (
                        f"CASE WHEN {stop_prefix}<>'' AND "
                        f"substr(city_stop.stop_id,1,length({stop_prefix}))={stop_prefix} "
                        f"THEN city_stop.stop_id ELSE {stop_prefix} || city_stop.stop_id END"
                    )
                    raw_stop_owner_join = "CROSS JOIN provider_entities AS stop_owner"
                    raw_stop_owner_predicate = """
                        AND stop_owner.entity_type='raw_stops'
                        AND stop_owner.provider_id=city_stop.provider_id
                        AND stop_owner.key_1=raw.stop_id
                    """
                    canonical_owner_select = (
                        f"""
                        UNION
                        SELECT raw.stop_id
                        FROM selected_city_stops AS city_stop
                        CROSS JOIN raw_stops AS raw
                        {raw_stop_owner_join}
                        WHERE raw.canonical_stop_id=city_stop.stop_id
                          {raw_stop_owner_predicate}
                        UNION
                        SELECT raw.stop_id
                        FROM selected_city_stops AS city_stop
                        CROSS JOIN raw_stops AS raw
                        {raw_stop_owner_join}
                        WHERE raw.canonical_stop_id=city_stop.normalized_stop_id
                          {raw_stop_owner_predicate}
                        """
                        if "canonical_stop_id" in raw_stop_columns
                        else ""
                    )
                    owned_stops = f"""
                        WITH selected_city_stops AS MATERIALIZED (
                            SELECT city_stop.provider_id, city_stop.stop_id,
                                   {normalized_city_stop} AS normalized_stop_id
                            FROM provider_city_stops AS city_stop
                            LEFT JOIN provider_city_modes AS provider_mode
                              ON provider_mode.provider_id=city_stop.provider_id
                             AND provider_mode.city_id=city_stop.city_id
                            WHERE city_stop.provider_id=?
                              AND city_stop.city_id=?
                        ),
                        city_owned_stops AS (
                            SELECT raw.stop_id
                            FROM selected_city_stops AS city_stop
                            CROSS JOIN raw_stops AS raw
                            {raw_stop_owner_join}
                            WHERE raw.stop_id=city_stop.stop_id
                              {raw_stop_owner_predicate}
                            UNION
                            SELECT raw.stop_id
                            FROM selected_city_stops AS city_stop
                            CROSS JOIN raw_stops AS raw
                            {raw_stop_owner_join}
                            WHERE raw.stop_id=city_stop.normalized_stop_id
                              {raw_stop_owner_predicate}
                            {canonical_owner_select}
                        )
                    """
                    trip_join = """
                        CROSS JOIN trips AS t
                        CROSS JOIN provider_entities AS trip_owner
                        JOIN raw_stops AS rs ON rs.stop_id=s.raw_stop_id
                    """
                    trip_owner_predicate = """
                        AND t.trip_id=s.trip_id
                        AND trip_owner.entity_type='trips'
                        AND trip_owner.provider_id=?
                        AND trip_owner.key_1=t.trip_id
                    """
                    ownership_parameters = (provider_id, resolved_city, provider_id)
                    platform_parameters = (provider_id, resolved_city)
                else:
                    canonical_owner_select = (
                        """
                        UNION
                        SELECT raw.stop_id
                        FROM provider_city_stops AS city_stop
                        JOIN raw_stops AS raw
                          ON raw.canonical_stop_id=city_stop.stop_id
                        WHERE city_stop.provider_id=? AND city_stop.city_id=?
                        """
                        if "canonical_stop_id" in raw_stop_columns
                        else ""
                    )
                    owned_stops = f"""
                        WITH city_owned_stops AS (
                            SELECT raw.stop_id
                            FROM provider_city_stops AS city_stop
                            JOIN raw_stops AS raw ON raw.stop_id=city_stop.stop_id
                            WHERE city_stop.provider_id=? AND city_stop.city_id=?
                            {canonical_owner_select}
                        )
                    """
                    trip_join = """
                        JOIN raw_stops AS rs ON rs.stop_id=s.raw_stop_id
                        JOIN trips AS t ON t.trip_id=s.trip_id
                    """
                    trip_owner_predicate = ""
                    ownership_parameters = (
                        (provider_id, resolved_city, provider_id, resolved_city)
                        if canonical_owner_select
                        else (provider_id, resolved_city)
                    )
                    platform_parameters = ownership_parameters
                departure_rows = connection.execute(
                    owned_stops
                    + f"""
                    SELECT s.raw_stop_id, {canonical_expression}, {parent_expression},
                           s.departure_time, s.stop_sequence, t.trip_id, t.route_id,
                           COALESCE(NULLIF(r.short_name,''),NULLIF(r.long_name,''),t.route_id),
                           COALESCE(NULLIF(t.headsign,''),NULLIF(destination.stop_name,''),
                                    NULLIF(r.short_name,''),NULLIF(r.long_name,''),t.route_id),
                           t.direction_id, {platform_expression}, {floor_expression},
                           {stop_desc_expression}, {agency_id_expression},
                           {agency_name_expression}, {route_type_expression}
                    FROM city_owned_stops AS owned
                    CROSS JOIN stop_times AS s
                    {trip_join}
                    LEFT JOIN routes AS r ON r.route_id=t.route_id
                    LEFT JOIN raw_stops AS destination ON destination.stop_id=t.terminal_stop_id
                    {agency_join}
                    WHERE s.raw_stop_id=owned.stop_id
                      {trip_owner_predicate}
                      AND EXISTS (
                        SELECT 1 FROM active_services AS active
                        WHERE active.service_id=t.service_id
                          AND active.service_date IN (?, ?, ?)
                    )
                    """,
                    (*ownership_parameters, *service_dates),
                ).fetchall()
                platform_rows = connection.execute(
                    owned_stops
                    + f"""
                    SELECT child.stop_id, {child_parent_expression}
                    FROM city_owned_stops AS owned
                    JOIN raw_stops AS child ON child.stop_id=owned.stop_id
                    """,
                    platform_parameters,
                ).fetchall()
                provider_departures.append((provider, departure_rows, platform_rows))
        finally:
            connection.close()

        public_stop_ids = stored_stop_ids

        def public_stop_id(value: object, provider: dict[str, object]) -> str:
            identifier = str(value or "")
            prefix = str(provider["stop_prefix"])
            if provider["namespaced"]:
                return identifier if not prefix or identifier.startswith(prefix) else prefix + identifier
            return self._public_identifier_multi(identifier, (prefix,))

        def public_identifier(value: object, provider: dict[str, object]) -> str:
            identifier = str(value or "")
            if provider["namespaced"]:
                return identifier
            return self._public_identifier_multi(
                identifier, (str(provider["identifier_prefix"]),)
            )

        departures_by_stop: dict[str, list[dict[str, str]]] = {}
        for provider, departure_rows, _platform_rows in provider_departures:
            for (
                raw_stop_id,
                canonical_stop_id,
                parent_station,
                departure_time,
                stop_sequence,
                trip_id,
                route_id,
                line,
                destination,
                direction_id,
                platform,
                floor,
                stop_desc,
                agency_id,
                operator,
                route_type,
            ) in departure_rows:
                candidates = (canonical_stop_id, parent_station, raw_stop_id)
                published_stop_id = next(
                    (
                        public_stop_id(candidate, provider)
                        for candidate in candidates
                        if public_stop_id(candidate, provider) in public_stop_ids
                    ),
                    None,
                )
                if published_stop_id is None:
                    continue

                published_raw_stop_id = public_stop_id(raw_stop_id, provider)
                public_route_id = public_identifier(route_id, provider)
                public_trip_id = public_identifier(trip_id, provider)
                item = {
                    "t": public_trip_id,
                    "r": public_route_id,
                    "h": str(destination or line or public_route_id),
                    "d": str(direction_id or "0"),
                    "p": str(departure_time or ""),
                    "q": str(stop_sequence or 0),
                }
                if published_raw_stop_id != published_stop_id:
                    item["s"] = published_raw_stop_id
                if platform:
                    item["platform"] = str(platform)
                if floor:
                    item["floor"] = str(floor)
                if parent_station:
                    item["parentStation"] = public_stop_id(parent_station, provider)
                if stop_desc:
                    item["stopDesc"] = str(stop_desc)
                if agency_id:
                    item["agencyID"] = public_identifier(agency_id, provider)
                if operator:
                    item["operator"] = str(operator)
                if route_type:
                    item["routeType"] = str(route_type)
                departures_by_stop.setdefault(published_stop_id, []).append(item)

        for items in departures_by_stop.values():
            unique = {tuple(sorted(item.items())): item for item in items}
            items[:] = sorted(
                unique.values(),
                key=lambda item: (item["p"], item["t"], item["r"]),
            )

        platforms_by_parent: dict[str, set[str]] = {}
        for provider, _departure_rows, platform_rows in provider_departures:
            for child_stop_id, parent_station in platform_rows:
                parent_id = public_stop_id(parent_station, provider)
                child_id = public_stop_id(child_stop_id, provider)
                if parent_id in public_stop_ids and child_id and child_id != parent_id:
                    platforms_by_parent.setdefault(parent_id, set()).add(child_id)

        return {
            "generatedAt": datetime.now(ZoneInfo("UTC")).isoformat().replace("+00:00", "Z"),
            "timezone": timezone_name,
            "stops": {
                stop_id: departures_by_stop[stop_id]
                for stop_id in sorted(departures_by_stop)
            },
            "platforms": {
                parent_id: sorted(child_ids)
                for parent_id, child_ids in sorted(platforms_by_parent.items())
            },
        }

    def city_child_stop_ids(
        self,
        city_id: str,
        stop_ids: set[str],
        namespace: str,
        provider_id: str,
    ) -> set[str]:
        """Expand requested public parent stations to public child platforms."""
        public_ids = self.city_stop_registry(city_id)
        selected = {str(stop_id) for stop_id in stop_ids if str(stop_id) in public_ids}
        if not selected:
            return selected
        parent_ids = tuple(f"{namespace}{stop_id}" for stop_id in selected)
        placeholders = ",".join("?" for _ in parent_ids)
        with self.lock:
            try:
                rows = self._connection().execute(
                    f"""
                    SELECT raw.stop_id
                    FROM raw_stops AS raw
                    JOIN provider_entities AS owned
                      ON owned.entity_type='raw_stops' AND owned.key_1=raw.stop_id
                    WHERE owned.provider_id=?
                      AND raw.parent_station IN ({placeholders})
                    """,
                    (provider_id, *parent_ids),
                ).fetchall()
            except sqlite3.OperationalError:
                return selected
        selected.update(
            str(row[0])[len(namespace):]
            for row in rows
            if row[0] is not None
            and str(row[0]).startswith(namespace)
            and str(row[0])[len(namespace):] in public_ids
        )
        return selected

    def provider_trip_stop_registry(self, provider_id: str, trip_ids: set[str]) -> dict[tuple[str, int], str]:
        if not trip_ids:
            return {}
        placeholders = ",".join("?" for _ in trip_ids)
        with self.lock:
            rows = self._connection().execute(
                f"SELECT stop_times.trip_id, stop_times.stop_sequence, stop_times.raw_stop_id FROM stop_times JOIN provider_entities ON provider_entities.entity_type=\'trips\' AND provider_entities.key_1=stop_times.trip_id WHERE provider_entities.provider_id=? AND stop_times.trip_id IN ({placeholders})",
                (provider_id, *sorted(trip_ids)),
            ).fetchall()
        return {(str(row[0]), int(row[1])): str(row[2]) for row in rows}

    def provider_stop_registry(self, provider_id: str) -> set[str]:
        """Return internal stop identities for realtime ownership checks."""
        with self.lock:
            try:
                rows = self._connection().execute(
                    """
                    SELECT key_1 FROM provider_entities
                    WHERE entity_type='raw_stops' AND provider_id=?
                    """,
                    (provider_id,),
                ).fetchall()
            except sqlite3.OperationalError:
                return set()
        return {str(row[0]) for row in rows}

    def fintraffic_provider_contexts(self, city_id: str) -> tuple[FintrafficProviderContext, ...]:
        """Return Finnish provider ownership used to join one shared RT feed."""
        with self.lock:
            try:
                rows = self._connection().execute(
                    """
                    SELECT provider_id, stop_id_prefix, identifier_prefix
                    FROM provider_city_modes
                    WHERE city_id=? AND provider_id LIKE 'finland-%'
                    ORDER BY provider_id
                    """,
                    (city_id,),
                ).fetchall()
            except sqlite3.OperationalError:
                return ()

        contexts: list[FintrafficProviderContext] = []
        for provider_id, stop_id_prefix, identifier_prefix in rows:
            provider = str(provider_id)
            trips, routes, route_by_trip, headsign_by_trip = self.provider_realtime_metadata(provider)
            contexts.append(
                FintrafficProviderContext(
                    provider_id=provider,
                    identifier_prefix=str(identifier_prefix or ""),
                    stop_id_prefix=str(stop_id_prefix or ""),
                    trips=frozenset(trips),
                    routes=frozenset(routes),
                    route_by_trip=dict(route_by_trip),
                    stops=frozenset(self.provider_stop_registry(provider)),
                    trip_headsign_by_trip=dict(headsign_by_trip),
                )
            )
        return tuple(contexts)

    def external_gtfs_provider_contexts(
        self,
        city_id: str,
        provider_id: str,
    ) -> tuple[GTFSRealtimeProviderContext, ...]:
        """Return one external GTFS source's static ownership for a city."""
        with self.lock:
            try:
                rows = self._connection().execute(
                    """
                    SELECT provider_id, stop_id_prefix, identifier_prefix
                    FROM provider_city_modes
                    WHERE city_id=? AND provider_id=?
                    """,
                    (city_id, provider_id),
                ).fetchall()
            except sqlite3.OperationalError:
                return ()

        contexts: list[GTFSRealtimeProviderContext] = []
        for row_provider_id, stop_id_prefix, identifier_prefix in rows:
            source_id = str(row_provider_id)
            trips, routes, route_by_trip, headsign_by_trip = self.provider_realtime_metadata(source_id)
            contexts.append(
                GTFSRealtimeProviderContext(
                    provider_id=source_id,
                    identifier_prefix=str(identifier_prefix or ""),
                    stop_id_prefix=str(stop_id_prefix or ""),
                    trips=frozenset(trips),
                    routes=frozenset(routes),
                    route_by_trip=dict(route_by_trip),
                    stops=frozenset(self.provider_stop_registry(source_id)),
                    trip_headsign_by_trip=dict(headsign_by_trip),
                )
            )
        return tuple(contexts)

    def city_departure_mode(self, city_id: str) -> tuple[str, str, str, str]:
        with self.lock:
            try:
                cursor = self._connection().execute(
                    "SELECT mode, timezone, stop_id_prefix, identifier_prefix FROM city_departure_modes WHERE city_id=?",
                    (city_id,)
                )
                try:
                    row = cursor.fetchone()
                finally:
                    cursor.close()
                if row is not None:
                    return (str(row[0]), str(row[1]), str(row[2]), str(row[3]))
            except sqlite3.OperationalError:
                pass
            try:
                cursor = self._connection().execute(
                    "SELECT mode, timezone, stop_id_prefix FROM city_departure_modes WHERE city_id=?",
                    (city_id,)
                )
                try:
                    row = cursor.fetchone()
                finally:
                    cursor.close()
            except sqlite3.OperationalError:
                try:
                    cursor = self._connection().execute(
                        "SELECT mode, timezone FROM city_departure_modes WHERE city_id=?",
                        (city_id,)
                    )
                    try:
                        row = cursor.fetchone()
                    finally:
                        cursor.close()
                except sqlite3.OperationalError:
                    return "canonical", DEFAULT_TIMEZONE, "", ""
        if not row:
            return "canonical", DEFAULT_TIMEZONE, "", ""
        stop_id_prefix = str(row[2]) if len(row) > 2 else ""
        return str(row[0]), str(row[1]), stop_id_prefix, ""

    def city_departure_prefixes(self, city_id: str) -> tuple[tuple[str, ...], tuple[str, ...]]:
        """Return all provider prefixes contributing to a city's merged static board."""
        with self.lock:
            try:
                rows = self._connection().execute(
                    """
                    SELECT stop_id_prefix, identifier_prefix
                    FROM provider_city_modes
                    WHERE city_id=?
                    ORDER BY provider_id
                    """,
                    (city_id,),
                ).fetchall()
            except sqlite3.OperationalError:
                rows = []
        if not rows:
            _, _, stop_id_prefix, identifier_prefix = self.city_departure_mode(city_id)
            rows = [(stop_id_prefix, identifier_prefix)]
        stop_prefixes = tuple(dict.fromkeys(str(row[0] or "") for row in rows))
        identifier_prefixes = tuple(dict.fromkeys(str(row[1] or "") for row in rows))
        return stop_prefixes, identifier_prefixes

    def _explicit_provider_stop_ids(self, city_id: str, stop_id: str) -> tuple[str, ...] | None:
        """Resolve a stop through provider ownership when namespace handling is ambiguous."""
        if ":" not in stop_id:
            with self.lock:
                connection = self._connection()
                try:
                    ownership_rows = connection.execute(
                        """
                        SELECT modes.provider_id, modes.stop_id_prefix
                        FROM provider_city_stops AS stops
                        JOIN provider_city_modes AS modes
                          ON modes.provider_id=stops.provider_id
                         AND modes.city_id=stops.city_id
                        WHERE stops.city_id=? AND stops.stop_id=?
                        ORDER BY stops.provider_id
                        """,
                        (city_id, stop_id),
                    ).fetchall()
                except sqlite3.OperationalError:
                    return None
                provider_entities_available = bool(self._table_columns("provider_entities"))
            if not ownership_rows:
                return None

            candidates: list[str] = []
            for provider_id_value, prefix_value in ownership_rows:
                provider_id = str(provider_id_value)
                prefix = str(prefix_value or "")
                internal_stop_id = (
                    stop_id
                    if not prefix or stop_id.startswith(prefix)
                    else f"{prefix}{stop_id}"
                )
                candidates.append(internal_stop_id)
                if not prefix or not provider_entities_available:
                    continue
                with self.lock:
                    provider_owned_stop = connection.execute(
                        """
                        SELECT 1
                        FROM raw_stops AS raw
                        JOIN provider_entities AS owner
                          ON owner.entity_type='raw_stops'
                         AND owner.key_1=raw.stop_id
                         AND owner.provider_id=?
                        WHERE raw.stop_id IN (?, ?)
                           OR raw.canonical_stop_id IN (?, ?)
                        LIMIT 1
                        """,
                        (provider_id, stop_id, internal_stop_id, stop_id, internal_stop_id),
                    ).fetchone()
                if provider_owned_stop is not None:
                    candidates.append(stop_id)
            return tuple(dict.fromkeys(candidates))

        with self.lock:
            try:
                rows = self._connection().execute(
                    """
                    SELECT provider_id, stop_id_prefix
                    FROM provider_city_modes
                    WHERE city_id=?
                    ORDER BY provider_id
                    """,
                    (city_id,),
                ).fetchall()
            except sqlite3.OperationalError:
                rows = []

        provider_modes = tuple(
            (str(row[0]), str(row[1] or ""))
            for row in rows
        )
        if not provider_modes:
            _, _, city_prefix, _ = self.city_departure_mode(city_id)
            provider_modes = (("", city_prefix),) if city_prefix else ()

        if any(stop_id.startswith(prefix) for _, prefix in provider_modes if prefix):
            return (stop_id,)

        ownership_schema_available = True
        with self.lock:
            try:
                ownership_rows = self._connection().execute(
                    """
                    SELECT modes.stop_id_prefix
                    FROM provider_city_stops AS stops
                    JOIN provider_city_modes AS modes
                      ON modes.provider_id=stops.provider_id
                     AND modes.city_id=stops.city_id
                    WHERE stops.city_id=? AND stops.stop_id=?
                    ORDER BY stops.provider_id
                    """,
                    (city_id, stop_id),
                ).fetchall()
            except sqlite3.OperationalError:
                ownership_schema_available = False
                ownership_rows = []

        if ownership_rows:
            return tuple(dict.fromkeys(
                f"{prefix}{stop_id}" if prefix else stop_id
                for (prefix_value,) in ownership_rows
                for prefix in (str(prefix_value or ""),)
            ))
        if ownership_schema_available:
            return ()

        with self.lock:
            try:
                row = self._connection().execute(
                    "SELECT 1 FROM city_stops WHERE city_id=? AND stop_id=? LIMIT 1",
                    (city_id, stop_id),
                ).fetchone()
            except sqlite3.OperationalError:
                row = None

        if row is None:
            return ()
        if not provider_modes:
            return (stop_id,)
        if len(provider_modes) == 1:
            prefix = provider_modes[0][1]
            return (f"{prefix}{stop_id}" if prefix else stop_id,)
        return ()

    @staticmethod
    def _public_identifier_multi(identifier: str | None, prefixes: tuple[str, ...]) -> str:
        value = str(identifier or "")
        for prefix in sorted((prefix for prefix in prefixes if prefix), key=len, reverse=True):
            if value.startswith(prefix):
                return value[len(prefix):]
        return value

    def _public_identifier(self, identifier: str, prefix: str) -> str:
        return self._public_identifier_multi(identifier, (prefix,))

    def _canonical_stop_candidates(self, city_id: str, stop_id: str) -> tuple[str, ...]:
        explicit_ids = self._explicit_provider_stop_ids(city_id, stop_id)
        if explicit_ids is not None:
            if not explicit_ids:
                return ()
            with self.lock:
                raw_stop_columns = self._table_columns("raw_stops")
                if "canonical_stop_id" not in raw_stop_columns:
                    return explicit_ids
                try:
                    rows = self._connection().execute(
                        f"""
                        SELECT DISTINCT canonical_stop_id
                        FROM raw_stops
                        WHERE stop_id IN ({','.join('?' for _ in explicit_ids)})
                          AND canonical_stop_id IS NOT NULL
                          AND canonical_stop_id<>''
                        """,
                        explicit_ids,
                    ).fetchall()
                except sqlite3.OperationalError:
                    return explicit_ids
            return tuple(dict.fromkeys(
                (*explicit_ids, *(str(row[0]) for row in rows))
            ))
        stop_prefixes, _ = self.city_departure_prefixes(city_id)
        return tuple(dict.fromkeys(
            f"{prefix}{stop_id}" if prefix else stop_id
            for prefix in stop_prefixes
        ))

    def _provider_stop_ownership_predicate(
        self,
        raw_stop_alias: str = "rs",
        trip_alias: str = "t",
    ) -> str:
        """Limit shared-catalog stop matches to provider-owned city and trip records."""
        required_tables = ("provider_entities", "provider_city_stops")
        with self.lock:
            table_columns = {
                table: self._table_columns(table)
                for table in (*required_tables, "provider_city_modes", "raw_stops")
            }
        if not all(table_columns[table] for table in required_tables):
            return ""

        canonical_stop = (
            f"{raw_stop_alias}.canonical_stop_id"
            if "canonical_stop_id" in table_columns["raw_stops"]
            else f"{raw_stop_alias}.stop_id"
        )
        provider_mode_columns = table_columns["provider_city_modes"]
        provider_mode_join = (
            "LEFT JOIN provider_city_modes AS provider_mode "
            "ON provider_mode.provider_id=stop_owner.provider_id "
            "AND provider_mode.city_id=requested_city.city_id"
            if "stop_id_prefix" in provider_mode_columns
            else ""
        )
        raw_stop = f"{raw_stop_alias}.stop_id"
        city_stop_ids = [raw_stop, canonical_stop]
        if provider_mode_join:
            prefix = "COALESCE(provider_mode.stop_id_prefix,'')"
            for target in (raw_stop, canonical_stop):
                unprefixed = f"substr({target},length({prefix})+1)"
                # Invert the existing prefix rule so the city stop ID remains indexable.
                city_stop_ids.append(
                    f"CASE WHEN {prefix}<>'' AND substr({target},1,length({prefix}))={prefix} "
                    f"AND substr({unprefixed},1,length({prefix}))<>{prefix} THEN {unprefixed} END"
                )
        stop_id_candidates = ", ".join(city_stop_ids)
        return f"""
            EXISTS (
                SELECT 1
                FROM (SELECT ? AS city_id) AS requested_city
                CROSS JOIN provider_entities AS stop_owner
                JOIN provider_entities AS trip_owner
                  ON trip_owner.provider_id=stop_owner.provider_id
                 AND trip_owner.entity_type='trips'
                 AND trip_owner.key_1={trip_alias}.trip_id
                {provider_mode_join}
                WHERE stop_owner.entity_type='raw_stops'
                  AND stop_owner.key_1={raw_stop}
                  AND EXISTS (
                      SELECT 1 FROM provider_city_stops AS city_stop
                      WHERE city_stop.provider_id=stop_owner.provider_id
                        AND city_stop.city_id=requested_city.city_id
                        AND city_stop.stop_id IN ({stop_id_candidates})
                  )
            )
        """

    def resolve_city(self, city_id: str) -> str:
        with self.lock:
            cursor = self._connection().execute(
                "SELECT canonical_city_id FROM city_aliases WHERE alias_city_id=?",
                (city_id,)
            )
            try:
                row = cursor.fetchone()
            finally:
                cursor.close()
            return str(row[0]) if row else city_id

    def _query_stop_ids(self, city_id: str, stop_id: str) -> tuple[str, ...]:
        mode, _, stop_id_prefix, _ = self.city_departure_mode(city_id)
        if mode != "exact-stop-with-parent-fallback":
            explicit_ids = self._explicit_provider_stop_ids(city_id, stop_id)
            if explicit_ids is not None:
                return explicit_ids
            return (f"{stop_id_prefix}{stop_id}",)
        explicit_ids = self._explicit_provider_stop_ids(city_id, stop_id)
        if explicit_ids is not None:
            internal_stop_id = explicit_ids[0] if explicit_ids else ""
        elif stop_id_prefix:
            internal_stop_id = f"{stop_id_prefix}{stop_id}"
        else:
            internal_stop_id = stop_id
        if not internal_stop_id:
            return ()
        with self.lock:
            cursor = self._connection().execute(
                "SELECT 1 FROM stop_times WHERE raw_stop_id=? LIMIT 1", (internal_stop_id,)
            )
            try:
                if cursor.fetchone() is not None:
                    return (internal_stop_id,)
            finally:
                cursor.close()
            cursor = self._connection().execute(
                "SELECT parent_station FROM raw_stops WHERE stop_id=?", (internal_stop_id,)
            )
            try:
                row = cursor.fetchone()
            finally:
                cursor.close()
            station_id = str(row[0]) if row and row[0] else internal_stop_id
            if station_id != internal_stop_id:
                cursor = self._connection().execute(
                    "SELECT 1 FROM stop_times WHERE raw_stop_id=? LIMIT 1", (station_id,)
                )
                try:
                    if cursor.fetchone() is not None:
                        return (station_id,)
                finally:
                    cursor.close()
            cursor = self._connection().execute(
                """
                SELECT child.stop_id
                FROM raw_stops AS child
                WHERE child.parent_station=?
                  AND child.location_type=0
                  AND EXISTS (
                      SELECT 1 FROM stop_times
                      WHERE stop_times.raw_stop_id=child.stop_id
                  )
                ORDER BY child.stop_id
                """,
                (station_id,),
            )
            try:
                children = tuple(str(child[0]) for child in cursor.fetchall())
            finally:
                cursor.close()
        return children or (station_id,)

    def lines(self, city_id: str, stop_id: str) -> list[dict[str, str | None]]:
        mode, _, stop_id_prefix, identifier_prefix = self.city_departure_mode(city_id)
        stop_prefixes, identifier_prefixes = self.city_departure_prefixes(city_id)
        explicit_ids = self._explicit_provider_stop_ids(city_id, stop_id)
        if explicit_ids == ():
            return []
        query_stop_ids = self._query_stop_ids(city_id, stop_id)
        if mode == "exact-stop-with-parent-fallback":
            stop_predicate = f"s.raw_stop_id IN ({','.join('?' for _ in query_stop_ids)})"
            stop_parameters = query_stop_ids
        else:
            canonical_ids = self._canonical_stop_candidates(city_id, stop_id)
            stop_predicate = f"rs.canonical_stop_id IN ({','.join('?' for _ in canonical_ids)})"
            stop_parameters = canonical_ids
        ownership_predicate = self._provider_stop_ownership_predicate("rs", "t")
        ownership_parameters = (city_id,) if ownership_predicate else ()
        ownership_clause = f"AND {ownership_predicate}" if ownership_predicate else ""
        with self.lock:
            cursor = self._connection().execute(
                f"""
                SELECT DISTINCT t.route_id,
                       COALESCE(NULLIF(r.short_name,''),NULLIF(r.long_name,''),t.route_id),
                       t.direction_id,
                       COALESCE(NULLIF(t.headsign,''),NULLIF(destination_stops.stop_name,''),'Unbekanntes Ziel'),
                       t.terminal_stop_id
                FROM stop_times s
                JOIN raw_stops rs ON rs.stop_id=s.raw_stop_id
                JOIN trips t ON t.trip_id=s.trip_id
                LEFT JOIN routes r ON r.route_id=t.route_id
                LEFT JOIN raw_stops AS destination_stops ON destination_stops.stop_id=t.terminal_stop_id
                WHERE {stop_predicate}
                  {ownership_clause}
                ORDER BY 2,1
                """,
                (*stop_parameters, *ownership_parameters)
            )
            try:
                rows = cursor.fetchall()
            finally:
                cursor.close()
        return [
            {
                "routeID": public_route_id,
                "line": line,
                "directionID": direction or None,
                "direction": destination or None,
                "destination": destination or None,
                "destinationStopID": public_destination_stop_id or None,
                "directionKey": self._direction_key(public_route_id, direction, public_destination_stop_id, destination),
            }
            for route_id, line, direction, destination, destination_stop_id in rows
            for public_route_id in [self._public_identifier_multi(route_id, identifier_prefixes)]
            for public_destination_stop_id in [self._public_identifier_multi(destination_stop_id, stop_prefixes)]
        ]

    def _external_stop_time_ids(self, city_id: str, stop_id: str) -> tuple[str, ...]:
        with self.lock:
            try:
                provider_modes = self._connection().execute(
                    """
                    SELECT mode, stop_id_prefix
                    FROM provider_city_modes
                    WHERE city_id=?
                    ORDER BY provider_id
                    """,
                    (city_id,),
                ).fetchall()
            except sqlite3.OperationalError:
                provider_modes = []

        if len(provider_modes) > 1:
            # A merged city must resolve every namespaced provider independently.
            # An empty provider prefix is ambiguous in the shared legacy database,
            # so it must not fall back to a global raw stop ID.
            scoped_ids: list[str] = []
            with self.lock:
                connection = self._connection()
                raw_stop_columns = self._table_columns("raw_stops")
                parent_expression = "parent_station" if "parent_station" in raw_stop_columns else "''"
                location_type_expression = "location_type" if "location_type" in raw_stop_columns else "0"
                for mode, prefix_value in provider_modes:
                    prefix = str(prefix_value or "")
                    if not prefix:
                        continue
                    internal_stop_id = stop_id if stop_id.startswith(prefix) else f"{prefix}{stop_id}"
                    row = connection.execute(
                        f"SELECT stop_id, {location_type_expression} FROM raw_stops WHERE stop_id=?",
                        (internal_stop_id,),
                    ).fetchone()
                    if row is None or int(row[1] or 0) != 1:
                        scoped_ids.append(internal_stop_id)
                        continue
                    if str(mode) != "exact-stop-with-parent-fallback":
                        scoped_ids.append(internal_stop_id)
                        continue
                    children = connection.execute(
                        f"""
                        SELECT stop_id
                        FROM raw_stops
                        WHERE {parent_expression}=? AND {location_type_expression}=0
                        ORDER BY stop_id
                        """,
                        (internal_stop_id,),
                    ).fetchall()
                    scoped_ids.extend([internal_stop_id, *(str(child[0]) for child in children)])
            return tuple(dict.fromkeys(scoped_ids))

        _, _, stop_id_prefix, _ = self.city_departure_mode(city_id)
        internal_stop_id = (
            stop_id
            if not stop_id_prefix or stop_id.startswith(stop_id_prefix)
            else f"{stop_id_prefix}{stop_id}"
        )
        raw_stop_columns = self._table_columns("raw_stops")
        parent_expression = "parent_station" if "parent_station" in raw_stop_columns else "''"
        location_type_expression = "location_type" if "location_type" in raw_stop_columns else "0"
        with self.lock:
            row = self._connection().execute(
                f"SELECT stop_id, {location_type_expression} FROM raw_stops WHERE stop_id=?",
                (internal_stop_id,),
            ).fetchone()
            if row is None or int(row[1] or 0) != 1:
                return (internal_stop_id,)
            children = self._connection().execute(
                f"""
                SELECT stop_id
                FROM raw_stops
                WHERE {parent_expression}=? AND {location_type_expression}=0
                ORDER BY stop_id
                """,
                (internal_stop_id,),
            ).fetchall()
        return (internal_stop_id, *(str(child[0]) for child in children))

    @staticmethod
    def _external_departure_datetime(
        service_date: object,
        departure_time: object,
        timezone: ZoneInfo,
    ) -> datetime | None:
        try:
            raw_date = str(service_date)
            parsed_date = datetime.strptime(raw_date, "%Y%m%d").date()
            hour, minute, second = (int(part) for part in str(departure_time).split(":"))
        except (TypeError, ValueError):
            return None
        if hour < 0 or minute not in range(60) or second not in range(60):
            return None
        return datetime(
            parsed_date.year,
            parsed_date.month,
            parsed_date.day,
            tzinfo=timezone,
        ) + timedelta(hours=hour, minutes=minute, seconds=second)

    def _trip_belongs_to_city(
        self,
        connection: sqlite3.Connection,
        city_id: str,
        trip_id: str,
    ) -> bool:
        """Check trip and stop ownership for this city when provider metadata exists."""
        ownership_tables = ("provider_entities", "provider_city_stops")
        ownership_available = all(self._table_columns(table) for table in ownership_tables)
        if ownership_available:
            raw_stop_columns = self._table_columns("raw_stops")
            canonical_stop = "rs.canonical_stop_id" if "canonical_stop_id" in raw_stop_columns else "rs.stop_id"
            provider_mode_columns = self._table_columns("provider_city_modes")
            has_provider_mode_prefix = "stop_id_prefix" in provider_mode_columns
            stop_prefix = "COALESCE(provider_mode.stop_id_prefix,'')" if has_provider_mode_prefix else "''"
            provider_mode_join = (
                "LEFT JOIN provider_city_modes AS provider_mode "
                "ON provider_mode.provider_id=city_stop.provider_id "
                "AND provider_mode.city_id=city_stop.city_id"
                if provider_mode_columns
                else ""
            )
            normalized_city_stop_id = (
                f"CASE WHEN {stop_prefix}<>'' AND "
                f"substr(city_stop.stop_id,1,length({stop_prefix}))={stop_prefix} "
                f"THEN city_stop.stop_id ELSE {stop_prefix} || city_stop.stop_id END"
            )
            try:
                row = connection.execute(
                    f"""
                    WITH trip_owner AS MATERIALIZED (
                        SELECT provider_id, key_1
                        FROM provider_entities
                        WHERE entity_type='trips' AND key_1=?
                    )
                    SELECT 1
                    FROM trip_owner
                    CROSS JOIN provider_city_stops AS city_stop
                    CROSS JOIN stop_times AS s
                    CROSS JOIN raw_stops AS rs
                    CROSS JOIN provider_entities AS stop_owner
                    {provider_mode_join}
                    WHERE city_stop.provider_id=trip_owner.provider_id
                      AND city_stop.city_id=?
                      AND s.trip_id=trip_owner.key_1
                      AND rs.stop_id=s.raw_stop_id
                      AND stop_owner.provider_id=trip_owner.provider_id
                      AND stop_owner.entity_type='raw_stops'
                      AND stop_owner.key_1=rs.stop_id
                      AND (
                          city_stop.stop_id=rs.stop_id
                          OR city_stop.stop_id={canonical_stop}
                          OR {normalized_city_stop_id}=rs.stop_id
                          OR {normalized_city_stop_id}={canonical_stop}
                      )
                    LIMIT 1
                    """,
                    (trip_id, city_id),
                ).fetchone()
            except sqlite3.OperationalError:
                return False
            return row is not None

        raw_stop_columns = self._table_columns("raw_stops")
        canonical_join = ""
        if "canonical_stop_id" in raw_stop_columns:
            canonical_join = """
                UNION ALL
                SELECT 1
                FROM city_stops cs
                JOIN raw_stops rs ON rs.canonical_stop_id=cs.stop_id
                JOIN stop_times s ON s.raw_stop_id=rs.stop_id
                WHERE cs.city_id=? AND s.trip_id=?
            """
        try:
            row = connection.execute(
                f"""
                SELECT 1
                FROM city_stops cs
                JOIN stop_times s ON s.raw_stop_id=cs.stop_id
                WHERE cs.city_id=? AND s.trip_id=?
                {canonical_join}
                LIMIT 1
                """,
                (city_id, trip_id, city_id, trip_id) if canonical_join else (city_id, trip_id),
            ).fetchone()
        except sqlite3.OperationalError:
            return False
        return row is not None

    def external_departures_for(
        self,
        city_id: str,
        stop_id: str,
        limit: int,
        from_datetime: datetime | None,
        timezone_name: str,
        now_provider: Callable[[], datetime] | None = None,
    ) -> list[dict[str, object]]:
        timezone = ZoneInfo(timezone_name)
        lower_bound = from_datetime or (now_provider() if now_provider is not None else datetime.now(timezone))
        if lower_bound.tzinfo is None:
            lower_bound = lower_bound.replace(tzinfo=timezone)
        lower_bound = lower_bound.astimezone(timezone)
        stop_ids = self._external_stop_time_ids(city_id, stop_id)
        if not stop_ids:
            return []

        raw_stop_columns = self._table_columns("raw_stops")
        route_columns = self._table_columns("routes")
        stop_time_columns = self._table_columns("stop_times")
        agency_columns = self._table_columns("agencies")
        platform_expression = (
            "COALESCE(NULLIF(rs.platform_display,''),NULLIF(rs.platform_code,''))"
            if "platform_display" in raw_stop_columns
            else "rs.platform_code"
        )
        floor_expression = "rs.floor_display" if "floor_display" in raw_stop_columns else "''"
        parent_expression = "rs.parent_station" if "parent_station" in raw_stop_columns else "''"
        agency_id_expression = "r.agency_id" if "agency_id" in route_columns else "''"
        agency_join = (
            "LEFT JOIN agencies ag ON ag.agency_id=r.agency_id"
            if "agency_name" in agency_columns and "agency_id" in route_columns
            else ""
        )
        agency_name_expression = "ag.agency_name" if agency_join else "''"
        operator_join, agency_id_expression, agency_name_expression = self._service_operator_projection(
            "a.service_date", agency_id_expression, agency_name_expression,
        )
        route_type_expression = "r.route_type" if "route_type" in route_columns else "''"
        departure_seconds_expression = (
            "s.departure_seconds"
            if "departure_seconds" in stop_time_columns
            else ""
            "CAST(substr(s.departure_time, 1, instr(s.departure_time, ':') - 1) AS INTEGER) * 3600 "
            "+ CAST(substr(s.departure_time, instr(s.departure_time, ':') + 1, 2) AS INTEGER) * 60 "
            "+ CAST(substr(s.departure_time, length(s.departure_time) - 1, 2) AS INTEGER)"
        )
        service_day_expression = (
            "julianday(substr(a.service_date,1,4) || '-' || "
            "substr(a.service_date,5,2) || '-' || substr(a.service_date,7,2))"
        )
        absolute_key = f"({service_day_expression} + ({departure_seconds_expression}) / 86400.0)"
        placeholders = ",".join("?" for _ in stop_ids)
        service_from = (lower_bound.date() - timedelta(days=1)).strftime("%Y%m%d")
        service_to = (lower_bound.date() + timedelta(days=1)).strftime("%Y%m%d")
        lower_date = lower_bound.date().isoformat()
        lower_seconds = (
            lower_bound.hour * 3600
            + lower_bound.minute * 60
            + lower_bound.second
            + lower_bound.microsecond / 1_000_000
        )
        requested_limit = max(1, int(limit))
        stop_prefixes, identifier_prefixes = self.city_departure_prefixes(city_id)
        ownership_predicate = self._provider_stop_ownership_predicate("rs", "t")
        ownership_parameters = (city_id,) if ownership_predicate else ()
        ownership_clause = f"AND {ownership_predicate}" if ownership_predicate else ""
        query = f"""
            SELECT a.service_date, s.departure_time, s.stop_sequence, s.raw_stop_id,
                   t.trip_id, t.route_id,
                   COALESCE(NULLIF(r.short_name,''),NULLIF(r.long_name,''),t.route_id),
                   COALESCE(NULLIF(t.headsign,''),NULLIF(destination_stops.stop_name,''),'Unbekanntes Ziel'),
                   t.direction_id, {platform_expression}, {floor_expression},
                   {parent_expression}, {agency_id_expression}, {agency_name_expression},
                   {route_type_expression}
            FROM stop_times s
            JOIN raw_stops rs ON rs.stop_id=s.raw_stop_id
            JOIN trips t ON t.trip_id=s.trip_id
            JOIN active_services a ON a.service_id=t.service_id
            LEFT JOIN routes r ON r.route_id=t.route_id
            {agency_join} {operator_join}
            LEFT JOIN raw_stops AS destination_stops ON destination_stops.stop_id=t.terminal_stop_id
            WHERE s.raw_stop_id IN ({placeholders})
              {ownership_clause}
              AND a.service_date BETWEEN ? AND ?
              AND {absolute_key} >= julianday(?) + ? / 86400.0
            ORDER BY {absolute_key}, t.trip_id, t.route_id, s.raw_stop_id, s.stop_sequence
            LIMIT ?
        """
        parameters = (
            *stop_ids,
            *ownership_parameters,
            service_from,
            service_to,
            lower_date,
            lower_seconds,
            requested_limit,
        )
        with self.lock:
            rows = self._connection().execute(query, parameters).fetchall()

        result: list[tuple[datetime, dict[str, object]]] = []
        for (
            service_date,
            departure_time,
            stop_sequence,
            raw_stop_id,
            trip_id,
            route_id,
            line,
            destination,
            direction,
            platform,
            floor,
            parent_station,
            agency_id,
            operator,
            route_type,
        ) in rows:
            absolute_departure = self._external_departure_datetime(
                service_date,
                departure_time,
                timezone,
            )
            if absolute_departure is None or absolute_departure < lower_bound:
                continue
            public_route_id = self._public_identifier_multi(route_id, identifier_prefixes)
            public_stop_id = self._public_identifier_multi(raw_stop_id, stop_prefixes)
            route_type_value = str(route_type or "")
            mode = GTFS_ROUTE_TYPE_TO_MODE.get(route_type_value)
            result.append((absolute_departure, {
                "tripID": self._public_identifier_multi(trip_id, identifier_prefixes),
                "routeID": public_route_id,
                "line": line or public_route_id,
                "destination": destination or None,
                "directionID": direction or None,
                "scheduledTime": departure_time or None,
                "scheduledDeparture": departure_time or None,
                "serviceDate": datetime.strptime(str(service_date), "%Y%m%d").date().isoformat(),
                "departureDateTime": absolute_departure.isoformat(),
                "stopSequence": stop_sequence,
                "operatorID": self._public_identifier_multi(agency_id, identifier_prefixes) if agency_id else None,
                "operator": operator or None,
                "stopID": public_stop_id,
                "parentStation": self._public_identifier_multi(parent_station, stop_prefixes) if parent_station else None,
                "platform": platform or None,
                "floor": floor or None,
                "transportMode": mode or "unknown",
                "routeType": int(route_type_value) if route_type_value.isdigit() else None,
                "isRealtime": False,
                "source": "scheduled-static",
            }))
        result.sort(key=lambda entry: (
            entry[0],
            str(entry[1].get("tripID") or ""),
            str(entry[1].get("routeID") or ""),
            str(entry[1].get("stopID") or ""),
            int(entry[1].get("stopSequence") or 0),
        ))
        return [item for _, item in result[:requested_limit]]

    def trip_details(self, city_id: str, trip_id: str, static_root: str, service_date: str | None = None) -> dict | None:
        """Read one trip; coordinates come from the existing city stop catalog."""
        if not city_id or any(part in city_id for part in ("/", "\\", "..")):
            raise ValueError("invalid cityID")
        if service_date:
            service_date = date.fromisoformat(service_date).strftime("%Y%m%d")
        stop_prefixes, prefixes = self.city_departure_prefixes(city_id)
        candidates = tuple(dict.fromkeys(
            trip_id if prefix and trip_id.startswith(prefix) else prefix + trip_id
            for prefix in prefixes
        ))
        if not candidates:
            return None
        with self.lock:
            connection = self._connection()
            route_columns = self._table_columns("routes")
            agency_join = "LEFT JOIN agencies ag ON ag.agency_id=r.agency_id" if "agency_id" in route_columns and self._table_columns("agencies") else ""
            agency_id, agency_name = ("r.agency_id", "ag.agency_name") if agency_join else ("NULL", "NULL")
            operator_join = ""
            operator_parameters = ()
            if service_date and self._table_columns("trip_operator_assignments"):
                operator_join, agency_id, agency_name = self._service_operator_projection("?", agency_id, agency_name)
                operator_parameters = (service_date,)
            agency_fields = f"{agency_id},{agency_name}"
            route_type = "r.route_type" if "route_type" in route_columns else "NULL"
            arrival_time = "s.arrival_time" if "arrival_time" in self._table_columns("stop_times") else "NULL"
            row = connection.execute(f"""
                SELECT t.trip_id,t.route_id,COALESCE(NULLIF(r.short_name,''),NULLIF(r.long_name,''),t.route_id),
                       t.headsign,t.direction_id,{agency_fields},{route_type},t.service_id
                FROM trips t LEFT JOIN routes r ON r.route_id=t.route_id {agency_join} {operator_join}
                WHERE t.trip_id IN ({','.join('?' for _ in candidates)}) ORDER BY t.trip_id LIMIT 1
            """, (*operator_parameters, *candidates)).fetchone()
            if row is None:
                return None
            if not self._trip_belongs_to_city(connection, city_id, str(row[0])):
                return None
            if service_date and connection.execute("SELECT 1 FROM active_services WHERE service_id=? AND service_date=?", (row[8], service_date)).fetchone() is None:
                return None
            stops = connection.execute(f"""
                SELECT s.raw_stop_id,s.stop_sequence,{arrival_time},s.departure_time,rs.stop_name
                FROM stop_times s JOIN raw_stops rs ON rs.stop_id=s.raw_stop_id
                WHERE s.trip_id=? ORDER BY s.stop_sequence,s.raw_stop_id
            """, (row[0],)).fetchall()
        try:
            catalog_value = json.loads(
                (Path(static_root) / "stops" / f"{city_id}.json").read_text(encoding="utf-8")
            )
            catalog = catalog_value if isinstance(catalog_value, list) else []
        except (OSError, json.JSONDecodeError, TypeError):
            catalog = []
        coordinates_by_exact_id = {
            str(item.get("id", "")): item
            for item in catalog
            if isinstance(item, dict) and str(item.get("id", ""))
        }
        coordinates_by_public_id: dict[str, list[dict]] = {}
        for item in catalog:
            if not isinstance(item, dict):
                continue
            exact_id = str(item.get("id", ""))
            if not exact_id:
                continue
            public_id = self._public_identifier_multi(exact_id, stop_prefixes)
            coordinates_by_public_id.setdefault(public_id, []).append(item)
        ordered = []
        for stop_id, sequence, arrival, departure, name in stops:
            public_id = self._public_identifier_multi(stop_id, stop_prefixes)
            metadata = coordinates_by_exact_id.get(str(stop_id))
            if metadata is None:
                public_candidates = coordinates_by_public_id.get(public_id, [])
                metadata = public_candidates[0] if len(public_candidates) == 1 else {}
            ordered.append({"id": public_id, "name": name, "stopSequence": sequence,
                            "scheduledArrival": arrival or None, "scheduledDeparture": departure or None,
                            "latitude": metadata.get("latitude"), "longitude": metadata.get("longitude"),
                            "platform": metadata.get("platform"), "floor": metadata.get("floor")})
        mode = GTFS_ROUTE_TYPE_TO_MODE.get(str(row[7]), "unknown")
        return {"tripID": self._public_identifier_multi(row[0], prefixes),
                "routeID": self._public_identifier_multi(row[1], prefixes), "line": row[2],
                "destination": row[3] or (ordered[-1]["name"] if ordered else None), "directionID": row[4],
                "operatorID": self._public_identifier_multi(row[5], prefixes) or None, "operator": row[6],
                "transportMode": mode, "timezone": self.city_departure_mode(city_id)[1],
                "serviceDate": datetime.strptime(service_date, "%Y%m%d").date().isoformat() if service_date else None,
                "stops": ordered, "geometry": None, "source": "scheduled-static", "isRealtime": False}

    def board(
        self,
        city_id: str,
        stop_id: str,
        limit: int,
        from_date: datetime | None = None,
        to_date: datetime | None = None
    ) -> list[dict[str, object]]:
        mode, timezone_name, stop_id_prefix, identifier_prefix = self.city_departure_mode(city_id)
        stop_prefixes, identifier_prefixes = self.city_departure_prefixes(city_id)
        explicit_ids = self._explicit_provider_stop_ids(city_id, stop_id)
        if explicit_ids == ():
            return []
        query_stop_ids = self._query_stop_ids(city_id, stop_id)
        if mode == "exact-stop-with-parent-fallback":
            stop_predicate = f"s.raw_stop_id IN ({','.join('?' for _ in query_stop_ids)})"
            stop_parameters = query_stop_ids
        else:
            canonical_ids = self._canonical_stop_candidates(city_id, stop_id)
            stop_predicate = f"rs.canonical_stop_id IN ({','.join('?' for _ in canonical_ids)})"
            stop_parameters = canonical_ids
        ownership_predicate = self._provider_stop_ownership_predicate("rs", "t")
        ownership_parameters = (city_id,) if ownership_predicate else ()
        ownership_clause = f"AND {ownership_predicate}" if ownership_predicate else ""
        with self.lock:
            time_predicate, time_parameters = board_predicate(
                self._connection(), timezone_name, from_date, to_date
            )
            raw_stop_columns = self._table_columns("raw_stops")
            route_columns = self._table_columns("routes")
            has_agencies = bool(self._table_columns("agencies"))
            platform_expression = (
                "COALESCE(NULLIF(rs.platform_display,''),NULLIF(rs.platform_code,''))"
                if "platform_display" in raw_stop_columns
                else "rs.platform_code"
            )
            floor_expression = "rs.floor_display" if "floor_display" in raw_stop_columns else "''"
            location_type_expression = "rs.location_type" if "location_type" in raw_stop_columns else "0"
            stop_desc_expression = "rs.stop_desc" if "stop_desc" in raw_stop_columns else "''"
            agency_id_expression = "r.agency_id" if "agency_id" in route_columns else "''"
            agency_join = "LEFT JOIN agencies a ON a.agency_id=r.agency_id" if has_agencies and "agency_id" in route_columns else ""
            agency_name_expression = "a.agency_name" if agency_join else "''"
            operator_join, agency_id_expression, agency_name_expression = self._service_operator_projection(
                "matched.service_date", agency_id_expression, agency_name_expression,
            )
            route_type_expression = "r.route_type" if "route_type" in route_columns else "''"
            cursor = self._connection().execute(
                f"""
                WITH matching_departures AS MATERIALIZED (
                    SELECT a.service_date,s.departure_time,s.departure_seconds,s.stop_sequence,
                           s.raw_stop_id,s.trip_id,{BOARD_EPOCH_SQL} AS departure_epoch
                    FROM stop_times s
                    JOIN raw_stops rs ON rs.stop_id=s.raw_stop_id
                    JOIN trips t ON t.trip_id=s.trip_id
                    JOIN active_services a ON a.service_id=t.service_id
                    WHERE {stop_predicate}
                      {ownership_clause}
                      AND {time_predicate}
                    ORDER BY departure_epoch,t.trip_id,s.stop_sequence
                    LIMIT ?
                )
                SELECT matched.service_date,matched.departure_time,matched.departure_seconds,
                       matched.stop_sequence,matched.raw_stop_id,t.trip_id,t.route_id,
                       COALESCE(NULLIF(r.short_name,''),NULLIF(r.long_name,''),t.route_id),
                       COALESCE(NULLIF(t.headsign,''),NULLIF(destination_stops.stop_name,''),'Unbekanntes Ziel'),
                       t.direction_id, t.terminal_stop_id, {platform_expression},
                       {floor_expression}, rs.parent_station, {location_type_expression},
                       {stop_desc_expression}, {agency_id_expression}, {agency_name_expression},
                       {route_type_expression}
                FROM matching_departures matched
                JOIN raw_stops rs ON rs.stop_id=matched.raw_stop_id
                JOIN trips t ON t.trip_id=matched.trip_id
                LEFT JOIN routes r ON r.route_id=t.route_id
                {agency_join} {operator_join}
                LEFT JOIN raw_stops AS destination_stops ON destination_stops.stop_id=t.terminal_stop_id
                ORDER BY matched.departure_epoch,t.trip_id,matched.stop_sequence
                """,
                (*stop_parameters, *ownership_parameters, *time_parameters, limit)
            )
            try:
                rows = cursor.fetchall()
            finally:
                cursor.close()
        return [
            {
                "serviceDate": f"{service_date[:4]}-{service_date[4:6]}-{service_date[6:]}",
                "scheduledTime": departure_time,
                "tripID": self._public_identifier_multi(trip_id, identifier_prefixes),
                "routeID": public_route_id,
                "line": line,
                "destination": destination,
                "directionID": direction or None,
                "direction": direction or None,
                "directionKey": self._direction_key(public_route_id, direction, public_destination_stop_id, destination),
                "destinationStopID": public_destination_stop_id or None,
                "platform": platform or None,
                "stopID": self._public_identifier_multi(raw_stop_id, stop_prefixes),
                "stopSequence": stop_sequence,
                "isRealtime": False,
                "operator": operator or None,
                "agencyID": self._public_identifier_multi(agency_id, identifier_prefixes) if agency_id else None,
                "parentStation": self._public_identifier_multi(parent_station, stop_prefixes) if parent_station else None,
                "platformStopID": self._public_identifier_multi(raw_stop_id, stop_prefixes),
                "floor": floor or None,
                "stopDesc": stop_desc or None,
                "locationType": location_type,
                "routeType": int(route_type) if route_type and str(route_type).isdigit() else None,
            }
            for service_date, departure_time, _seconds, stop_sequence, raw_stop_id, trip_id, route_id, line, destination, direction, destination_stop_id, platform, floor, parent_station, location_type, stop_desc, agency_id, operator, route_type in rows
            for public_route_id in [self._public_identifier_multi(route_id, identifier_prefixes)]
            for public_destination_stop_id in [self._public_identifier_multi(destination_stop_id, stop_prefixes)]
        ]


def parse_iso_boundary(value: str | None, timezone_name: str = DEFAULT_TIMEZONE) -> datetime | None:
    if not value:
        return None
    normalized = value.replace("Z", "+00:00")
    parsed = datetime.fromisoformat(normalized)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=ZoneInfo(timezone_name))
    return parsed.astimezone(ZoneInfo(timezone_name))


def departure_datetime(item: dict[str, object], timezone_name: str = DEFAULT_TIMEZONE) -> datetime:
    if item.get("departureDateTime"):
        return datetime.fromisoformat(str(item["departureDateTime"]))
    return departure_instant(item["serviceDate"], item["scheduledTime"], timezone_name)


def bounded_limit(raw: str | None) -> int:
    try:
        limit = int(raw or "30")
    except ValueError:
        limit = 30
    return min(max(limit, 1), 100)


def city_has_requested_stop(database: object, city_id: str, stop_id: str) -> bool:
    """Validate public stop IDs without collapsing provider namespaces."""
    city_has_stop = getattr(database, "city_has_stop")
    if city_has_stop(city_id, stop_id):
        return True
    if ":" in stop_id:
        return False

    prefixes_for_city = getattr(database, "city_departure_prefixes", None)
    if not callable(prefixes_for_city):
        return False
    stop_prefixes, _ = prefixes_for_city(city_id)
    if len(stop_prefixes) < 2:
        return False
    provider_prefixes = tuple(dict.fromkeys(prefix for prefix in stop_prefixes if prefix))
    return any(city_has_stop(city_id, f"{prefix}{stop_id}") for prefix in provider_prefixes)


class Handler(BaseHTTPRequestHandler):
    apple_store_notification_verifier = None
    apple_store_notification_store: AppleStoreNotificationStore | None = None
    telegram_sales_notifier: TelegramSalesNotifier | None = None

    def version_string(self) -> str:
        return "HalteWecker"

    database: Database
    external_static_data: ExternalStaticData | None = None
    tfl_gateway: TfLProxy | None = None
    translink_gateway: TransLinkProxy | None = None
    ttc_gateway: TTCProxy | None = None
    bay_area_trip_updates_gateway: BayAreaTripUpdatesProxy | None = None
    bay_area_vehicle_positions_gateway: BayAreaVehiclePositionsProxy | None = None
    king_county_trip_updates_gateway: KingCountyTripUpdatesProxy | None = None
    king_county_vehicle_positions_gateway: KingCountyVehiclePositionsProxy | None = None
    mta_ny_trip_updates_gateway: MtaNYTripUpdatesGateway | None = None
    mta_ny_bus_vehicle_positions_gateway: MtaNYBusVehiclePositionsGateway | None = None
    mbta_trip_updates_gateway: MBTATripUpdatesGateway | None = None
    mbta_vehicle_positions_gateway: MBTAVehiclePositionsGateway | None = None
    mbta_alerts_gateway: MBTAAlertsGateway | None = None
    wmata_trip_updates_gateway: WMATATripUpdatesGateway | None = None
    wmata_vehicle_positions_gateway: WMATAVehiclePositionsGateway | None = None
    wmata_alerts_gateway: WMATAAlertsGateway | None = None
    geofox_gateway: GeofoxProxy | None = None
    kyiv_vehicle_positions_gateway: KyivVehiclePositionsGateway | None = None
    fintraffic_trip_updates_gateway: FintrafficTripUpdatesGateway | None = None
    fintraffic_vehicle_positions_gateway: FintrafficVehiclePositionsGateway | None = None
    australia_seq_trip_updates_gateway: GTFSRealtimeTripUpdatesGateway | None = None
    australia_seq_vehicle_positions_gateway: GTFSRealtimeVehiclePositionsGateway | None = None
    australia_adelaide_trip_updates_gateway: GTFSRealtimeTripUpdatesGateway | None = None
    australia_adelaide_vehicle_positions_gateway: GTFSRealtimeVehiclePositionsGateway | None = None
    australia_nsw_trip_updates_gateway: GTFSRealtimeTripUpdatesGateway | None = None
    australia_nsw_vehicle_positions_gateway: GTFSRealtimeVehiclePositionsGateway | None = None
    australia_canberra_trip_updates_gateway: GTFSRealtimeTripUpdatesGateway | None = None
    australia_canberra_vehicle_positions_gateway: GTFSRealtimeVehiclePositionsGateway | None = None
    australia_queensland_trip_updates_gateways: dict[str, GTFSRealtimeTripUpdatesGateway] = {}
    australia_queensland_vehicle_positions_gateways: dict[str, GTFSRealtimeVehiclePositionsGateway] = {}
    stm_gateway: STMRealtimeGateway | None = None
    poland_trip_updates_gateways: dict[str, PolandGTFSRealtimeGateway | GdyniaDelaysGateway] = {}
    poland_vehicle_positions_gateways: dict[str, PolandGTFSRealtimeGateway] = {}
    poland_alerts_gateways: dict[str, PolandGTFSRealtimeGateway] = {}

    @contextmanager
    def _database_reader_lease(self):
        data_root = os.environ.get("HALTEWECKER_NATIVE_UPDATE_DATA_ROOT", "").strip()
        if not data_root:
            yield
            return
        with reader_lease(data_root):
            yield

    def send_json(
        self,
        status: int,
        payload: object,
        cache_control: str | None = None,
    ) -> None:
        body = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        if cache_control:
            self.send_header("Cache-Control", cache_control)
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def send_ireland_realtime(self, filename: str) -> None:
        """Serve an atomically replaced NTA JSON snapshot without rewriting it."""
        path = IRELAND_REALTIME_ROOT / filename
        try:
            body = path.read_bytes()
            payload = json.loads(body)
            if not isinstance(payload, dict) \
                    or not isinstance(payload.get("header"), dict) \
                    or not isinstance(payload.get("entity"), list):
                raise ValueError("invalid GTFS-Realtime JSON shape")
        except FileNotFoundError:
            return self.send_json(HTTPStatus.SERVICE_UNAVAILABLE, {"error": "realtime source unavailable"})
        except (OSError, UnicodeDecodeError, json.JSONDecodeError, ValueError, TypeError):
            return self.send_json(HTTPStatus.SERVICE_UNAVAILABLE, {"error": "realtime source invalid"})

        self.send_response(HTTPStatus.OK)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store, max-age=0")
        self.end_headers()
        try:
            self.wfile.write(body)
        except OSError:
            pass

    def send_static_file(self, relative: str) -> None:
        root = Path(STATIC_DATA_ROOT)
        if not root.is_dir():
            return self.send_json(HTTPStatus.NOT_FOUND, {"error": "not found"})
        segments = [part for part in unquote(relative).split("/") if part not in ("", ".")]
        if any(part == ".." for part in segments):
            return self.send_json(HTTPStatus.FORBIDDEN, {"error": "forbidden"})
        if len(segments) == 2 and segments[0] in {"stops", "lines", "routes"}:
            filename = segments[1]
            if filename.endswith(".json"):
                city_id = filename[:-5]
                segments[1] = f"{CITY_ID_ALIASES.get(city_id, city_id)}.json"
        candidate = root.joinpath(*segments).resolve()
        try:
            candidate.relative_to(root.resolve())
        except ValueError:
            return self.send_json(HTTPStatus.FORBIDDEN, {"error": "forbidden"})
        if not candidate.is_file() or candidate.suffix != ".json":
            return self.send_json(HTTPStatus.NOT_FOUND, {"error": "not found"})
        try:
            if relative == "transit-radar-cities.json":
                payload = json.loads(candidate.read_text(encoding="utf-8"))
                normalized = normalize_vbb_radar_manifest(payload)
                if normalized != payload:
                    body = json.dumps(normalized, ensure_ascii=False, indent=2).encode("utf-8")
                    self.send_response(HTTPStatus.OK)
                    self.send_header("Content-Type", "application/json; charset=utf-8")
                    self.send_header("Content-Length", str(len(body)))
                    self.send_header("Cache-Control", "public, max-age=300, stale-while-revalidate=60")
                    self.end_headers()
                    try:
                        if self.command != "HEAD":
                            self.wfile.write(body)
                    except OSError:
                        pass
                    return
            size = candidate.stat().st_size
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(size))
            self.send_header("Cache-Control", "public, max-age=300, stale-while-revalidate=60")
            self.end_headers()
            if self.command != "HEAD":
                with candidate.open("rb") as source:
                    shutil.copyfileobj(source, self.wfile)
        except OSError:
            try:
                self.send_response(HTTPStatus.INTERNAL_SERVER_ERROR)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
            except OSError:
                pass

    def send_israel_static(self, parsed_path: str, query: dict[str, list[str]]) -> None:
        store = self.external_static_data
        if store is None:
            return self.send_json(HTTPStatus.SERVICE_UNAVAILABLE, {"error": "Israel static data unavailable"})
        segments = [unquote(part) for part in parsed_path.split("/") if part]
        try:
            if segments == ["israel", "stations", "nearby"]:
                latitude = float((query.get("latitude") or query.get("lat") or [""])[0])
                longitude = float((query.get("longitude") or query.get("lon") or [""])[0])
                radius = min(max(float((query.get("radiusMeters") or query.get("radius") or ["3000"])[0]), 1), 50000)
                payload = {
                    "timezone": store.timezone_name,
                    "stations": store.nearby(latitude, longitude, radius, bounded_limit(query.get("limit", [None])[0])),
                }
                return self.send_json(HTTPStatus.OK, payload, "public, max-age=60")
            if segments == ["israel", "stations", "search"]:
                search_query = (query.get("q") or query.get("query") or [""])[0].strip()
                if not search_query:
                    return self.send_json(HTTPStatus.BAD_REQUEST, {"error": "q is required"})
                payload = {
                    "timezone": store.timezone_name,
                    "stations": store.search(search_query, bounded_limit(query.get("limit", [None])[0])),
                }
                return self.send_json(HTTPStatus.OK, payload, "public, max-age=60")
            if len(segments) == 3 and segments[:2] == ["israel", "stations"]:
                station = store.station(segments[2])
                if station is None:
                    return self.send_json(HTTPStatus.NOT_FOUND, {"error": "unknown station"})
                return self.send_json(HTTPStatus.OK, station, "public, max-age=300")
            if len(segments) == 4 and segments[:2] == ["israel", "stations"] and segments[3] == "departures":
                station_id = segments[2]
                if store.station(station_id) is None:
                    return self.send_json(HTTPStatus.NOT_FOUND, {"error": "unknown station"})
                raw_boundary = (query.get("from") or query.get("at") or [None])[0]
                try:
                    from_datetime = parse_iso_boundary(raw_boundary, store.timezone_name)
                except ValueError:
                    return self.send_json(HTTPStatus.BAD_REQUEST, {"error": "invalid from/at"})
                return self.send_json(HTTPStatus.OK, {
                    "stationID": station_id,
                    "timezone": store.timezone_name,
                    "source": "scheduled-static",
                    "departures": store.departures_for(
                        station_id,
                        bounded_limit(query.get("limit", [None])[0]),
                        from_datetime,
                    ),
                }, "public, max-age=60")
            if len(segments) == 4 and segments[:2] == ["israel", "platforms"] and segments[3] == "departures":
                platform_id = segments[2]
                station = store.station(platform_id)
                if station is None or int(station.get("locationType") or 0) != 0:
                    return self.send_json(HTTPStatus.NOT_FOUND, {"error": "unknown platform"})
                raw_boundary = (query.get("from") or query.get("at") or [None])[0]
                try:
                    from_datetime = parse_iso_boundary(raw_boundary, store.timezone_name)
                except ValueError:
                    return self.send_json(HTTPStatus.BAD_REQUEST, {"error": "invalid from/at"})
                return self.send_json(HTTPStatus.OK, {
                    "platformID": platform_id,
                    "timezone": store.timezone_name,
                    "source": "scheduled-static",
                    "departures": store.departures_for(
                        platform_id,
                        bounded_limit(query.get("limit", [None])[0]),
                        from_datetime,
                    ),
                }, "public, max-age=60")
            return self.send_json(HTTPStatus.NOT_FOUND, {"error": "not found"})
        except (FileNotFoundError, json.JSONDecodeError, TypeError, ValueError, KeyError):
            LOGGER.exception("Invalid Israel static request path=%s", parsed_path)
            return self.send_json(HTTPStatus.SERVICE_UNAVAILABLE, {"error": "Israel static data unavailable"})

    def do_HEAD(self) -> None:
        parsed_path = urlparse(self.path).path
        for prefix in STATIC_DATA_PATH_PREFIXES:
            if parsed_path.startswith(prefix):
                return self.send_static_file(parsed_path[len(prefix):])
        self.send_response(HTTPStatus.METHOD_NOT_ALLOWED)
        self.send_header("Allow", "GET, POST")
        self.end_headers()

    def do_GET(self) -> None:
        try:
            with self._database_reader_lease():
                self._handle_get()
        except NativeTransactionError:
            self.send_json(HTTPStatus.SERVICE_UNAVAILABLE, {"error": "static data is updating"})

    def _handle_get(self) -> None:
        parsed, query = urlparse(self.path), parse_qs(urlparse(self.path).query)
        try:
            if parsed.path.startswith("/israel/"):
                return self.send_israel_static(parsed.path, query)
            if parsed.path in self.poland_trip_updates_gateways:
                response = self.poland_trip_updates_gateways[parsed.path].handle(
                    parsed.path,
                    query,
                )
                return self.send_json(response.status, response.payload, response.cache_control)
            if parsed.path in self.poland_vehicle_positions_gateways:
                response = self.poland_vehicle_positions_gateways[parsed.path].handle(
                    parsed.path,
                    query,
                )
                return self.send_json(response.status, response.payload, response.cache_control)
            if parsed.path in self.poland_alerts_gateways:
                response = self.poland_alerts_gateways[parsed.path].handle(
                    parsed.path,
                    query,
                )
                return self.send_json(response.status, response.payload, response.cache_control)
            if parsed.path.startswith("/tfl/"):
                if self.tfl_gateway is None:
                    return self.send_json(HTTPStatus.SERVICE_UNAVAILABLE, {"error": "TfL provider unavailable"})
                response = self.tfl_gateway.handle(parsed.path, query)
                return self.send_json(response.status, response.payload, response.cache_control)
            if parsed.path == "/translink/realtime/trip-updates":
                if self.translink_gateway is None:
                    return self.send_json(HTTPStatus.SERVICE_UNAVAILABLE, {"error": "TransLink provider unavailable"})
                response = self.translink_gateway.handle(parsed.path, query)
                return self.send_json(response.status, response.payload, response.cache_control)
            if parsed.path == "/ttc/realtime/trip-updates":
                if self.ttc_gateway is None:
                    return self.send_json(HTTPStatus.SERVICE_UNAVAILABLE, {"error": "TTC provider unavailable"})
                response = self.ttc_gateway.handle(parsed.path, query)
                return self.send_json(response.status, response.payload, response.cache_control)
            if parsed.path == "/511/realtime/trip-updates":
                if self.bay_area_trip_updates_gateway is None:
                    return self.send_json(HTTPStatus.SERVICE_UNAVAILABLE, {"error": "511 Bay Area provider unavailable"})
                response = self.bay_area_trip_updates_gateway.handle(parsed.path, query)
                return self.send_json(response.status, response.payload, response.cache_control)
            if parsed.path == "/511/realtime/vehicle-positions":
                if self.bay_area_vehicle_positions_gateway is None:
                    return self.send_json(HTTPStatus.SERVICE_UNAVAILABLE, {"error": "511 Bay Area provider unavailable"})
                response = self.bay_area_vehicle_positions_gateway.handle(parsed.path, query)
                return self.send_json(response.status, response.payload, response.cache_control)
            if parsed.path == "/king-county/realtime/trip-updates":
                if self.king_county_trip_updates_gateway is None:
                    return self.send_json(HTTPStatus.SERVICE_UNAVAILABLE, {"error": "King County provider unavailable"})
                response = self.king_county_trip_updates_gateway.handle(parsed.path, query)
                return self.send_json(response.status, response.payload, response.cache_control)
            if parsed.path == "/king-county/realtime/vehicle-positions":
                if self.king_county_vehicle_positions_gateway is None:
                    return self.send_json(HTTPStatus.SERVICE_UNAVAILABLE, {"error": "King County provider unavailable"})
                response = self.king_county_vehicle_positions_gateway.handle(parsed.path, query)
                return self.send_json(response.status, response.payload, response.cache_control)
            if parsed.path == "/mta-ny/realtime/trip-updates":
                if self.mta_ny_trip_updates_gateway is None:
                    return self.send_json(HTTPStatus.SERVICE_UNAVAILABLE, {"error": "MTA New York provider unavailable"})
                response = self.mta_ny_trip_updates_gateway.handle(parsed.path, query)
                return self.send_json(response.status, response.payload, response.cache_control)
            if parsed.path == "/mta-ny/realtime/bus-vehicle-positions":
                if self.mta_ny_bus_vehicle_positions_gateway is None:
                    return self.send_json(HTTPStatus.SERVICE_UNAVAILABLE, {"error": "MTA New York provider unavailable"})
                response = self.mta_ny_bus_vehicle_positions_gateway.handle(parsed.path, query)
                return self.send_json(response.status, response.payload, response.cache_control)
            if parsed.path in {MBTA_TRIP_UPDATES_PATH, MBTA_VEHICLE_POSITIONS_PATH, MBTA_ALERTS_PATH}:
                gateway = {
                    MBTA_TRIP_UPDATES_PATH: self.mbta_trip_updates_gateway,
                    MBTA_VEHICLE_POSITIONS_PATH: self.mbta_vehicle_positions_gateway,
                    MBTA_ALERTS_PATH: self.mbta_alerts_gateway,
                }[parsed.path]
                if gateway is None:
                    return self.send_json(HTTPStatus.SERVICE_UNAVAILABLE, {"error": "MBTA provider unavailable"})
                response = gateway.handle(parsed.path, query)
                return self.send_json(response.status, response.payload, response.cache_control)
            if parsed.path in {WMATA_TRIP_UPDATES_PATH, WMATA_VEHICLE_POSITIONS_PATH, WMATA_ALERTS_PATH}:
                gateway = {
                    WMATA_TRIP_UPDATES_PATH: self.wmata_trip_updates_gateway,
                    WMATA_VEHICLE_POSITIONS_PATH: self.wmata_vehicle_positions_gateway,
                    WMATA_ALERTS_PATH: self.wmata_alerts_gateway,
                }[parsed.path]
                if gateway is None:
                    return self.send_json(HTTPStatus.SERVICE_UNAVAILABLE, {"error": "WMATA provider unavailable"})
                response = gateway.handle(parsed.path, query)
                return self.send_json(response.status, response.payload, response.cache_control)
            if parsed.path in {STM_TRIP_UPDATES_PATH, STM_VEHICLE_POSITIONS_PATH, STM_ALERTS_PATH}:
                if self.stm_gateway is None:
                    return self.send_json(HTTPStatus.SERVICE_UNAVAILABLE, {"error": "STM provider unavailable"})
                response = self.stm_gateway.handle(parsed.path, query)
                return self.send_json(response.status, response.payload, response.cache_control)
            if parsed.path == KYIV_VEHICLE_POSITIONS_PATH:
                if self.kyiv_vehicle_positions_gateway is None:
                    return self.send_json(HTTPStatus.SERVICE_UNAVAILABLE, {"error": "Kyiv provider unavailable"})
                response = self.kyiv_vehicle_positions_gateway.handle(parsed.path, query)
                return self.send_json(response.status, response.payload, response.cache_control)
            if parsed.path in {FINTRAFFIC_TRIP_UPDATES_PATH, FINTRAFFIC_VEHICLE_POSITIONS_PATH}:
                gateway = (
                    self.fintraffic_trip_updates_gateway
                    if parsed.path == FINTRAFFIC_TRIP_UPDATES_PATH
                    else self.fintraffic_vehicle_positions_gateway
                )
                if gateway is None:
                    return self.send_json(HTTPStatus.SERVICE_UNAVAILABLE, {"error": "Fintraffic provider unavailable"})
                response = gateway.handle(parsed.path, query)
                return self.send_json(response.status, response.payload, response.cache_control)
            australia_gateways = {
                AUSTRALIA_SEQ_TRIP_UPDATES_PATH: self.australia_seq_trip_updates_gateway,
                AUSTRALIA_SEQ_VEHICLE_POSITIONS_PATH: self.australia_seq_vehicle_positions_gateway,
                AUSTRALIA_ADELAIDE_TRIP_UPDATES_PATH: self.australia_adelaide_trip_updates_gateway,
                AUSTRALIA_ADELAIDE_VEHICLE_POSITIONS_PATH: self.australia_adelaide_vehicle_positions_gateway,
                AUSTRALIA_NSW_TRIP_UPDATES_PATH: self.australia_nsw_trip_updates_gateway,
                AUSTRALIA_NSW_VEHICLE_POSITIONS_PATH: self.australia_nsw_vehicle_positions_gateway,
                AUSTRALIA_CANBERRA_TRIP_UPDATES_PATH: self.australia_canberra_trip_updates_gateway,
                AUSTRALIA_CANBERRA_VEHICLE_POSITIONS_PATH: self.australia_canberra_vehicle_positions_gateway,
            }
            if parsed.path in australia_gateways:
                gateway = australia_gateways[parsed.path]
                if gateway is None:
                    return self.send_json(HTTPStatus.SERVICE_UNAVAILABLE, {"error": "Australia GTFS-RT provider unavailable"})
                response = gateway.handle(parsed.path, query)
                return self.send_json(response.status, response.payload, response.cache_control)
            queensland_gateways = {
                **{
                    f"{configuration['path_prefix']}/trip-updates": gateway
                    for provider_id, gateway in self.australia_queensland_trip_updates_gateways.items()
                    if (configuration := AUSTRALIA_QUEENSLAND_REALTIME.get(provider_id)) is not None
                },
                **{
                    f"{configuration['path_prefix']}/vehicle-positions": gateway
                    for provider_id, gateway in self.australia_queensland_vehicle_positions_gateways.items()
                    if (configuration := AUSTRALIA_QUEENSLAND_REALTIME.get(provider_id)) is not None
                },
            }
            if parsed.path in queensland_gateways:
                response = queensland_gateways[parsed.path].handle(parsed.path, query)
                return self.send_json(response.status, response.payload, response.cache_control)
            for prefix in STATIC_DATA_PATH_PREFIXES:
                if parsed.path.startswith(prefix):
                    return self.send_static_file(parsed.path[len(prefix):])
            if parsed.path == "/ireland/realtime/vehicles":
                return self.send_ireland_realtime("vehicles.json")
            if parsed.path == "/ireland/realtime/trip-updates":
                return self.send_ireland_realtime("trip_updates.json")
            if parsed.path == "/static-departures/health":
                return self.send_json(HTTPStatus.OK, {"ok": True, "database": self.database.meta()})
            if parsed.path == "/static-departures/meta":
                return self.send_json(HTTPStatus.OK, self.database.meta())
            if parsed.path.startswith("/departures/") and parsed.path.endswith(".json"):
                city_id = parsed.path[len("/departures/"):-len(".json")]
                if not city_id or not all(
                    character.isascii() and (character.isalnum() or character in "-_")
                    for character in city_id
                ):
                    return self.send_json(HTTPStatus.NOT_FOUND, {"error": "not found"})
                canonical_city = CITY_ID_ALIASES.get(city_id, city_id)
                payload = self.database.legacy_city_departures(canonical_city)
                if payload is None:
                    return self.send_json(HTTPStatus.NOT_FOUND, {"error": "not found"})
                return self.send_json(
                    HTTPStatus.OK,
                    payload,
                    "public, max-age=60, stale-while-revalidate=30",
                )
            if parsed.path == "/static-departures/trip":
                city_id = query.get("cityID", [""])[0]
                trip_id = query.get("tripID", [""])[0]
                if not city_id or not trip_id:
                    return self.send_json(HTTPStatus.BAD_REQUEST, {"error": "cityID and tripID are required"})
                try:
                    canonical_city = CITY_ID_ALIASES.get(city_id, city_id)
                    details = self.database.trip_details(canonical_city, trip_id, STATIC_DATA_ROOT, query.get("serviceDate", [None])[0])
                except ValueError:
                    return self.send_json(HTTPStatus.BAD_REQUEST, {"error": "invalid trip request"})
                if details is None:
                    return self.send_json(HTTPStatus.NOT_FOUND, {"error": "unknown trip"})
                return self.send_json(HTTPStatus.OK, details)
            city, stop = query.get("cityID", [None])[0], query.get("stopID", [None])[0]
            if not city or not stop:
                return self.send_json(HTTPStatus.BAD_REQUEST, {"error": "cityID and stopID are required"})
            resolved_city = self.database.resolve_city(CITY_ID_ALIASES.get(city, city))
            if not city_has_requested_stop(self.database, resolved_city, stop):
                return self.send_json(HTTPStatus.NOT_FOUND, {"error": "unknown cityID/stopID"})
            if parsed.path == "/static-departures/lines":
                payload = {"cityID": resolved_city, "stopID": stop, "lines": self.database.lines(resolved_city, stop)}
                if resolved_city != city:
                    payload["requestedCityID"] = city
                return self.send_json(HTTPStatus.OK, payload)
            if parsed.path == "/static-departures/board":
                limit = bounded_limit(query.get("limit", [None])[0])
                _, timezone_name, _, _ = self.database.city_departure_mode(resolved_city)
                from_date = parse_iso_boundary(query.get("from", [None])[0], timezone_name)
                to_date = parse_iso_boundary(query.get("to", [None])[0], timezone_name)
                # All board backends filter the lower boundary before LIMIT and sort by instant.
                # The upper boundary can only discard a chronological suffix.
                departures = self.database.board(resolved_city, stop, limit, from_date, to_date)
                if from_date or to_date:
                    departures = [
                        item for item in departures
                        if (from_date is None or departure_datetime(item, timezone_name).timestamp() >= from_date.timestamp())
                        and (to_date is None or departure_datetime(item, timezone_name).timestamp() <= to_date.timestamp())
                    ][:limit]
                payload = {"cityID": resolved_city, "stopID": stop, "departures": departures}
                if resolved_city != city:
                    payload["requestedCityID"] = city
                return self.send_json(HTTPStatus.OK, payload)
            return self.send_json(HTTPStatus.NOT_FOUND, {"error": "not found"})
        except RuntimeUnavailable as error:
            LOGGER.error(
                "event=static-departures-runtime status=ERROR path=%s reason=%s",
                parsed.path,
                error,
            )
            self.send_json(
                HTTPStatus.SERVICE_UNAVAILABLE,
                {"error": "static departures runtime unavailable"},
            )
        except Exception:
            LOGGER.exception("Unhandled GET request path=%s", parsed.path)
            self.send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"error": "service temporarily unavailable"})

    def do_POST(self) -> None:
        try:
            with self._database_reader_lease():
                self._handle_post()
        except NativeTransactionError:
            self.send_json(HTTPStatus.SERVICE_UNAVAILABLE, {"error": "static data is updating"})

    def _handle_post(self) -> None:
        parsed = urlparse(self.path)
        if parsed.path == "/api/apple/store-notifications":
            try:
                length = int(self.headers.get("Content-Length", "0"))
                if length <= 0 or length > 1_000_000:
                    return self.send_json(HTTPStatus.BAD_REQUEST, {"error": "invalid request body"})
                body = self.rfile.read(length)
                payload = json.loads(body.decode("utf-8"))
                signed_payload = payload.get("signedPayload") if isinstance(payload, dict) else None
                if not isinstance(signed_payload, str) or not signed_payload:
                    return self.send_json(HTTPStatus.BAD_REQUEST, {"error": "signedPayload is required"})
            except (UnicodeDecodeError, json.JSONDecodeError, ValueError, OSError):
                return self.send_json(HTTPStatus.BAD_REQUEST, {"error": "invalid request body"})

            try:
                verifier = self.apple_store_notification_verifier or default_verifier()
                verified_notification = verifier.verify(signed_payload)
            except AppleStoreNotificationVerificationError:
                return self.send_json(HTTPStatus.BAD_REQUEST, {"error": "invalid signedPayload"})

            try:
                event = normalize_notification(verified_notification)
                store = self.apple_store_notification_store
                if store is None:
                    raise AppleStoreNotificationStoreError("Apple notification store is not configured")
                inserted = store.insert_once(event)
            except (AppleStoreNotificationStoreError, ValueError):
                LOGGER.exception(
                    "event=apple_store_notification_persistence_failed notificationUUID=%s",
                    verified_notification.notification_uuid,
                )
                return self.send_json(
                    HTTPStatus.INTERNAL_SERVER_ERROR,
                    {"error": "notification persistence unavailable"},
                )

            if not inserted:
                LOGGER.info(
                    "event=apple_store_notification_duplicate notificationUUID=%s",
                    event.notification_uuid,
                )
                return self.send_json(HTTPStatus.OK, {"ok": True})

            notifier = self.telegram_sales_notifier
            if event.is_handled and notifier is not None:
                try:
                    notifier.send(event)
                except TelegramSalesNotificationError as error:
                    LOGGER.warning(
                        "event=telegram_sales_notification_failed app=%s "
                        "notificationType=%s reason=%s",
                        event.app,
                        event.notification_type,
                        error.reason,
                    )
                except Exception as error:
                    LOGGER.warning(
                        "event=telegram_sales_notification_failed app=%s "
                        "notificationType=%s reason=%s",
                        event.app,
                        event.notification_type,
                        type(error).__name__,
                    )
                else:
                    if not (
                        event.environment.casefold() == "sandbox"
                        and not notifier.notify_sandbox
                    ):
                        LOGGER.info(
                            "event=telegram_sales_notification_sent app=%s "
                            "notificationType=%s",
                            event.app,
                            event.notification_type,
                        )

            if event.is_handled:
                LOGGER.info(
                    "event=apple_store_business_event app=%s notificationType=%s "
                    "purchaseKind=%s productId=%s environment=%s notificationUUID=%s",
                    event.app,
                    event.notification_type,
                    event.purchase_kind,
                    event.product_id,
                    event.environment,
                    event.notification_uuid,
                )
            else:
                LOGGER.info(
                    "event=apple_store_notification_unhandled app=%s notificationType=%s "
                    "purchaseKind=%s productId=%s environment=%s notificationUUID=%s",
                    event.app,
                    event.notification_type,
                    event.purchase_kind,
                    event.product_id,
                    event.environment,
                    event.notification_uuid,
                )
            return self.send_json(HTTPStatus.OK, {"ok": True})

        if not parsed.path.startswith("/geofox/"):
            return self.send_json(HTTPStatus.NOT_FOUND, {"error": "not found"})
        if self.geofox_gateway is None:
            return self.send_json(HTTPStatus.SERVICE_UNAVAILABLE, {"error": "Geofox provider unavailable"})
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if length <= 0 or length > 1_000_000:
                return self.send_json(HTTPStatus.BAD_REQUEST, {"error": "invalid request body"})
            body = self.rfile.read(length)
            response = self.geofox_gateway.handle(parsed.path, body)
            return self.send_json(response.status, response.payload, response.cache_control)
        except (ValueError, OSError):
            return self.send_json(HTTPStatus.BAD_REQUEST, {"error": "invalid request body"})


def _load_poland_registry() -> tuple[list[dict[str, object]], list[dict[str, object]]]:
    repository_root = Path(__file__).resolve().parents[1]
    configured_path = os.environ.get("POLAND_EXTERNAL_GTFS_SOURCES", "").strip()
    candidates = (
        [Path(configured_path)]
        if configured_path
        else [
            repository_root / "config" / "external-gtfs-sources.json",
            repository_root / "config" / "poland-sources.json",
            Path("/app/config/poland-sources.json"),
        ]
    )
    sources_by_id: dict[str, dict[str, object]] = {}
    for candidate in candidates:
        try:
            payload = json.loads(candidate.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError):
            continue
        if not isinstance(payload, list):
            continue
        for source in payload:
            if not isinstance(source, dict):
                continue
            source_id = str(source.get("id", "")).strip()
            if source_id.startswith("poland-"):
                sources_by_id[source_id] = source

    city_candidates = [
        repository_root / "config" / "poland-cities.json",
        Path("/app/config/poland-cities.json"),
    ]
    cities: list[dict[str, object]] = []
    for candidate in city_candidates:
        try:
            payload = json.loads(candidate.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError):
            continue
        if isinstance(payload, list):
            cities = [item for item in payload if isinstance(item, dict)]
            break
    return list(sources_by_id.values()), cities


def _configure_poland_gateways(database: Database) -> None:
    sources, cities = _load_poland_registry()
    if not sources or not cities:
        return

    city_by_source: dict[str, set[str]] = {}
    regions_by_provider: dict[str, dict[str, dict[str, object]]] = {}
    active_kinds_by_provider: dict[str, set[str]] = {}
    public_provider_ids: set[str] = set()
    for city in cities:
        city_id = str(city.get("id", "")).strip()
        if not city_id:
            continue
        external_provider_ids = {
            str(value).strip()
            for value in (
                city.get("externalGTFSProviders")
                or ([city.get("externalGTFSProvider")] if city.get("externalGTFSProvider") else [])
            )
            if str(value).strip()
        }
        for source_id in external_provider_ids:
            city_by_source.setdefault(source_id, set()).add(city_id)
        radar = city.get("transitRadar")
        radar_configurations = radar if isinstance(radar, list) else [radar]
        for configuration in radar_configurations:
            if not isinstance(configuration, dict):
                continue
            provider_id = str(configuration.get("providerID", "")).strip()
            if not provider_id.startswith("poland-"):
                continue
            public_provider_ids.add(provider_id)
            features = {
                str(feature)
                for feature in (configuration.get("features") or [])
                if isinstance(feature, str)
            }
            active_kinds_by_provider[provider_id] = {
                kind
                for kind, feature in (
                    ("tripUpdates", "tripUpdates"),
                    ("vehiclePositions", "vehiclePositions"),
                    ("alerts", "alerts"),
                )
                if feature in features
            }
            region = configuration.get("region")
            if isinstance(region, dict):
                regions_by_provider.setdefault(provider_id, {})[city_id] = region

    source_by_id = {str(source["id"]): source for source in sources}

    def poland_trip_stop_resolver(
        source_id: str,
        sequence_keys: set[tuple[str, int]],
    ) -> dict[tuple[str, int], str]:
        source = source_by_id.get(source_id)
        if source is None:
            return {}
        namespace = str(source.get("namespace") or "")
        internal_trip_ids = {
            f"{namespace}{trip_id}" for trip_id, _sequence in sequence_keys
        }
        mapping = database.provider_trip_stop_registry(source_id, internal_trip_ids)
        return {
            (
                trip_id[len(namespace):]
                if namespace and trip_id.startswith(namespace)
                else trip_id,
                sequence,
            ): (
                stop_id[len(namespace):]
                if namespace and stop_id.startswith(namespace)
                else stop_id
            )
            for (trip_id, sequence), stop_id in mapping.items()
        }

    source_groups: dict[str, list[dict[str, object]]] = {}
    for provider_id in sorted(public_provider_ids):
        if provider_id == "poland-krakow":
            group = [
                source
                for source in sources
                if str(source.get("mergeGroup", "")) == provider_id
            ]
        else:
            source = source_by_id.get(provider_id)
            group = [source] if source is not None else []
        if group:
            source_groups[provider_id] = group

    for provider_id, group in source_groups.items():
        city_ids = set()
        for source in group:
            city_ids.update(city_by_source.get(str(source["id"]), set()))
        if not city_ids:
            continue
        slug = provider_id.removeprefix("poland-")
        common = {
            "provider_id": provider_id,
            "city_ids": city_ids,
            "sources": group,
            "city_regions": regions_by_provider.get(provider_id, {}),
            "trip_stop_resolver": poland_trip_stop_resolver,
        }
        if any(
            isinstance(source.get("realtime"), dict)
            and source["realtime"].get("combinedURL")
            for source in group
        ):
            common["combined_feed_cache"] = _CombinedFeedCache()
        realtime_kinds = {
            "tripUpdates": "trip-updates",
            "vehiclePositions": "vehicle-positions",
            "alerts": "alerts",
        }
        for kind, suffix in realtime_kinds.items():
            if kind not in active_kinds_by_provider.get(provider_id, set()):
                continue
            has_source = any(
                isinstance(source.get("realtime"), dict)
                and (
                    kind == "tripUpdates"
                    and (
                        source["realtime"].get("tripUpdatesURL")
                        or source["realtime"].get("manifestURL")
                        or source["realtime"].get("combinedURL")
                    )
                    or kind == "vehiclePositions"
                    and (
                        source["realtime"].get("vehiclePositionsURL")
                        or source["realtime"].get("manifestURL")
                        or source["realtime"].get("combinedURL")
                    )
                    or kind == "alerts"
                    and (
                        source["realtime"].get("alertsURL")
                        or source["realtime"].get("manifestURL")
                        or source["realtime"].get("combinedURL")
                    )
                )
                for source in group
            )
            if not has_source:
                continue
            gateway = PolandGTFSRealtimeGateway(
                **common,
                path=f"/poland/{slug}/realtime/{suffix}",
                kind=kind,
            )
            if kind == "tripUpdates":
                Handler.poland_trip_updates_gateways[gateway._path] = gateway
            elif kind == "vehiclePositions":
                Handler.poland_vehicle_positions_gateways[gateway._path] = gateway
            else:
                Handler.poland_alerts_gateways[gateway._path] = gateway

    gdynia_source = source_by_id.get("poland-gdynia")
    if gdynia_source is not None:
        city_ids = city_by_source.get("poland-gdynia", set())
        if city_ids:
            gateway = GdyniaDelaysGateway(
                provider_id="poland-gdynia",
                city_ids=city_ids,
                source=gdynia_source,
                path="/poland/gdynia/realtime/trip-updates",
            )
            Handler.poland_trip_updates_gateways[gateway._path] = gateway

    LOGGER.info(
        "event=poland_gateways_configured providers=%d trip=%d vehicle=%d alerts=%d",
        len(source_groups),
        len(Handler.poland_trip_updates_gateways),
        len(Handler.poland_vehicle_positions_gateways),
        len(Handler.poland_alerts_gateways),
    )


def validate_fallback_runtime(database: Database) -> None:
    if database.meta().get("fallbackProfile") == "hybrid-only" and not hybrid_runtime_enabled():
        database.close()
        raise RuntimeUnavailable("compact fallback requires the validated hybrid shard runtime")


if __name__ == "__main__":
    logging.basicConfig(
        level=getattr(
            logging,
            os.environ.get("HALTEWECKER_LOG_LEVEL", "INFO").strip().upper(),
            logging.INFO,
        ),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    if provider_runtime_enabled():
        LOGGER.info(
            "event=provider-runtime startup=provider-only legacy_database_open=false"
        )
        database = provider_backend_from_environment()
    else:
        database_path = os.environ.get(
            "DEPARTURES_DATABASE", "/data/departures-current.sqlite"
        )
        log_memory_stage("before-db-open", database=database_path)
        database = Database(database_path)
        validate_fallback_runtime(database)
        if hybrid_runtime_enabled():
            database = hybrid_backend_from_environment(database)
        else:
            try:
                shadow_database = shadow_backend_from_environment(database)
            except RuntimeUnavailable as error:
                LOGGER.error(
                    "event=shard-shadow-runtime status=ERROR reason=%s; legacy path remains authoritative",
                    error,
                )
            else:
                if shadow_database is not None:
                    database = shadow_database
    Handler.database = database
    Handler.external_static_data = ExternalStaticData(
        STATIC_DATA_ROOT,
        database=database,
    )
    Handler.apple_store_notification_store = AppleStoreNotificationStore(
        os.environ.get(
            "APPLE_NOTIFICATION_STORE_PATH",
            DEFAULT_APPLE_NOTIFICATION_STORE_PATH,
        )
    )
    Handler.telegram_sales_notifier = TelegramSalesNotifier.from_environment()
    _configure_poland_gateways(database)
    Handler.geofox_gateway = GeofoxProxy.from_environment()
    Handler.tfl_gateway = TfLProxy.from_environment()
    Handler.translink_gateway = TransLinkProxy.from_environment()
    Handler.ttc_gateway = TTCProxy.from_environment()
    Handler.bay_area_trip_updates_gateway = BayAreaTripUpdatesProxy.from_environment(
        valid_trip_registry=lambda: database.provider_trip_registry("511-bay-area"),
        valid_stop_registry=lambda: database.provider_stop_registry("511-bay-area"),
    )
    Handler.bay_area_vehicle_positions_gateway = BayAreaVehiclePositionsProxy.from_environment(
        valid_registry=lambda: database.provider_realtime_registry("511-bay-area")
    )
    Handler.king_county_trip_updates_gateway = KingCountyTripUpdatesProxy.from_database(
        valid_trip_registry=lambda: database.provider_trip_registry("king-county-metro"),
        valid_stop_registry=lambda: database.provider_stop_registry("king-county-metro"),
    )
    Handler.king_county_vehicle_positions_gateway = KingCountyVehiclePositionsProxy.from_database(
        valid_registry=lambda: database.provider_realtime_registry("king-county-metro")
    )
    mta_ny_registry_cache = MtaNYRegistryCache()
    Handler.mta_ny_trip_updates_gateway = MtaNYTripUpdatesGateway(
        registry=lambda: mta_ny_registry_cache.get(database),
        api_key=api_key_from_environment,
    )
    Handler.mta_ny_bus_vehicle_positions_gateway = MtaNYBusVehiclePositionsGateway(
        registry=lambda: mta_ny_registry_cache.get(database),
        api_key=api_key_from_environment,
    )

    def mbta_native_trip_registry():
        trips, routes, route_by_trip = database.provider_realtime_registry("mbta-boston")
        return ({_native_id(value) for value in trips}, {_native_id(value) for value in routes}, {_native_id(key): _native_id(value) for key, value in route_by_trip.items()})

    def mbta_native_stop_registry():
        return {_native_id(value) for value in database.provider_stop_registry("mbta-boston")}

    def mbta_trip_stop_resolver(trip_ids, sequence_keys):
        internal_trips = {MBTA_NAMESPACE + trip_id for trip_id in trip_ids}
        mapping = database.provider_trip_stop_registry("mbta-boston", internal_trips)
        return {(_native_id(trip_id), sequence): _native_id(stop_id) for (trip_id, sequence), stop_id in mapping.items()}

    def mbta_trip_updates_registry():
        trips, _, route_by_trip = mbta_native_trip_registry()
        return trips, route_by_trip

    Handler.mbta_trip_updates_gateway = MBTATripUpdatesGateway(
        provider_id="mbta-boston", city_id="boston", path=MBTA_TRIP_UPDATES_PATH,
        upstream_url="https://cdn.mbta.com/realtime/TripUpdates.pb",
        trip_stop_resolver=mbta_trip_stop_resolver,
        valid_trip_registry=mbta_trip_updates_registry,
        valid_stop_registry=mbta_native_stop_registry,
        stop_id_mapper=lambda value: value, cache_ttl=15.0, max_stale=300.0,
        user_agent="HalteWecker-MBTA-GTFSRT/1.0",
    )
    Handler.mbta_vehicle_positions_gateway = MBTAVehiclePositionsGateway(
        valid_registry=lambda: (*mbta_native_trip_registry(), lambda value: value)
    )
    Handler.mbta_alerts_gateway = MBTAAlertsGateway()
    wmata_api_key = os.environ.get("WMATA_API_KEY", "").strip()
    if wmata_api_key:
        from wmata_gateway import WMATA_NAMESPACE

        def wmata_native_trip_registry():
            trip_ids: set[str] = set()
            route_ids: set[str] = set()
            routes_by_trip: dict[str, str] = {}
            for provider_id in ("wmata-bus", "wmata-rail"):
                provider_trips, provider_routes, provider_routes_by_trip = database.provider_realtime_registry(provider_id)
                trip_ids.update(provider_trips)
                route_ids.update(provider_routes)
                routes_by_trip.update(provider_routes_by_trip)
            native_trips = {value[len(WMATA_NAMESPACE):] if value.startswith(WMATA_NAMESPACE) else value for value in trip_ids}
            native_routes = {value[len(WMATA_NAMESPACE):] if value.startswith(WMATA_NAMESPACE) else value for value in route_ids}
            native_routes_by_trip = {
                (trip_id[len(WMATA_NAMESPACE):] if trip_id.startswith(WMATA_NAMESPACE) else trip_id):
                (route_id[len(WMATA_NAMESPACE):] if route_id.startswith(WMATA_NAMESPACE) else route_id)
                for trip_id, route_id in routes_by_trip.items()
            }
            return native_trips, native_routes, native_routes_by_trip

        def wmata_native_stop_registry():
            values = set()
            for provider_id in ("wmata-bus", "wmata-rail"):
                values.update(database.provider_stop_registry(provider_id))
            return {value[len(WMATA_NAMESPACE):] if value.startswith(WMATA_NAMESPACE) else value for value in values}

        def wmata_trip_stop_resolver(trip_ids, sequence_keys):
            internal_trips = {WMATA_NAMESPACE + trip_id for trip_id in trip_ids}
            mapping = {}
            for provider_id in ("wmata-bus", "wmata-rail"):
                mapping.update(database.provider_trip_stop_registry(provider_id, internal_trips))
            return {
                ((trip_id[len(WMATA_NAMESPACE):] if trip_id.startswith(WMATA_NAMESPACE) else trip_id), sequence):
                (stop_id[len(WMATA_NAMESPACE):] if stop_id.startswith(WMATA_NAMESPACE) else stop_id)
                for (trip_id, sequence), stop_id in mapping.items()
            }

        def wmata_trip_updates_registry():
            trips, _routes, route_by_trip = wmata_native_trip_registry()
            return trips, route_by_trip

        Handler.wmata_trip_updates_gateway = WMATATripUpdatesGateway(
            api_key=wmata_api_key,
            trip_stop_resolver=wmata_trip_stop_resolver,
            valid_trip_registry=wmata_trip_updates_registry,
            valid_stop_registry=wmata_native_stop_registry,
        )
        Handler.wmata_vehicle_positions_gateway = WMATAVehiclePositionsGateway(
            api_key=wmata_api_key,
            valid_registry=lambda: (*wmata_native_trip_registry(), lambda value: value),
        )
        Handler.wmata_alerts_gateway = WMATAAlertsGateway(api_key=wmata_api_key)
    stm_api_key = os.environ.get("STM_API_KEY", "").strip()
    if stm_api_key:
        def stm_native_trip_registry():
            trips, routes, route_by_trip = database.provider_realtime_registry(STM_PROVIDER_ID)
            route_metadata = database.provider_route_metadata(STM_PROVIDER_ID)
            native_trips = {_native(value, STM_NAMESPACE) for value in trips}
            native_routes = {_native(value, STM_NAMESPACE) for value in routes}
            native_routes_by_trip = {
                _native(trip_id, STM_NAMESPACE): _native(route_id, STM_NAMESPACE)
                for trip_id, route_id in route_by_trip.items()
            }
            route_types = {
                _native(route_id, STM_NAMESPACE): route_type
                for route_id, (_short_name, route_type) in route_metadata.items()
            }
            return native_trips, native_routes, native_routes_by_trip, route_types

        def stm_native_stop_registry():
            return {
                _native(value, STM_NAMESPACE)
                for value in database.provider_stop_registry(STM_PROVIDER_ID)
            }

        def stm_public_stop_registry():
            return database.city_stop_registry(STM_CITY_ID)

        def stm_stop_selector(stop_ids):
            return database.city_child_stop_ids(
                STM_CITY_ID,
                stop_ids,
                STM_NAMESPACE,
                STM_PROVIDER_ID,
            )

        def stm_route_short_registry():
            result = {}
            for route_id, (short_name, _route_type) in database.provider_route_metadata(STM_PROVIDER_ID).items():
                if short_name:
                    result.setdefault(short_name, set()).add(_native(route_id, STM_NAMESPACE))
            return result

        def stm_stop_code_registry():
            path = Path(STATIC_DATA_ROOT) / "stops" / f"{STM_CITY_ID}.json"
            try:
                records = json.loads(path.read_text(encoding="utf-8"))
            except (OSError, UnicodeDecodeError, json.JSONDecodeError):
                return {}
            result = {}
            for record in records if isinstance(records, list) else []:
                if not isinstance(record, dict):
                    continue
                stop_code = str(record.get("stopCode") or "").strip()
                stop_id = str(record.get("id") or "").strip()
                if stop_code and stop_id:
                    result.setdefault(stop_code, set()).add(stop_id)
            return result

        stm_poller = STMRealtimePoller(stm_api_key, start=True)
        Handler.stm_gateway = STMRealtimeGateway(
            poller=stm_poller,
            valid_registry=stm_native_trip_registry,
            valid_stop_registry=stm_native_stop_registry,
            public_stop_registry=stm_public_stop_registry,
            stop_selector=stm_stop_selector,
            route_short_registry=stm_route_short_registry,
            stop_code_registry=stm_stop_code_registry,
        )
    Handler.kyiv_vehicle_positions_gateway = KyivVehiclePositionsGateway(
        valid_route_registry=lambda: database.provider_route_type_registry("kyiv"),
        topology_path=(
            str(Path(STATIC_DATA_ROOT) / "radar" / "kyiv.json")
            if STATIC_DATA_ROOT
            else None
        ),
    )
    def fintraffic_city_configuration() -> tuple[set[str], dict[str, dict[str, object]]]:
        candidates = [
            Path(STATIC_DATA_ROOT) / "transit-radar-cities.json",
            Path(__file__).resolve().parents[1] / "config" / "finland-cities.json",
            Path("/app/config/finland-cities.json"),
        ]
        payload = None
        for candidate in candidates:
            try:
                payload = json.loads(candidate.read_text(encoding="utf-8"))
                break
            except (OSError, UnicodeDecodeError, json.JSONDecodeError):
                continue
        city_ids: set[str] = set()
        regions: dict[str, dict[str, object]] = {}
        if isinstance(payload, list):
            payload = {"cities": payload}
        for city in (payload or {}).get("cities", []) if isinstance(payload, dict) else []:
            if not isinstance(city, dict):
                continue
            if "appCityID" in city:
                city_id = str(city.get("appCityID", ""))
                providers = city.get("providers", [])
                for provider in providers if isinstance(providers, list) else []:
                    if isinstance(provider, dict) and provider.get("adapter") == "fintraffic":
                        city_ids.add(city_id)
                        region = provider.get("region")
                        if isinstance(region, dict):
                            regions[city_id] = region
                        break
            elif isinstance(city.get("id"), str):
                radar = city.get("transitRadar")
                if isinstance(radar, dict) and radar.get("adapter") == "fintraffic":
                    city_id = str(city["id"])
                    city_ids.add(city_id)
                    region = radar.get("region")
                    if isinstance(region, dict):
                        regions[city_id] = region
        return city_ids, regions

    fintraffic_city_ids, fintraffic_city_regions = fintraffic_city_configuration()
    Handler.fintraffic_trip_updates_gateway = FintrafficTripUpdatesGateway.from_environment(
        city_ids=fintraffic_city_ids,
        context_registry=lambda city_id: database.fintraffic_provider_contexts(city_id),
    )
    Handler.fintraffic_vehicle_positions_gateway = FintrafficVehiclePositionsGateway.from_environment(
        city_ids=fintraffic_city_ids,
        city_regions=fintraffic_city_regions,
        context_registry=lambda city_id: database.fintraffic_provider_contexts(city_id),
    )

    def australia_city_configuration(
        adapter: str,
        provider_id: str | None = None,
    ) -> tuple[set[str], dict[str, dict[str, object]]]:
        candidates = [
            Path(STATIC_DATA_ROOT) / "transit-radar-cities.json",
            Path("/data/current/transit-radar-cities.json"),
        ]
        payload: object = None
        for candidate in candidates:
            try:
                payload = json.loads(candidate.read_text(encoding="utf-8"))
                break
            except (OSError, UnicodeDecodeError, json.JSONDecodeError):
                continue

        city_ids: set[str] = set()
        regions: dict[str, dict[str, object]] = {}
        for city in (payload or {}).get("cities", []) if isinstance(payload, dict) else []:
            if not isinstance(city, dict):
                continue
            city_id = str(city.get("appCityID", "")).strip()
            providers = city.get("providers", [])
            for provider in providers if isinstance(providers, list) else []:
                if not isinstance(provider, dict) or provider.get("adapter") != adapter:
                    continue
                if provider_id is not None and str(provider.get("providerID", "")) != provider_id:
                    continue
                region = provider.get("region")
                if city_id and isinstance(region, dict):
                    city_ids.add(city_id)
                    regions[city_id] = region
                break
        return city_ids, regions

    seq_city_ids, seq_city_regions = australia_city_configuration("translinkSEQ")
    if seq_city_ids:
        seq_trip_transport = PublicGTFSRealtimeHTTPTransport(
            "HalteWecker-TranslinkSEQ-GTFSRT/1.0"
        )
        seq_vehicle_transport = PublicGTFSRealtimeHTTPTransport(
            "HalteWecker-TranslinkSEQ-GTFSRT/1.0"
        )
        Handler.australia_seq_trip_updates_gateway = GTFSRealtimeTripUpdatesGateway(
            provider_id=AUSTRALIA_SEQ_PROVIDER_ID,
            city_ids=seq_city_ids,
            context_registry=lambda city_id: database.external_gtfs_provider_contexts(
                city_id,
                AUSTRALIA_SEQ_PROVIDER_ID,
            ),
            transport=seq_trip_transport,
            upstream_url=AUSTRALIA_SEQ_TRIP_UPDATES_UPSTREAM,
            path=AUSTRALIA_SEQ_TRIP_UPDATES_PATH,
            strict_static_join=True,
        )
        Handler.australia_seq_vehicle_positions_gateway = GTFSRealtimeVehiclePositionsGateway(
            provider_id=AUSTRALIA_SEQ_PROVIDER_ID,
            city_ids=seq_city_ids,
            city_regions=seq_city_regions,
            context_registry=lambda city_id: database.external_gtfs_provider_contexts(
                city_id,
                AUSTRALIA_SEQ_PROVIDER_ID,
            ),
            transport=seq_vehicle_transport,
            upstream_url=AUSTRALIA_SEQ_VEHICLE_POSITIONS_UPSTREAM,
            path=AUSTRALIA_SEQ_VEHICLE_POSITIONS_PATH,
            strict_static_join=True,
        )

    adelaide_city_ids, adelaide_city_regions = australia_city_configuration("adelaideMetro")
    if adelaide_city_ids:
        adelaide_trip_transport = PublicGTFSRealtimeHTTPTransport(
            "HalteWecker-AdelaideMetro-GTFSRT/1.0"
        )
        adelaide_vehicle_transport = PublicGTFSRealtimeHTTPTransport(
            "HalteWecker-AdelaideMetro-GTFSRT/1.0"
        )
        Handler.australia_adelaide_trip_updates_gateway = GTFSRealtimeTripUpdatesGateway(
            provider_id=AUSTRALIA_ADELAIDE_PROVIDER_ID,
            city_ids=adelaide_city_ids,
            context_registry=lambda city_id: database.external_gtfs_provider_contexts(
                city_id,
                AUSTRALIA_ADELAIDE_PROVIDER_ID,
            ),
            transport=adelaide_trip_transport,
            upstream_url=AUSTRALIA_ADELAIDE_TRIP_UPDATES_UPSTREAM,
            path=AUSTRALIA_ADELAIDE_TRIP_UPDATES_PATH,
            strict_static_join=True,
        )
        Handler.australia_adelaide_vehicle_positions_gateway = GTFSRealtimeVehiclePositionsGateway(
            provider_id=AUSTRALIA_ADELAIDE_PROVIDER_ID,
            city_ids=adelaide_city_ids,
            city_regions=adelaide_city_regions,
            context_registry=lambda city_id: database.external_gtfs_provider_contexts(
                city_id,
                AUSTRALIA_ADELAIDE_PROVIDER_ID,
            ),
            transport=adelaide_vehicle_transport,
            upstream_url=AUSTRALIA_ADELAIDE_VEHICLE_POSITIONS_UPSTREAM,
            path=AUSTRALIA_ADELAIDE_VEHICLE_POSITIONS_PATH,
            strict_static_join=True,
        )

    nsw_city_ids, nsw_city_regions = australia_city_configuration(
        "externalGTFS",
        provider_id=AUSTRALIA_NSW_PROVIDER_ID,
    )
    if nsw_city_ids:
        nsw_trip_transport = PublicGTFSRealtimeHTTPTransport.from_environment(
            "HalteWecker-TransportNSW-GTFSRT/1.0",
            api_key_env="NSW_API_TOKEN",
            header_name="Authorization",
            header_prefix="apikey ",
        )
        nsw_vehicle_transport = PublicGTFSRealtimeHTTPTransport.from_environment(
            "HalteWecker-TransportNSW-GTFSRT/1.0",
            api_key_env="NSW_API_TOKEN",
            header_name="Authorization",
            header_prefix="apikey ",
        )
        if nsw_trip_transport is not None and nsw_vehicle_transport is not None:
            Handler.australia_nsw_trip_updates_gateway = GTFSRealtimeTripUpdatesGateway(
                provider_id=AUSTRALIA_NSW_PROVIDER_ID,
                city_ids=nsw_city_ids,
                context_registry=lambda city_id: database.external_gtfs_provider_contexts(
                    city_id,
                    AUSTRALIA_NSW_PROVIDER_ID,
                ),
                transport=nsw_trip_transport,
                upstream_url=AUSTRALIA_NSW_TRIP_UPDATES_UPSTREAM,
                path=AUSTRALIA_NSW_TRIP_UPDATES_PATH,
                strict_static_join=True,
            )
            Handler.australia_nsw_vehicle_positions_gateway = GTFSRealtimeVehiclePositionsGateway(
                provider_id=AUSTRALIA_NSW_PROVIDER_ID,
                city_ids=nsw_city_ids,
                city_regions=nsw_city_regions,
                context_registry=lambda city_id: database.external_gtfs_provider_contexts(
                    city_id,
                    AUSTRALIA_NSW_PROVIDER_ID,
                ),
                transport=nsw_vehicle_transport,
                upstream_url=AUSTRALIA_NSW_VEHICLE_POSITIONS_UPSTREAM,
                path=AUSTRALIA_NSW_VEHICLE_POSITIONS_PATH,
                strict_static_join=True,
            )
    canberra_city_ids, canberra_city_regions = australia_city_configuration(
        "externalGTFS",
        provider_id=AUSTRALIA_CANBERRA_PROVIDER_ID,
    )
    if canberra_city_ids:
        canberra_trip_transport = PublicGTFSRealtimeHTTPTransport.from_basic_auth_environment(
            "HalteWecker-TransportCanberra-GTFSRT/1.0",
            client_id_env="CANBERRA_CLIENT_ID",
            client_secret_env="CANBERRA_CLIENT_SECRET",
        )
        canberra_vehicle_transport = PublicGTFSRealtimeHTTPTransport.from_basic_auth_environment(
            "HalteWecker-TransportCanberra-GTFSRT/1.0",
            client_id_env="CANBERRA_CLIENT_ID",
            client_secret_env="CANBERRA_CLIENT_SECRET",
        )
        if canberra_trip_transport is not None and canberra_vehicle_transport is not None:
            Handler.australia_canberra_trip_updates_gateway = GTFSRealtimeTripUpdatesGateway(
                provider_id=AUSTRALIA_CANBERRA_PROVIDER_ID,
                city_ids=canberra_city_ids,
                context_registry=lambda city_id: database.external_gtfs_provider_contexts(
                    city_id,
                    AUSTRALIA_CANBERRA_PROVIDER_ID,
                ),
                transport=canberra_trip_transport,
                upstream_url=AUSTRALIA_CANBERRA_TRIP_UPDATES_UPSTREAM,
                path=AUSTRALIA_CANBERRA_TRIP_UPDATES_PATH,
                strict_static_join=True,
            )
            Handler.australia_canberra_vehicle_positions_gateway = GTFSRealtimeVehiclePositionsGateway(
                provider_id=AUSTRALIA_CANBERRA_PROVIDER_ID,
                city_ids=canberra_city_ids,
                city_regions=canberra_city_regions,
                context_registry=lambda city_id: database.external_gtfs_provider_contexts(
                    city_id,
                    AUSTRALIA_CANBERRA_PROVIDER_ID,
                ),
                transport=canberra_vehicle_transport,
                upstream_url=AUSTRALIA_CANBERRA_VEHICLE_POSITIONS_UPSTREAM,
                path=AUSTRALIA_CANBERRA_VEHICLE_POSITIONS_PATH,
                strict_static_join=True,
            )
    queensland_manifest_payload: object = None
    for candidate in (
        Path(STATIC_DATA_ROOT) / "transit-radar-cities.json",
        Path("/data/current/transit-radar-cities.json"),
    ):
        try:
            queensland_manifest_payload = json.loads(candidate.read_text(encoding="utf-8"))
            break
        except (OSError, UnicodeDecodeError, json.JSONDecodeError):
            continue
    queensland_city_configuration: dict[str, tuple[set[str], dict[str, dict[str, object]]]] = {}
    for city in (queensland_manifest_payload or {}).get("cities", []) if isinstance(queensland_manifest_payload, dict) else []:
        if not isinstance(city, dict):
            continue
        city_id = str(city.get("appCityID", "")).strip()
        providers = city.get("providers", [])
        for provider in providers if isinstance(providers, list) else []:
            if not isinstance(provider, dict) or provider.get("adapter") != "translinkQueensland":
                continue
            provider_id = str(provider.get("providerID", "")).strip()
            if not city_id or provider_id not in AUSTRALIA_QUEENSLAND_REALTIME:
                continue
            city_ids, regions = queensland_city_configuration.setdefault(
                provider_id, (set(), {})
            )
            city_ids.add(city_id)
            region = provider.get("region")
            if isinstance(region, dict):
                regions[city_id] = region
            break

    for provider_id, (city_ids, city_regions) in queensland_city_configuration.items():
        feed = AUSTRALIA_QUEENSLAND_REALTIME[provider_id]
        trip_path = f"{feed['path_prefix']}/trip-updates"
        vehicle_path = f"{feed['path_prefix']}/vehicle-positions"
        user_agent = f"HalteWecker-{provider_id}-GTFSRT/1.0"
        Handler.australia_queensland_trip_updates_gateways[provider_id] = GTFSRealtimeTripUpdatesGateway(
            provider_id=provider_id,
            city_ids=city_ids,
            context_registry=lambda city_id, provider_id=provider_id: database.external_gtfs_provider_contexts(
                city_id,
                provider_id,
            ),
            transport=PublicGTFSRealtimeHTTPTransport(user_agent),
            upstream_url=str(feed["trip_updates"]),
            path=trip_path,
            strict_static_join=True,
        )
        Handler.australia_queensland_vehicle_positions_gateways[provider_id] = GTFSRealtimeVehiclePositionsGateway(
            provider_id=provider_id,
            city_ids=city_ids,
            city_regions=city_regions,
            context_registry=lambda city_id, provider_id=provider_id: database.external_gtfs_provider_contexts(
                city_id,
                provider_id,
            ),
            transport=PublicGTFSRealtimeHTTPTransport(user_agent),
            upstream_url=str(feed["vehicle_positions"]),
            path=vehicle_path,
            strict_static_join=True,
        )
    ThreadingHTTPServer(("0.0.0.0", int(os.environ.get("PORT", "8080"))), Handler).serve_forever()
