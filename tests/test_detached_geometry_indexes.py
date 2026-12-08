from __future__ import annotations

import csv
import hashlib
import json
import os
import tempfile
import unittest
import zipfile
from io import StringIO
from pathlib import Path

from scripts.build_detached_geometry_indexes import build_detached_indexes


def _write_minimal_geometry_feed(path: Path) -> None:
    tables = {
        "agency.txt": [
            {"agency_id": "agency-1", "agency_name": "Test Transit"},
        ],
        "routes.txt": [
            {
                "route_id": "route-1", "agency_id": "agency-1", "route_short_name": "1",
                "route_long_name": "Test route", "route_type": "3",
            },
        ],
        "trips.txt": [
            {
                "route_id": "route-1", "service_id": "service-1", "trip_id": "trip-1",
                "direction_id": "0", "trip_headsign": "Terminal", "shape_id": "shape-1",
            },
        ],
        "stops.txt": [
            {"stop_id": "stop-1", "stop_name": "Start", "stop_lat": "51.2000", "stop_lon": "6.8000"},
            {"stop_id": "stop-2", "stop_name": "Middle", "stop_lat": "51.2005", "stop_lon": "6.8100"},
            {"stop_id": "stop-3", "stop_name": "End", "stop_lat": "51.2000", "stop_lon": "6.8200"},
        ],
        "stop_times.txt": [
            {"trip_id": "trip-1", "arrival_time": f"08:{index * 5:02d}:00",
             "departure_time": f"08:{index * 5:02d}:00", "stop_id": f"stop-{index + 1}",
             "stop_sequence": str(index + 1)}
            for index in range(3)
        ],
        "shapes.txt": [
            {"shape_id": "shape-1", "shape_pt_lat": latitude, "shape_pt_lon": longitude,
             "shape_pt_sequence": str(index + 1)}
            for index, (latitude, longitude) in enumerate((
                ("51.2000", "6.8000"), ("51.2003", "6.8050"), ("51.2005", "6.8100"),
                ("51.2003", "6.8150"), ("51.2000", "6.8200"),
            ))
        ],
        "calendar.txt": [
            {"service_id": "service-1", "monday": "1", "tuesday": "1", "wednesday": "1",
             "thursday": "1", "friday": "1", "saturday": "1", "sunday": "1",
             "start_date": "20261201", "end_date": "20261231"},
        ],
        "calendar_dates.txt": [],
        "feed_info.txt": [
            {"feed_publisher_name": "Test Transit", "feed_publisher_url": "https://example.test",
             "feed_lang": "en", "feed_version": "test-detached-2026",
             "feed_start_date": "20261201", "feed_end_date": "20261231"},
        ],
    }
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as archive:
        for name, rows in tables.items():
            if not rows:
                continue
            output = StringIO(newline="")
            writer = csv.DictWriter(output, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)
            archive.writestr(name, output.getvalue())


@unittest.skipUnless(
    os.environ.get("ROUTERECALL_API_ROOT"),
    "requires the read-only local RouteRecall API checkout",
)
class DetachedGeometryIndexTests(unittest.TestCase):
    def test_build_seals_actual_importer_output_without_current_pointer(self) -> None:
        route_recall_root = Path(os.environ["ROUTERECALL_API_ROOT"]).resolve()
        registry_path = route_recall_root / "config" / "routerecall-geometry-providers.json"
        registry = json.loads(registry_path.read_text(encoding="utf-8"))
        provider_id = next(
            row["providerID"] for row in registry["providers"] if row.get("enabled") is True
        )

        with tempfile.TemporaryDirectory(prefix="haltewecker-detached-geometry-test-") as temporary:
            root = Path(temporary)
            archive_directory = root / "inputs"
            archive_directory.mkdir()
            archive_path = archive_directory / f"{provider_id}.zip"
            _write_minimal_geometry_feed(archive_path)
            archive_sha = hashlib.sha256(archive_path.read_bytes()).hexdigest()
            output_root = root / "detached-indexes"

            report = build_detached_indexes(
                route_recall_root=route_recall_root,
                registry_path=registry_path,
                archive_directory=archive_directory,
                output_root=output_root,
                provider_ids=(provider_id,),
            )

            self.assertFalse(report["activationPerformed"])
            self.assertGreater(report["actualOutputAllocatedBytes"], 0)
            self.assertGreaterEqual(report["freeBytesAfter"], report["minimumFreeBytes"])
            self.assertEqual(report["providers"][0]["archiveSHA256"], archive_sha)
            self.assertTrue(report["providers"][0]["databaseSHA256"])
            self.assertEqual(report["providers"][0]["geometryEvidence"]["status"], "verified")
            self.assertTrue(report["providers"][0]["plannerSelfCheck"]["indexReuseAllowed"])
            self.assertFalse((output_root / provider_id / "current").exists())
            self.assertFalse((output_root / provider_id / "current").is_symlink())
            self.assertEqual(list(output_root.rglob(".staging-*")), [])

    def test_builder_refuses_to_overwrite_an_existing_output(self) -> None:
        route_recall_root = Path(os.environ["ROUTERECALL_API_ROOT"]).resolve()
        registry_path = route_recall_root / "config" / "routerecall-geometry-providers.json"
        with tempfile.TemporaryDirectory(prefix="haltewecker-detached-geometry-test-") as temporary:
            root = Path(temporary)
            archive_directory = root / "inputs"
            archive_directory.mkdir()
            output_root = root / "existing-output"
            output_root.mkdir()
            marker = output_root / "keep.txt"
            marker.write_text("user data", encoding="utf-8")
            registry = json.loads(registry_path.read_text(encoding="utf-8"))
            provider_id = next(
                row["providerID"] for row in registry["providers"] if row.get("enabled") is True
            )

            with self.assertRaisesRegex(ValueError, "new path"):
                build_detached_indexes(
                    route_recall_root=route_recall_root,
                    registry_path=registry_path,
                    archive_directory=archive_directory,
                    output_root=output_root,
                    provider_ids=(provider_id,),
                )
            self.assertEqual(marker.read_text(encoding="utf-8"), "user data")


if __name__ == "__main__":
    unittest.main()
