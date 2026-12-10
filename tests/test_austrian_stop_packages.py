import io
import json
import sys
import tempfile
import unittest
import zipfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

from build_stop_packages import (
    build_austrian_stop_packages,
    load_cities,
    merge_manifest_entries,
    transit_radar_manifest,
)


class AustrianStopPackageTests(unittest.TestCase):
    def test_wien_static_departures_are_not_advertised_as_oebb_realtime(self) -> None:
        cities = load_cities(Path(__file__).resolve().parents[1] / "config" / "cities.json")
        manifest = transit_radar_manifest(cities, skip_auto_radar_stops=True)
        self.assertNotIn("wien", [city["appCityID"] for city in manifest["cities"]])
        wien = next(city for city in cities if city["id"] == "wien")
        self.assertTrue(wien["staticDepartures"])
        self.assertNotIn("transitRadar", wien)
        st_poelten = next(city for city in cities if city["id"] == "st-poelten")
        self.assertEqual(st_poelten["transitRadar"]["adapter"], "oebb")
        self.assertTrue(st_poelten["transitRadar"]["supportsRealtimeDelay"])

    def test_manifest_merge_rejects_duplicate_city_id_with_sources(self) -> None:
        manifest: list[dict[str, object]] = []
        sources: dict[str, str] = {}
        merge_manifest_entries(
            manifest,
            [{"id": "wien"}],
            source="German GTFS branch (config/cities.json)",
            sources_by_city_id=sources,
        )
        with self.assertRaisesRegex(
            ValueError,
            "wien.*German GTFS branch.*Austrian GTFS branch",
        ):
            merge_manifest_entries(
                manifest,
                [{"id": "wien"}],
                source="Austrian GTFS branch (config/cities.json)",
                sources_by_city_id=sources,
            )

    def test_austrian_gtfs_mode_writes_radius_package(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            archive_path = Path(temp) / "austria.zip"
            with zipfile.ZipFile(archive_path, "w") as archive:
                archive.writestr("stops.txt", "stop_id,stop_name,stop_lat,stop_lon\n8103000,Wien Hbf,48.1855,16.3753\n")
            with zipfile.ZipFile(archive_path) as archive:
                manifest = build_austrian_stop_packages(archive, [{
                    "id": "wien", "name": "Wien", "aliases": [],
                    "latitude": 48.2082, "longitude": 16.3738,
                    "radiusMeters": 5_000, "packageMode": "austrian"
                }], Path(temp) / "out")

            self.assertEqual(manifest[0]["stopCount"], 1)
            payload = json.loads((Path(temp) / "out" / "stops" / "wien.json").read_text())
            self.assertEqual(payload[0]["id"], "8103000")

    def test_austrian_station_keeps_distinct_platform_ids_and_hierarchy(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            archive_path = root / "linz.zip"
            with zipfile.ZipFile(archive_path, "w") as archive:
                archive.writestr(
                    "stops.txt",
                    "stop_id,stop_name,stop_lat,stop_lon,location_type,parent_station,platform_code\n"
                    "at:44:41072:4,Linz Hbf,48.2904,14.2914,1,,\n"
                    "at:44:41072:5,Linz Hbf,48.2904,14.2914,1,,\n"
                    "at:44:41072:0:11,Linz Hbf,48.2904,14.2914,0,at:44:41072:4,11\n"
                    "at:44:41072:0:12,Linz Hbf,48.2904,14.2914,0,at:44:41072:4,12\n",
                )
            city = {
                "id": "linz", "name": "Linz", "aliases": [],
                "latitude": 48.3069, "longitude": 14.2858,
                "radiusMeters": 5_000, "packageMode": "austrian",
            }
            source = {
                "id": "linz-ag", "datasetId": 69, "identifierPrefix": "linz-ag:",
                "cities": ["linz"], "linzPriority": 1,
            }
            from build_stop_packages import build_austrian_stop_packages_from_sources

            with zipfile.ZipFile(archive_path) as archive:
                build_austrian_stop_packages_from_sources(
                    {"linz-ag": archive}, [city], root / "output", [source],
                )
            stops = json.loads((root / "output/stops/linz.json").read_text())

            self.assertEqual({stop["id"] for stop in stops}, {
                "linz-ag:at:44:41072:4",
                "linz-ag:at:44:41072:5",
                "linz-ag:at:44:41072:0:11",
                "linz-ag:at:44:41072:0:12",
            })
            by_id = {stop["id"]: stop for stop in stops}
            for suffix in ("11", "12"):
                platform = by_id[f"linz-ag:at:44:41072:0:{suffix}"]
                self.assertEqual(platform["parentStation"], "linz-ag:at:44:41072:4")
                self.assertEqual(platform["platform"], suffix)
                self.assertEqual(platform["sourceStopIDs"], [platform["id"]])


if __name__ == "__main__":
    unittest.main()
