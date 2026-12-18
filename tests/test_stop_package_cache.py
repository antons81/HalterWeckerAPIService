import io
import json
import hashlib
import tempfile
import unittest
import zipfile
from contextlib import redirect_stdout
from pathlib import Path
from unittest import mock

from scripts.build_stop_packages import (
    build_nl_departure_index,
    build_nl_route_index,
    build_nl_stop_packages,
    build_stop_packages,
    german_stop_package_generator_fingerprint,
    main as build_stop_packages_main,
)
from scripts.stop_package_cache import GermanStopPackageCache
from scripts.regional_stop_package_cache import cached_regional_packages, regional_package_cache_key
from scripts.cached_build_stop_packages import main as cached_build_main
from scripts import build_stop_packages as builders


class GermanStopPackageCacheTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary.name)
        self.cache = GermanStopPackageCache(self.root / "cache", "a" * 64)

    def tearDown(self):
        self.temporary.cleanup()

    def test_regional_cache_reuses_complete_outputs_without_shared_inodes(self):
        archive_path = self.root / "netherlands.zip"
        with zipfile.ZipFile(archive_path, "w") as archive:
            for name, content in {
                "stops.txt": "stop_id,stop_name,stop_lat,stop_lon\ns1,Town Center,0,0\n",
                "routes.txt": "route_id,route_short_name,route_type\nr1,1,3\n",
                "trips.txt": "route_id,service_id,trip_id,trip_headsign\nr1,svc,t1,Town\n",
                "stop_times.txt": "trip_id,arrival_time,departure_time,stop_id,stop_sequence\nt1,10:00:00,10:00:00,s1,1\n",
                "calendar_dates.txt": "service_id,date,exception_type\n",
            }.items():
                archive.writestr(name, content)
            from datetime import datetime
            from zoneinfo import ZoneInfo
            day = datetime.now(ZoneInfo("Europe/Amsterdam")).strftime("%Y%m%d")
            archive.writestr("calendar.txt",
                "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n"
                f"svc,1,1,1,1,1,1,1,{day},{day}\n")
        cities = [{"id": "town", "name": "Town", "latitude": 0.0, "longitude": 0.0,
                   "radiusMeters": 1000, "transitRadar": {"adapter": "netherlands"}}]
        calls = []

        def run(output, configured_cities):
            with zipfile.ZipFile(archive_path) as archive:
                def build(target):
                    calls.append(True)
                    result = build_nl_stop_packages(archive, configured_cities, target)
                    build_nl_route_index(archive, configured_cities, target)
                    build_nl_departure_index(archive, configured_cities, target)
                    return result
                return cached_regional_packages(
                    "netherlands", [("netherlands", archive)], configured_cities, {},
                    output, self.root / "cache", build, include_departures=True)

        cold, warm = self.root / "cold", self.root / "warm"
        self.assertEqual(run(cold, cities), run(warm, cities))
        self.assertEqual(len(calls), 1)
        for directory in ("stops", "routes", "departures"):
            first, second = cold / directory / "town.json", warm / directory / "town.json"
            self.assertEqual(first.read_bytes(), second.read_bytes())
            self.assertFalse(first.samefile(second))
        (warm / "routes" / "town.json").write_text("changed")
        third = self.root / "third"
        run(third, cities)
        self.assertEqual(len(calls), 1)
        self.assertEqual((cold / "routes" / "town.json").read_bytes(),
                         (third / "routes" / "town.json").read_bytes())
        run(self.root / "different", [{**cities[0], "radiusMeters": 1200}])
        self.assertEqual(len(calls), 2)

    def test_cached_entrypoint_runs_dutch_stages_once(self):
        archive_path = self.root / "feed.zip"
        with zipfile.ZipFile(archive_path, "w") as archive:
            archive.writestr("stops.txt", "stop_id,stop_name,stop_lat,stop_lon\ns1,Town,0,0\n")
        cities = [{"id": "town", "name": "Town", "latitude": 0.0, "longitude": 0.0,
                   "radiusMeters": 1000, "transitRadar": {"adapter": "netherlands"}}]
        stages = []

        def standard_entrypoint(_argv):
            output = self.root / f"output-{len(stages)}"
            with zipfile.ZipFile(archive_path) as archive:
                result = builders.build_nl_stop_packages(archive, cities, output)
                builders.build_nl_route_index(archive, cities, output)
                builders.build_nl_departure_index(archive, cities, output)
                return result

        original_stops = builders.build_nl_stop_packages
        def build_stops(*args):
            stages.append("stops")
            return original_stops(*args)

        arguments = ["--gtfs-url", str(archive_path), "--gtfs-cache-root", str(self.root / "cache" / "gtfs")]
        with mock.patch.object(builders, "main", side_effect=standard_entrypoint), \
                mock.patch.object(builders, "build_nl_stop_packages", side_effect=build_stops), \
                mock.patch.object(builders, "build_nl_route_index", side_effect=lambda *_: stages.append("routes")), \
                mock.patch.object(builders, "build_nl_departure_index", side_effect=lambda *_: stages.append("departures")):
            cached_build_main(arguments)
            cached_build_main(arguments)
        self.assertEqual(stages, ["stops", "routes", "departures"])

    def test_stop_only_keys_ignore_schedule_but_detect_stop_changes(self):
        def key(name, stops, schedule):
            path = self.root / name
            with zipfile.ZipFile(path, "w") as archive:
                archive.writestr("stops.txt", stops)
                archive.writestr("trips.txt", schedule)
            with zipfile.ZipFile(path) as archive:
                return regional_package_cache_key("swiss", [("swiss", archive)], [], {})

        original = key("original.zip", "stop_id,stop_name\ns1,One\n", "old schedule")
        self.assertEqual(original, key("schedule.zip", "stop_id,stop_name\ns1,One\n", "new schedule"))
        self.assertNotEqual(original, key("stops.zip", "stop_id,stop_name\ns1,Two\n", "old schedule"))

    def test_key_ignores_row_order_and_depends_on_generator_and_inputs(self):
        stops = [{"id": "b", "name": "B"}, {"id": "a", "name": "A"}]
        cities = [{"id": "city", "radius": 4}]
        municipalities = [{"code": "001", "name": "Name"}]
        key = self.cache.key(stops, cities, municipalities)
        self.assertEqual(key, self.cache.key(list(reversed(stops)), cities, municipalities))
        self.assertNotEqual(key, self.cache.key(stops, cities, [{"code": "001", "name": "Changed"}]))
        next_generator = GermanStopPackageCache(self.root / "cache", "b" * 64)
        self.assertNotEqual(key, next_generator.key(stops, cities, municipalities))

    def test_verified_package_hit_reuses_immutable_inodes_and_preserves_old_key(self):
        old_output = self.root / "old" / "stop-data"
        (old_output / "stops").mkdir(parents=True)
        package = old_output / "stops" / "city.json"
        package.write_text('[{"id":"stop-1"}]')
        manifest = [{"id": "city", "url": "stops/city.json"}]
        package_stops = {"city": [{"id": "stop-1"}]}
        key = self.cache.key([{"id": "stop-1"}], [{"id": "city"}], [{"code": "001"}])
        self.assertEqual("stored", self.cache.store(key, old_output, manifest, 0, package_stops))
        self.assertFalse(package.stat().st_mode & 0o222)

        new_output = self.root / "new" / "stop-data"
        with mock.patch.object(
            self.cache, "_digest", side_effect=AssertionError("warm cache must not rehash packages"),
        ):
            result, status = self.cache.load(key, new_output)
        self.assertEqual("hit", status)
        self.assertEqual((manifest, 0, package_stops), result)
        reused = new_output / "stops" / "city.json"
        self.assertEqual(package.stat().st_ino, reused.stat().st_ino)
        self.assertEqual(package.read_bytes(), reused.read_bytes())

        next_key = self.cache.key([{"id": "stop-2"}], [{"id": "city"}], [{"code": "001"}])
        next_output = self.root / "next" / "stop-data"
        (next_output / "stops").mkdir(parents=True)
        (next_output / "stops" / "city.json").write_text("[]")
        self.assertEqual("stored", self.cache.store(next_key, next_output, manifest, 0, {}))
        self.assertEqual(
            {key, next_key},
            {path.name for path in self.cache.root.iterdir() if path.is_dir()},
        )

    def test_real_german_builder_output_matches_warm_cache(self):
        stops = [{
            "id": "stop-1",
            "name": "Town Center",
            "searchName": "town center",
            "latitude": 0.0,
            "longitude": 0.0,
        }]
        cities = [{
            "id": "town",
            "name": "Town",
            "latitude": 0.0,
            "longitude": 0.0,
            "radiusMeters": 100,
        }]
        municipalities = [{
            "code": "001",
            "name": "Town",
            "state": "Test",
            "bbox": [-1.0, -1.0, 1.0, 1.0],
            "geometry": {
                "type": "Polygon",
                "coordinates": [[[-1, -1], [1, -1], [1, 1], [-1, 1], [-1, -1]]],
            },
        }]
        generator_fingerprint = german_stop_package_generator_fingerprint()
        cache = GermanStopPackageCache(self.root / "cache", generator_fingerprint)
        key = cache.key(stops, cities, municipalities)

        cold_output = self.root / "cold" / "stop-data"
        cold_output.mkdir(parents=True)
        cold_result = build_stop_packages(stops, cities, municipalities, cold_output)
        self.assertEqual("stored", cache.store(key, cold_output, *cold_result))

        warm_output = self.root / "warm" / "stop-data"
        warm_output.mkdir(parents=True)
        warm_result, status = cache.load(key, warm_output)
        self.assertEqual("hit", status)
        self.assertEqual(cold_result, warm_result)
        self.assertEqual(
            (cold_output / "stops" / "town.json").read_bytes(),
            (warm_output / "stops" / "town.json").read_bytes(),
        )

    def test_cache_budget_skips_new_generation_without_deleting_old_data(self):
        output = self.root / "first" / "stop-data"
        (output / "stops").mkdir(parents=True)
        (output / "stops" / "city.json").write_text("[]")
        key = self.cache.key([{"id": "s1"}], [{"id": "c"}], [{"code": "1"}])
        self.assertEqual("stored", self.cache.store(key, output, [], 0, {}))
        existing = self.cache.root / key / "cache-receipt.json"
        original = existing.read_bytes()

        self.cache.max_cache_bytes = 1
        new_output = self.root / "second" / "stop-data"
        (new_output / "stops").mkdir(parents=True)
        (new_output / "stops" / "city.json").write_text("[]")
        new_key = self.cache.key([{"id": "s2"}], [{"id": "c"}], [{"code": "1"}])
        self.assertEqual(
            "cache-budget-exceeded",
            self.cache.store(new_key, new_output, [], 0, {}),
        )
        self.assertEqual(original, existing.read_bytes())
        self.assertFalse((self.cache.root / new_key).exists())

    def test_route_catalog_cache_hits_only_for_same_archive_and_stop_scope(self):
        source_sha256 = "f" * 64
        stop_ids = {"stop-1", "stop-2"}
        lines = {
            "stop-1": {
                "route-1": {"routeID": "route-1", "names": ["1"], "routeType": 3},
            },
        }
        self.assertEqual(
            "stored",
            self.cache.store_route_catalog(source_sha256, stop_ids, 1, lines),
        )
        cached, status = self.cache.load_route_catalog(source_sha256, stop_ids, 1)
        self.assertEqual((lines, "hit"), (cached, status))
        self.assertEqual(
            (None, "not-found"),
            self.cache.load_route_catalog("e" * 64, stop_ids, 1),
        )
        self.assertEqual(
            (None, "not-found"),
            self.cache.load_route_catalog(source_sha256, {"stop-1"}, 1),
        )

    def test_corrupt_receipt_or_package_fails_closed(self):
        output = self.root / "old" / "stop-data"
        (output / "stops").mkdir(parents=True)
        (output / "stops" / "city.json").write_text("[]")
        key = self.cache.key([{"id": "s"}], [{"id": "c"}], [{"code": "1"}])
        self.cache.store(key, output, [], 0, {})
        cached = self.cache.root / key / "stops" / "city.json"
        cached.chmod(0o644)
        cached.write_text("corrupt")
        result, status = self.cache.load(key, self.root / "new" / "stop-data")
        self.assertIsNone(result)
        self.assertEqual("invalid", status)

    def test_conflicting_duplicate_stop_identity_disables_cache_key(self):
        with self.assertRaisesRegex(ValueError, "conflicting duplicate"):
            self.cache.key(
                [{"id": "same", "name": "A"}, {"id": "same", "name": "B"}],
                [{"id": "city"}],
                [{"code": "001"}],
            )

    def test_pipeline_second_identical_run_skips_heavy_german_package_builder(self):
        archive_path = self.root / "german.zip"
        with zipfile.ZipFile(archive_path, "w") as archive:
            archive.writestr(
                "stops.txt",
                "stop_id,stop_name,stop_lat,stop_lon\n"
                "stop-1,Town Center,0.0,0.0\n",
            )
            archive.writestr("routes.txt", "route_id,route_short_name,route_type\nr1,1,3\n")
            archive.writestr("trips.txt", "route_id,service_id,trip_id,trip_headsign\nr1,s,t1,Town\n")
            archive.writestr(
                "stop_times.txt",
                "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"
                "t1,10:00:00,10:00:00,stop-1,1\n",
            )
        with archive_path.open("rb") as stream:
            archive_sha256 = hashlib.file_digest(stream, "sha256").hexdigest()
        cities_path = self.root / "cities.json"
        cities_path.write_text(json.dumps([{
            "id": "town",
            "name": "Town",
            "latitude": 0.0,
            "longitude": 0.0,
            "radiusMeters": 1000,
            "packageMode": "german",
        }]), encoding="utf-8")
        municipalities = [{
            "code": "001",
            "name": "Town",
            "state": "Test",
            "bbox": [-1.0, -1.0, 1.0, 1.0],
            "geometry": {
                "type": "Polygon",
                "coordinates": [[[-1, -1], [1, -1], [1, 1], [-1, 1], [-1, -1]]],
            },
        }]

        def arguments(output: Path) -> list[str]:
            return [
                "--gtfs-url", str(archive_path),
                "--gtfs-sha256", archive_sha256,
                "--cities", str(cities_path),
                "--output", str(output),
                "--gtfs-cache-root", str(self.root / "cache" / "gtfs"),
                "--municipalities-url", "local-test-fixture",
                "--rnv-gtfs-url", str(archive_path),
                "--vbb-gtfs-url", str(archive_path),
            ]

        generator_fingerprint = german_stop_package_generator_fingerprint()
        line_catalog_calls = []
        original_line_builder = builders.build_lines_by_stop_id

        first_output = self.root / "first" / "stop-data"
        first_output.mkdir(parents=True)
        first_log = io.StringIO()
        with mock.patch(
            "scripts.build_stop_packages.load_municipalities",
            return_value=municipalities,
        ), mock.patch(
            "scripts.build_stop_packages.german_stop_package_generator_fingerprint",
            return_value=generator_fingerprint,
        ), mock.patch(
            "scripts.external_gtfs.process_external_gtfs_sources",
            return_value=([], [], {}, {}),
        ), mock.patch(
            "scripts.build_stop_packages.build_rnv_assets",
            return_value=([], set()),
        ), mock.patch(
            "scripts.build_stop_packages.build_vbb_network_indexes",
            return_value=None,
        ), mock.patch(
            "scripts.build_stop_packages.build_lines_by_stop_id",
            side_effect=lambda *args, **kwargs: (
                line_catalog_calls.append(True), original_line_builder(*args, **kwargs)
            )[1],
        ), redirect_stdout(first_log):
            build_stop_packages_main(arguments(first_output))

        self.assertIn("source=germany status=MISS", first_log.getvalue())
        first_package = first_output / "stops" / "town.json"
        self.assertTrue(first_package.is_file())
        self.assertTrue((self.root / "cache" / "stop-packages").is_dir())
        self.assertEqual(len(line_catalog_calls), 1)

        second_output = self.root / "second" / "stop-data"
        second_output.mkdir(parents=True)
        second_log = io.StringIO()
        with mock.patch(
            "scripts.build_stop_packages.load_municipalities",
            return_value=municipalities,
        ), mock.patch(
            "scripts.build_stop_packages.german_stop_package_generator_fingerprint",
            return_value=generator_fingerprint,
        ), mock.patch(
            "scripts.external_gtfs.process_external_gtfs_sources",
            return_value=([], [], {}, {}),
        ), mock.patch(
            "scripts.build_stop_packages.build_rnv_assets",
            return_value=([], set()),
        ), mock.patch(
            "scripts.build_stop_packages.build_vbb_network_indexes",
            return_value=None,
        ), mock.patch(
            "scripts.build_stop_packages.build_stop_packages",
            side_effect=AssertionError("warm run executed the expensive package builder"),
        ), mock.patch(
            "scripts.build_stop_packages.build_lines_by_stop_id",
            side_effect=AssertionError("warm run scanned GTFS stop_times again"),
        ), redirect_stdout(second_log):
            build_stop_packages_main(arguments(second_output))

        self.assertIn("source=germany status=HIT", second_log.getvalue())
        self.assertIn("operation=line-catalog status=HIT", second_log.getvalue())
        second_package = second_output / "stops" / "town.json"
        self.assertTrue(second_package.samefile(first_package))
        self.assertEqual(second_package.read_bytes(), first_package.read_bytes())


if __name__ == "__main__":
    unittest.main()
