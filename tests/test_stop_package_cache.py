import json
import tempfile
import unittest
from pathlib import Path

from scripts.build_stop_packages import build_stop_packages, german_stop_package_generator_fingerprint
from scripts.stop_package_cache import GermanStopPackageCache


class GermanStopPackageCacheTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary.name)
        self.cache = GermanStopPackageCache(self.root / "cache", "a" * 64)

    def tearDown(self):
        self.temporary.cleanup()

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


if __name__ == "__main__":
    unittest.main()
