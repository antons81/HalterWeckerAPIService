"""Regression coverage for public IDs in dated GZM feeds.

Created by Anton on 2026-12-14.
"""
import csv
import io
import sys
import tempfile
import unittest
import zipfile
from datetime import date
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

from gzm_calendar_bundle import build_gzm_calendar_bundle
from gtfs_early_validation import service_date_masks


class GZMCalendarBundleTests(unittest.TestCase):
    def setUp(self):
        workspace = tempfile.TemporaryDirectory()
        self.addCleanup(workspace.cleanup)
        self.root = Path(workspace.name)

    def archive(self, day, *, route_type="3", color="000000", departure="08:00:00", extra=""):
        path = self.root / f"{day}.zip"
        with zipfile.ZipFile(path, "w") as archive:
            archive.writestr("agency.txt", "agency_id,agency_name\na,Agency\n")
            archive.writestr("stops.txt", "stop_id,stop_name\ns,Start\nt,End\n")
            archive.writestr("routes.txt", "route_id,agency_id,route_type,route_color\n"
                             f"route,a,{route_type},{color}\n")
            archive.writestr("trips.txt", "trip_id,route_id,service_id\npublic-trip,route,1\n")
            archive.writestr("calendar_dates.txt", f"service_id,date,exception_type\n1,{day},1\n")
            archive.writestr("stop_times.txt", "trip_id,stop_sequence,stop_id,arrival_time,departure_time\n"
                             f"public-trip,1,s,{departure},{departure}\n"
                             "public-trip,2,t,26:00:00,26:00:00\n" + extra)
        return path

    def test_pipeline_warm_bundle_reuses_overnight_component(self):
        from unittest.mock import patch
        from gtfs_source_cache import GTFSArtifactCache
        from prepare_gtfs_artifacts import resolve_ckan_calendar_source
        from dynamic_resource_resolver import ResolvedResource
        cache = GTFSArtifactCache(self.root / "cache")
        cache.resolve("poland-gzm", str(self.archive("20261213")))
        current = self.archive("20261214")
        url = "https://example.test/gtfs"
        source = {"id": "poland-gzm", "dynamicResource": {"calendarBundle": True}}
        def discover(source, accept):
            accept(ResolvedResource(url, "v1", {}))
        def resolve(*args, **kwargs):
            return original(args[0], str(current) if args[1] == url else args[1], **kwargs)
        original = cache.resolve
        with patch("dynamic_resource_resolver.resolve_gtfs_resource", discover), \
                patch.object(cache, "resolve", resolve), \
                patch.dict("os.environ", HALTEWECKER_UPSTREAM_VERIFICATION="1",
                           HALTEWECKER_UPSTREAM_VALID_FROM="2026-12-14",
                           HALTEWECKER_UPSTREAM_VALID_THROUGH="2026-12-14"):
            one = resolve_ckan_calendar_source(cache, source, url, "Europe/Warsaw", None)
            with patch("gzm_calendar_bundle.build_gzm_calendar_bundle", side_effect=AssertionError):
                two = resolve_ckan_calendar_source(cache, source, url, "Europe/Warsaw", None)
            self.assertEqual(one.state["sha256"], two.state["sha256"])
            self.assertEqual(two.status, "unchanged")

    def test_calendar_ids_change_but_public_ids_and_overnight_times_are_preserved(self):
        inputs = [self.archive("20261213", color="111111"), self.archive("20261214", color="222222")]
        out = self.root / "merged.zip"
        report = build_gzm_calendar_bundle(
            inputs, out, date(2026, 12, 14), date(2026, 12, 14), service_start=date(2026, 12, 13),
        )
        self.assertEqual(report["tripCount"], 1)
        self.assertEqual(report["stopTimeCount"], 2)
        self.assertEqual(report["maximumDayOffset"], 1)
        with zipfile.ZipFile(out) as archive:
            def rows(name):
                return list(csv.DictReader(io.StringIO(archive.read(name).decode())))

            trip = rows("trips.txt")[0]
            self.assertEqual((trip["trip_id"], trip["route_id"]), ("public-trip", "route"))
            self.assertEqual(rows("routes.txt")[0]["route_color"], "222222")
            self.assertEqual(rows("stop_times.txt")[-1]["departure_time"], "26:00:00")
            self.assertEqual(service_date_masks(archive, [date(2026, 12, 13), date(2026, 12, 14)]),
                             {trip["service_id"]: 3})

    def test_rejects_reused_trip_id_with_different_times_or_extra_stop(self):
        first = self.archive("20261213")
        for kwargs in ({"departure": "09:00:00"}, {"extra": "public-trip,3,s,27:00:00,27:00:00\n"}):
            with self.subTest(kwargs=kwargs):
                second = self.archive("20261214", **kwargs)
                out = self.root / "merged.zip"
                with self.assertRaisesRegex(ValueError, "trip stop sequence or times differ"):
                    build_gzm_calendar_bundle([first, second], out, date(2026, 12, 14),
                                              date(2026, 12, 14), service_start=date(2026, 12, 13))
                self.assertFalse(out.exists())

    def test_rejects_missing_overnight_predecessor_and_route_identity_change(self):
        first = self.archive("20261214")
        second = self.archive("20261215")
        with self.assertRaisesRegex(ValueError, "prior service dates"):
            build_gzm_calendar_bundle([first, second], self.root / "merged.zip",
                                      date(2026, 12, 14), date(2026, 12, 15))
        first = self.archive("20261213")
        second = self.archive("20261214", route_type="0")
        with self.assertRaisesRegex(ValueError, "route identity differs"):
            build_gzm_calendar_bundle([first, second], self.root / "merged.zip",
                                      date(2026, 12, 14), date(2026, 12, 14), service_start=date(2026, 12, 13))
