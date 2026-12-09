import csv
import hashlib
import io
import json
import tempfile
import urllib.error
import urllib.request
import unittest
import zipfile
from datetime import date
from pathlib import Path
from unittest import mock

import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from austrian_rollover import (
    AustrianCalendarCoverageError,
    build_window_scoped_archive,
    calendar_window_evidence,
    max_stop_time_day_offset,
    validate_austrian_component,
)
from gtfs_source_cache import GTFSArtifactCache
from download_austrian_gtfs import download_calendar_valid_source, preserve_cached_sources
from build_german_departure_index import connect, populate_active_services
from normalized_provider_artifact import classify_semantic_change, combine_semantic_fingerprints, fingerprint_gtfs_archive
from scripts.incremental_build_planner import Manifest, Operation, build_plan
from scripts.artifact_provenance import canonical_content_provenance
from tests.test_incremental_build_planner import evidence as planner_evidence, source as planner_source
import import_static_departures_database as static_importer


class AustrianRolloverTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix="austrian-rollover-test-")
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)

    def archive(
        self,
        name,
        first,
        last,
        *,
        service_id=None,
        trip_id=None,
        route_id=None,
        stop_id=None,
        weekdays="1,1,1,1,1,1,1",
        exceptions=(),
        departure="08:00:00",
    ):
        service_id = service_id or f"service-{name}"
        trip_id = trip_id or f"trip-{name}"
        route_id = route_id or f"route-{name}"
        stop_id = stop_id or f"stop-{name}"
        path = self.root / f"{name}.zip"
        with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_DEFLATED) as archive:
            archive.writestr(
                "agency.txt",
                "agency_id,agency_name\na,Fixture Transit\n",
            )
            archive.writestr(
                "stops.txt",
                f"stop_id,stop_name,stop_lat,stop_lon\n{stop_id},{name},48,16\n",
            )
            archive.writestr(
                "routes.txt",
                f"route_id,agency_id,route_short_name,route_type\n{route_id},a,1,3\n",
            )
            archive.writestr(
                "trips.txt",
                f"route_id,service_id,trip_id\n{route_id},{service_id},{trip_id}\n",
            )
            archive.writestr(
                "stop_times.txt",
                "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"
                f"{trip_id},{departure},{departure},{stop_id},1\n",
            )
            archive.writestr(
                "calendar.txt",
                "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n"
                f"{service_id},{weekdays},{first},{last}\n",
            )
            archive.writestr(
                "calendar_dates.txt",
                "service_id,date,exception_type\n"
                + "".join(f"{service_id},{day},{kind}\n" for day, kind in exceptions),
            )
        return path

    @staticmethod
    def rows(path, table):
        with zipfile.ZipFile(path) as archive:
            return list(csv.DictReader(io.TextIOWrapper(archive.open(table), encoding="utf-8")))

    def test_calendar_window_crosses_year_boundary_with_full_daily_coverage(self):
        old = self.archive("2026", "20261101", "20261212")
        new = self.archive("2027", "20261213", "20271231")

        evidence = calendar_window_evidence([old, new], date(2026, 12, 12), date(2026, 12, 14))

        self.assertEqual(evidence["coverageStatus"], "confirmed-full")
        self.assertEqual(evidence["coverageDates"], ["2026-12-12", "2026-12-13", "2026-12-14"])

    def test_calendar_gap_is_not_artificially_bridged(self):
        old = self.archive("2026", "20261101", "20261212")
        new = self.archive("2027", "20261214", "20271231")

        with self.assertRaisesRegex(AustrianCalendarCoverageError, "2026-12-13"):
            calendar_window_evidence([old, new], date(2026, 12, 12), date(2026, 12, 14))

    def test_later_component_wins_overlapping_calendar_days_without_duplicate_trips(self):
        old = self.archive(
            "2026", "20261101", "20261212", service_id="old-service", trip_id="old-trip", route_id="old-route",
        )
        new = self.archive(
            "2027", "20261210", "20271231", service_id="new-service", trip_id="new-trip", route_id="new-route",
        )
        output = self.root / "scoped.zip"

        evidence = build_window_scoped_archive([old, new], output, date(2026, 12, 12), date(2026, 12, 14))

        self.assertEqual(evidence["componentCount"], 2)
        self.assertEqual([row["trip_id"] for row in self.rows(output, "trips.txt")], ["new-trip"])
        self.assertEqual([row["stop_id"] for row in self.rows(output, "stops.txt")], ["stop-2026", "stop-2027"])
        self.assertEqual(len(self.rows(output, "stop_times.txt")), 1)

    def test_window_fully_after_rollover_excludes_old_schedule_rows(self):
        old = self.archive("2026", "20261101", "20261212", service_id="old-service", trip_id="old-trip")
        new = self.archive("2027", "20261213", "20271231", service_id="new-service", trip_id="new-trip")
        output = self.root / "post-rollover.zip"

        build_window_scoped_archive([old, new], output, date(2026, 12, 13), date(2026, 12, 27))

        self.assertEqual([row["trip_id"] for row in self.rows(output, "trips.txt")], ["new-trip"])

    def test_conflicting_trip_identifier_across_selected_year_components_fails_closed(self):
        old = self.archive("2026", "20261101", "20261212", service_id="old-service", trip_id="shared-trip")
        new = self.archive("2027", "20261213", "20271231", service_id="new-service", trip_id="shared-trip")
        output = self.root / "conflict.zip"

        with self.assertRaisesRegex(ValueError, "conflict in trips"):
            build_window_scoped_archive([old, new], output, date(2026, 12, 12), date(2026, 12, 14))

        self.assertFalse(output.exists())
        self.assertEqual(list(self.root.glob(".austrian-window-*")), [])

    def test_scoped_import_preserves_sqlite_integrity_and_has_no_duplicate_departures(self):
        old = self.archive("2026", "20261101", "20261212", service_id="old-service", trip_id="old-trip")
        new = self.archive("2027", "20261210", "20271231", service_id="new-service", trip_id="new-trip")
        components = []
        for year, path in ((2026, old), (2027, new)):
            digest = hashlib.sha256(path.read_bytes()).hexdigest()
            components.append({
                "source": "fixture", "datasetId": 44, "year": year, "componentID": str(year),
                "path": str(path), "immutablePath": str(path), "sha256": digest, "size": path.stat().st_size,
            })
        manifest = self.root / "austrian-artifacts.json"
        manifest.write_text(json.dumps({"sources": [{
            **components[-1], "componentSources": components, "componentSchemaVersion": 1,
        }]}), encoding="utf-8")
        source = {
            "id": "fixture", "datasetId": 44, "identifierPrefix": "fixture:",
            "cities": ["fixture-city"],
        }
        database = connect(self.root / "departures.sqlite")
        self.addCleanup(database.close)

        with mock.patch.object(static_importer, "load_austrian_sources", return_value=[source]), \
                mock.patch.object(static_importer, "configured_austrian_static_city_ids", return_value={"fixture-city"}), \
                mock.patch.object(static_importer, "populate_provider_city_memberships", return_value={"fixture-city"}), \
                mock.patch.object(static_importer, "register_city_mode"):
            static_importer.import_austrian_gtfs(
                database, self.root, self.root, self.root, self.root / "registry.json", manifest,
                date(2026, 12, 12), date(2026, 12, 14), self.root,
            )

        populate_active_services(database, [date(2026, 12, day) for day in (12, 13, 14)])
        self.assertEqual(database.execute("PRAGMA integrity_check").fetchone()[0], "ok")
        self.assertEqual(database.execute("SELECT trip_id FROM trips").fetchall(), [("fixture:new-trip",)])
        departures = database.execute("""
            SELECT COUNT(*) FROM stop_times AS st
            JOIN trips AS t ON t.trip_id=st.trip_id
            JOIN active_services AS a ON a.service_id=t.service_id
        """).fetchone()[0]
        self.assertEqual(departures, 3)
        self.assertEqual(database.execute("SELECT COUNT(*) FROM stop_times").fetchone()[0], 1)

    def test_calendar_exceptions_distinguish_no_service_from_uncovered(self):
        archive = self.archive(
            "exceptions", "20261212", "20261214",
            exceptions=(("20261213", "2"), ("20261214", "1")),
        )

        evidence = calendar_window_evidence([archive], date(2026, 12, 12), date(2026, 12, 14))

        self.assertEqual(evidence["serviceDates"], ["2026-12-12", "2026-12-14"])
        self.assertEqual(evidence["noServiceDates"], ["2026-12-13"])
        self.assertEqual(evidence["uncoveredDates"], [])

    def test_confirmed_no_service_calendar_is_valid_coverage(self):
        archive = self.archive("no-service", "20261212", "20261214", weekdays="0,0,0,0,0,0,0")

        evidence = calendar_window_evidence([archive], date(2026, 12, 12), date(2026, 12, 14))

        self.assertEqual(evidence["coverageStatus"], "confirmed-no-service")
        self.assertEqual(len(evidence["noServiceDates"]), 3)

    def test_previous_service_date_is_included_for_gtfs_times_over_24_hours(self):
        archive = self.archive(
            "overnight", "20261211", "20261212", weekdays="0,0,0,0,1,0,0", departure="25:30:00",
        )
        output = self.root / "overnight-scoped.zip"

        evidence = build_window_scoped_archive([archive], output, date(2026, 12, 12), date(2026, 12, 12))

        self.assertEqual(max_stop_time_day_offset([archive]), 1)
        self.assertEqual(evidence["serviceWindowStart"], "2026-12-11")
        self.assertEqual(evidence["selectedTripCount"], 1)
        self.assertEqual(evidence["selectedServiceCount"], 1)

    def test_deterministic_output_and_temporary_workspace_cleanup(self):
        source = self.archive("stable", "20261212", "20261214")
        first, second = self.root / "one.zip", self.root / "two.zip"

        build_window_scoped_archive([source], first, date(2026, 12, 12), date(2026, 12, 14))
        build_window_scoped_archive([source], second, date(2026, 12, 12), date(2026, 12, 14))

        self.assertEqual(first.read_bytes(), second.read_bytes())
        self.assertEqual(list(self.root.glob(".austrian-window-*")), [])

    def test_invalid_archive_fails_without_partial_output_or_temporary_files(self):
        invalid = self.root / "broken.zip"
        invalid.write_bytes(b"not a ZIP archive")
        output = self.root / "candidate.zip"

        with self.assertRaises(zipfile.BadZipFile):
            build_window_scoped_archive([invalid], output, date(2026, 12, 12), date(2026, 12, 14))

        self.assertFalse(output.exists())
        self.assertEqual(list(self.root.glob(".austrian-window-*")), [])

    def test_downloader_publishes_year_components_with_independent_provenance(self):
        old = self.archive("2026", "20261101", "20261212", departure="25:30:00")
        new = self.archive("2027", "20261213", "20271231", departure="25:30:00")
        payload_by_year = {2026: old.read_bytes(), 2027: new.read_bytes()}
        requested_years = []

        def response(request, **_kwargs):
            year = int(request.full_url.split("/")[-2])
            requested_years.append(year)
            if year not in payload_by_year:
                raise urllib.error.HTTPError(request.full_url, 404, "not found", {}, None)
            result = io.BytesIO(payload_by_year[year])
            result.status = 200
            result.headers = {}
            return result

        def version(year, version_id, file_size):
            return {
                "year": str(year),
                "dataSetVersion": {
                    "id": version_id,
                    "created": f"2026-11-{year - 2000:02d}T00:00:00Z",
                    "file": {"originalName": f"mvo-{year}.zip", "size": file_size},
                },
            }

        dataset = {
            "id": "55",
            "activeVersions": [
                version(2026, "version-2026", old.stat().st_size),
                version(2027, "version-2027", new.stat().st_size),
            ],
        }
        source = {"id": "fixture", "datasetId": 55}
        cache = GTFSArtifactCache(self.root / "cache")
        output = self.root / "published"
        env = {"MVO_API_BASE": "https://mvo.example.test/api"}

        with mock.patch.object(urllib.request, "urlopen", side_effect=response):
            receipt = download_calendar_valid_source(
                source, dataset, "mock-token", output, env, cache,
                date(2026, 12, 13), date(2026, 12, 27),
            )

        self.assertEqual(receipt["componentSchemaVersion"], 1)
        self.assertEqual([item["componentID"] for item in receipt["componentSources"]], ["2026", "2027"])
        for component, year, raw_path in zip(receipt["componentSources"], (2026, 2027), (old, new)):
            self.assertEqual(component["year"], year)
            self.assertEqual(component["sha256"], hashlib.sha256(raw_path.read_bytes()).hexdigest())
            self.assertIn(f"/data-sets/55/{year}/file", component["sourceURL"])
            self.assertEqual(component["feedVersion"]["versionId"], f"version-{year}")
            self.assertTrue(component["calendarValidity"])
        self.assertEqual(receipt["serviceCalendarEvidence"]["requiredWindow"]["validFrom"], "2026-12-12")
        self.assertEqual(requested_years, [2025, 2026, 2027])

    def test_missing_next_year_archive_fails_before_publishing_calendar_aliases(self):
        old = self.archive("2026", "20261101", "20261212")
        requested_years = []

        def response(request, **_kwargs):
            year = int(request.full_url.split("/")[-2])
            requested_years.append(year)
            if year == 2026:
                result = io.BytesIO(old.read_bytes())
                result.status = 200
                result.headers = {}
                return result
            raise urllib.error.HTTPError(request.full_url, 404, "not found", {}, None)

        dataset = {"id": "44", "activeVersions": [{
            "year": "2026", "dataSetVersion": {
                "id": "version-2026", "created": "2026-11-26T00:00:00Z",
                "file": {"originalName": "mvo-2026.zip", "size": old.stat().st_size},
            },
        }]}
        source = {"id": "fixture", "datasetId": 44}
        cache = GTFSArtifactCache(self.root / "missing-next-cache")
        output = self.root / "missing-next-published"

        with mock.patch.object(urllib.request, "urlopen", side_effect=response):
            with self.assertRaisesRegex(ValueError, "No usable MVO annual component"):
                download_calendar_valid_source(
                    source, dataset, "mock-token", output, {"MVO_API_BASE": "https://mvo.example.test/api"},
                    cache, date(2026, 12, 13), date(2026, 12, 27),
                )

        self.assertIn(2027, requested_years)
        self.assertFalse(output.exists())

    def test_preserved_stale_uses_only_yearly_cache_that_proves_requested_window(self):
        old = self.archive("2026", "20261101", "20261212", departure="25:30:00")
        new = self.archive("2027", "20261213", "20271231")
        cache = GTFSArtifactCache(self.root / "cache")
        source = {"id": "fixture", "datasetId": 44}
        for year, path in ((2026, old), (2027, new)):
            cache.resolve(
                f"fixture-{year}", str(path),
                source_version={"datasetId": 44, "year": year, "originalName": f"fixture-{year}.zip"},
                validator=validate_austrian_component,
            )
        unavailable = urllib.error.HTTPError("https://mvo.example.test/catalog", 503, "unavailable", {}, None)
        output = self.root / "preserved"

        with mock.patch("builtins.print"):
            (entry,) = preserve_cached_sources(
                [source], cache, output, unavailable, date(2026, 12, 12), date(2026, 12, 14),
            )

        self.assertEqual(entry["status"], "preserved-stale")
        self.assertEqual([item["componentID"] for item in entry["componentSources"]], ["2026", "2027"])
        self.assertEqual(entry["calendarEvidence"]["coverageStatus"], "confirmed-full")
        old_cache = GTFSArtifactCache(self.root / "old-cache")
        old_cache.resolve(
            "fixture-2026", str(old),
            source_version={"datasetId": 44, "year": 2026, "originalName": "fixture-2026.zip"},
            validator=validate_austrian_component,
        )
        with mock.patch("builtins.print"):
            with self.assertRaisesRegex(RuntimeError, "calendar coverage has gaps"):
                preserve_cached_sources(
                    [source], old_cache, self.root / "expired",
                    unavailable, date(2026, 12, 13), date(2026, 12, 14),
                )

    def test_new_year_component_change_is_not_reuse_or_calendar_only(self):
        old = self.archive("2026", "20261101", "20261212", service_id="old-service", trip_id="old-trip")
        new = self.archive("2027", "20261213", "20271231", service_id="new-service", trip_id="new-trip")
        with zipfile.ZipFile(old) as archive:
            old_component = fingerprint_gtfs_archive(
                archive, raw_zip_sha256=hashlib.sha256(old.read_bytes()).hexdigest(),
            )
        with zipfile.ZipFile(new) as archive:
            new_component = fingerprint_gtfs_archive(
                archive, raw_zip_sha256=hashlib.sha256(new.read_bytes()).hexdigest(),
            )
        old_dependencies = planner_source(baseline=True)["dependencies"]
        dependency_fingerprint = canonical_content_provenance(
            old_dependencies, identity="semantic-provider-dependencies",
        )[0]
        previous_semantics = combine_semantic_fingerprints(
            old_component, {"2026": old_component},
            provider_dependencies_fingerprint=dependency_fingerprint,
        )
        current_semantics = combine_semantic_fingerprints(
            new_component, {"2026": old_component, "2027": new_component},
            provider_dependencies_fingerprint=dependency_fingerprint,
        )

        semantic_delta = classify_semantic_change(
            previous_semantics, current_semantics, dependencies_unchanged=True,
        )
        self.assertIn("structure", semantic_delta["changedGroups"])
        self.assertNotIn(semantic_delta["classification"], {"SEMANTICALLY_UNCHANGED", "CALENDAR_ONLY"})

        previous = planner_source("old-archive", baseline=True, components={
            "2026": {"sha256": hashlib.sha256(old.read_bytes()).hexdigest(), "status": "verified"},
        })
        previous["sourceRole"] = "austria"
        previous["semanticFingerprints"] = previous_semantics
        current = planner_source("new-archive", components={
            "2026": {"sha256": hashlib.sha256(old.read_bytes()).hexdigest(), "status": "verified"},
            "2027": {"sha256": hashlib.sha256(new.read_bytes()).hexdigest(), "status": "verified"},
        })
        current["sourceRole"] = "austria"
        current["semanticFingerprints"] = current_semantics
        baseline_manifest = Manifest.parse(planner_evidence({"vor": previous}), baseline=True)
        candidate_manifest = Manifest.parse(planner_evidence({"vor": current}), baseline=False)
        plan = build_plan(candidate_manifest, baseline_manifest, {"vor"}, set())
        decision = plan["sources"]["vor"]
        self.assertEqual(decision["semanticClassification"], semantic_delta["classification"])
        self.assertEqual(decision["proposedOperation"], Operation.SCOPED_UPDATE)
        self.assertEqual(decision["operation"], Operation.FULL_REBUILD)


if __name__ == "__main__":
    unittest.main()
