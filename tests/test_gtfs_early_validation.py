"""Regression tests for the early GTFS contract and last-known-good cache.

Created by Anton on 2026-12-02.
"""
from __future__ import annotations

import hashlib
import importlib.util
import json
import os
import subprocess
import sys
import tempfile
import unittest
import urllib.error
import zipfile
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import Mock, patch

from scripts.external_gtfs import matching_external_cities
from scripts.gtfs_early_validation import (
    CalendarCoverageUnproven,
    UnusableGTFS,
    make_validator,
    validate_timetable,
)
from scripts.gtfs_failure_report import (
    MAX_REPORTS,
    record_source_failure,
    verify_preflight_checkpoint,
    write_preflight_checkpoint,
    write_report,
)
from scripts.gtfs_source_cache import GTFSArtifactCache, validate_gtfs_archive


BUILD_DATE = date(2026, 12, 2)
TABLES = {
    "agency.txt": "agency_id,agency_name,agency_url,agency_timezone\nA,Transit,https://example.invalid,Europe/Warsaw\n",
    "stops.txt": "stop_id,stop_name,stop_lat,stop_lon\nS,Piła,53.1515,16.7382\n",
    "routes.txt": "route_id,agency_id,route_type\nR,A,3\n",
    "trips.txt": "route_id,service_id,trip_id\nR,SVC,T\n",
    "stop_times.txt": "trip_id,arrival_time,departure_time,stop_id,stop_sequence\nT,24:01:00,24:01:00,S,1\n",
    "calendar_dates.txt": "service_id,date,exception_type\nSVC,20261202,1\n",
}


def make_archive(path, changes=None):
    with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        for name, content in (TABLES | (changes or {})).items():
            if content is not None:
                archive.writestr(name, content)
    return path


def validate(path, **kwargs):
    return validate_timetable(path, timezone_name="Europe/Warsaw", today=BUILD_DATE, **kwargs)


class EarlyGTFSValidationTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)

    def test_complete_window_is_checked_for_selected_route_types(self):
        calendar = (
            "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n"
            "long,1,1,1,1,1,1,1,20261202,20261216\n"
            "short,1,1,1,1,1,1,1,20261202,20261208\n"
        )
        path = make_archive(self.root / "combined.zip", {
            "routes.txt": "route_id,agency_id,route_type\nB,A,3\nS,A,1\n",
            "trips.txt": "route_id,service_id,trip_id\nB,long,bus\nS,short,rail\n",
            "stop_times.txt": (
                "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"
                "bus,08:00:00,08:00:00,S,1\nrail,09:00:00,09:00:00,S,1\n"
            ),
            "calendar.txt": calendar, "calendar_dates.txt": None,
        })
        timestamp = datetime(2026, 12, 2, 10, tzinfo=timezone.utc).timestamp()
        with patch.dict(os.environ, {"HALTEWECKER_GTFS_VALIDATION_STARTED": str(int(timestamp)),
                                     "HALTEWECKER_GTFS_VALIDATION_WORKSPACE": str(self.root)}, clear=False):
            bus = make_validator("bus", timezone_name="Europe/Warsaw", days=15,
                                 require_complete=True, source_scope={"routeTypes": ["3"]})
            rail = make_validator("rail", timezone_name="Europe/Warsaw", days=15,
                                  require_complete=True, source_scope={"routeTypes": ["1"]})
            self.assertEqual(bus(path)["coverageStatus"], "confirmed-full")
            with self.assertRaises(CalendarCoverageUnproven):
                rail(path)

    def test_artifact_validation_uses_generator_window_and_preserves_sqlite_window(self):
        from scripts.gtfs_early_validation import make_validator
        values = {"HALTEWECKER_UPSTREAM_VERIFICATION": "1",
                  "HALTEWECKER_UPSTREAM_VALID_FROM": "2026-12-14",
                  "HALTEWECKER_UPSTREAM_VALID_THROUGH": "2027-01-03",
                  "HALTEWECKER_UPSTREAM_ARTIFACT_REFERENCE_DATE": "2026-12-19"}
        with patch.dict(os.environ, values), patch("scripts.gtfs_early_validation.validate_timetable", return_value={}) as validate:
            for provider, start, days in (("swiss", date(2026, 12, 18), 3),
                                           ("netherlands", date(2026, 12, 19), 3),
                                           ("vbb", date(2026, 12, 18), 4),
                                           ("germany", date(2026, 12, 14), 21)):
                make_validator(provider, timezone_name="Europe/Berlin")(self.root / "unused.zip")
                self.assertEqual(validate.call_args.kwargs["today"], start)
                self.assertEqual(validate.call_args.kwargs["days"], days)

    def test_unchanged_feed_refreshes_calendar_window_without_rescanning_stop_times(self):
        calendar = (
            "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n"
            "SVC,1,1,1,1,1,1,1,20261202,20261231\n"
        )
        path = make_archive(self.root / "rolling-calendar.zip", {
            "calendar.txt": calendar,
            "calendar_dates.txt": None,
        })
        started = datetime(2026, 12, 2, 10, tzinfo=timezone.utc).timestamp()
        env = {
            "HALTEWECKER_GTFS_VALIDATION_STARTED": str(int(started)),
            "HALTEWECKER_GTFS_VALIDATION_WORKSPACE": str(self.root),
        }
        validator = make_validator(
            "calendar-refresh", timezone_name="Europe/Warsaw", days=7,
            require_complete=True,
        )
        with patch.dict(os.environ, env, clear=False):
            previous = validator(path)
            next_started = datetime(2026, 12, 3, 10, tzinfo=timezone.utc).timestamp()
            with patch.dict(os.environ, {
                "HALTEWECKER_GTFS_VALIDATION_STARTED": str(int(next_started)),
            }, clear=False):
                expected = validator(path)
                original_table = __import__("scripts.gtfs_early_validation", fromlist=["_table"])._table

                def reject_stop_times(archive, name, *args, **kwargs):
                    if name == "stop_times.txt":
                        raise AssertionError("cached calendar refresh rescanned stop_times")
                    return original_table(archive, name, *args, **kwargs)

                with patch("scripts.gtfs_early_validation._table", side_effect=reject_stop_times):
                    refreshed = validator.validate_cached(path, previous)

        for key in ("checkedFrom", "checkedThrough", "serviceDates", "coverageDates", "coverageStatus"):
            self.assertEqual(refreshed[key], expected[key], key)
        self.assertEqual(refreshed["scheduledServiceIDs"], expected["scheduledServiceIDs"])

    def test_calendar_exceptions_and_links(self):
        good = make_archive(self.root / "good.zip")
        self.assertEqual(validate(good)["serviceDates"], ["2026-12-02"])
        invalid = make_archive(self.root / "orphan.zip", {
            "stop_times.txt": TABLES["stop_times.txt"].replace("00,S,1", "00,UNKNOWN,1"),
        })
        with self.assertRaisesRegex(UnusableGTFS, "no linked scheduled stop_times"):
            validate(invalid)
        removed = make_archive(self.root / "removed.zip", {
            "calendar.txt": "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n"
                            "SVC,0,0,1,0,0,0,0,20261202,20261202\n",
            "calendar_dates.txt": TABLES["calendar_dates.txt"].replace(",1\n", ",2\n"),
        })
        with self.assertRaisesRegex(UnusableGTFS, "no linked scheduled stop_times"):
            validate(removed)
        self.assertFalse(list(self.root.glob(".gtfs-check-*")))

    def test_calendar_coverage_is_distinct_from_days_with_service(self):
        no_service = "service_id,date,exception_type\n" + "".join(
            f"SVC,{(BUILD_DATE + timedelta(days=offset)).strftime('%Y%m%d')},2\n"
            for offset in range(7)
        )
        calendar = "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n" \
                   "SVC,1,1,1,1,1,1,1,20261202,20261208\n"
        path = make_archive(self.root / "planned-closure.zip", {
            "calendar.txt": calendar,
            "calendar_dates.txt": no_service,
        })

        result = validate(path)

        self.assertEqual(result["serviceDates"], [])
        self.assertEqual(result["coverageStatus"], "confirmed-no-service")
        self.assertEqual(result["calendarSemantics"], "DATED_SCHEDULE")
        self.assertEqual(result["coverageDates"], result["noServiceDates"])

    def test_calendar_rule_can_prove_a_no_service_window_without_active_weekdays(self):
        calendar = "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n" \
                   "SVC,0,0,0,0,0,0,0,20261202,20261208\n"
        path = make_archive(self.root / "no-weekday-service.zip", {
            "calendar.txt": calendar,
            "calendar_dates.txt": None,
        })

        result = validate(path)

        self.assertEqual(result["coverageStatus"], "confirmed-no-service")
        self.assertEqual(result["serviceDates"], [])
        self.assertEqual(len(result["noServiceDates"]), 7)

    def test_invalid_calendar_flags_are_rejected_even_without_active_days(self):
        calendar = "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n" \
                   "SVC,2,0,0,0,0,0,0,20261202,20261208\n"
        path = make_archive(self.root / "invalid-weekday-flag.zip", {
            "calendar.txt": calendar,
            "calendar_dates.txt": None,
        })

        with self.assertRaisesRegex(UnusableGTFS, "invalid weekday flag"):
            validate(path)

    def test_calendar_window_is_contiguous_across_daylight_saving_transition(self):
        calendar = "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n" \
                   "SVC,1,1,1,1,1,1,1,20270327,20270330\n"
        path = make_archive(self.root / "dst-window.zip", {
            "calendar.txt": calendar,
            "calendar_dates.txt": None,
        })

        result = validate_timetable(
            path,
            timezone_name="Europe/Berlin",
            today=date(2027, 3, 27),
            days=4,
        )

        self.assertEqual(result["coverageDates"], [
            "2027-03-27", "2027-03-28", "2027-03-29", "2027-03-30",
        ])
        self.assertEqual(result["serviceDates"], result["coverageDates"])

    def test_exception_only_schedule_is_explicit_and_partial(self):
        path = make_archive(self.root / "exception-only.zip", {
            "calendar.txt": None,
            "calendar_dates.txt": "service_id,date,exception_type\nSVC,20261202,1\n",
        })

        result = validate(path)

        self.assertEqual(result["calendarSemantics"], "EXCEPTION_ONLY")
        self.assertEqual(result["coverageStatus"], "partial")
        self.assertEqual(result["serviceDates"], ["2026-12-02"])
        self.assertEqual(result["noServiceDates"], [])
        self.assertEqual(len(result["uncoveredDates"]), 6)

    def test_feed_info_validity_proves_a_no_service_gap(self):
        calendar = "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n" \
                   "SVC,1,1,1,1,1,1,1,20261202,20261203\n"
        feed_info = "feed_publisher_name,feed_publisher_url,feed_lang,feed_start_date,feed_end_date\n" \
                    "Transit,https://example.invalid,en,20261202,20261208\n"
        path = make_archive(self.root / "seasonal-gap.zip", {
            "calendar.txt": calendar,
            "calendar_dates.txt": None,
            "feed_info.txt": feed_info,
        })

        result = validate(path)

        self.assertEqual(result["coverageStatus"], "confirmed-full")
        self.assertEqual(result["calendarMetadata"]["feedInfoValidThrough"], "20261208")
        self.assertEqual(result["serviceDates"], ["2026-12-02", "2026-12-03"])
        self.assertEqual(result["noServiceDates"], [
            "2026-12-04", "2026-12-05", "2026-12-06", "2026-12-07", "2026-12-08",
        ])

    def test_expired_and_future_calendar_evidence_is_typed(self):
        calendar_header = "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n"
        for label, date_range, expected in (
            ("expired", "20261001,20261130", "expired"),
            ("future", "20261220,20270120", "future"),
        ):
            with self.subTest(state=expected):
                calendar = calendar_header + f"SVC,1,1,1,1,1,1,1,{date_range}\n"
                path = make_archive(self.root / f"{label}.zip", {
                    "calendar.txt": calendar,
                    "calendar_dates.txt": None,
                })
                with self.assertRaises(CalendarCoverageUnproven) as raised:
                    validate(path)
                self.assertEqual(raised.exception.coverage_status, expected)

    def test_empty_missing_and_corrupt_tables(self):
        corrupt = self.root / "bad.zip"
        corrupt.write_bytes(b"not a zip")
        with self.assertRaises(zipfile.BadZipFile):
            validate_gtfs_archive(corrupt, validator=validate)
        for table in ("stops.txt", "trips.txt", "stop_times.txt"):
            for content in (None, TABLES[table].splitlines()[0] + "\n", "unrelated\nrow\n"):
                with self.subTest(table=table, content=content):
                    path = make_archive(self.root / "invalid.zip", {table: content})
                    with self.assertRaises(ValueError):
                        validate_gtfs_archive(path, validator=validate)

    def test_city_and_agency_filtering(self):
        city = {"id": "pila", "latitude": 53.1515, "longitude": 16.7382, "radiusMeters": 26000}
        archive = make_archive(self.root / "city.zip")
        self.assertEqual(validate(archive, cities=(city,), find_cities=matching_external_cities,
                                  agency_id="A")["serviceDates"], ["2026-12-02"])
        with self.assertRaisesRegex(UnusableGTFS, "geographic scope: pila"):
            validate(archive, cities=(dict(city, latitude=51),), find_cities=matching_external_cities)
        archive = make_archive(self.root / "agency.zip", {
            "routes.txt": TABLES["routes.txt"] + "OTHER,B,3\n",
            "trips.txt": TABLES["trips.txt"].replace("R,SVC,T", "OTHER,SVC,T"),
        })
        with self.assertRaisesRegex(UnusableGTFS, "no linked trips in scope"):
            validate(archive, agency_id="A")


class LastKnownGoodTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        env = patch.dict(os.environ, {"HALTEWECKER_GTFS_EARLY_VALIDATION": "1",
                                      "HALTEWECKER_GTFS_FAILURE_EVENT": str(self.root / ".gtfs-failure-event.json")})
        env.start()
        self.addCleanup(env.stop)
        self.cache = GTFSArtifactCache(self.root / "cache")
        self.good = make_archive(self.root / "good.zip")
        self.empty_pila = make_archive(self.root / "pila-empty.zip", {
            name: TABLES[name].splitlines()[0] + "\n" for name in ("stops.txt", "trips.txt", "stop_times.txt")
        })

    def resolve(self, path, source="poland-pila", **kwargs):
        return self.cache.resolve(source, str(path), allow_stale=True, validator=validate, **kwargs)

    def test_pila_preserves_accepted_archive_and_records_rejected_hash(self):
        accepted = self.resolve(self.good)
        prior = accepted.path.read_bytes()
        result = self.resolve(self.empty_pila)
        self.assertEqual(result.status, "preserved-stale")
        self.assertEqual(result.path.read_bytes(), prior)
        self.assertEqual(self.cache.state("poland-pila")["sha256"], hashlib.sha256(prior).hexdigest())
        event = json.loads((self.root / ".gtfs-failure-event.json").read_text())
        self.assertEqual(event["candidateSHA256"], hashlib.sha256(self.empty_pila.read_bytes()).hexdigest())
        self.assertEqual(event["fallback"], "preserved-stale")
        self.assertEqual(event["calendarCoverage"]["serviceDates"], ["2026-12-02"])
        self.assertIn("stops.txt", event["reason"])

    def test_expired_cache_and_invalid_304_fail_without_activating_candidate(self):
        accepted = self.resolve(self.good)
        prior = accepted.path.read_bytes()
        def tomorrow(path):
            return validate_timetable(path, timezone_name="Europe/Warsaw", today=date(2026, 12, 3))
        with self.assertRaises(UnusableGTFS):
            self.cache.resolve("poland-pila", str(self.empty_pila), allow_stale=True, validator=tomorrow)
        url = "https://example.invalid/gtfs"
        with patch("scripts.gtfs_source_cache.urllib.request.urlopen",
                   side_effect=urllib.error.HTTPError(url, 304, "unchanged", {}, None)) as get:
            with self.assertRaises(urllib.error.HTTPError):
                self.cache.resolve("poland-pila", url, allow_stale=True, validator=tomorrow, metadata_probe=False)
        self.assertIsNone(get.call_args.args[0].get_header("If-none-match"))
        self.assertEqual(accepted.path.read_bytes(), prior)

    def test_bad_bundle_component_is_rejected_without_cache(self):
        with self.assertRaises(UnusableGTFS):
            self.resolve(self.empty_pila, source="sample-component")
        self.assertIsNone(self.cache.state("sample-component"))
        self.assertFalse((self.cache.root / "sample-component" / "current.zip").exists())

    def test_failed_state_write_preserves_previous_then_recovers_interrupted_swap(self):
        accepted = self.resolve(self.good)
        previous_bytes = accepted.path.read_bytes()
        replacement = make_archive(self.root / "replacement.zip", {
            "stops.txt": TABLES["stops.txt"].replace("Piła", "New stop")
        })
        with patch.object(self.cache, "_write_state", side_effect=OSError("test interruption")):
            result = self.resolve(replacement)
        self.assertEqual(result.status, "preserved-stale")
        self.assertEqual(result.path.read_bytes(), previous_bytes)
        # Simulate termination between atomic replacement of the ZIP and of state.json.
        candidate = accepted.path.with_name("simulated-candidate.zip")
        candidate.write_bytes(replacement.read_bytes())
        os.replace(candidate, accepted.path)
        result = self.resolve(self.empty_pila)
        self.assertEqual(result.status, "preserved-stale")
        self.assertEqual(result.path.read_bytes(), previous_bytes)
        self.assertFalse(list(accepted.path.parent.glob(".recover-*")))


class ProductionPreparationTests(unittest.TestCase):
    def _load_prepare_module(self):
        script_path = Path(__file__).resolve().parents[1] / "scripts" / "prepare_gtfs_artifacts.py"
        specification = importlib.util.spec_from_file_location(
            "prepare_gtfs_artifacts_test_module", script_path
        )
        self.assertIsNotNone(specification)
        module = importlib.util.module_from_spec(specification)
        with patch.object(sys, "path", [str(script_path.parent), *sys.path]):
            specification.loader.exec_module(module)
        return module

    def test_transformed_cache_evidence_is_attached_to_the_exact_archive(self):
        archive = make_archive(Path(tempfile.mkdtemp()) / "provider.zip")
        self.addCleanup(archive.parent.rmdir)
        self.addCleanup(archive.unlink)
        digest = hashlib.sha256(archive.read_bytes()).hexdigest()
        fingerprints = {
            "schemaVersion": 1,
            "status": "verified",
            "structureFingerprint": "1" * 64,
            "scheduleFingerprint": "2" * 64,
            "calendarFingerprint": "3" * 64,
            "geometryFingerprint": "4" * 64,
            "metadataFingerprint": "5" * 64,
            "providerSpecificFingerprint": "6" * 64,
            "memberSetFingerprint": "7" * 64,
            "contentFingerprint": "8" * 64,
            "unsupportedDependencies": [],
        }
        artifacts = {"external": {"cta-chicago": {
            "path": str(archive), "sha256": digest, "size": archive.stat().st_size,
        }}}
        cache = Mock()
        cache.semantic_fingerprints.return_value = (fingerprints, "computed-and-stored")

        module = self._load_prepare_module()
        with patch.dict(os.environ, {
            "HALTEWECKER_EXTERNAL_BUILD_CACHE_PROVIDERS": "cta-chicago",
        }), patch.object(module, "validation_enabled", return_value=True):
            module.attach_transformed_cache_evidence(cache, artifacts)

        cache.semantic_fingerprints.assert_called_once()
        self.assertEqual(
            artifacts["external"]["cta-chicago"]["semanticFingerprints"],
            fingerprints | {"rawZipSHA256": digest},
        )
        self.assertEqual(
            artifacts["external"]["cta-chicago"]["semanticEvidenceStatus"],
            "computed-and-stored",
        )

    def test_transformed_cache_evidence_failure_does_not_block_full_preparation(self):
        archive = make_archive(Path(tempfile.mkdtemp()) / "provider.zip")
        self.addCleanup(archive.parent.rmdir)
        self.addCleanup(archive.unlink)
        digest = hashlib.sha256(archive.read_bytes()).hexdigest()
        artifacts = {"external": {"cta-chicago": {
            "path": str(archive), "sha256": digest, "size": archive.stat().st_size,
        }}}
        cache = Mock()
        cache.semantic_fingerprints.side_effect = OSError("temporary workspace unavailable")

        module = self._load_prepare_module()
        with patch.dict(os.environ, {
            "HALTEWECKER_EXTERNAL_BUILD_CACHE_PROVIDERS": "cta-chicago",
        }), patch.object(module, "validation_enabled", return_value=True):
            module.attach_transformed_cache_evidence(cache, artifacts)

        self.assertNotIn("semanticFingerprints", artifacts["external"]["cta-chicago"])

    def test_composed_feed_preparation_rejects_bad_component_before_bundle(self):
        with tempfile.TemporaryDirectory() as context:
            root = Path(context)
            config = root / "config"
            config.mkdir()
            release = root / "candidate"
            release.mkdir()
            primary = make_archive(root / "primary.zip")
            corrupt = root / "corrupt.zip"
            corrupt.write_bytes(b"not a zip")
            sources = config / "external-gtfs-sources.json"
            sources.write_text(json.dumps([{
                "id": "test-provider", "cities": "config/cities.json", "timezone": "Europe/Warsaw",
                "feedBundle": [{"id": "good", "url": str(primary)}, {"id": "bad", "url": str(corrupt)}],
            }]))
            (config / "cities.json").write_text(json.dumps([{
                "id": "pila", "name": "Piła", "packageMode": "external",
                "latitude": 53.1515, "longitude": 16.7382, "radiusMeters": 26000,
            }]))
            event = release / ".gtfs-failure-event.json"
            timestamp = datetime(2026, 12, 2, 10, tzinfo=timezone.utc).timestamp()
            process = subprocess.run(
                [sys.executable, "-B", "scripts/prepare_gtfs_artifacts.py", "--gtfs-url", str(primary),
                 "--swiss-gtfs-url", str(primary), "--cache-root", str(root / "cache"),
                 "--external-sources", str(sources), "--output", str(release / "gtfs-artifacts.json"),
                 "--release-root", str(release)],
                env=os.environ | {
                    "HALTEWECKER_GTFS_EARLY_VALIDATION": "1",
                    "HALTEWECKER_GTFS_VALIDATION_STARTED": str(int(timestamp)),
                    "HALTEWECKER_GTFS_VALIDATION_WORKSPACE": str(release),
                    "HALTEWECKER_GTFS_FAILURE_EVENT": str(event),
                },
                text=True, capture_output=True,
            )
            self.assertNotEqual(process.returncode, 0)
            self.assertEqual(json.loads(event.read_text())["providerID"], "test-provider-bad", process.stderr)
            self.assertFalse((release / "source-bundles" / "test-provider.zip").exists())
            self.assertFalse((release / "gtfs-artifacts.json").exists())
            self.assertFalse(list(release.glob(".gtfs-check-*")))

    def test_optional_source_skips_preserves_and_recovers_without_registry_changes(self):
        with tempfile.TemporaryDirectory() as context:
            root = Path(context)
            config = root / "config"
            config.mkdir()
            release = root / "release"
            release.mkdir()
            primary = make_archive(root / "primary.zip", {
                "calendar_dates.txt": TABLES["calendar_dates.txt"] + "SVC,20261203,1\n",
            })
            upstream = root / "provider.zip"
            sources = config / "external-gtfs-sources.json"
            provider = {
                "id": "test-provider", "cities": "config/cities.json", "timezone": "Europe/Warsaw",
                "url": str(upstream), "classification": "optional", "importIntoStaticDepartures": True,
            }
            sources.write_text(json.dumps([provider]))
            (config / "cities.json").write_text(json.dumps([{
                "id": "test-city", "name": "Test City", "packageMode": "external",
                "latitude": 53.1515, "longitude": 16.7382, "radiusMeters": 26000,
            }]))
            manifest = release / "gtfs-artifacts.json"

            def prepare(day):
                timestamp = datetime(2026, 12, day, 10, tzinfo=timezone.utc).timestamp()
                return subprocess.run(
                    [sys.executable, "-B", "scripts/prepare_gtfs_artifacts.py",
                     "--gtfs-url", str(primary), "--swiss-gtfs-url", str(primary),
                     "--cache-root", str(root / "cache"), "--external-sources", str(sources),
                     "--output", str(manifest), "--release-root", str(release)],
                    env=os.environ | {
                        "HALTEWECKER_GTFS_EARLY_VALIDATION": "1",
                        "HALTEWECKER_GTFS_VALIDATION_STARTED": str(int(timestamp)),
                        "HALTEWECKER_GTFS_VALIDATION_WORKSPACE": str(release),
                    },
                    text=True, capture_output=True,
                )

            def result(day, status):
                process = prepare(day)
                self.assertEqual(process.returncode, 0, process.stderr)
                output = json.loads(manifest.read_text())
                self.assertEqual(set(output["sources"]), {"germany", "swiss"})
                report = output["external"]["test-provider"]
                self.assertEqual(report["status"], status)
                return report

            self.assertNotIn("path", result(2, "skipped-unavailable"))
            make_archive(upstream)
            accepted = result(2, "updated")
            upstream.write_bytes(b"corrupt")
            self.assertEqual(result(2, "preserved-stale")["sha256"], accepted["sha256"])
            self.assertNotIn("path", result(3, "skipped-unavailable"))
            make_archive(upstream, {
                "calendar_dates.txt": "service_id,date,exception_type\nSVC,20261203,1\n",
            })
            self.assertNotEqual(result(3, "updated")["sha256"], accepted["sha256"])
            self.assertEqual(json.loads(sources.read_text()), [provider])
            upstream.write_bytes(b"corrupt")
            sources.write_text(json.dumps([provider | {"id": "required-source", "classification": "required"}]))
            self.assertNotEqual(prepare(2).returncode, 0)

    def test_optional_ttc_window_isolates_expired_feeds_and_recovers(self):
        with tempfile.TemporaryDirectory() as context:
            root = Path(context)
            config = root / "config"
            config.mkdir()
            release = root / "release"
            release.mkdir()
            primary = make_archive(root / "primary.zip", {
                "calendar_dates.txt": TABLES["calendar_dates.txt"] + "SVC,20261203,1\n",
            })
            calendar = (
                "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n"
                "SVC,1,1,1,1,1,1,1,20261202,{}\n"
            )
            for provider in ("ttc-surface", "ttc-subway", "other-required"):
                make_archive(root / f"{provider}.zip", {
                    "calendar.txt": calendar.format("20261208" if provider.startswith("ttc-") else "20261216"),
                    "calendar_dates.txt": None,
                })
            sources = config / "external-gtfs-sources.json"
            providers = [
                {"id": provider, "cities": "config/cities.json", "timezone": "Europe/Warsaw",
                 "url": str(root / f"{provider}.zip"),
                 "classification": "optional" if provider.startswith("ttc-") else "required",
                 "validateStaticWindow": provider.startswith("ttc-")}
                for provider in ("ttc-surface", "ttc-subway", "other-required")
            ]
            sources.write_text(json.dumps(providers))
            (config / "cities.json").write_text(json.dumps([{
                "id": "test-city", "name": "Test City", "packageMode": "external",
                "latitude": 53.1515, "longitude": 16.7382, "radiusMeters": 26000,
            }]))
            manifest = release / "gtfs-artifacts.json"
            timestamp = datetime(2026, 12, 2, 10, tzinfo=timezone.utc).timestamp()

            def prepare():
                process = subprocess.run(
                    [sys.executable, "-B", "scripts/prepare_gtfs_artifacts.py",
                     "--gtfs-url", str(primary), "--swiss-gtfs-url", str(primary),
                     "--cache-root", str(root / "cache"), "--external-sources", str(sources),
                     "--output", str(manifest), "--release-root", str(release)],
                    env=os.environ | {
                        "HALTEWECKER_GTFS_EARLY_VALIDATION": "1",
                        "HALTEWECKER_STATIC_WINDOW_DAYS": "15",
                        "HALTEWECKER_GTFS_VALIDATION_STARTED": str(int(timestamp)),
                        "HALTEWECKER_GTFS_VALIDATION_WORKSPACE": str(release),
                    }, text=True, capture_output=True,
                )
                self.assertEqual(process.returncode, 0, process.stderr)
                return json.loads(manifest.read_text())["external"]

            entries = prepare()
            self.assertEqual(entries["other-required"]["status"], "updated")
            from scripts.release_integrity import unavailable_sources, validate_candidate_sources
            self.assertEqual(set(unavailable_sources(providers, entries)), {"ttc-surface", "ttc-subway"})
            validate_candidate_sources(providers, entries, set(), root)
            for provider in ("ttc-surface", "ttc-subway"):
                self.assertEqual(entries[provider]["status"], "skipped-unavailable")
                self.assertNotIn("path", entries[provider])
                make_archive(root / f"{provider}.zip", {
                    "calendar.txt": calendar.format("20261216"), "calendar_dates.txt": None,
                })
            entries = prepare()
            for provider in ("ttc-surface", "ttc-subway"):
                self.assertEqual(entries[provider]["status"], "updated")

    def test_resume_rejects_stale_window_and_mismatched_sha(self):
        with tempfile.TemporaryDirectory() as context:
            release = Path(context)
            repository = Path.cwd()
            write_preflight_checkpoint(release, repository, 0)
            with self.assertRaisesRegex(ValueError, "calendar window changed"):
                verify_preflight_checkpoint(release, repository)
            point = release / "gtfs-early-validation.json"
            state = json.loads(point.read_text())
            state["gitSHA"] = "0" * 40
            point.write_text(json.dumps(state))
            with self.assertRaisesRegex(ValueError, "Git SHA mismatch"):
                verify_preflight_checkpoint(release, repository)


class FailureReportTests(unittest.TestCase):
    def test_report_survives_candidate_cleanup_and_bounds_storage(self):
        with tempfile.TemporaryDirectory() as context:
            root = Path(context)
            candidate = root / "release-1"
            candidate.mkdir()
            destination = root / "diagnostics"
            with patch.dict(os.environ, {"HALTEWECKER_GTFS_FAILURE_EVENT": str(candidate / ".gtfs-failure-event.json")}):
                record_source_failure("poland-pila", reason="no stops", fallback="unavailable")
            (candidate / "release-state.json").write_text(json.dumps({"completedStage": "build"}))
            write_report(destination, candidate, root, Path.cwd(), "early-gtfs-validation", 1,
                         "initialization=2 early-gtfs-validation=10")
            for path in candidate.iterdir():
                path.unlink()
            candidate.rmdir()
            payload = json.loads((destination / "release-1.failure.json").read_text())
            self.assertEqual(payload["lastGTFSRejection"]["providerID"], "poland-pila")
            self.assertEqual(payload["lastPersistedCheckpoint"], "build")
            self.assertEqual(payload["stageElapsedSeconds"]["early-gtfs-validation"], 10)
            for index in range(MAX_REPORTS + 2):
                write_report(destination, root / f"retention-{index}", root, Path.cwd(), "build", 1, "")
            self.assertEqual(len(list(destination.glob("*.failure.json"))), MAX_REPORTS)
            candidate.mkdir()
            (candidate / ".gtfs-unavailable.json").write_text(json.dumps({
                "total": 1, "sources": {"test-provider": {"reason": "empty stops.txt"}},
            }))
            write_report(destination, candidate, root, Path.cwd(), "commit", 0, "commit=2")
            report = json.loads((destination / "release-1.outage.json").read_text())
            self.assertEqual(report["skippedSources"]["sources"]["test-provider"]["reason"], "empty stops.txt")
            self.assertEqual(len(list(destination.glob("*.json"))), MAX_REPORTS)
