import contextlib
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
    _columns,
    _merge_annual_identity_row,
    _rows,
    build_window_scoped_archive,
    calendar_window_evidence,
    max_stop_time_day_offset,
    select_effective_austrian_components,
    validate_austrian_component,
)
from gtfs_source_cache import GTFSArtifactCache
import download_austrian_gtfs as downloader
from download_austrian_gtfs import download_calendar_valid_source, preserve_cached_sources
from build_german_departure_index import connect, populate_active_services
from normalized_provider_artifact import classify_semantic_change, combine_semantic_fingerprints, fingerprint_gtfs_archive
from austrian_sources import load_austrian_sources
from scripts.incremental_build_planner import Manifest, Operation, build_plan
from scripts.artifact_provenance import canonical_content_provenance
from tests.test_incremental_build_planner import evidence as planner_evidence, source as planner_source
import import_static_departures_database as static_importer


class AustrianRolloverTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix="austrian-rollover-test-")
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)

    def test_streamed_columns_match_row_reader(self):
        archive = self.root / "columns.zip"
        with zipfile.ZipFile(archive, "w") as output:
            output.writestr("stop_times.txt", 'trip_id,stop_id,arrival_time\n" a,b ", s1 ,25:10:00\n\nx,s2\n')
        fields = ("trip_id", "arrival_time", "missing")
        expected = [tuple(row.get(field, "") for field in fields) for _, row in _rows(archive, "stop_times.txt")]
        self.assertEqual(list(_columns(archive, "stop_times.txt", fields)), expected)
        with zipfile.ZipFile(archive, "w") as output:
            output.writestr("stop_times.txt", "trip_id,trip_id\na,b\n")
        with self.assertRaises(ValueError):
            list(_columns(archive, "stop_times.txt", fields))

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

    @staticmethod
    def rewrite_table(path, table, transform):
        temporary = path.with_suffix(".rewritten.zip")
        with zipfile.ZipFile(path) as source, zipfile.ZipFile(
            temporary, "w", compression=zipfile.ZIP_DEFLATED,
        ) as destination:
            for name in source.namelist():
                if name != table:
                    destination.writestr(name, source.read(name))
                    continue
                with source.open(name) as raw, io.TextIOWrapper(raw, encoding="utf-8-sig", newline="") as text:
                    reader = csv.DictReader(text)
                    fields = list(reader.fieldnames or [])
                    records = [transform(dict(row)) for row in reader]
                    for row in records:
                        for field in row:
                            if field not in fields:
                                fields.append(field)
                output = io.StringIO(newline="")
                writer = csv.DictWriter(output, fieldnames=fields, extrasaction="ignore", lineterminator="\n")
                writer.writeheader()
                writer.writerows(records)
                destination.writestr(name, output.getvalue().encode("utf-8"))
        temporary.replace(path)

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

    def test_effective_component_selection_excludes_superseded_linz_2025(self):
        superseded = self.archive("linz-2025", "20250101", "20261231", service_id="old")
        previous = self.archive("linz-2026", "20260101", "20261212", service_id="previous")
        current = self.archive("linz-2027", "20261213", "20271231", service_id="current")

        selected, offset = select_effective_austrian_components(
            [superseded, previous, current], date(2026, 12, 12), date(2026, 12, 27),
        )

        self.assertEqual(selected, [previous, current])
        self.assertEqual(offset, 0)

    def test_effective_component_selection_keeps_prior_year_for_overnight_service_date(self):
        previous = self.archive(
            "previous-overnight", "20260101", "20261212", service_id="previous",
            departure="25:30:00",
        )
        current = self.archive("current-overnight", "20261213", "20271231", service_id="current")

        selected, offset = select_effective_austrian_components(
            [previous, current], date(2026, 12, 13), date(2026, 12, 27),
        )

        self.assertEqual(selected, [previous, current])
        self.assertEqual(offset, 1)

    def test_effective_component_selection_keeps_calendar_coverage_with_no_active_departures(self):
        no_service = self.archive(
            "covered-no-service", "20261212", "20261212", service_id="inactive",
            weekdays="0,0,0,0,0,0,0",
        )

        selected, _offset = select_effective_austrian_components(
            [no_service], date(2026, 12, 12), date(2026, 12, 12),
        )

        self.assertEqual(selected, [no_service])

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
        self.assertEqual([row["stop_id"] for row in self.rows(output, "stops.txt")], ["stop-2027"])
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

    def test_unreferenced_annual_stop_conflict_does_not_block_selected_component(self):
        old = self.archive(
            "2026", "20261101", "20261212", service_id="old-service", trip_id="old-trip",
            stop_id="shared-stop",
        )
        new = self.archive(
            "2027", "20261210", "20271231", service_id="new-service", trip_id="new-trip",
            stop_id="shared-stop",
        )
        with zipfile.ZipFile(old) as archive:
            old_tables = {name: archive.read(name) for name in archive.namelist()}
        old_tables["stops.txt"] = b"stop_id,stop_name,stop_lat,stop_lon\nshared-stop,Old Stop,47,15\n"
        old.write_bytes(b"")
        with zipfile.ZipFile(old, "w", compression=zipfile.ZIP_DEFLATED) as archive:
            for name, payload in old_tables.items():
                archive.writestr(name, payload)
        output = self.root / "unreferenced-stop-conflict.zip"
        build_window_scoped_archive([old, new], output, date(2026, 12, 12), date(2026, 12, 14))

        self.assertEqual(self.rows(output, "trips.txt")[0]["trip_id"], "new-trip")
        self.assertEqual(self.rows(output, "stops.txt"), [{
            "stop_id": "shared-stop", "stop_name": "2027", "stop_lat": "48", "stop_lon": "16",
        }])

    def test_referenced_annual_stop_identity_conflict_fails_closed(self):
        old = self.archive(
            "2026", "20261101", "20261212", service_id="old-service", trip_id="old-trip",
            stop_id="shared-stop",
        )
        new = self.archive(
            "2027", "20261212", "20271231", service_id="new-service", trip_id="new-trip",
            stop_id="shared-stop",
        )
        with zipfile.ZipFile(old) as archive:
            old_tables = {name: archive.read(name) for name in archive.namelist()}
        old_tables["stops.txt"] = b"stop_id,stop_name,stop_lat,stop_lon\nshared-stop,Old Stop,47,15\n"
        old.write_bytes(b"")
        with zipfile.ZipFile(old, "w", compression=zipfile.ZIP_DEFLATED) as archive:
            for name, payload in old_tables.items():
                archive.writestr(name, payload)
        self.rewrite_table(new, "stops.txt", lambda row: row | {"location_type": "1"})

        output = self.root / "referenced-stop-conflict.zip"
        with self.assertRaisesRegex(ValueError, "conflict in stops"):
            build_window_scoped_archive([old, new], output, date(2026, 12, 11), date(2026, 12, 12))

        self.assertFalse(output.exists())
        self.assertEqual(list(self.root.glob(".austrian-window-*")), [])

    def test_same_physical_stop_display_update_is_resolved_and_recorded(self):
        old = self.archive("2026", "20261101", "20261211", stop_id="stable-stop")
        new = self.archive("2027", "20261212", "20271231", stop_id="stable-stop")
        output = self.root / "stop-display-update.zip"

        evidence = build_window_scoped_archive([old, new], output, date(2026, 12, 11), date(2026, 12, 12))

        self.assertEqual(self.rows(output, "stops.txt")[0]["stop_name"], "2027")
        self.assertEqual(evidence["identityResolution"]["byTable"]["stops.txt"]["count"], 1)
        self.assertEqual(evidence["identityResolution"]["byTable"]["stops.txt"]["samples"][0]["resolution"], "stop-display-metadata")

    def test_tariff_zone_changes_do_not_change_physical_stop_identity(self):
        old = self.archive("2026-zone", "20261101", "20261211", stop_id="stable-stop")
        new = self.archive("2027-zone", "20261212", "20271231", stop_id="stable-stop")
        self.rewrite_table(old, "stops.txt", lambda row: row | {"stop_name": "Stable", "zone_id": "zone-old"})
        self.rewrite_table(new, "stops.txt", lambda row: row | {"stop_name": "Stable", "zone_id": "zone-new"})
        output = self.root / "zone-handover.zip"

        evidence = build_window_scoped_archive(
            [old, new], output, date(2026, 12, 11), date(2026, 12, 12),
        )

        stops = self.rows(output, "stops.txt")
        self.assertEqual(len(stops), 1)
        self.assertEqual(stops[0]["stop_id"], "stable-stop")
        self.assertEqual(stops[0]["zone_id"], "")
        self.assertEqual(
            evidence["identityResolution"]["byTable"]["stops.txt"]["samples"][0]["resolution"],
            "stop-tariff-metadata",
        )
        self.assertEqual(len(self.rows(output, "trips.txt")), 2)

    def test_missing_tariff_zone_preserves_available_component_value(self):
        old = self.archive("2026-zone-empty", "20261101", "20261211", stop_id="stable-stop")
        new = self.archive("2027-zone-empty", "20261212", "20271231", stop_id="stable-stop")
        self.rewrite_table(old, "stops.txt", lambda row: row | {"zone_id": "zone-old"})
        self.rewrite_table(new, "stops.txt", lambda row: row | {"zone_id": ""})
        output = self.root / "zone-enrichment.zip"

        build_window_scoped_archive(
            [old, new], output, date(2026, 12, 11), date(2026, 12, 12),
        )

        self.assertEqual(self.rows(output, "stops.txt")[0]["zone_id"], "zone-old")

    def test_parent_enrichment_and_tariff_change_are_classified_independently(self):
        old = self.archive("2026-parent-zone", "20261101", "20261211", stop_id="platform")
        new = self.archive("2027-parent-zone", "20261212", "20271231", stop_id="platform")
        self.rewrite_table(old, "stops.txt", lambda row: row | {
            "stop_name": "Platform", "zone_id": "old-zone", "location_type": "0",
        })
        raw = new.with_name("parent-zone-raw.zip")
        new.rename(raw)
        with zipfile.ZipFile(raw) as source, zipfile.ZipFile(new, "w") as archive:
            for name in source.namelist():
                archive.writestr(name, source.read(name) if name != "stops.txt" else
                                 "stop_id,stop_name,stop_lat,stop_lon,location_type,parent_station,zone_id\n"
                                 "platform,Platform,48,16,0,station,new-zone\n"
                                 "station,Station,48,16,1,,new-zone\n")
        output = self.root / "parent-zone-enrichment.zip"

        evidence = build_window_scoped_archive(
            [old, new], output, date(2026, 12, 11), date(2026, 12, 12),
        )

        platform = next(row for row in self.rows(output, "stops.txt") if row["stop_id"] == "platform")
        self.assertEqual(platform["parent_station"], "station")
        self.assertEqual(platform["zone_id"], "")
        self.assertIn(
            "parent_station",
            evidence["identityResolution"]["byTable"]["stops.txt"]["samples"][0]["changedFields"],
        )

    def test_verified_catalog_stops_survive_window_scoping_without_departures(self):
        old = self.archive("catalog", "20261101", "20261231", stop_id="operating-stop")
        self.rewrite_table(
            old, "stops.txt",
            lambda row: row | {"stop_name": "Operating stop", "zone_id": ""},
        )
        with zipfile.ZipFile(old) as source:
            tables = {name: source.read(name) for name in source.namelist()}
        tables["stops.txt"] += b"catalog-only-stop,Catalog only,48.1,16.1\n"
        with zipfile.ZipFile(old, "w", compression=zipfile.ZIP_DEFLATED) as archive:
            for name, payload in tables.items():
                archive.writestr(name, payload)
        output = self.root / "catalog-window.zip"
        evidence = build_window_scoped_archive(
            [old], output, date(2026, 12, 1), date(2026, 12, 2),
            catalog_stop_ids={"catalog-only-stop"},
            catalog_evidence={"status": "verified", "providerID": "fixture"},
        )

        self.assertEqual(
            {row["stop_id"] for row in self.rows(output, "stops.txt")},
            {"operating-stop", "catalog-only-stop"},
        )
        self.assertEqual(len(self.rows(output, "trips.txt")), 1)
        self.assertEqual(evidence["stopCatalog"]["status"], "verified")
        self.assertEqual(evidence["stopCatalog"]["selectedStopCount"], 1)

    def test_linz_catalog_stop_is_owned_without_a_trip_or_departure(self):
        source = {
            "id": "linz-ag", "datasetId": 69, "identifierPrefix": "linz-ag:",
            "cities": ["linz"],
        }
        stop_data = self.root / "linz-stop-data"
        (stop_data / "stops").mkdir(parents=True)
        package = [{
            "id": "linz-ag:at:44:41072:4",
            "sourceStopIDs": ["linz-ag:at:44:41072:4"],
            "name": "Linz Hbf",
        }]
        (stop_data / "manifest.json").write_text(json.dumps({
            "cities": [{"id": "linz", "url": "stops/linz.json"}],
        }), encoding="utf-8")
        (stop_data / "stops" / "linz.json").write_text(json.dumps(package), encoding="utf-8")
        catalog_ids, catalog_evidence = static_importer._austrian_catalog_stop_evidence(
            stop_data, source,
        )
        annual = self.archive("linz-catalog", "20261101", "20261231", stop_id="at:44:41072:0:11")
        self.rewrite_table(annual, "stops.txt", lambda row: row | {
            "stop_name": "Linz Hbf", "location_type": "0",
        })
        with zipfile.ZipFile(annual) as archive:
            tables = {name: archive.read(name) for name in archive.namelist()}
        tables["stops.txt"] += b"at:44:41072:4,Linz Hbf,48.2904,14.2914,1\n"
        with zipfile.ZipFile(annual, "w", compression=zipfile.ZIP_DEFLATED) as archive:
            for name, payload in tables.items():
                archive.writestr(name, payload)
        prepared = self.root / "linz-window.zip"
        build_window_scoped_archive(
            [annual], prepared, date(2026, 12, 1), date(2026, 12, 2),
            catalog_stop_ids=catalog_ids, catalog_evidence=catalog_evidence,
        )

        database = connect(self.root / "catalog-only.sqlite")
        self.addCleanup(database.close)
        with zipfile.ZipFile(prepared) as archive:
            static_importer.populate_gtfs(
                database, archive, identifier_prefix="linz-ag:",
                stop_id_prefix="linz-ag:", provider_id="linz-ag", commit=False,
            )
        city_ids = static_importer.populate_provider_city_memberships(
            database, stop_data, {"linz"}, indexed_ownership_lookup=True,
        )

        self.assertEqual(city_ids, {"linz"})
        self.assertEqual(
            database.execute(
                "SELECT stop_id FROM raw_stops WHERE stop_id='linz-ag:at:44:41072:4'"
            ).fetchall(),
            [("linz-ag:at:44:41072:4",)],
        )
        self.assertEqual(
            database.execute(
                "SELECT provider_id FROM provider_entities "
                "WHERE entity_type='raw_stops' AND key_1='linz-ag:at:44:41072:4'"
            ).fetchall(),
            [("linz-ag",)],
        )
        self.assertEqual(
            database.execute(
                "SELECT provider_id, city_id, stop_id FROM provider_city_stops "
                "WHERE provider_id='linz-ag' AND stop_id='linz-ag:at:44:41072:4'"
            ).fetchall(),
            [("linz-ag", "linz", "linz-ag:at:44:41072:4")],
        )
        self.assertEqual(
            database.execute("SELECT COUNT(*) FROM stop_times WHERE raw_stop_id='linz-ag:at:44:41072:4'").fetchone()[0],
            0,
        )
        self.assertEqual(database.execute("PRAGMA integrity_check").fetchone()[0], "ok")

    def test_unknown_city_package_stop_still_fails_provider_ownership(self):
        stop_data = self.root / "unknown-linz-stop-data"
        (stop_data / "stops").mkdir(parents=True)
        (stop_data / "manifest.json").write_text(json.dumps({
            "cities": [{"id": "linz", "url": "stops/linz.json"}],
        }), encoding="utf-8")
        (stop_data / "stops" / "linz.json").write_text(json.dumps([{
            "id": "linz-ag:invented-stop",
            "sourceStopIDs": ["linz-ag:invented-stop"],
        }]), encoding="utf-8")
        database = connect(self.root / "unknown-city-stop.sqlite")
        self.addCleanup(database.close)
        with self.assertRaisesRegex(ValueError, "Could not resolve provider ownership"):
            static_importer.populate_provider_city_memberships(
                database, stop_data, {"linz"}, indexed_ownership_lookup=True,
            )

    def test_verified_catalog_rejects_stop_missing_from_all_components(self):
        archive = self.archive("missing-catalog", "20261101", "20261231")
        output = self.root / "missing-catalog-window.zip"
        with self.assertRaisesRegex(ValueError, "absent from its source components"):
            build_window_scoped_archive(
                [archive], output, date(2026, 12, 1), date(2026, 12, 2),
                catalog_stop_ids={"invented-stop"},
            )
        self.assertFalse(output.exists())

    def test_shared_service_id_is_component_scoped_to_prevent_cross_year_trip_leakage(self):
        old = self.archive(
            "2026", "20261101", "20261212", service_id="TA", trip_id="old-trip",
            route_id="stable-route", stop_id="stable-stop",
        )
        new = self.archive(
            "2027", "20261213", "20271231", service_id="TA", trip_id="new-trip",
            route_id="stable-route", stop_id="stable-stop",
        )
        output = self.root / "component-services.zip"

        evidence = build_window_scoped_archive([old, new], output, date(2026, 12, 12), date(2026, 12, 14))

        trips = self.rows(output, "trips.txt")
        self.assertEqual({row["trip_id"] for row in trips}, {"old-trip", "new-trip"})
        self.assertEqual(len({row["service_id"] for row in trips}), 2)
        service_dates = {
            row["service_id"]: {entry["date"] for entry in self.rows(output, "calendar_dates.txt") if entry["service_id"] == row["service_id"]}
            for row in trips
        }
        self.assertEqual(service_dates[trips[0]["service_id"]] | service_dates[trips[1]["service_id"]], {"20261212", "20261213", "20261214"})
        self.assertEqual(evidence["calendarResolution"]["strategy"], "exact-active-date-materialization")
        self.assertEqual(evidence["calendarResolution"]["componentScopedServiceCount"], 2)
        self.assertEqual(
            {entry["sourceServiceID"] for entry in evidence["calendarResolution"]["serviceMappings"]},
            {"TA"},
        )
        self.assertEqual(len(evidence["calendarResolution"]["serviceMappings"]), 2)

    def test_identical_shared_trip_id_with_yearly_service_change_keeps_exact_active_dates(self):
        old = self.archive(
            "2026", "20261101", "20261211", service_id="TA", trip_id="shared-trip",
            route_id="stable-route", stop_id="stable-stop",
        )
        new = self.archive(
            "2027", "20261212", "20271231", service_id="TA", trip_id="shared-trip",
            route_id="stable-route", stop_id="stable-stop",
        )
        self.rewrite_table(old, "trips.txt", lambda row: row | {"block_id": "old-block"})
        self.rewrite_table(new, "trips.txt", lambda row: row | {"block_id": "new-block"})
        output = self.root / "shared-trip-yearly-service.zip"

        evidence = build_window_scoped_archive([old, new], output, date(2026, 12, 11), date(2026, 12, 13))

        trips = self.rows(output, "trips.txt")
        self.assertEqual(len(trips), 1)
        self.assertEqual(trips[0]["trip_id"], "shared-trip")
        self.assertEqual(trips[0]["block_id"], "new-block")
        self.assertTrue(trips[0]["service_id"].startswith("__hw_trip_"))
        self.assertEqual(
            {row["date"] for row in self.rows(output, "calendar_dates.txt")},
            {"20261211", "20261212", "20261213"},
        )
        self.assertEqual(evidence["calendarResolution"]["sharedTripServiceCount"], 1)

    def test_calendar_window_matrix_preserves_old_cross_year_and_new_year_components(self):
        old = self.archive("2026", "20261101", "20261212", trip_id="old-trip", route_id="old-route")
        new = self.archive("2027", "20261213", "20271231", trip_id="new-trip", route_id="new-route")
        cases = (
            ("old-only", date(2026, 12, 1), date(2026, 12, 5), {"trip-old-only"}),
            ("dec10-24", date(2026, 12, 10), date(2026, 12, 24), {"trip-old-only", "trip-new-only"}),
            ("dec12-26", date(2026, 12, 12), date(2026, 12, 26), {"trip-old-only", "trip-new-only"}),
            ("dec13-27", date(2026, 12, 13), date(2026, 12, 27), {"trip-new-only"}),
            ("jan-one-component", date(2027, 1, 1), date(2027, 1, 14), {"trip-new-only"}),
        )

        for name, first, last, expected_trips in cases:
            output = self.root / f"{name}.zip"
            build_window_scoped_archive([old, new], output, first, last)
            expected_trips = {"old-trip" if value == "trip-old-only" else "new-trip" for value in expected_trips}
            self.assertEqual({row["trip_id"] for row in self.rows(output, "trips.txt")}, expected_trips, name)
            materialized = {row["date"] for row in self.rows(output, "calendar_dates.txt")}
            self.assertTrue(all(first.strftime("%Y%m%d") <= value <= last.strftime("%Y%m%d") for value in materialized), name)

    def test_route_rejects_operator_missing_from_its_component(self):
        old = self.archive("2026", "20261101", "20261211", route_id="shared-route")
        new = self.archive("2027", "20261212", "20271231", route_id="shared-route")
        self.rewrite_table(new, "routes.txt", lambda row: row | {"agency_id": "different-agency"})
        output = self.root / "route-agency-conflict.zip"

        with self.assertRaisesRegex(ValueError, "references a missing agency"):
            build_window_scoped_archive([old, new], output, date(2026, 12, 11), date(2026, 12, 12))

        self.assertFalse(output.exists())

    def test_shared_trip_and_route_keep_ids_across_operator_handover(self):
        old = self.archive("2026", "20261101", "20261211", route_id="shared", trip_id="t", stop_id="s")
        new = self.archive("2027", "20261212", "20271231", route_id="shared", trip_id="t", stop_id="s")
        self.rewrite_table(new, "routes.txt", lambda row: row | {"agency_id": "b"})
        self.rewrite_table(new, "agency.txt", lambda row: row | {"agency_id": "b", "agency_name": "New Transit"})
        output = self.root / "handover.zip"
        evidence = build_window_scoped_archive([old, new], output, date(2026, 12, 11), date(2026, 12, 12))

        self.assertEqual(evidence["operatorAssignments"], {"routes": 1, "intervals": 2})
        self.assertEqual([(row["route_id"], row["agency_id"]) for row in self.rows(output, "routes.txt")],
                         [("shared", "")])
        self.assertEqual([row["trip_id"] for row in self.rows(output, "stop_times.txt")], ["t"])
        from contextlib import closing
        with closing(connect(self.root / "handover.sqlite")) as connection, zipfile.ZipFile(output) as archive:
            static_importer.populate_gtfs(connection, archive, identifier_prefix="at:", provider_id="test")
            static_importer.import_austrian_operator_assignments(connection, archive, "at:")
            self.assertEqual(connection.execute("""
                SELECT trip_id, from_date, through_date, agency_id, agency_name
                FROM trip_operator_assignments JOIN schedule_operators USING (operator_key)
                ORDER BY from_date
            """).fetchall(), [
                ("at:t", "20261211", "20261211", "at:a", "Fixture Transit"),
                ("at:t", "20261212", "20261212", "at:b", "New Transit"),
            ])
            self.assertEqual(connection.execute("PRAGMA foreign_key_check").fetchall(), [])
            self.assertEqual(connection.execute("PRAGMA integrity_check").fetchall(), [("ok",)])

    def test_parent_enrichment_requires_station_in_the_supplying_component(self):
        old = self.archive("2026", "20261101", "20261211", stop_id="platform")
        new = self.archive("2027", "20261212", "20271231", stop_id="platform")
        self.rewrite_table(old, "stops.txt", lambda row: row | {"stop_name": "Platform"})
        self.rewrite_table(new, "stops.txt", lambda row: row | {
            "stop_name": "Platform", "parent_station": "station",
        })
        output = self.root / "station-enrichment.zip"
        with self.assertRaisesRegex(ValueError, "missing station"):
            build_window_scoped_archive([old, new], output, date(2026, 12, 11), date(2026, 12, 12))

        original = new.with_name("without-station.zip")
        new.rename(original)
        with zipfile.ZipFile(original) as source, zipfile.ZipFile(new, "w") as archive:
            for name in source.namelist():
                if name == "stops.txt":
                    archive.writestr(name, "stop_id,stop_name,stop_lat,stop_lon,parent_station,location_type\n"
                                     "platform,Platform,48,16,station,0\nstation,Station,48,16,,1\n")
                else:
                    archive.writestr(name, source.read(name))
        self.rewrite_table(old, "stops.txt", lambda row: row | {"location_type": "0"})
        evidence = build_window_scoped_archive([old, new], output, date(2026, 12, 11), date(2026, 12, 12))
        self.assertEqual([(row["stop_id"], row["parent_station"]) for row in self.rows(output, "stops.txt")],
                         [("platform", "station"), ("station", "")])
        self.assertEqual([row["stop_id"] for row in self.rows(output, "stop_times.txt")], ["platform", "platform"])
        self.assertEqual(evidence["identityResolution"]["byTable"]["stops.txt"]["fieldChanges"], {"parent_station": 1})
        build_window_scoped_archive([new], output, date(2027, 1, 1), date(2027, 1, 2))
        self.assertEqual([(row["stop_id"], row["parent_station"]) for row in self.rows(output, "stops.txt")],
                         [("platform", "station"), ("station", "")])

    def test_full_stop_package_keeps_station_and_platform_identity(self):
        from scripts.build_stop_packages import build_austrian_stop_packages_from_sources
        old = self.archive("2026", "20261101", "20261211", stop_id="platform")
        new = self.archive("2027", "20261212", "20271231", stop_id="platform")
        self.rewrite_table(old, "stops.txt", lambda row: row | {"stop_name": "Station"})
        raw = new.with_name("unlinked.zip")
        new.rename(raw)
        with zipfile.ZipFile(raw) as source, zipfile.ZipFile(new, "w") as archive:
            for name in source.namelist():
                archive.writestr(name, source.read(name) if name != "stops.txt" else
                                 "stop_id,stop_name,stop_lat,stop_lon,parent_station,location_type\n"
                                 "platform,Station,48,16,parent,\nparent,Station,48.001,16,,1\n")
        city = {"id": "test-city", "name": "City", "packageMode": "austrian",
                "latitude": 48, "longitude": 16, "radiusMeters": 500}
        config = {"id": "test", "identifierPrefix": "test:", "cities": ["test-city"]}
        output = self.root / "stopdata"
        with zipfile.ZipFile(old) as old_archive, zipfile.ZipFile(new) as new_archive:
            build_austrian_stop_packages_from_sources({"test": [old_archive, new_archive]}, [city], output, [config])
        rows = json.loads((output / "stops/test-city.json").read_text())
        self.assertEqual({row["id"] for row in rows}, {"test:parent", "test:platform"})
        platform = next(row for row in rows if row["id"] == "test:platform")
        self.assertEqual(platform["parentStation"], "test:parent")
        self.assertEqual(platform["parentStations"], ["test:parent"])
        self.assertEqual(platform["sourceStopIDs"], ["test:platform"])

    def test_full_stop_package_uses_newer_coordinate_for_stable_public_stop_id(self):
        from scripts.build_stop_packages import build_austrian_stop_packages_from_sources

        old = self.archive("2026", "20261101", "20261211", stop_id="stable-stop")
        new = self.archive("2027", "20261212", "20271231", stop_id="stable-stop")
        self.rewrite_table(old, "stops.txt", lambda row: row | {"stop_name": "Stable Stop"})
        self.rewrite_table(new, "stops.txt", lambda row: row | {
            "stop_name": "Stable Stop", "stop_lat": "48.0007", "stop_lon": "16.0007",
        })
        city = {
            "id": "test-city", "name": "City", "packageMode": "austrian",
            "latitude": 48, "longitude": 16, "radiusMeters": 500,
        }
        config = {"id": "test", "identifierPrefix": "test:", "cities": ["test-city"]}
        output = self.root / "stable-stopdata"

        with zipfile.ZipFile(old) as old_archive, zipfile.ZipFile(new) as new_archive:
            build_austrian_stop_packages_from_sources(
                {"test": [old_archive, new_archive]}, [city], output, [config],
            )

        rows = json.loads((output / "stops/test-city.json").read_text())
        matching = [row for row in rows if row["id"] == "test:stable-stop"]
        self.assertEqual(len(matching), 1)
        self.assertAlmostEqual(matching[0]["latitude"], 48.0007)
        self.assertAlmostEqual(matching[0]["longitude"], 16.0007)

    def test_synthetic_trip_service_identifier_cannot_collide_with_upstream_id(self):
        trip_id = "shared-trip"
        generated_service_id = "__hw_trip_" + hashlib.sha256(trip_id.encode("utf-8")).hexdigest()
        old = self.archive(
            "2026", "20261101", "20261211", service_id="TA", trip_id=trip_id,
            route_id="stable-route", stop_id="stable-stop",
        )
        new = self.archive(
            "2027", "20261212", "20271231", service_id=generated_service_id, trip_id=trip_id,
            route_id="stable-route", stop_id="stable-stop",
        )
        output = self.root / "generated-service-collision.zip"

        with self.assertRaisesRegex(ValueError, "generated trip service identifier collides"):
            build_window_scoped_archive([old, new], output, date(2026, 12, 11), date(2026, 12, 12))

        self.assertFalse(output.exists())
        self.assertEqual(list(self.root.glob(".austrian-window-*")), [])

    def test_route_display_change_is_resolved_without_changing_route_id(self):
        old = self.archive("2026", "20261101", "20261211", route_id="stable-route")
        new = self.archive("2027", "20261212", "20271231", route_id="stable-route")
        self.rewrite_table(new, "routes.txt", lambda row: row | {"route_long_name": "Updated display name"})
        output = self.root / "route-display-update.zip"

        evidence = build_window_scoped_archive([old, new], output, date(2026, 12, 11), date(2026, 12, 12))

        self.assertEqual(self.rows(output, "routes.txt")[0]["route_id"], "stable-route")
        self.assertEqual(self.rows(output, "routes.txt")[0]["route_long_name"], "Updated display name")
        self.assertEqual(evidence["identityResolution"]["byTable"]["routes.txt"]["count"], 1)

    def test_referenced_stop_location_update_preserves_public_identity_and_services(self):
        old = self.archive("2026", "20261101", "20261211", stop_id="stable-stop")
        new = self.archive("2027", "20261212", "20271231", stop_id="stable-stop")
        self.rewrite_table(old, "stops.txt", lambda row: row | {"stop_name": "Stable Stop"})
        self.rewrite_table(new, "stops.txt", lambda row: row | {
            "stop_name": "Stable Stop", "stop_lat": "48.0007", "stop_lon": "16.0007",
        })
        output = self.root / "stop-location-update.zip"

        evidence = build_window_scoped_archive(
            [old, new], output, date(2026, 12, 11), date(2026, 12, 12),
        )

        stops = self.rows(output, "stops.txt")
        self.assertEqual(len(stops), 1)
        self.assertEqual(stops[0]["stop_id"], "stable-stop")
        self.assertEqual((stops[0]["stop_lat"], stops[0]["stop_lon"]), ("48.0007", "16.0007"))
        self.assertEqual({row["trip_id"] for row in self.rows(output, "stop_times.txt")},
                         {"trip-2026", "trip-2027"})
        self.assertEqual(
            evidence["identityResolution"]["byTable"]["stops.txt"]["byResolution"],
            {"stop-location-update": 1},
        )

    def test_stop_location_update_still_rejects_identity_change(self):
        old = self.archive("2026", "20261101", "20261211", stop_id="stable-stop")
        new = self.archive("2027", "20261212", "20271231", stop_id="stable-stop")
        self.rewrite_table(new, "stops.txt", lambda row: row | {
            "stop_lat": "48.0007", "location_type": "1",
        })
        output = self.root / "stop-location-identity-conflict.zip"

        with self.assertRaisesRegex(ValueError, "conflict in stops"):
            build_window_scoped_archive(
                [old, new], output, date(2026, 12, 11), date(2026, 12, 12),
            )

        self.assertFalse(output.exists())

    def test_platform_code_can_be_enriched_without_changing_stop_id(self):
        old = self.archive("2026", "20261101", "20261211", stop_id="stable-platform")
        new = self.archive("2027", "20261212", "20271231", stop_id="stable-platform")
        self.rewrite_table(old, "stops.txt", lambda row: row | {"stop_name": "Stable Platform"})
        self.rewrite_table(new, "stops.txt", lambda row: row | {"platform_code": "A"})
        self.rewrite_table(new, "stops.txt", lambda row: row | {"stop_name": "Stable Platform"})
        output = self.root / "stop-platform-enrichment.zip"

        evidence = build_window_scoped_archive(
            [old, new], output, date(2026, 12, 11), date(2026, 12, 12),
        )

        stops = self.rows(output, "stops.txt")
        self.assertEqual(len(stops), 1)
        self.assertEqual(stops[0]["stop_id"], "stable-platform")
        self.assertEqual(stops[0]["platform_code"], "A")
        self.assertEqual(
            evidence["identityResolution"]["byTable"]["stops.txt"]["byResolution"],
            {"stop-platform-enrichment": 1},
        )

    def test_sanitized_real_conflict_profiles_match_identity_rules(self):
        profiles_path = Path(__file__).parent / "fixtures" / "austrian-rollover-real-conflict-profiles.json"
        profiles = json.loads(profiles_path.read_text(encoding="utf-8"))

        for profile in profiles:
            with self.subTest(profile=profile["observation"]):
                merged, resolution, changed_fields = _merge_annual_identity_row(
                    profile["table"], profile["before"], profile["after"],
                )
                self.assertEqual(changed_fields, profile["changedFields"])
                if profile["expectedResolution"] == "fail-closed":
                    self.assertIsNone(merged)
                    self.assertEqual(resolution, "")
                else:
                    self.assertIsNotNone(merged)
                    self.assertEqual(resolution, profile["expectedResolution"])

    def test_transfer_service_id_extension_is_resolved_and_recorded(self):
        old = self.archive(
            "2026", "20261101", "20261211", trip_id="old-trip", route_id="old-route", stop_id="shared-stop",
        )
        new = self.archive(
            "2027", "20261212", "20271231", trip_id="new-trip", route_id="new-route", stop_id="shared-stop",
        )
        for path, service_id in ((old, "old-service"), (new, "new-service")):
            with zipfile.ZipFile(path, "a", compression=zipfile.ZIP_DEFLATED) as archive:
                archive.writestr(
                    "transfers.txt",
                    "from_stop_id,to_stop_id,transfer_type,min_transfer_time,service_id\n"
                    f"shared-stop,shared-stop,0,0,{service_id}\n",
                )
        output = self.root / "transfer-extension.zip"

        evidence = build_window_scoped_archive([old, new], output, date(2026, 12, 11), date(2026, 12, 12))

        self.assertEqual(len(self.rows(output, "transfers.txt")), 1)
        self.assertEqual(evidence["identityResolution"]["byTable"]["transfers.txt"]["fieldChanges"], {"service_id": 1})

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

    def test_all_eight_registered_sources_cross_year_windows_and_sqlite_import(self):
        sources = load_austrian_sources()
        self.assertEqual(len(sources), 8)
        manifest_sources = []
        cases = (
            ("old-only", date(2026, 12, 1), date(2026, 12, 5), {"old"}),
            ("dec10-24", date(2026, 12, 10), date(2026, 12, 24), {"old", "new"}),
            ("dec12-26", date(2026, 12, 12), date(2026, 12, 26), {"old", "new"}),
            ("dec13-27", date(2026, 12, 13), date(2026, 12, 27), {"new"}),
            ("jan", date(2027, 1, 1), date(2027, 1, 14), {"new"}),
        )

        for source in sources:
            source_id = str(source["id"])
            old = self.archive(
                f"{source_id}-2026", "20261101", "20261212", service_id="TA",
                trip_id=f"trip-{source_id}-old", route_id=f"route-{source_id}-old",
                stop_id=f"stop-{source_id}",
            )
            new = self.archive(
                f"{source_id}-2027", "20261213", "20271231", service_id="TA",
                trip_id=f"trip-{source_id}-new", route_id=f"route-{source_id}-new",
                stop_id=f"stop-{source_id}",
            )
            components = []
            for year, path in ((2026, old), (2027, new)):
                components.append({
                    "source": source_id, "datasetId": source["datasetId"], "year": year,
                    "componentID": f"{source_id}-{year}", "path": str(path),
                    "immutablePath": str(path), "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
                    "size": path.stat().st_size,
                })
            manifest_sources.append({
                **components[-1], "sourceId": source_id, "componentSources": components,
                "componentSchemaVersion": 1,
            })

            for case_name, first, last, expected_years in cases:
                output = self.root / f"{source_id}-{case_name}.zip"
                evidence = build_window_scoped_archive([old, new], output, first, last)
                expected_trips = {
                    f"trip-{source_id}-{year}"
                    for year in expected_years
                }
                self.assertEqual(
                    {row["trip_id"] for row in self.rows(output, "trips.txt")},
                    expected_trips,
                    f"{source_id}/{case_name}",
                )
                self.assertTrue(
                    all(first.strftime("%Y%m%d") <= row["date"] <= last.strftime("%Y%m%d")
                        for row in self.rows(output, "calendar_dates.txt")),
                    f"{source_id}/{case_name}",
                )
                self.assertEqual(
                    evidence["calendarResolution"]["componentScopedServiceCount"],
                    2 if len(expected_years) == 2 else 0,
                )

        manifest = self.root / "all-austria-artifacts.json"
        manifest.write_text(json.dumps({"sources": manifest_sources}), encoding="utf-8")
        city_ids = {str(city) for source in sources for city in source["cities"]}
        database = connect(self.root / "all-austria.sqlite")
        self.addCleanup(database.close)

        with mock.patch.object(static_importer, "load_austrian_sources", return_value=sources), \
                mock.patch.object(static_importer, "configured_austrian_static_city_ids", return_value=city_ids), \
                mock.patch.object(static_importer, "populate_provider_city_memberships", return_value=city_ids), \
                mock.patch.object(static_importer, "register_city_mode"):
            imported_cities = static_importer.import_austrian_gtfs(
                database, self.root, self.root, self.root, self.root / "registry.json", manifest,
                date(2026, 12, 12), date(2026, 12, 14), self.root,
            )

        self.assertEqual(imported_cities, city_ids)
        published_manifest = json.loads(manifest.read_text(encoding="utf-8"))
        self.assertEqual(len(published_manifest["sources"]), 8)
        for entry in published_manifest["sources"]:
            receipt = entry["rolloverPreparationEvidence"]
            self.assertEqual(len(receipt["inputComponents"]), 2)
            self.assertEqual(receipt["calendarResolution"]["componentScopedServiceCount"], 2)
            self.assertEqual(len(receipt["calendarResolution"]["serviceMappings"]), 2)
            self.assertRegex(receipt["preparedArchive"]["sha256"], r"^[0-9a-f]{64}$")
            self.assertRegex(receipt["providerConfigurationSHA256"], r"^[0-9a-f]{64}$")
            self.assertRegex(receipt["generatorFingerprints"]["rolloverBuilder"], r"^[0-9a-f]{64}$")
            self.assertIn("componentSources", entry)
        populate_active_services(
            database, [date(2026, 12, day) for day in (12, 13, 14)],
            provider_ids={str(source["id"]) for source in sources},
        )
        self.assertEqual(database.execute("PRAGMA integrity_check").fetchone()[0], "ok")
        self.assertEqual(database.execute("SELECT COUNT(*) FROM trips").fetchone()[0], 16)
        self.assertEqual(database.execute("SELECT COUNT(*) FROM stop_times").fetchone()[0], 16)
        for service_day in ("20261212", "20261213", "20261214"):
            departures = database.execute("""
                SELECT COUNT(*) FROM stop_times AS st
                JOIN trips AS t ON t.trip_id=st.trip_id
                JOIN active_services AS a ON a.service_id=t.service_id
                WHERE a.service_date=?
            """, (service_day,)).fetchone()[0]
            self.assertEqual(departures, 8, service_day)

    def test_rollover_manifest_evidence_merge_is_atomic_idempotent_and_conflict_checked(self):
        manifest = self.root / "receipt.json"
        original = {"sources": [{"source": "fixture", "preservedField": {"version": "v1"}}]}
        manifest.write_text(json.dumps(original), encoding="utf-8")
        receipt = {"schemaVersion": 1, "preparedArchive": {"sha256": "a" * 64}}

        static_importer._record_austrian_rollover_evidence(manifest, {"fixture": receipt})
        first_write = manifest.read_bytes()
        static_importer._record_austrian_rollover_evidence(manifest, {"fixture": receipt})

        self.assertEqual(manifest.read_bytes(), first_write)
        decoded = json.loads(first_write)
        self.assertEqual(decoded["sources"][0]["preservedField"], {"version": "v1"})
        self.assertEqual(decoded["sources"][0]["rolloverPreparationEvidence"], receipt)
        with self.assertRaisesRegex(ValueError, "Conflicting Austrian rollover preparation evidence"):
            static_importer._record_austrian_rollover_evidence(
                manifest, {"fixture": receipt | {"requestedWindow": {"validFrom": "2027-01-01"}}},
            )

        malformed = self.root / "duplicate-field.json"
        malformed.write_text('{"sources":[],"sources":[]}', encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "duplicate field 'sources'"):
            static_importer._record_austrian_rollover_evidence(malformed, {})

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

    def test_annual_cache_admission_respects_midnight_and_expiry(self):
        cache = GTFSArtifactCache(self.root / "cache")
        for year, end, keep in [(2024, "20241201", False), (2025, "20261212", True)]:
            payload = self.archive(str(year), f"{year}0101", end, departure="25:30:00")
            response = io.BytesIO(payload.read_bytes())
            response.headers = {}
            response.status = 200
            with mock.patch.object(urllib.request, "urlopen", return_value=response):
                with contextlib.nullcontext() if keep else self.assertRaises(downloader.OutsideRequestedWindow):
                    downloader._resolve_mvo_component(
                        {"id": "fixture", "datasetId": 55}, {"year": year},
                        "https://example.test/file", {}, cache, token_value="mock",
                        token_state=None, archive_version="fixture.zip", force_download=True,
                        requested_window=(date(2026, 12, 13), date(2026, 12, 14)),
                    )
            folder = cache.root / f"fixture-{year}"
            self.assertEqual((folder / "current.zip").exists(), keep)
            self.assertFalse(list(folder.glob(".download-*")))

    def test_automatic_schedule_year_boundary(self):
        from scripts.published_artifact_retention import expired_schedule
        normal = self.archive("normal", "20250101", "20251231", departure="23:30:00")
        overnight = self.archive("overnight", "20250101", "20251231", departure="25:10:00")
        self.assertFalse(expired_schedule(normal, date(2025, 1, 1)))
        self.assertTrue(expired_schedule(normal, date(2026, 1, 1)))
        self.assertFalse(expired_schedule(overnight, date(2026, 1, 1)))
        self.assertTrue(expired_schedule(overnight, date(2027, 1, 1)))

    def test_expired_input_requires_release_and_alias_clearance(self):
        import json
        from scripts.published_artifact_retention import expired_annual_inputs
        cache = self.root / "cache/gtfs"
        folder = cache / "austria/vor-2020"
        folder.mkdir(parents=True)
        (folder / ".lock").touch()
        archive = folder / "current.zip"
        archive.write_bytes(self.archive("expired", "20200101", "20201212").read_bytes())
        state = dict(sourceID=folder.name, artifact="current.zip", size=archive.stat().st_size,
                     sourceVersion=dict(year=2020, datasetId=52),
                     validated=True, sha256=hashlib.sha256(archive.read_bytes()).hexdigest())
        (folder / "state.json").write_text(json.dumps(state))
        release = self.root / "releases/active"
        release.mkdir(parents=True)
        (self.root / "current-release").symlink_to(release)
        (self.root / "austria").mkdir()
        rows = [dict(source=item["id"], datasetId=item["datasetId"], year=2026) for item in downloader.load_austrian_sources()]
        for file in (self.root / "austria/artifacts.json", release / "austrian-artifacts.json"):
            file.write_text(json.dumps(dict(sources=rows)))
        self.assertEqual(expired_annual_inputs(self.root, cache), {"annual:austria:vor-2020"})
        from scripts.published_artifact_retention import Retention, Processes
        def preview(processes=None):
            return Retention(self.root, cache / "external-departure-partitions",
                             processes=processes or Processes(), ttl_hours=12, retirement_mounts=lambda: (),
                             retired_providers=expired_annual_inputs(self.root, cache)).run(dry_run=True)
        self.assertEqual(preview()["entries"][0]["decision"], "DELETE")
        opened = Processes(inodes={(archive.stat().st_dev, archive.stat().st_ino)})
        self.assertEqual(preview(opened)["entries"][0]["reason"], "open-fd-or-mmap")
        ordinary = Retention(self.root, cache / "external-departure-partitions",
                             processes=Processes(), ttl_hours=12, retirement_mounts=lambda: (),
                             retired_providers=frozenset({folder.name})).run(dry_run=True)
        self.assertEqual(ordinary["entries"][0]["reason"], "retirement-unvalidated-or-too-new")
        self.assertTrue(archive.exists())
        link = self.root / "austria/alias.zip"
        link.symlink_to(archive)
        self.assertFalse(expired_annual_inputs(self.root, cache))
        link.unlink()
        rows[0]["sha256"] = state["sha256"]
        file.write_text(json.dumps(dict(sources=rows)))
        self.assertFalse(expired_annual_inputs(self.root, cache))
        rows[0].pop("sha256")
        file.write_text(json.dumps(dict(sources=rows)))
        (cache / "austria").rename(cache / "other")
        (self.root / "austria").rename(self.root / "other")
        file = file.rename(release / "other-artifacts.json")
        self.assertEqual(expired_annual_inputs(self.root, cache), {"annual:other:vor-2020"})
        file.write_text("invalid")
        self.assertFalse(expired_annual_inputs(self.root, cache))

    def test_annual_input_retirement_uses_current_date_not_year_start(self):
        import json
        from scripts.published_artifact_retention import expired_annual_inputs, schedule_inventory

        cache = self.root / "cache/gtfs"
        folder = cache / "austria/linz-ag-2025"
        folder.mkdir(parents=True)
        (folder / ".lock").touch()
        archive = folder / "current.zip"
        archive.write_bytes(self.archive("linz-2025", "20250101", "20260103").read_bytes())
        (folder / "state.json").write_text(json.dumps({
            "sourceID": folder.name,
            "artifact": "current.zip",
            "size": archive.stat().st_size,
            "sourceVersion": {"year": 2025, "datasetId": 69},
            "validated": True,
            "sha256": hashlib.sha256(archive.read_bytes()).hexdigest(),
        }))

        release = self.root / "releases/active"
        release.mkdir(parents=True)
        (self.root / "current-release").symlink_to(release)
        (self.root / "austria").mkdir()
        rows = [
            {"source": item["id"], "datasetId": item["datasetId"], "year": 2027}
            for item in downloader.load_austrian_sources()
        ]
        for manifest in (self.root / "austria/artifacts.json", release / "austrian-artifacts.json"):
            manifest.write_text(json.dumps({"sources": rows}))

        jan_first = date(2026, 1, 1)
        after_expiry = date(2026, 1, 4)
        resolved_folder = folder.resolve()
        self.assertEqual(schedule_inventory(cache.resolve(), jan_first)[resolved_folder], "protected")
        self.assertFalse(expired_annual_inputs(
            self.root, cache, inventory=schedule_inventory(cache.resolve(), jan_first), current_date=jan_first,
        ))
        self.assertEqual(schedule_inventory(cache.resolve(), after_expiry)[resolved_folder], "expired")
        self.assertEqual(expired_annual_inputs(
            self.root, cache, inventory=schedule_inventory(cache.resolve(), after_expiry), current_date=after_expiry,
        ), {"annual:austria:linz-ag-2025"})

    def test_downloader_publishes_year_components_with_independent_provenance(self):
        superseded = self.archive("2025", "20250101", "20261231", departure="25:30:00")
        old = self.archive("2026", "20261101", "20261212", departure="25:30:00")
        new = self.archive("2027", "20261213", "20271231", departure="25:30:00")
        payload_by_year = {
            2025: superseded.read_bytes(), 2026: old.read_bytes(), 2027: new.read_bytes(),
        }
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
                version(2025, "version-2025", superseded.stat().st_size),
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
        self.assertEqual(requested_years, [2027, 2026])
        self.assertIsNone(cache.state("fixture-2025"))

    def test_downloader_uses_only_listed_new_year_when_window_is_covered(self):
        current = self.archive("current-2027", "20261213", "20271231", departure="25:30:00")
        requested_years = []

        def response(request, **_kwargs):
            year = int(request.full_url.split("/")[-2])
            requested_years.append(year)
            if year != 2027:
                raise AssertionError(f"unnecessary annual download: {year}")
            result = io.BytesIO(current.read_bytes())
            result.status = 200
            result.headers = {}
            return result

        dataset = {"id": "55", "activeVersions": [{
            "year": "2027", "dataSetVersion": {"id": "version-2027", "created": "2026-12-18T04:31:00Z",
                "file": {"originalName": "mvo-2027.zip", "size": current.stat().st_size}},
        }]}
        source = {"id": "fixture-current", "datasetId": 55}
        with mock.patch.object(urllib.request, "urlopen", side_effect=response):
            receipt = download_calendar_valid_source(
                source, dataset, "mock-token", self.root / "current-published",
                {"MVO_API_BASE": "https://mvo.example.test/api"}, GTFSArtifactCache(self.root / "current-cache"),
                date(2026, 12, 14), date(2027, 1, 3),
            )
        self.assertEqual(requested_years, [2027])
        self.assertEqual([item["componentID"] for item in receipt["componentSources"]], ["2027"])

    def test_downloader_fetches_previous_year_only_for_real_overnight_gap(self):
        previous = self.archive("fallback-2025", "20250101", "20261212", departure="25:30:00")
        old = self.archive("fallback-2026", "20261213", "20261214", departure="25:30:00")
        new = self.archive("fallback-2027", "20261215", "20271231")
        payload_by_year = {
            2025: previous.read_bytes(), 2026: old.read_bytes(), 2027: new.read_bytes(),
        }
        requested_years = []

        def response(request, **_kwargs):
            year = int(request.full_url.split("/")[-2])
            requested_years.append(year)
            result = io.BytesIO(payload_by_year[year])
            result.status = 200
            result.headers = {}
            return result

        def version(year, path):
            return {
                "year": str(year),
                "dataSetVersion": {
                    "id": f"version-{year}",
                    "created": f"2026-12-0{year - 2020}T00:00:00Z",
                    "file": {"originalName": f"mvo-{year}.zip", "size": path.stat().st_size},
                },
            }

        dataset = {
            "id": "55",
            "activeVersions": [version(2025, previous), version(2026, old), version(2027, new)],
        }
        source = {"id": "fixture-fallback", "datasetId": 55}
        cache = GTFSArtifactCache(self.root / "fallback-cache")

        with mock.patch.object(urllib.request, "urlopen", side_effect=response):
            receipt = download_calendar_valid_source(
                source, dataset, "mock-token", self.root / "fallback-published",
                {"MVO_API_BASE": "https://mvo.example.test/api"}, cache,
                date(2026, 12, 13), date(2026, 12, 16),
            )

        self.assertEqual(requested_years, [2027, 2026, 2025])
        self.assertEqual(
            [item["componentID"] for item in receipt["componentSources"]],
            ["2025", "2026", "2027"],
        )
        self.assertEqual(receipt["serviceCalendarEvidence"]["requiredWindow"]["validFrom"], "2026-12-12")

    def test_expired_token_refreshes_before_preserving_a_cached_component(self):
        old = self.archive("cached-auth", "20261101", "20261212")
        new = self.archive("fresh-auth", "20261213", "20271231")
        cache = GTFSArtifactCache(self.root / "cached-auth-refresh")
        metadata = {"year": 2026, "datasetId": 55}
        cache.resolve("fixture-2026", str(old), source_version=metadata)
        requests = []
        environment = {"MVO_TOKEN_URL": "https://auth.example.test/token"}

        def response(request, **_kwargs):
            authorization = request.get_header("Authorization")
            requests.append(authorization)
            if authorization == "Bearer expired-token":
                raise urllib.error.HTTPError(request.full_url, 401, "expired", {}, io.BytesIO())
            result = io.BytesIO(new.read_bytes())
            result.status = 200
            result.headers = {}
            return result

        tokens = {"value": "expired-token"}
        with mock.patch.object(urllib.request, "urlopen", side_effect=response), \
                mock.patch.object(downloader, "token", return_value="fresh-token") as refresh, \
                contextlib.redirect_stdout(io.StringIO()):
            result = downloader._resolve_mvo_component(
                {"id": "fixture", "datasetId": 55}, metadata, "https://example.test/file",
                environment, cache, token_value="expired-token", token_state=tokens,
                archive_version="fixture.zip", force_download=True,
            )

        self.assertEqual(requests, ["Bearer expired-token", "Bearer fresh-token"])
        refresh.assert_called_once_with(environment)
        self.assertEqual(result.status, "updated")
        self.assertEqual(result.path.read_bytes(), new.read_bytes())
        self.assertEqual(tokens["value"], "fresh-token")

    def test_mvo_outage_preserves_verified_cache_after_auth_retry(self):
        old = self.archive("cached-outage", "20261213", "20271231")
        for status, expected_refreshes in ((503, 0), (401, 1)):
            with self.subTest(status=status):
                cache = GTFSArtifactCache(self.root / f"outage-{status}")
                metadata = {"year": 2026, "datasetId": 55}
                cache.resolve("fixture-2026", str(old), source_version=metadata)
                error = urllib.error.HTTPError("https://example.test/file", status, "unavailable", {}, io.BytesIO())
                with mock.patch.object(urllib.request, "urlopen", side_effect=error), \
                        mock.patch.object(downloader, "token", return_value="fresh") as refresh, \
                        contextlib.redirect_stdout(io.StringIO()):
                    result = downloader._resolve_mvo_component(
                        {"id": "fixture", "datasetId": 55}, metadata, "https://example.test/file",
                        {}, cache, token_value="old", token_state={"value": "old"},
                        archive_version="fixture.zip", force_download=True,
                    )
                self.assertEqual(result.status, "preserved-stale")
                self.assertEqual(result.path.read_bytes(), old.read_bytes())
                self.assertEqual(refresh.call_count, expected_refreshes)

    def test_expired_token_refreshes_only_the_failed_annual_component_and_logs_safely(self):
        old = self.archive("2026-auth", "20261101", "20261212")
        new = self.archive("2027-auth", "20261213", "20271231")
        payload_by_year = {2026: old.read_bytes(), 2027: new.read_bytes()}
        requests = []

        def version(year, path):
            return {
                "year": str(year),
                "dataSetVersion": {
                    "id": f"version-{year}",
                    "created": f"2026-12-0{year - 2020}T00:00:00Z",
                    "file": {"originalName": f"mvo-{year}.zip", "size": path.stat().st_size},
                },
            }

        dataset = {
            "id": 55,
            "activeVersions": [version(2026, old), version(2027, new)],
        }
        source = {"id": "fixture", "datasetId": 55}
        cache = GTFSArtifactCache(self.root / "auth-refresh-cache")
        output = self.root / "auth-refresh-published"
        environment = {
            "MVO_API_BASE": "https://mvo.example.test/api",
            "MVO_TOKEN_URL": "https://auth.example.test/token",
            "MVO_USERNAME": "fixture-user",
            "MVO_PASSWORD": "fixture-password",
        }

        def response(request, **_kwargs):
            year = int(request.full_url.split("/")[-2])
            authorization = request.get_header("Authorization")
            requests.append((year, authorization))
            if year == 2025:
                raise urllib.error.HTTPError(request.full_url, 404, "not found", {}, io.BytesIO())
            if year == 2027 and authorization == "Bearer expired-token":
                raise urllib.error.HTTPError(request.full_url, 401, "expired", {}, io.BytesIO())
            result = io.BytesIO(payload_by_year[year])
            result.status = 200
            result.headers = {
                "Content-Disposition": f"attachment; filename=mvo-{year}.zip",
            }
            return result

        logs = io.StringIO()
        token_state = {"value": "expired-token"}
        with mock.patch.object(urllib.request, "urlopen", side_effect=response), \
                mock.patch.object(downloader, "token", return_value="fresh-token") as refresh, \
                contextlib.redirect_stdout(logs):
            receipt = download_calendar_valid_source(
                source, dataset, "expired-token", output, environment, cache,
                date(2026, 12, 12), date(2026, 12, 14), token_state,
            )

        self.assertEqual([item["componentID"] for item in receipt["componentSources"]], ["2026", "2027"])
        self.assertEqual(requests, [
            (2027, "Bearer expired-token"),
            (2027, "Bearer fresh-token"),
            (2026, "Bearer fresh-token"),
        ])
        refresh.assert_called_once_with(environment)
        self.assertEqual(token_state["value"], "fresh-token")
        output_text = logs.getvalue()
        self.assertIn("dataset_id=55 year=2027 version_id=version-2027", output_text)
        self.assertIn("stage=download http_status=401", output_text)
        self.assertIn("stage=authorization http_status=401 status=refresh-and-retry", output_text)
        self.assertIn("archive_version=mvo-2027.zip stage=download http_status=200", output_text)
        self.assertNotIn("expired-token", output_text)
        self.assertNotIn("fresh-token", output_text)
        self.assertNotIn("fixture-password", output_text)
        self.assertNotIn("auth.example.test", output_text)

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
        superseded = self.archive("2025", "20250101", "20261231")
        old = self.archive("2026", "20261101", "20261212", departure="25:30:00")
        new = self.archive("2027", "20261213", "20271231")
        cache = GTFSArtifactCache(self.root / "cache")
        source = {"id": "fixture", "datasetId": 44}
        for year, path in ((2025, superseded), (2026, old), (2027, new)):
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
        self.assertTrue(cache.state("fixture-2025")["validated"])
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
        self.assertEqual(decision["operation"], Operation.SCOPED_UPDATE)


if __name__ == "__main__":
    unittest.main()
