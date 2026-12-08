"""Regression tests for registry-backed detached RouteRecall geometry evidence."""

import hashlib
import json
import sqlite3
import tempfile
import unittest
import zipfile
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
from urllib.parse import unquote, urlsplit

from scripts import external_geometry_compatibility as geometry


IMPORTER_SHA = hashlib.sha256(b"fixture-route-recall-importer").hexdigest()
PROVIDER_CONFIG = {
    "providerID": "fixture-shapes",
    "sourceURL": "https://example.test/gtfs.zip",
    "regions": ["X-1"],
    "licenseID": "CC0",
    "attribution": "Fixture",
    "busRouteTypes": [3],
    "enabled": True,
    "priority": 10,
}


class GeometryCompatibilityTests(unittest.TestCase):
    def setUp(self):
        workspace = tempfile.TemporaryDirectory(prefix="geometry-compatibility-test-")
        self.addCleanup(workspace.cleanup)
        self.root = Path(workspace.name)
        self.original = self.archive("original")
        self.index = self.write_index("generation-1", self.original)

    def archive(self, name, **updates):
        path = self.root / f"{name}.zip"
        tables = {
            "agency.txt": "agency_id,agency_name\na,Transit\n",
            "routes.txt": "route_id,agency_id,route_short_name,route_long_name,route_type\nr,a,10,Route 10,3\nunused,a,99,Other,0\n",
            "stops.txt": (
                "stop_id,stop_name,stop_lat,stop_lon,location_type,parent_station,platform_code\n"
                "s,Start,52,13,0,,1\nt,Terminal,53,14,0,,2\n"
            ),
            "trips.txt": "route_id,service_id,trip_id,trip_headsign,direction_id,shape_id\nr,weekday,x,East,0,p\n",
            "stop_times.txt": (
                "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"
                "x,09:00:00,09:00:00,s,1\nx,09:10:00,09:10:00,t,2\n"
            ),
            "shapes.txt": "shape_id,shape_pt_lat,shape_pt_lon,shape_pt_sequence\np,52,13,1\np,53,14,2\n",
            "calendar.txt": "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\nweekday,1,1,1,1,1,0,0,20261201,20261231\n",
            "calendar_dates.txt": "service_id,date,exception_type\nweekday,20261205,1\n",
            "feed_info.txt": "feed_version,feed_start_date,feed_end_date\n20261201,20261201,20261231\n",
        } | updates
        with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_DEFLATED) as archive:
            for member, data in tables.items():
                archive.writestr(member, data)
            archive.comment = name.encode()
        return path

    def write_index(self, version, source, *, include_geometry_evidence=True, importer_sha=IMPORTER_SHA):
        folder = self.root / "geometry" / "fixture-shapes" / "releases" / version
        folder.mkdir(parents=True)
        path = folder / "geometry.sqlite"
        with zipfile.ZipFile(source) as archive:
            shape_sha = geometry.member_hash(archive, "shapes.txt")
        with closing(sqlite3.connect(path)) as db:
            db.executescript("""
                CREATE TABLE feed_metadata(key TEXT PRIMARY KEY, value TEXT NOT NULL);
                CREATE TABLE shapes(shape_id TEXT, encoded_coordinates BLOB, checksum TEXT,
                                    point_count INTEGER, is_valid INTEGER, length_meters REAL,
                                    invalid_reason TEXT);
                CREATE TABLE route_patterns(pattern_id TEXT, route_id TEXT, direction_id TEXT, shape_id TEXT,
                                            stop_count INTEGER, validation_status TEXT, headsign TEXT,
                                            stop_pattern_hash TEXT, validation_json TEXT);
                CREATE TABLE routes(route_id TEXT, agency_id TEXT, short_name TEXT, long_name TEXT, route_type INTEGER);
                CREATE TABLE agencies(agency_id TEXT, agency_name TEXT);
                CREATE TABLE pattern_stops(pattern_id TEXT, stop_sequence INTEGER, stop_id TEXT,
                                           stop_name TEXT, stop_lat REAL, stop_lon REAL,
                                           location_type INTEGER, parent_station TEXT, platform_code TEXT);
                CREATE TABLE pattern_trips(pattern_id TEXT, trip_id TEXT, service_id TEXT);
                CREATE TABLE trips(trip_id TEXT, route_id TEXT, direction_id TEXT, shape_id TEXT);
            """)
            blob = b"encoded-geometry"
            evidence = geometry.geometry_fingerprints(
                source, provider_config=PROVIDER_CONFIG, importer_fingerprint=importer_sha,
            )
            db.executemany("INSERT INTO feed_metadata VALUES (?,?)", {
                "providerID": PROVIDER_CONFIG["providerID"], "schemaVersion": "2",
                "shapesFileSHA256": shape_sha,
                "archiveSHA256": geometry.file_artifact_provenance(source)[0],
            }.items())
            db.execute("INSERT INTO shapes VALUES(?,?,?,?,?,?,?)", (
                "p", blob, hashlib.sha256(blob).hexdigest(), 2, 1, 1000.0, None,
            ))
            db.execute("INSERT INTO routes VALUES(?,?,?,?,?)", ("r", "a", "10", "Route 10", 3))
            db.execute("INSERT INTO agencies VALUES(?,?)", ("a", "Transit"))
            db.execute("INSERT INTO route_patterns VALUES(?,?,?,?,?,?,?,?,?)", (
                "pattern", "r", "0", "p", 2, "validated", "East", "stop-hash", "{}",
            ))
            db.executemany("INSERT INTO pattern_stops VALUES(?,?,?,?,?,?,?,?,?)", (
                ("pattern", 1, "s", "Start", 52.0, 13.0, 0, None, "1"),
                ("pattern", 2, "t", "Terminal", 53.0, 14.0, 0, None, "2"),
            ))
            db.execute("INSERT INTO pattern_trips VALUES(?,?,?)", ("pattern", "x", "weekday"))
            db.execute("INSERT INTO trips VALUES(?,?,?,?)", ("x", "r", "0", "p"))
            db.commit()
        summary = {"provider_id": PROVIDER_CONFIG["providerID"]}
        if include_geometry_evidence:
            summary["geometryEvidence"] = {
                "schemaVersion": geometry.GEOMETRY_EVIDENCE_SCHEMA_VERSION,
                "geometryFingerprint": evidence["geometryFingerprint"],
                "mappingFingerprint": evidence["mappingFingerprint"],
                "calendarFingerprint": evidence["calendarFingerprint"],
                "runtimeMetadataFingerprint": evidence["runtimeMetadataFingerprint"],
                "configurationFingerprint": evidence["configurationFingerprint"],
                "runtimeConfigurationFingerprint": evidence["runtimeConfigurationFingerprint"],
                "importerFingerprint": importer_sha,
                "archiveSHA256": geometry.file_artifact_provenance(source)[0],
                "shapesFileSHA256": shape_sha,
            }
        manifest = {
            "status": "complete", "providerID": PROVIDER_CONFIG["providerID"],
            "artifactVersion": version, "databaseSizeBytes": path.stat().st_size,
            "databaseSHA256": geometry._sha256_file(path), "importSummary": summary,
        }
        (folder / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
        return path

    def compare(self, candidate, *, reference=None, index=None, provider_config=None, importer_sha=IMPORTER_SHA,
                reference_namespace="fixture", candidate_namespace="fixture"):
        return geometry.compare(
            index or self.index, reference or self.original, candidate,
            provider_id=PROVIDER_CONFIG["providerID"],
            reference_namespace=reference_namespace,
            candidate_namespace=candidate_namespace,
            provider_config=provider_config or PROVIDER_CONFIG,
            importer_fingerprint=importer_sha,
        )

    def test_calendar_and_departure_time_do_not_change_geometry_fingerprint(self):
        candidate = self.archive("calendar-and-time", **{
            "calendar_dates.txt": "service_id,date,exception_type\nweekday,20261206,1\n",
            "stop_times.txt": (
                "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"
                "x,10:00:00,10:00:00,s,1\nx,10:10:00,10:10:00,t,2\n"
            ),
        })
        report = self.compare(candidate)
        self.assertEqual(report["classification"], "CALENDAR_ONLY")
        self.assertEqual(report["geometryOperation"], "REUSE_CURRENT")
        self.assertEqual(report["runtimeIndexOperation"], "REFRESH_DETACHED_INDEX")
        self.assertFalse(report["indexReuseAllowed"])
        self.assertEqual(report["candidateFingerprints"]["geometryFingerprint"],
                         report["referenceFingerprints"]["geometryFingerprint"])

    def test_departure_times_reuse_geometry_but_keep_their_own_fingerprint(self):
        candidate = self.archive("time-only", **{
            "stop_times.txt": (
                "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"
                "x,10:00:00,10:00:00,s,1\nx,10:10:00,10:10:00,t,2\n"
            ),
        })
        report = self.compare(candidate)
        self.assertEqual(report["classification"], "SCHEDULE_CHANGED")
        self.assertEqual(report["geometryOperation"], "REUSE_CURRENT")
        self.assertEqual(report["runtimeIndexOperation"], "REUSE_CURRENT")
        self.assertTrue(report["indexReuseAllowed"])
        self.assertNotEqual(report["referenceFingerprints"]["scheduleFingerprint"],
                            report["candidateFingerprints"]["scheduleFingerprint"])

    def test_zip_repack_and_table_row_order_do_not_change_geometry(self):
        candidate = self.root / "repacked.zip"
        with zipfile.ZipFile(self.original) as old, zipfile.ZipFile(candidate, "w") as new:
            for info in reversed(old.infolist()):
                new.writestr(info.filename, old.read(info.filename), compress_type=zipfile.ZIP_STORED)
        report = self.compare(candidate)
        self.assertEqual(report["classification"], "ZIP_REPACK_ONLY")
        self.assertEqual(report["geometryOperation"], "REUSE_CURRENT")
        self.assertTrue(report["indexReuseAllowed"])
        reordered = self.archive("row-order", **{
            "stop_times.txt": (
                "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"
                "x,09:10:00,09:10:00,t,2\nx,09:00:00,09:00:00,s,1\n"
            ),
        })
        self.assertEqual(self.compare(reordered)["classification"], "SEMANTICALLY_UNCHANGED")

    def test_trip_id_change_is_a_pattern_mapping_change(self):
        candidate = self.archive("trip-id", **{
            "trips.txt": "route_id,service_id,trip_id,trip_headsign,direction_id,shape_id\nr,weekday,y,East,0,p\n",
            "stop_times.txt": (
                "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"
                "y,09:00:00,09:00:00,s,1\ny,09:10:00,09:10:00,t,2\n"
            ),
        })
        report = self.compare(candidate)
        self.assertEqual(report["classification"], "STRUCTURE_CHANGED")
        self.assertEqual(report["geometryOperation"], "REBUILD_DETACHED")
        self.assertFalse(report["indexReuseAllowed"])

    def test_imported_routes_stops_and_agencies_are_geometry_dependencies(self):
        cases = {
            "route": self.archive("route-name", **{
                "routes.txt": "route_id,agency_id,route_short_name,route_long_name,route_type\nr,a,10,Changed Route,3\nunused,a,99,Other,0\n",
            }),
            "stop": self.archive("stop-name", **{
                "stops.txt": (
                    "stop_id,stop_name,stop_lat,stop_lon,location_type,parent_station,platform_code\n"
                    "s,Changed Start,52,13,0,,1\nt,Terminal,53,14,0,,2\n"
                ),
            }),
            "agency": self.archive("agency-name", **{
                "agency.txt": "agency_id,agency_name\na,Changed Agency\n",
            }),
            "import-error": self.archive("stop-error", **{
                "stops.txt": (
                    "stop_id,stop_name,stop_lat,stop_lon,location_type,parent_station,platform_code\n"
                    "s,Start,52,13,invalid,,1\nt,Terminal,53,14,0,,2\n"
                ),
            }),
        }
        for label, candidate in cases.items():
            with self.subTest(dependency=label):
                report = self.compare(candidate)
                self.assertEqual(report["classification"], "STRUCTURE_CHANGED")
                self.assertEqual(report["geometryOperation"], "REBUILD_DETACHED")

    def test_filtered_non_bus_route_changes_do_not_invalidate_geometry(self):
        candidate = self.archive("non-bus-route", **{
            "routes.txt": (
                "route_id,agency_id,route_short_name,route_long_name,route_type\n"
                "r,a,10,Route 10,3\nunused,a,changed,Changed Other,0\n"
            ),
        })
        report = self.compare(candidate)
        self.assertEqual(report["classification"], "SEMANTICALLY_UNCHANGED")
        self.assertEqual(report["geometryOperation"], "REUSE_CURRENT")
        self.assertTrue(report["indexReuseAllowed"])

    def test_importer_dependency_members_are_streamed_once(self):
        opened = []
        original_open = zipfile.ZipFile.open

        def recording_open(archive, name, *args, **kwargs):
            member_name = name.filename if isinstance(name, zipfile.ZipInfo) else name
            opened.append(member_name)
            return original_open(archive, name, *args, **kwargs)

        with patch.object(zipfile.ZipFile, "open", new=recording_open):
            geometry.geometry_fingerprints(
                self.original,
                provider_config=PROVIDER_CONFIG,
                importer_fingerprint=IMPORTER_SHA,
            )
        for table in (
            "agency.txt", "routes.txt", "trips.txt", "stop_times.txt", "stops.txt",
            "shapes.txt", "calendar.txt", "calendar_dates.txt", "feed_info.txt",
        ):
            self.assertEqual(opened.count(table), 1, table)

    def test_calendar_and_schedule_are_separate_from_geometry_operation(self):
        candidate = self.archive("calendar-only", **{
            "calendar.txt": (
                "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n"
                "weekday,1,1,1,1,1,0,0,20261202,20270131\n"
            ),
        })
        report = self.compare(candidate)
        self.assertEqual(report["classification"], "CALENDAR_ONLY")
        self.assertEqual(report["geometryOperation"], "REUSE_CURRENT")
        self.assertEqual(report["runtimeIndexOperation"], "REFRESH_DETACHED_INDEX")
        self.assertEqual(report["candidateReadiness"], "BLOCKED_RUNTIME_INDEX_REFRESH")
        self.assertFalse(report["indexReuseAllowed"])

    def test_runtime_registry_change_does_not_invalidate_geometry(self):
        report = self.compare(self.original, provider_config=PROVIDER_CONFIG | {"priority": 20})
        self.assertEqual(report["classification"], "METADATA_ONLY")
        self.assertTrue(report["geometryReuseAllowed"])
        self.assertEqual(report["geometryOperation"], "REUSE_CURRENT")
        self.assertEqual(report["runtimeIndexOperation"], "REFRESH_DETACHED_INDEX")
        self.assertFalse(report["indexReuseAllowed"])

    def test_route_selection_overrides_invalidate_runtime_index_only(self):
        changes = {
            "learningGeometryDefaults": [{"routeNumber": "10", "preferredPatternID": "new-pattern"}],
            "confirmedTerminalComplexes": [{"complexID": "terminal-1", "stopIDs": ["s", "t"]}],
        }
        for field, value in changes.items():
            with self.subTest(field=field):
                report = self.compare(self.original, provider_config=PROVIDER_CONFIG | {field: value})
                self.assertEqual(report["classification"], "METADATA_ONLY")
                self.assertTrue(report["geometryReuseAllowed"])
                self.assertEqual(report["geometryOperation"], "REUSE_CURRENT")
                self.assertEqual(report["runtimeIndexOperation"], "REFRESH_DETACHED_INDEX")
                self.assertFalse(report["indexReuseAllowed"])

    def test_unknown_importer_configuration_fails_closed(self):
        with self.assertRaisesRegex(ValueError, "unverified RouteRecall geometry configuration fields"):
            geometry.geometry_fingerprints(
                self.original,
                provider_config=PROVIDER_CONFIG | {"unreviewedGeometryDependency": True},
                importer_fingerprint=IMPORTER_SHA,
            )

    def test_shape_stop_and_route_pattern_changes_require_detached_geometry_rebuild(self):
        changed_shape = self.archive("shape", **{
            "shapes.txt": "shape_id,shape_pt_lat,shape_pt_lon,shape_pt_sequence\np,52,13,1\np,53.01,14,2\n",
        })
        self.assertEqual(self.compare(changed_shape)["classification"], "STRUCTURE_CHANGED")
        reordered_stops = self.archive("stop-pattern", **{
            "stop_times.txt": (
                "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"
                "x,09:00:00,09:00:00,t,1\nx,09:10:00,09:10:00,s,2\n"
            ),
        })
        self.assertEqual(self.compare(reordered_stops)["classification"], "STRUCTURE_CHANGED")

    def test_missing_or_unsealed_legacy_index_is_not_declared_compatible(self):
        legacy = self.write_index("legacy", self.original, include_geometry_evidence=False)
        report = self.compare(self.original, index=legacy)
        self.assertEqual(report["classification"], "SEMANTICALLY_UNCHANGED")
        self.assertEqual(report["status"], "UNVERIFIED")
        self.assertEqual(report["geometryOperation"], "REBUILD_DETACHED")
        missing = self.compare(self.original, index=self.root / "missing.sqlite")
        self.assertEqual(missing["status"], "UNVERIFIED")

    def test_previous_geometry_evidence_schema_cannot_authorize_reuse(self):
        legacy = self.write_index("legacy-fingerprint-schema", self.original)
        manifest_path = legacy.parent / "manifest.json"
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        manifest["importSummary"]["geometryEvidence"]["schemaVersion"] = 1
        manifest_path.write_text(json.dumps(manifest), encoding="utf-8")

        report = self.compare(self.original, index=legacy)

        self.assertEqual(report["status"], "UNVERIFIED")
        self.assertFalse(report["geometryReuseAllowed"])
        self.assertFalse(report["indexReuseAllowed"])
        self.assertEqual(report["geometryOperation"], "REBUILD_DETACHED")

    def test_namespace_and_importer_contract_changes_are_not_ignored(self):
        namespace = self.compare(self.original, reference_namespace="one", candidate_namespace="two")
        self.assertEqual(namespace["classification"], "MAPPING_CHANGED")
        importer = self.compare(self.original, importer_sha=hashlib.sha256(b"new-importer").hexdigest())
        self.assertEqual(importer["classification"], "SEMANTICALLY_UNCHANGED")
        self.assertEqual(importer["geometryOperation"], "REBUILD_DETACHED")

    def test_invalid_archives_fail_closed_and_duplicate_routes_follow_importer_last_wins(self):
        bad = self.root / "bad.zip"
        bad.write_bytes(b"not zip")
        self.assertEqual(self.compare(bad)["status"], "UNVERIFIED")
        first_order = self.archive("duplicate-route-first-order", **{
            "routes.txt": (
                "route_id,agency_id,route_short_name,route_long_name,route_type\n"
                "r,a,10,Route 10,3\nr,a,10,Route 10 changed,3\n"
            ),
        })
        second_order = self.archive("duplicate-route-second-order", **{
            "routes.txt": (
                "route_id,agency_id,route_short_name,route_long_name,route_type\n"
                "r,a,10,Route 10 changed,3\nr,a,10,Route 10,3\n"
            ),
        })
        first = geometry.geometry_fingerprints(
            first_order, provider_config=PROVIDER_CONFIG, importer_fingerprint=IMPORTER_SHA,
        )
        second = geometry.geometry_fingerprints(
            second_order, provider_config=PROVIDER_CONFIG, importer_fingerprint=IMPORTER_SHA,
        )
        self.assertEqual(first["status"], "verified")
        self.assertEqual(second["status"], "verified")
        self.assertNotEqual(first["geometryFingerprint"], second["geometryFingerprint"])
        self.assertEqual(self.compare(first_order)["classification"], "STRUCTURE_CHANGED")

    def test_order_sensitive_unique_keys_are_checked_across_external_sort_chunks(self):
        duplicate = self.archive("duplicate-stop-time-key", **{
            "stop_times.txt": (
                "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"
                "x,09:00:00,09:00:00,s,1\n"
                "x,09:05:00,09:05:00,t,1\n"
                "x,09:10:00,09:10:00,t,2\n"
            ),
        })
        with patch.object(geometry, "FINGERPRINT_CHUNK_ROWS", 1):
            valid = geometry.geometry_fingerprints(
                self.original,
                provider_config=PROVIDER_CONFIG,
                importer_fingerprint=IMPORTER_SHA,
                temporary_root=self.root,
            )
            self.assertEqual(valid["status"], "verified")
            with self.assertRaisesRegex(ValueError, "order-sensitive duplicate key"):
                geometry.geometry_fingerprints(
                    duplicate,
                    provider_config=PROVIDER_CONFIG,
                    importer_fingerprint=IMPORTER_SHA,
                    temporary_root=self.root,
                )

    def test_registry_drives_provider_inventory_and_source_binding(self):
        registry_path = self.root / "registry.json"
        registry = {"schemaVersion": 1, "providers": [
            PROVIDER_CONFIG | {"enabled": True},
            {"providerID": "disabled", "enabled": False, "sourceURL": None},
        ]}
        registry_path.write_text(json.dumps(registry), encoding="utf-8")
        registry_sha = hashlib.sha256(registry_path.read_bytes()).hexdigest()
        candidate = self.archive("candidate")
        candidate_sha = geometry.file_artifact_provenance(candidate)[0]
        source = SimpleNamespace(
            archive=SimpleNamespace(sha256=candidate_sha, status="verified"),
            components={},
        )
        contract = {
            "registryPath": str(registry_path), "registrySHA256": registry_sha,
            "providers": {"fixture-shapes": {
                "index": str(self.index), "referenceZIP": str(self.original), "candidateZIP": str(candidate),
                "referenceNamespace": "fixture", "candidateNamespace": "fixture",
                "importerFingerprint": IMPORTER_SHA, "upstreamBinding": {"sourceID": "fixture-feed"},
            }},
        }
        report = geometry.planner_evidence(contract, SimpleNamespace(sources={"fixture-feed": source}))
        self.assertTrue(report["registryVerified"])
        self.assertTrue(report["mountReuseAllowed"])
        self.assertEqual(set(report["providers"]), {"fixture-shapes"})
        unbound = geometry.planner_evidence(contract, SimpleNamespace(sources={}))
        self.assertFalse(unbound["mountReuseAllowed"])
        self.assertEqual(unbound["providers"]["fixture-shapes"]["status"], "UNVERIFIED")

    def test_consumer_probe_is_registry_driven_and_rejects_fallback_or_changed_pattern(self):
        coordinates = [{"latitude": 52, "longitude": 13}, {"latitude": 53, "longitude": 14}]
        digest = hashlib.sha256(json.dumps(coordinates, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        probes = [{"providerID": "fixture-shapes", "city": "city", "line": "10", "routeID": "r",
                   "patternID": "p", "date": "2026-12-04", "direction": "East", "stopIDs": ["s", "t"],
                   "shapeID": "shape", "coordinatesSHA256": digest}]
        stops = [{"id": "s"}, {"id": "t"}]
        geometry_source = "gtfsShapes"

        def get(url):
            path = unquote(urlsplit(url).path).split("/")
            if path[-1] == "search":
                return {"lines": [{"id": "r"}]}
            if path[-1] == "p":
                return {"pattern": {"stops": stops}}
            if path[-1] == "geometry":
                return {"patterns": [{"id": "p", "stops": stops, "direction": "East", "geometry": coordinates,
                                      "geometrySource": geometry_source,
                                      "geometryMetadata": {"providerID": "fixture-shapes", "shapeID": "shape"}}]}
            return {"line": {"id": "r", "patterns": [{"id": "p"}]}}

        self.assertEqual(len(geometry.probe_consumer(get, "http://localhost", probes, ["fixture-shapes"])), 1)
        geometry_source = "orderedStops"
        with self.assertRaisesRegex(ValueError, "selected external shape changed"):
            geometry.probe_consumer(get, "http://localhost", probes, ["fixture-shapes"])
        with self.assertRaisesRegex(ValueError, "every enabled registry provider"):
            geometry.probe_consumer(get, "http://localhost", probes, ["fixture-shapes", "another"])

    def test_planner_keeps_sqlite_operation_separate_from_geometry_blocker(self):
        from scripts.incremental_build_planner import apply_geometry_evidence
        plan = {
            "operation": "NOOP", "sqliteOperation": "NOOP", "blockers": [],
            "sources": {"vbb": {"changedDependencyGroups": ["geometry"]}},
        }
        apply_geometry_evidence(plan, {"externalGeometry": {
            "geometryOperation": "REBUILD_DETACHED", "candidateReadiness": "BLOCKED",
            "providers": {"fixture-shapes": {
                "upstreamBinding": {"sourceID": "vbb"},
                "indexReuseAllowed": False, "indexCompatibility": "INCOMPATIBLE",
                "geometryOperation": "REBUILD_DETACHED", "candidateReadiness": "BLOCKED",
                "status": "GEOMETRY_CHANGED",
            }},
        }})
        self.assertEqual(plan["operation"], "NOOP")
        self.assertEqual(plan["sqliteOperation"], "NOOP")
        self.assertEqual(plan["geometryOperation"], "REBUILD_DETACHED")
        self.assertEqual(plan["candidateReadiness"], "BLOCKED")
        self.assertEqual(plan["blockers"], [])
        self.assertTrue(any("current-index-not-proven-reusable" in item
                            for item in plan["geometryBlockers"]))

    def test_missing_candidate_shapes_preserves_only_a_proven_unchanged_index(self):
        candidate = self.archive("candidate-without-shapes")
        with zipfile.ZipFile(candidate, "r") as source:
            members = {name: source.read(name) for name in source.namelist() if name != "shapes.txt"}
        with zipfile.ZipFile(candidate, "w", compression=zipfile.ZIP_DEFLATED) as output:
            for name, contents in members.items():
                output.writestr(name, contents)
        report = self.compare(candidate)
        self.assertEqual(report["status"], "PRESERVED_COMPATIBLE")
        self.assertEqual(report["geometryOperation"], "PRESERVE_CURRENT")
        self.assertEqual(report["runtimeIndexOperation"], "PRESERVE_CURRENT")
        self.assertTrue(report["indexReuseAllowed"])
        self.assertEqual(report["candidateReadiness"], "REQUIRES_CONSUMER_PREFLIGHT")

    def test_missing_candidate_shapes_with_mapping_change_remains_unverified(self):
        candidate = self.archive(
            "candidate-without-shapes-changed-trip",
            **{"trips.txt": "route_id,service_id,trip_id,trip_headsign,direction_id,shape_id\n"
                            "r,weekday,changed-trip,East,0,p\n"},
        )
        with zipfile.ZipFile(candidate, "r") as source:
            members = {name: source.read(name) for name in source.namelist() if name != "shapes.txt"}
        with zipfile.ZipFile(candidate, "w", compression=zipfile.ZIP_DEFLATED) as output:
            for name, contents in members.items():
                output.writestr(name, contents)
        report = self.compare(candidate)
        self.assertEqual(report["status"], "PRESERVED_UNVERIFIED")
        self.assertFalse(report["indexReuseAllowed"])
        self.assertEqual(report["candidateReadiness"], "BLOCKED_GEOMETRY_UNAVAILABLE")

    def test_empty_shapes_table_preserves_index_only_when_mapping_is_unchanged(self):
        candidate = self.archive("candidate-empty-shapes", **{
            "shapes.txt": "shape_id,shape_pt_lat,shape_pt_lon,shape_pt_sequence\n",
        })
        report = self.compare(candidate)
        self.assertEqual(report["status"], "PRESERVED_COMPATIBLE")
        self.assertEqual(report["classification"], "GEOMETRY_UNAVAILABLE")
        self.assertEqual(report["indexCompatibility"], "PRESERVED_COMPATIBLE")


if __name__ == "__main__":
    unittest.main()
