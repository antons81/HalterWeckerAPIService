"""Regression tests for detached RouteRecall geometry compatibility evidence."""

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


class GeometryCompatibilityTests(unittest.TestCase):
    def setUp(self):
        workspace = tempfile.TemporaryDirectory()
        self.addCleanup(workspace.cleanup)
        self.root = Path(workspace.name)
        self.original = self.archive("original")
        self.index = self.write_index("geometry", self.original)

    def archive(self, name, **updates):
        path = self.root / f"{name}.zip"
        tables = {
            "agency.txt": "agency_id,agency_name\na,Transit\n",
            "routes.txt": "route_id,route_short_name\nr,10\n",
            "stops.txt": "stop_id,stop_lat,stop_lon\ns,52,13\nt,53,14\n",
            "trips.txt": "trip_id,route_id,service_id,shape_id,direction_id\nx,r,weekday,p,0\n",
            "shapes.txt": "shape_id,shape_pt_lat,shape_pt_lon,shape_pt_sequence\np,52,13,1\np,53,14,2\n",
            "stop_times.txt": "trip_id,stop_id,stop_sequence,departure_time\nx,s,1,09:00:00\nx,t,2,09:10:00\n",
            "calendar_dates.txt": "service_id,date,exception_type\nweekday,20261204,1\n",
        } | updates
        with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_DEFLATED) as archive:
            for member, data in tables.items():
                archive.writestr(member, data)
            archive.comment = name.encode()
        return path

    def write_index(self, name, source, schema="2"):
        path = self.root / f"{name}.sqlite"
        with zipfile.ZipFile(source) as archive:
            shape_sha = geometry.member_hash(archive, "shapes.txt")
        with closing(sqlite3.connect(path)) as db:
            db.executescript("""
                CREATE TABLE feed_metadata(key TEXT, value TEXT);
                CREATE TABLE shapes(shape_id TEXT, encoded_coordinates BLOB, checksum TEXT,
                                    point_count INTEGER, is_valid INTEGER);
                CREATE TABLE route_patterns(pattern_id TEXT, route_id TEXT, direction_id TEXT, shape_id TEXT,
                                            stop_count INTEGER, validation_status TEXT);
                CREATE TABLE routes(route_id TEXT);
                CREATE TABLE pattern_stops(pattern_id TEXT);
                CREATE TABLE pattern_trips(pattern_id TEXT, trip_id TEXT);
                CREATE TABLE trips(trip_id TEXT, route_id TEXT, direction_id TEXT, shape_id TEXT);
                INSERT INTO route_patterns VALUES ('pattern','r','0','p',2,'validated');
                INSERT INTO routes VALUES ('r');
                INSERT INTO pattern_stops VALUES ('pattern'), ('pattern');
                INSERT INTO pattern_trips VALUES ('pattern','x');
                INSERT INTO trips VALUES ('x','r','0','p');
            """)
            blob = b"geometry"
            db.execute("INSERT INTO shapes VALUES(?,?,?,?,?)",
                       ("p", blob, hashlib.sha256(blob).hexdigest(), 2, 1))
            db.executemany("INSERT INTO feed_metadata VALUES(?,?)", {
                "providerID": "vbb", "schemaVersion": schema, "shapesFileSHA256": shape_sha,
                "archiveSHA256": geometry.file_artifact_provenance(source)[0],
            }.items())
            db.commit()
        return path

    def compare(self, source, *, reference=None, index=None, namespace="vbb"):
        return geometry.compare(
            index or self.index, reference or self.original, source,
            provider_id="vbb", reference_namespace="vbb", candidate_namespace=namespace,
        )

    def test_calendar_only_and_repack_keep_structural_geometry(self):
        calendar = self.archive("calendar", **{
            "calendar_dates.txt": "service_id,date,exception_type\nweekday,20261205,1\n",
            "stop_times.txt": "trip_id,stop_id,stop_sequence,departure_time\nx,s,1,09:30:00\nx,t,2,09:40:00\n",
        })
        for source in (self.original, self.archive("repacked"), calendar):
            with self.subTest(source=source.name):
                report = self.compare(source)
                self.assertEqual(report["status"], "COMPATIBLE")
                self.assertEqual(report["copiesCreated"], 0)
                self.assertTrue(report["requiresConsumerProbe"])

    def test_changed_shape_and_independent_geometry_generation(self):
        changed = self.archive("changed", **{
            "shapes.txt": "shape_id,shape_pt_lat,shape_pt_lon,shape_pt_sequence\np,52,13,1\np,53.01,14,2\n",
        })
        self.assertEqual(self.compare(changed)["changedDependencies"], ["shapes.txt"])
        replacement = self.write_index("replacement", changed)
        self.assertEqual(self.compare(changed, reference=changed, index=replacement)["status"], "COMPATIBLE")

    def test_links_namespace_and_order_are_structural(self):
        for name, updates, expected in (
            ("association", {"trips.txt": "trip_id,route_id,service_id,shape_id,direction_id\nx,r,weekday,q,1\n"}, "trips.txt"),
            ("stop-order", {"stop_times.txt": "trip_id,stop_id,stop_sequence\nx,t,1\nx,s,2\n"}, "stopSequence"),
        ):
            with self.subTest(name=name):
                self.assertIn(expected, self.compare(self.archive(name, **updates))["changedDependencies"])
        self.assertEqual(self.compare(self.original, namespace="different")["changedDependencies"], ["namespace"])

    def test_corruption_missing_incompatible_schema_and_wrong_reference_block(self):
        incompatible = self.write_index("schema-9", self.original, schema="9")
        wrong_reference = self.archive("not-the-reference")
        with closing(sqlite3.connect(self.index)) as db:
            db.execute("UPDATE shapes SET encoded_coordinates=?", (b"tamper",))
            db.commit()
        cases = (
            self.compare(self.original, index=self.root / "missing.sqlite"),
            self.compare(self.original),
            self.compare(self.original, index=incompatible),
            self.compare(self.original, index=self.write_index("working", self.original), reference=wrong_reference),
        )
        self.assertTrue(all(result["status"] == "UNVERIFIED" for result in cases))

    def test_planner_refuses_unbound_vbb_zip(self):
        contract = {key: {"index": "/fixture/index", "referenceZIP": "/fixture/old", "candidateZIP": "/fixture/new",
                          "referenceNamespace": key, "candidateNamespace": key} for key in geometry.PROVIDERS}
        candidate = SimpleNamespace(sources={"vbb": SimpleNamespace(archive=SimpleNamespace(sha256="bound"))})
        with patch.object(geometry, "compare", return_value={
            "status": "COMPATIBLE", "candidateArchiveSHA256": "bound",
        }):
            self.assertTrue(geometry.planner_evidence(contract, candidate)["mountReuseAllowed"])
            candidate.sources.clear()
            self.assertFalse(geometry.planner_evidence(contract, candidate)["mountReuseAllowed"])

    def test_consumer_probe_rejects_fallback_and_changed_stop_sequence(self):
        coordinates = [{"latitude": 52, "longitude": 13}, {"latitude": 53, "longitude": 14}]
        digest = hashlib.sha256(json.dumps(coordinates, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        probes = [{"providerID": key, "city": key, "line": "1", "routeID": key, "patternID": "p",
                   "date": "2026-12-04", "direction": "East", "stopIDs": ["x", "y"], "shapeID": "s",
                   "coordinatesSHA256": digest} for key in sorted(geometry.PROVIDERS)]
        stops = [{"id": "x"}, {"id": "y"}]
        source = "gtfsShapes"

        def get(url):
            parsed = urlsplit(url)
            path = unquote(parsed.path).split("/")
            if path[-1] == "search":
                return {"lines": [{"id": item["routeID"]} for item in probes]}
            if path[-1] == "p":
                return {"pattern": {"stops": stops}}
            if path[-1] == "geometry":
                return {"patterns": [{"id": "p", "stops": stops, "direction": "East", "geometry": coordinates,
                                      "geometrySource": source, "geometryMetadata": {"providerID": path[-2], "shapeID": "s"}}]}
            return {"line": {"id": path[-1], "patterns": [{"id": "p"}]}}

        self.assertEqual(len(geometry.probe_consumer(get, "http://localhost", probes)), 3)
        source = "orderedStops"
        with self.assertRaisesRegex(ValueError, "selected external shape changed"):
            geometry.probe_consumer(get, "http://localhost", probes)
        source = "gtfsShapes"
        stops.reverse()
        with self.assertRaisesRegex(ValueError, "stop order"):
            geometry.probe_consumer(get, "http://localhost", probes)

    def test_planner_keeps_sqlite_operation_when_geometry_blocks_admission(self):
        import contextlib
        import io
        import sys

        from scripts import incremental_build_planner as planner
        from tests.test_incremental_build_planner import evidence, source, window

        release = self.root / "releases/fixture"
        release.mkdir(parents=True)
        (self.root / "current-release").symlink_to(release)
        (release / "departures.sqlite").write_bytes(b"fixture")
        old = source(baseline=True, operations=["REUSE", "CALENDAR_ONLY", "SCOPED_UPDATE"])
        (release / "release-metadata.json").write_text(json.dumps({
            "releaseID": "fixture",
            "sourceArtifacts": {"vbb": {"sha256": old["sha256"]}},
            "incrementalBuild": evidence({"vbb": old}),
        }))
        inputs = self.root / "inputs.json"
        contract = self.root / "contract.json"
        contract.write_text("{}")
        command = ["plan", "--dry-run", "--data-root", str(self.root), "--inputs", str(inputs),
                   "--external-geometry-contract", str(contract)]
        for candidate, operation in (
            (source(), "NOOP"),
            (source(requiredWindow=window(last="2026-12-15")), "CALENDAR_ONLY"),
            (source("new checksum"), "SCOPED_UPDATE"),
        ):
            inputs.write_text(json.dumps(evidence({"vbb": candidate}, diskEstimates={
                "candidateDatabaseBytes": 1024, "artifactsBytes": 0, "workspaceBytes": 0,
                "beforeCloneWorkspaceBytes": 0,
            })))
            with self.subTest(operation=operation), patch.object(sys, "argv", command), patch.object(
                planner, "free_bytes", return_value=100 * planner.GIB,
            ), patch.object(geometry, "planner_evidence", return_value={"mountReuseAllowed": False}),                     contextlib.redirect_stdout(io.StringIO()) as output:
                self.assertEqual(planner.main(), 75)
            report = json.loads(output.getvalue())
            self.assertEqual(report["operation"], operation)
            self.assertFalse(report["ready"])
