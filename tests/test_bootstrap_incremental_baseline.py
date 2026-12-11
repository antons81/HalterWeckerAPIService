"""Check bootstrap evidence against a canonical SQLite schema fixture."""

import json
import hashlib
import sqlite3
import tempfile
import unittest
import zipfile
from pathlib import Path

from scripts import bootstrap_incremental_baseline as bootstrap
from scripts.artifact_provenance import directory_artifact_provenance, stop_data_artifact_provenance
from scripts.incremental_build_planner import Manifest, Operation, build_plan, load_baseline
from tests import test_incremental_unified_sqlite as fixtures
from tests.test_incremental_build_planner import sha


class BootstrapTests(unittest.TestCase):
    def _write_feed(self, path):
        files = {
            "stops.txt": "stop_id,stop_name,stop_lat,stop_lon\ns1,Stop,52.5,13.4\n",
            "routes.txt": "route_id,route_type\nr1,3\n",
            "trips.txt": "route_id,service_id,trip_id\nr1,svc,t1\n",
            "stop_times.txt": "trip_id,stop_id,stop_sequence,departure_time\nt1,s1,1,08:00:00\n",
            "calendar.txt": "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\nsvc,1,1,1,1,1,0,0,20261201,20261231\n",
        }
        with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_DEFLATED) as archive:
            for name, value in files.items():
                archive.writestr(name, value)

    def test_baseline_fingerprint_requires_matching_published_input_provenance(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            release = root / "release"
            release.mkdir()
            feed = root / "input.zip"
            self._write_feed(feed)
            checksum = hashlib.sha256(feed.read_bytes()).hexdigest()
            size = feed.stat().st_size
            entry = {"sha256": checksum, "size": size, "path": str(feed)}
            dependencies = {key: sha(key) for key in bootstrap.DEPENDENCIES}
            config = {"components": []}
            verified = bootstrap.source_semantic_evidence(
                "sample", entry, entry, config, dependencies, release,
            )
            self.assertEqual(verified["status"], "verified")
            self.assertEqual(verified["rawZipSHA256"], checksum)
            self.assertEqual(verified["schemaVersion"], 1)
            self.assertEqual(list(release.iterdir()), [])

            mismatched = bootstrap.source_semantic_evidence(
                "sample", entry | {"sha256": sha("wrong")},
                entry | {"sha256": sha("wrong")}, config, dependencies, release,
            )
            self.assertEqual(mismatched["status"], "unverified")

    def test_composite_baseline_fingerprints_require_all_configured_components(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            release = root / "release"
            release.mkdir()
            primary = root / "bundle.zip"
            north = root / "north.zip"
            south = root / "south.zip"
            for path in (primary, north, south):
                self._write_feed(path)
            def record(path, component_id=None):
                value = {
                    "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
                    "size": path.stat().st_size,
                    "path": str(path),
                }
                if component_id:
                    value["componentID"] = component_id
                return value

            entry = record(primary) | {
                "componentSources": [record(north, "north"), record(south, "south")],
            }
            dependencies = {key: sha(key) for key in bootstrap.DEPENDENCIES}
            complete = bootstrap.source_semantic_evidence(
                "compound", entry, entry, {"components": ["north", "south"]},
                dependencies, release,
            )
            self.assertEqual(complete["status"], "verified")
            self.assertEqual(set(complete["components"]), {"north", "south"})
            incomplete = bootstrap.source_semantic_evidence(
                "compound", entry, entry | {"componentSources": entry["componentSources"][:1]},
                {"components": ["north", "south"]}, dependencies, release,
            )
            self.assertEqual(incomplete["status"], "unverified")

    def test_package_inputs_are_not_missing_sql_imports(self):
        registry = bootstrap.source_registry(bootstrap.Path(__file__).resolve().parents[1])
        artifact_sources = bootstrap.configured_artifact_sources(
            bootstrap.Path(__file__).resolve().parents[1], registry,
        )
        for key in ("kyiv-systems", "netherlands", "rnv", "swiss", "vbb"):
            with self.subTest(source=key):
                role, expects_sql = bootstrap.source_role(key, artifact_sources[key])
                self.assertNotEqual(role, "unclassified")
                self.assertFalse(expects_sql)
        self.assertEqual(bootstrap.source_role("unknown", {}), ("unclassified", True))
        self.assertEqual(bootstrap.source_role("germany", {"kind": "germany"}), ("germany", True))
        self.assertEqual(bootstrap.source_role("provider", {"kind": "external", "sqlEnabled": False}),
                         ("external-package-gtfs", False))

    def test_artifact_progress_preserves_deterministic_digest(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / "b.txt").write_bytes(b"bravo")
            (root / "a.txt").write_bytes(b"alpha")
            progress = []
            ordinary = directory_artifact_provenance(root)
            measured = directory_artifact_provenance(root, progress=lambda *values: progress.append(values))
            self.assertEqual(measured, ordinary)
            self.assertEqual(progress[-1], (10, 10, 2, 2))

    def test_published_calendar_covers_nonservice_days_without_bridging_unknown_gaps(self):
        f = fixtures.UnifiedSQLiteTests("test_noop_and_preserved_stale")
        self.addCleanup(f.doCleanups)
        f.setUp()
        with sqlite3.connect(f.db) as sql:
            dates = bootstrap.witness_dates(sql, "cta-chicago")
            self.assertTrue(dates)
            window = {"validFrom": dates[0], "validThrough": dates[-1]}
            sparse_dates = [dates[0], dates[-1]]
            self.assertEqual(bootstrap.published_window(sql, "cta-chicago", window, sparse_dates), window)
            sql.execute("DELETE FROM calendar")
            self.assertEqual(
                bootstrap.published_window(sql, "cta-chicago", window, sparse_dates),
                {"validFrom": dates[-1], "validThrough": dates[-1]},
            )
            self.assertIsNone(bootstrap.published_window(sql, "cta-chicago", window, []))

    def test_manifest_is_consumable_and_leaves_database_unchanged(self):
        f = fixtures.UnifiedSQLiteTests("test_noop_and_preserved_stale")
        self.addCleanup(f.doCleanups)
        f.setUp()
        metadata_path = f.release / "release-metadata.json"
        metadata = json.loads(metadata_path.read_text())
        metadata.pop("incrementalBuild")
        metadata.update(stopManifestVersion="fixture", inputProvenance={
            "kyiv:supplemental-stop-catalog": {"sha256": sha("catalog")},
        })
        metadata_path.write_text(json.dumps(metadata))
        stop_data = f.release / "stop-data"
        stop_data.mkdir()
        (stop_data / "manifest.json").write_text(json.dumps(metadata | {"version": "fixture"}))
        provenance = stop_data / "provenance"
        provenance.mkdir()
        (provenance / "input-artifacts.json").write_text(json.dumps({
            "sources": {key: {"sha256": entry["sha256"]} for key, entry in f.sources.items()},
        }))
        expected_stop_digest, expected_stop_size = directory_artifact_provenance(stop_data)
        runtime_manifest = stop_data / "manifest" / "transit-radar-cities.json"
        runtime_manifest.parent.mkdir()
        runtime_manifest.write_text('{"cities":[]}')
        (f.release / "gtfs-artifacts.json").write_text(json.dumps({"external": {
            key: {"sha256": entry["sha256"], "status": "preserved-stale" if key == "vor" else "unchanged"}
            for key, entry in f.sources.items()
        }}))
        with sqlite3.connect(f.db) as sql:
            sql.executemany("INSERT INTO metadata VALUES(?,?)", [
                ("releaseID", f.release.name), ("stopDataReleaseID", f.release.name),
                ("stopDataManifestVersion", "fixture"),
            ])
        before = fixtures.content(f.db)
        before_files = set(f.release.iterdir())
        bootstrap.bootstrap(f.release, bootstrap.Path(__file__).resolve().parents[1])
        self.assertEqual(before, fixtures.content(f.db))
        self.assertEqual(before_files, set(f.release.iterdir()))
        encoded = json.loads(metadata_path.read_text())["incrementalBuild"]
        self.assertEqual(encoded["semanticFingerprintSchemaVersion"], 1)
        self.assertEqual(encoded["artifactDigests"]["departures.sqlite"]["sha256"], before)
        self.assertEqual(encoded["artifactDigests"]["stop-data"]["sha256"], expected_stop_digest)
        runtime_manifest.write_text('{"cities":[{"id":"wien"}]}')
        self.assertEqual(stop_data_artifact_provenance(stop_data), (expected_stop_digest, expected_stop_size))
        (stop_data / "manifest.json").write_text("{}")
        self.assertNotEqual(stop_data_artifact_provenance(stop_data)[0], expected_stop_digest)
        self.assertEqual(encoded["sources"]["vor"]["status"], "preserved-stale")
        self.assertEqual(encoded["sources"]["vor"]["semanticFingerprints"]["status"], "unverified")
        for provider in ("cta-chicago", "stm-montreal"):
            with self.subTest(provider=provider):
                scoped = encoded["sources"][provider]["scopedOperationEvidence"]
                self.assertTrue(scoped["implementationSupported"])
                self.assertTrue(scoped["localEquivalenceVerified"])
                self.assertTrue(scoped["productionEvidenceVerified"])
                self.assertEqual(set(scoped["dependencyFingerprints"]),
                                 {"config", "namespace", "ownership", "stops", "shapes", "indexes", "calendar"})
                self.assertEqual(scoped["generatorInputSHA256"], f.sources[provider]["sha256"])
                self.assertEqual(scoped["stopDataSHA256"], encoded["artifactDigests"]["stop-data"]["sha256"])
                self.assertIn("SCOPED_UPDATE", encoded["sources"][provider]["operations"])
        germany = encoded["sources"]["germany"]
        self.assertTrue(germany["scopedOperationEvidence"]["implementationSupported"])
        self.assertTrue(germany["scopedOperationEvidence"]["localEquivalenceVerified"])
        self.assertTrue(germany["scopedOperationEvidence"]["productionEvidenceVerified"])
        self.assertTrue(germany["scopedOperationEvidence"]["supported"])
        self.assertEqual(germany["scopedOperationEvidence"]["blockers"], [])
        self.assertIn("SCOPED_UPDATE", germany["operations"])
        self.assertIn("CALENDAR_ONLY", germany["operations"])
        self.assertFalse(encoded["sources"]["kyiv:supplemental-stop-catalog"]["sqlOwnershipWitness"])
        _, inventory, baseline = load_baseline(f.release)
        for item in encoded["sources"].values():
            item["requiredWindow"] = item["publishedWindow"]
            item["coverage"] = item["publishedWindow"]
        candidate = Manifest.parse(encoded, baseline=False)
        self.assertEqual(build_plan(candidate, baseline, inventory, set())["operation"], Operation.NOOP)
        source = encoded["sources"]["cta-chicago"]
        source["requiredWindow"] = dict(source["requiredWindow"], validThrough="2026-12-16")
        source["coverage"] = source["requiredWindow"]
        self.assertEqual(build_plan(Manifest.parse(encoded, baseline=False), baseline, inventory, set())["operation"],
                         Operation.CALENDAR_ONLY)
        source["sha256"] = sha("updated archive")
        self.assertEqual(build_plan(Manifest.parse(encoded, baseline=False), baseline, inventory, set())["operation"],
                         Operation.SCOPED_UPDATE)
        encoded["sources"]["kyiv:supplemental-stop-catalog"]["sha256"] = sha("updated catalog")
        artifact_plan = build_plan(Manifest.parse(encoded, baseline=False), baseline, inventory, set())
        self.assertEqual(artifact_plan["operation"], Operation.SCOPED_UPDATE)
        self.assertNotEqual(artifact_plan["sqliteOperation"], Operation.FULL_REBUILD)
        self.assertIn("kyiv:supplemental-stop-catalog", artifact_plan["artifactSources"])
