"""Check bootstrap evidence against a canonical SQLite schema fixture."""

import json
import sqlite3
import unittest

from scripts import bootstrap_incremental_baseline as bootstrap
from scripts.artifact_provenance import directory_artifact_provenance, stop_data_artifact_provenance
from scripts.incremental_build_planner import Manifest, Operation, build_plan, load_baseline
from tests import test_incremental_unified_sqlite as fixtures
from tests.test_incremental_build_planner import sha


class BootstrapTests(unittest.TestCase):
    def test_package_inputs_are_not_missing_sql_imports(self):
        for key in ("kyiv-systems", "netherlands", "rnv", "swiss", "vbb"):
            with self.subTest(source=key):
                role, expects_sql = bootstrap.source_role(key, {})
                self.assertNotEqual(role, "unclassified")
                self.assertFalse(expects_sql)
        self.assertEqual(bootstrap.source_role("unknown", {}), ("unclassified", True))
        self.assertEqual(bootstrap.source_role("germany", {"kind": "germany"}), ("germany", True))
        self.assertEqual(bootstrap.source_role("provider", {"kind": "external", "sqlEnabled": False}),
                         ("external-package-gtfs", False))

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
        self.assertEqual(encoded["artifactDigests"]["departures.sqlite"]["sha256"], before)
        self.assertEqual(encoded["artifactDigests"]["stop-data"]["sha256"], expected_stop_digest)
        runtime_manifest.write_text('{"cities":[{"id":"wien"}]}')
        self.assertEqual(stop_data_artifact_provenance(stop_data), (expected_stop_digest, expected_stop_size))
        (stop_data / "manifest.json").write_text("{}")
        self.assertNotEqual(stop_data_artifact_provenance(stop_data)[0], expected_stop_digest)
        self.assertEqual(encoded["sources"]["vor"]["status"], "preserved-stale")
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
        self.assertEqual(build_plan(Manifest.parse(encoded, baseline=False), baseline, inventory, set())["operation"],
                         Operation.FULL_REBUILD)
