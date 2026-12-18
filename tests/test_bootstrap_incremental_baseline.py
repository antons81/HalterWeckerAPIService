"""Check bootstrap evidence against a canonical SQLite schema fixture."""

import json
import hashlib
import sqlite3
import tempfile
import unittest
import zipfile
from datetime import date
from pathlib import Path
from unittest.mock import patch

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

    def test_baseline_reuses_verified_semantic_fingerprints_without_reopening_archive(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            release = root / "release"
            release.mkdir()
            feed = root / "input.zip"
            self._write_feed(feed)
            checksum = hashlib.sha256(feed.read_bytes()).hexdigest()
            entry = {"sha256": checksum, "size": feed.stat().st_size, "path": str(feed)}
            dependencies = {key: sha(key) for key in bootstrap.DEPENDENCIES}
            verified = bootstrap.source_semantic_evidence(
                "sample", entry, entry, {}, dependencies, release,
            )
            cached_entry = entry | {"semanticFingerprints": verified}

            with patch.object(
                bootstrap,
                "_fingerprint_published_input",
                side_effect=AssertionError("cached evidence must avoid archive scanning"),
            ):
                reused = bootstrap.source_semantic_evidence(
                    "sample", entry, cached_entry, {}, dependencies, release,
                    reuse_cached=True,
                )

            self.assertEqual(reused["status"], "verified")
            self.assertEqual(reused["rawZipSHA256"], checksum)
            self.assertEqual(reused["providerDependenciesFingerprint"],
                             bootstrap.digest(dependencies, "semantic-provider-dependencies"))

    def test_baseline_does_not_reuse_semantic_evidence_for_different_archive(self):
        dependencies = {key: sha(key) for key in bootstrap.DEPENDENCIES}
        entry = {"sha256": sha("new archive"), "size": 14}
        observed = {
            "sha256": sha("old archive"),
            "size": 14,
            "semanticFingerprints": {
                "schemaVersion": 1,
                "status": "verified",
                "unsupportedDependencies": [],
                "rawZipSHA256": sha("old archive"),
                **{field: sha(field) for field in bootstrap.SEMANTIC_FINGERPRINT_FIELDS},
            },
        }
        with patch.object(
            bootstrap,
            "_fingerprint_published_input",
            side_effect=AssertionError("reuse mode must fail closed instead of rescanning"),
        ):
            result = bootstrap.source_semantic_evidence(
                "sample", entry, observed, {}, dependencies, Path("/not-used"),
                reuse_cached=True,
            )
        self.assertEqual(result["status"], "unverified")

    def test_baseline_semantic_cache_requires_matching_schema_size_and_dependencies(self):
        dependencies = {key: sha(key) for key in bootstrap.DEPENDENCIES}
        raw_sha = sha("archive")
        entry = {"sha256": raw_sha, "size": 14}
        fingerprints = {
            "schemaVersion": bootstrap.SEMANTIC_FINGERPRINT_SCHEMA_VERSION,
            "status": "verified",
            "unsupportedDependencies": [],
            "rawZipSHA256": raw_sha,
            **{field: sha(field) for field in bootstrap.SEMANTIC_FINGERPRINT_FIELDS},
        }
        invalid_records = (
            fingerprints | {"schemaVersion": bootstrap.SEMANTIC_FINGERPRINT_SCHEMA_VERSION + 1},
            fingerprints | {"unsupportedDependencies": ["unknown-table"]},
            fingerprints | {"rawZipSHA256": sha("another archive")},
        )

        with patch.object(
            bootstrap,
            "_fingerprint_published_input",
            side_effect=AssertionError("invalid cached evidence must fail closed without rescanning"),
        ):
            for record in invalid_records:
                with self.subTest(record=record):
                    result = bootstrap.source_semantic_evidence(
                        "sample", entry, entry | {"semanticFingerprints": record}, {},
                        dependencies, Path("/not-used"), reuse_cached=True,
                    )
                    self.assertEqual(result["status"], "unverified")
            size_mismatch = bootstrap.source_semantic_evidence(
                "sample", entry, entry | {"size": entry["size"] + 1,
                                         "semanticFingerprints": fingerprints},
                {}, dependencies, Path("/not-used"), reuse_cached=True,
            )
        self.assertEqual(size_mismatch["status"], "unverified")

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
            cached_entry = entry | {"semanticFingerprints": complete}
            cached_entry["componentSources"] = [
                item | {"semanticFingerprints": complete["components"][item["componentID"]]}
                for item in entry["componentSources"]
            ]
            with patch.object(
                bootstrap,
                "_fingerprint_published_input",
                side_effect=AssertionError("composite cache hit must avoid archive scanning"),
            ):
                reused = bootstrap.source_semantic_evidence(
                    "compound", entry, cached_entry, {"components": ["north", "south"]},
                    dependencies, release, reuse_cached=True,
                )
            self.assertEqual(reused["status"], "verified")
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
            previous_query_dates = [
                date.fromisoformat(row[0]).isoformat()
                for row in sql.execute("""
                    SELECT DISTINCT a.service_date
                    FROM provider_entities AS owned
                    JOIN active_services AS a ON a.service_id=owned.key_1
                    WHERE owned.provider_id=? AND owned.entity_type IN ('calendar','calendar_dates')
                    AND EXISTS (
                      SELECT 1 FROM trips AS t WHERE t.service_id=a.service_id
                      AND EXISTS(SELECT 1 FROM provider_entities AS p WHERE p.provider_id=owned.provider_id
                                 AND p.entity_type='trips' AND p.key_1=t.trip_id)
                      AND EXISTS(SELECT 1 FROM stop_times AS st WHERE st.trip_id=t.trip_id)
                    )
                    ORDER BY a.service_date
                """, ("cta-chicago",))
            ]
            dates = bootstrap.witness_dates(sql, "cta-chicago")
            self.assertEqual(dates, previous_query_dates)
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
        from scripts.release_state import _validate_integrity_tree

        expected_stop_size: list[int] = []
        expected_stop_identity = _validate_integrity_tree(stop_data, total_size_out=expected_stop_size)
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
        original_metadata = metadata_path.read_bytes()
        with patch.object(bootstrap, "make_evidence", return_value={"test": "prepared"}):
            prepared = bootstrap.bootstrap(
                f.release,
                bootstrap.Path(__file__).resolve().parents[1],
                publish_metadata=False,
            )
        self.assertEqual(prepared, {"test": "prepared"})
        self.assertEqual(metadata_path.read_bytes(), original_metadata)
        bootstrap.bootstrap(f.release, bootstrap.Path(__file__).resolve().parents[1])
        self.assertEqual(before, fixtures.content(f.db))
        self.assertEqual(before_files, set(f.release.iterdir()))
        encoded = json.loads(metadata_path.read_text())["incrementalBuild"]
        self.assertEqual(encoded["semanticFingerprintSchemaVersion"], 1)
        database_evidence = encoded["artifactDigests"]["departures.sqlite"]
        self.assertNotIn("sha256", database_evidence)
        self.assertEqual(database_evidence["size"], (f.release / "departures.sqlite").stat().st_size)
        self.assertEqual(database_evidence["fileIdentity"]["links"], 1)
        self.assertEqual(encoded["artifactDigests"]["stop-data"]["treeIdentity"], expected_stop_identity)
        self.assertEqual(encoded["artifactDigests"]["stop-data"]["size"], expected_stop_size[0])
        runtime_manifest.write_text('{"cities":[{"id":"wien"}]}')
        self.assertEqual(
            _validate_integrity_tree(stop_data),
            expected_stop_identity,
        )
        (stop_data / "manifest.json").write_text("{}")
        self.assertNotEqual(_validate_integrity_tree(stop_data), expected_stop_identity)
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
                self.assertEqual(
                    scoped["stopDataIdentity"],
                    encoded["artifactDigests"]["stop-data"]["treeIdentity"],
                )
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

    def test_selective_bootstrap_only_scans_selected_provider_ownership(self):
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
        (f.release / "gtfs-artifacts.json").write_text(json.dumps({"external": {
            key: {"sha256": entry["sha256"]} for key, entry in f.sources.items()
        }}))
        with sqlite3.connect(f.db) as sql:
            sql.executemany("INSERT INTO metadata VALUES(?,?)", [
                ("releaseID", f.release.name), ("stopDataReleaseID", f.release.name),
                ("stopDataManifestVersion", "fixture"),
                ("validFrom", "2026-12-01"), ("validThrough", "2026-12-31"),
            ])

        from scripts import scoped_provider_operations

        ownership_calls = []
        original_ownership = scoped_provider_operations.ownership_evidence

        def capture_ownership(connection, provider_id):
            ownership_calls.append(provider_id)
            return original_ownership(connection, provider_id)

        with patch.object(scoped_provider_operations, "ownership_evidence", side_effect=capture_ownership), \
             patch.object(
                 bootstrap,
                 "_fingerprint_published_input",
                 side_effect=AssertionError("Bootstrap must reuse prior archive evidence"),
             ):
            evidence = bootstrap.bootstrap(
                f.release,
                Path(__file__).resolve().parents[1],
                provider_ids={"germany"},
                publish_metadata=False,
            )

        self.assertIn("germany", ownership_calls)
        self.assertNotIn("cta-chicago", ownership_calls)
        self.assertEqual(evidence["sources"]["cta-chicago"]["operations"], ["REUSE"])
        self.assertFalse(evidence["sources"]["cta-chicago"]["sqlOwnershipWitness"])
        self.assertFalse(evidence["sources"]["cta-chicago"]["scopedOperationEvidence"]["supported"])
        self.assertIn(
            "provider-not-selected-for-incremental-capability",
            evidence["sources"]["cta-chicago"]["limitations"],
        )
        candidate_payload = json.loads(json.dumps(evidence))
        candidate_payload["requiredCalendarWindow"] = candidate_payload["databaseWindow"]
        for source in candidate_payload["sources"].values():
            source["requiredWindow"] = source["publishedWindow"]
            source["coverage"] = source["publishedWindow"]
        baseline = Manifest.parse(evidence, baseline=True)
        inventory = set(evidence["sources"])
        unchanged_plan = build_plan(
            Manifest.parse(candidate_payload, baseline=False), baseline, inventory, set(),
        )
        self.assertEqual(unchanged_plan["operation"], Operation.NOOP)

        candidate_payload["sources"]["cta-chicago"]["sha256"] = sha("changed unselected input")
        changed_plan = build_plan(
            Manifest.parse(candidate_payload, baseline=False), baseline, inventory, set(),
        )
        self.assertEqual(changed_plan["operation"], Operation.SCOPED_UPDATE)
        self.assertEqual(
            changed_plan["sources"]["cta-chicago"]["operation"],
            Operation.SCOPED_UPDATE,
        )
