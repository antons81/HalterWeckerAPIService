"""Check read-only recovery of published REUSE proofs."""

import hashlib
import json
import unittest
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from scripts import artifact_reuse_evidence as reuse
from scripts.incremental_build_planner import Manifest, Operation, build_plan
from scripts.artifact_only_operations import output_inventory
from scripts.bootstrap_incremental_baseline import digest, source_dependencies
from scripts.transaction_file_seal import TransactionFileSeal
from tests.test_incremental_build_planner import evidence, source, window, with_semantics


class ArtifactReuseEvidenceTests(unittest.TestCase):
    def test_legacy_sql_operations_require_sealed_witness_and_matching_receipt(self):
        old = source(baseline=True, operations=[], sourceRole="external",
                     expectsSqlTripOwnership=True, sqlOwnershipWitness=True)
        baseline = Manifest.parse(evidence({"feed": old}), baseline=True)
        baseline = replace(baseline, artifact_digests={"stop-data": {"sha256": "a" * 64, "size": 1}})
        candidate = Manifest.parse(evidence({"feed": source("second", sourceRole="external")}), baseline=False)
        checksum = old["sha256"]
        self.write_generator_receipts({"feed": checksum})
        (self.release / "gtfs-artifacts.json").write_text(json.dumps({
            "sources": {"feed": {"sha256": checksum}},
        }))
        config = {"kind": "external", "sqlEnabled": True, "mode": "canonical",
                  "identifierPrefix": "feed:", "stopPrefix": "feed:"}
        with patch("scripts.incremental_unified_sqlite.source_registry", return_value={"feed": config}):
            recovered = reuse.recover_published_sql_operations(self.release, baseline, candidate, self.release)
            self.assertIn(Operation.SCOPED_UPDATE, recovered.sources["feed"].operations)
            self.assertNotIn(Operation.REUSE, recovered.sources["feed"].operations)
            current = candidate.sources["feed"]
            changed = replace(candidate, sources={"feed": replace(
                current, dependencies=current.dependencies | {"calendar": "1" * 64},
            )})
            scoped = reuse.recover_published_sql_operations(self.release, baseline, changed, self.release)
            self.assertIn(Operation.CALENDAR_ONLY, scoped.sources["feed"].operations)
            self.assertNotIn(Operation.REUSE, scoped.sources["feed"].operations)
            changed_namespace = replace(candidate, sources={"feed": replace(
                current, dependencies=current.dependencies | {"namespace": "2" * 64},
            )})
            blocked = reuse.recover_published_sql_operations(self.release, baseline, changed_namespace, self.release)
            self.assertNotIn(Operation.SCOPED_UPDATE, blocked.sources["feed"].operations)
            unsealed = replace(baseline, artifact_digests={})
            blocked = reuse.recover_published_sql_operations(self.release, unsealed, candidate, self.release)
            self.assertNotIn(Operation.SCOPED_UPDATE, blocked.sources["feed"].operations)
            previous = baseline.sources["feed"]
            grouped = replace(baseline, sources={"feed": replace(previous, merge_group="group")})
            blocked = reuse.recover_published_sql_operations(self.release, grouped, candidate, self.release)
            self.assertNotIn(Operation.SCOPED_UPDATE, blocked.sources["feed"].operations)
            self.write_generator_receipts({"feed": "0" * 64})
            blocked = reuse.recover_published_sql_operations(self.release, baseline, candidate, self.release)
            self.assertNotIn(Operation.SCOPED_UPDATE, blocked.sources["feed"].operations)

    def test_database_seal_is_scoped_and_rejects_changes(self):
        database = self.release / "departures.sqlite"
        database.write_bytes(b"database")
        metadata_record = {"sha256": "metadata", "size": 1}
        metadata = {"incrementalBuild": {"artifactDigests": {
            "departures.sqlite": {
                "sha256": hashlib.sha256(b"database").hexdigest(), "size": 8,
            },
        }}}
        state = {"completedStage": "commit", "candidateIntegrity": {
            "files": {"release-metadata.json": metadata_record},
        }}
        with patch.object(reuse, "read_state", return_value=state), \
                patch.object(reuse, "file_record", return_value=metadata_record), \
                patch.object(reuse, "verify_candidate_stop_data"), \
                patch.object(TransactionFileSeal, "capture", wraps=TransactionFileSeal.capture) as capture:
            with reuse.reuse_database_seals():
                reuse.verify_output_seals(self.release, metadata)
                reuse.verify_output_seals(self.release, metadata)
                self.assertEqual(capture.call_count, 1)
                database.write_bytes(b"modified")
                with self.assertRaises(ValueError):
                    reuse.verify_output_seals(self.release, metadata)
            database.write_bytes(b"database")
            with reuse.reuse_database_seals():
                reuse.verify_output_seals(self.release, metadata)
            self.assertEqual(capture.call_count, 2)

    def test_legacy_namespace_requires_matching_configuration_and_ownership(self):
        config = {
            "kind": "external", "identifierPrefix": "feed:", "stopPrefix": "feed:",
            "preserveNativeIDs": True, "source": {"preserveNativeIDs": True},
        }
        old_config = {key: value for key, value in config.items() if key != "preserveNativeIDs"}
        old_deps = source_dependencies(old_config, self.release, {}, {}, "schema", source_id="feed")
        old_deps["namespace"] = digest(["feed:", "feed:"], "namespace")
        new_deps = source_dependencies(config, self.release, {}, {}, "schema", source_id="feed")
        baseline = Manifest.parse(evidence({"feed": source(baseline=True)}), baseline=True)
        candidate = Manifest.parse(evidence({"feed": source()}), baseline=False)
        previous = replace(baseline.sources["feed"], dependencies=old_deps,
                           namespace={"identifierPrefix": "feed:", "stopPrefix": "feed:"})
        current = replace(candidate.sources["feed"], dependencies=new_deps)
        baseline = replace(baseline, sources={"feed": previous})
        candidate = replace(candidate, sources={"feed": current})
        with patch("scripts.verified_upstream_manifest.configured_inputs", return_value={"feed": config}):
            recovered = reuse.recover_legacy_namespace_fingerprints(baseline, candidate, self.release)
            self.assertEqual(recovered.sources["feed"].dependencies["namespace"], new_deps["namespace"])
            self.assertEqual(recovered.sources["feed"].dependencies["config"], new_deps["config"])
            for bad in (
                replace(previous, namespace={"identifierPrefix": "other:", "stopPrefix": "feed:"}),
                replace(previous, dependencies=old_deps | {"config": "0" * 64}),
                replace(previous, dependencies=old_deps | {"ownership": "0" * 64}),
            ):
                unsafe = replace(baseline, sources={"feed": bad})
                result = reuse.recover_legacy_namespace_fingerprints(unsafe, candidate, self.release)
                self.assertEqual(result.sources["feed"].dependencies["namespace"], bad.dependencies["namespace"])

    def setUp(self):
        workspace = TemporaryDirectory()
        self.addCleanup(workspace.cleanup)
        self.release = Path(workspace.name)
        self.catalog = "kyiv:supplemental-stop-catalog"
        self.payload = self.release / "release-metadata.json"
        self.payload.write_text("{}")
        directory = self.release / "stop-data/stops"
        directory.mkdir(parents=True)
        (directory / "kyiv.json").write_text(json.dumps([{"id": "stop"}]))
        provenance = self.release / "stop-data/provenance"
        provenance.mkdir()
        (self.release / "stop-data/routes").mkdir()
        (self.release / "stop-data/routes/kyiv.json").write_text("[]")
        (self.release / "stop-data/departures").mkdir()
        (self.release / "stop-data/departures/kyiv.json").write_text(json.dumps({"stops": {"stop": []}}))
        (self.release / "stop-data/artifacts").mkdir()
        (self.release / "stop-data/artifacts/sealed.json").write_text('{"sealed":true}')
        self.write_generator_receipts({
            self.catalog: source()["sha256"],
            "netherlands": source()["sha256"],
        })

    def artifact_source(self, source_id, raw="first", *, baseline=False, content="same members",
                        semantic_changes=None):
        adapter = {
            self.catalog: ("kyiv-supplemental-stop-catalog", "supplemental-stop-catalog"),
            "netherlands": ("netherlands-stop-packages", "stop-package-gtfs"),
        }[source_id]
        published_window = None if source_id == self.catalog else window()
        requested_window = None if source_id == self.catalog or baseline else window()
        payload = source(raw, baseline=baseline, publishedWindow=published_window,
                         requiredWindow=requested_window,
                         operations=[] if baseline else None)
        payload.update({
            "sourceRole": adapter[1],
            "expectsSqlTripOwnership": False,
            "sqlOwnershipWitness": False,
            "namespace": {"identifierPrefix": ""},
            "artifactAdapter": adapter[0],
            "artifactDependencies": hashlib.sha256(b"artifact-dependencies").hexdigest(),
        })
        payload = with_semantics(payload, content=content, changes=semantic_changes)
        if baseline:
            outputs = output_inventory(self.release, ["stop-data/artifacts/sealed.json"])
            payload.update({
                "artifactOperations": ["REUSE", "CALENDAR_ONLY", "ARTIFACT_REBUILD"],
                "publishedOutputEvidence": {
                    "artifactEvidence": {
                        "schemaVersion": 1,
                        "adapter": adapter[0],
                        "dependencySHA256": payload["artifactDependencies"],
                        "inputSHA256": payload["sha256"],
                        "outputs": outputs,
                    },
                },
            })
        return payload

    def write_generator_receipts(self, checksums):
        path = self.release / "stop-data/provenance/input-artifacts.json"
        path.write_text(json.dumps({
            "sources": {key: {"sha256": checksum} for key, checksum in checksums.items()},
        }))

    def plan(self, *, change=None, proves_window=True):
        old_sources = {
            self.catalog: self.artifact_source(self.catalog, baseline=True),
            "netherlands": self.artifact_source("netherlands", baseline=True),
        }
        self.write_generator_receipts({key: value["sha256"] for key, value in old_sources.items()})
        old = Manifest.parse(evidence(old_sources), baseline=True)
        current_content = change if change and change != "first" else "same members"
        new = Manifest.parse(evidence({
            self.catalog: self.artifact_source(self.catalog),
            "netherlands": self.artifact_source(
                "netherlands", change or "first", content=current_content,
                semantic_changes=(
                    {"structure": hashlib.sha256(b"changed structure").hexdigest()}
                    if change and change != "first" else None
                ),
            ),
        }), baseline=False)
        required = new.sources["netherlands"].window
        with patch.object(reuse, "verify_output_seals"), patch.object(
            reuse, "output_paths_for_source", return_value=["stop-data/artifacts/sealed.json"],
        ), patch.object(
            reuse, "dutch_window", return_value=required if proves_window else None,
        ):
            verified = reuse.verified_baseline(
                self.release, old, new, Path(__file__).resolve().parents[1],
            )
        return build_plan(new, verified, set(old.sources), set())

    def test_published_static_catalog_and_dutch_departures_allow_noop(self):
        plan = self.plan()
        self.assertEqual(plan["operation"], Operation.NOOP)
        self.assertEqual(plan["sources"][self.catalog]["work"], Operation.REUSE)
        self.assertEqual(self.payload.read_text(), "{}")

    def test_changed_source_rebuilds_only_its_stop_artifact(self):
        changed = self.plan(change="new ZIP")
        self.assertEqual(changed["sqliteOperation"], Operation.NOOP)
        self.assertEqual(changed["artifactOperation"], "ARTIFACT_REBUILD")
        self.assertEqual(changed["candidateReadiness"], "READY_FOR_ARTIFACT_ONLY_ASSEMBLY")

        uncovered = self.plan(proves_window=False)
        self.assertEqual(uncovered["sqliteOperation"], Operation.NOOP)
        self.assertEqual(uncovered["artifactOperation"], "ARTIFACT_REBUILD")
        self.assertFalse(uncovered["artifactBlockers"])
        self.assertEqual(uncovered["candidateReadiness"], "READY_FOR_ARTIFACT_ONLY_ASSEMBLY")

    def test_changed_archive_checksum_rebuilds_artifact_without_semantic_scan(self):
        old_sources = {
            self.catalog: self.artifact_source(self.catalog, baseline=True),
            "netherlands": self.artifact_source("netherlands", "original-zip", baseline=True),
        }
        self.write_generator_receipts({key: value["sha256"] for key, value in old_sources.items()})
        old = Manifest.parse(evidence(old_sources), baseline=True)
        new = Manifest.parse(evidence({
            self.catalog: self.artifact_source(self.catalog),
            "netherlands": self.artifact_source("netherlands", "repacked-zip"),
        }), baseline=False)
        required = new.sources["netherlands"].window
        with patch.object(reuse, "verify_output_seals"), patch.object(
            reuse, "output_paths_for_source", return_value=["stop-data/artifacts/sealed.json"],
        ), patch.object(reuse, "dutch_window", return_value=required):
            verified = reuse.verified_baseline(
                self.release, old, new, Path(__file__).resolve().parents[1],
            )
        decision = build_plan(new, verified, set(old.sources), set())
        self.assertEqual(decision["operation"], Operation.NOOP)
        self.assertEqual(decision["artifactOperation"], "ARTIFACT_REBUILD")
        self.assertEqual(decision["artifactSources"]["netherlands"]["operation"], "ARTIFACT_REBUILD")

    def test_changed_provider_dependencies_are_scoped_to_that_source(self):
        for changed in ("config", "stops", "shapes"):
            previous = source(baseline=True, publishedWindow=None, operations=[])
            current = source(requiredWindow=None)
            current["dependencies"][changed] = source("alternate")["sha256"]
            old = Manifest.parse(evidence({self.catalog: previous}), baseline=True)
            new = Manifest.parse(evidence({self.catalog: current}), baseline=False)
            with self.subTest(changed=changed), patch.object(reuse, "verify_output_seals"):
                verified = reuse.verified_baseline(self.release, old, new, self.release)
                expected = Operation.NOOP if changed == "shapes" else Operation.SCOPED_UPDATE
                self.assertEqual(
                    build_plan(new, verified, {self.catalog}, set())["operation"],
                    expected,
                )

    def test_corrupted_database_cannot_supply_output_proof(self):
        database = self.release / "departures.sqlite"
        database.write_bytes(b"fixture database")
        metadata = {"incrementalBuild": {"artifactDigests": {"departures.sqlite": reuse.file_record(database)}}}
        database.write_bytes(b"wrong contents")
        with self.assertRaisesRegex(ValueError, "checksum or size mismatch"):
            reuse.verify_output_seals(self.release, metadata)

    def test_legacy_checkpoint_must_bind_metadata_and_stop_tree(self):
        database = self.release / "departures.sqlite"
        database.write_bytes(b"fixture database")
        metadata = {"incrementalBuild": {"artifactDigests": {"departures.sqlite": reuse.file_record(database)}}}
        state = {"completedStage": "commit", "candidateIntegrity": {
            "files": {"release-metadata.json": reuse.file_record(self.payload)},
        }}
        with patch.object(reuse, "read_state", return_value=state), patch.object(
            reuse, "verify_candidate_stop_data", side_effect=ValueError("tree corrupted"),
        ):
            with self.assertRaisesRegex(ValueError, "tree corrupted"):
                reuse.verify_output_seals(self.release, metadata)
            self.payload.write_text('{"tampered": true}')
            with self.assertRaisesRegex(ValueError, "not bound"):
                reuse.verify_output_seals(self.release, metadata)

    def test_planner_with_all_115_configured_positions(self):
        matrix = {row["sourceID"]: row for row in reuse.source_matrix(Path(__file__).resolve().parents[1])}
        self.assertEqual(len(matrix), 115)
        skipped = {key: {"status": "skipped-unavailable", "classification": "optional", "reason": "fixture outage"}
                   for key in ("poland-pila", "poland-suwalki")}
        old_entries, new_entries = {}, {}
        for key in matrix.keys() - skipped.keys():
            operations = ["REUSE"]
            if key == "cta-chicago":
                operations.extend(("CALENDAR_ONLY", "SCOPED_UPDATE"))
            old_entries[key] = source(baseline=True, operations=operations)
            new_entries[key] = source()
        old = Manifest.parse(evidence(old_entries, skippedSources=skipped), baseline=True)
        for chicago, expected in (
            (source(), Operation.NOOP),
            (source(requiredWindow=window(last="2026-12-15")), Operation.CALENDAR_ONLY),
            (source("new checksum"), Operation.SCOPED_UPDATE),
        ):
            new_entries["cta-chicago"] = chicago
            new_entries["germany"] = source(status="preserved-stale")
            new = Manifest.parse(evidence(new_entries, skippedSources=skipped), baseline=False)
            result = build_plan(new, old, set(old_entries), set())
            self.assertEqual(result["operation"], expected)
            self.assertEqual(result["sources"]["germany"]["operation"], Operation.PRESERVED_STALE)
            self.assertEqual(set(result["skippedSources"]), set(skipped))
            self.assertEqual(len(result["sources"]) + len(result["skippedSources"]), 115)
            for entry in (*result["sources"].values(), *result["skippedSources"].values()):
                for field in ("rawSHAChanged", "semanticClassification", "changedDependencyGroups",
                              "proposedOperation", "permittedOperation", "calendarCoverage",
                              "ownershipEvidence", "artifactDependencyEvidence", "geometryCompatibility"):
                    self.assertIn(field, entry)
        new_entries["vbb"]["dependencies"]["stops"] = source("incompatible generator")["sha256"]
        new = Manifest.parse(evidence(new_entries, skippedSources=skipped), baseline=False)
        self.assertEqual(build_plan(new, old, set(old_entries), set())["operation"], Operation.SCOPED_UPDATE)

    def test_dutch_window_uses_only_departures_at_published_stops(self):
        from datetime import date

        from scripts.incremental_build_planner import Window

        (self.release / "config").mkdir()
        (self.release / "config/cities.json").write_text("[]")
        stop_data = self.release / "stop-data"
        (stop_data / "routes").mkdir(exist_ok=True)
        (stop_data / "departures").mkdir(exist_ok=True)
        (stop_data / "routes/amsterdam.json").write_text("{}")
        (stop_data / "stops/amsterdam.json").write_text('[{"id": "known"}]')
        (stop_data / "provenance/input-artifacts.json").write_text(
            '{"sources":{"netherlands":{"sha256":"input"}}}'
        )
        departures = stop_data / "departures/amsterdam.json"
        required = Window(date(2026, 12, 3), date(2026, 12, 3))
        with patch("scripts.build_stop_packages.nl_city_ids", return_value={"amsterdam"}):
            departures.write_text('{"stops":{"unknown":[{"p":"08:00:00","serviceDate":"2026-12-03"}]}}')
            self.assertIsNone(reuse.dutch_window(self.release, self.release, required, "input"))
            departures.write_text('{"stops":{"known":[{"p":"08:00:00","serviceDate":"2026-12-03"}]}}')
            self.assertEqual(reuse.dutch_window(self.release, self.release, required, "input"), required)
            self.assertIsNone(reuse.dutch_window(self.release, self.release, required, "different"))

    def test_vbb_generator_records_covered_day_with_no_trips(self):
        from datetime import date

        from scripts.build_stop_packages import build_vbb_city_network_index
        from scripts.incremental_build_planner import Window

        class FixedDate(date):
            @classmethod
            def today(cls):
                return cls(2026, 12, 3)

        (self.release / "config").mkdir()
        city_config = {"id": "berlin", "transitRadar": {"adapter": "vbb"}}
        (self.release / "config/cities.json").write_text(json.dumps([city_config]))
        root = self.release / "stop-data"
        (root / "stops/berlin.json").write_text('[{"id": "known"}]')
        region = {"minimumLatitude": 50, "maximumLatitude": 55, "minimumLongitude": 10, "maximumLongitude": 15}
        with patch("scripts.build_stop_packages.date", FixedDate):
            build_vbb_city_network_index(
                stops={"known": {"stop_lat": "52.5", "stop_lon": "13.4"}},
                stop_times=[{"trip_id": "t", "stop_id": "known", "stop_sequence": "1",
                             "arrival_time": "08:00:00", "departure_time": "08:00:00"}],
                routes={"r": {"route_type": "3"}},
                trips=[{"trip_id": "t", "route_id": "r", "service_id": "s"}],
                calendar_rows=[{"service_id": "s", "start_date": "20261203", "end_date": "20261205",
                                "thursday": "1", "friday": "1"}],
                calendar_date_rows=[{"service_id": "s", "date": "20261204", "exception_type": "2"}],
                output=root, city_id="berlin", region=region,
            )
        required = Window(date(2026, 12, 3), date(2026, 12, 5))
        self.assertEqual(reuse.vbb_window(root, self.release, required), required)
        self.assertFalse((root / "transit/vbb/berlin/20261204-08.json").exists())
        (root / "transit/vbb/berlin/20261203-08.json").unlink()
        self.assertIsNone(reuse.vbb_window(root, self.release, required))

    def test_vbb_overlapping_service_day_outputs_remain_byte_stable(self):
        from datetime import date

        from scripts.build_stop_packages import build_vbb_city_network_index

        root = self.release / "stop-data"
        stop_ids = [f"stop-{index:02d}" for index in range(15)]
        stops = {
            stop_id: {"stop_lat": "52.5", "stop_lon": "13.4"}
            for stop_id in stop_ids
        }
        stop_times = [{
            "trip_id": "trip-1",
            "stop_id": stop_id,
            "stop_sequence": str(index),
            "arrival_time": "08:00:00",
            "departure_time": "08:00:00",
        } for index, stop_id in enumerate(stop_ids, start=1)]
        routes = {"route-1": {"route_type": "3", "route_short_name": "1"}}
        trips = [{"trip_id": "trip-1", "route_id": "route-1", "service_id": "service-1"}]
        calendars = [{
            "service_id": "service-1",
            "start_date": "20261201",
            "end_date": "20261210",
            "monday": "1",
            "tuesday": "1",
            "wednesday": "1",
            "thursday": "1",
            "friday": "1",
            "saturday": "1",
            "sunday": "1",
        }]
        region = {
            "minimumLatitude": 50,
            "maximumLatitude": 55,
            "minimumLongitude": 10,
            "maximumLongitude": 15,
        }

        def fixed_date(day):
            class FixedDate(date):
                @classmethod
                def today(cls):
                    return cls.fromisoformat(day)

            return FixedDate

        def build(day):
            with patch("scripts.build_stop_packages.date", fixed_date(day)):
                build_vbb_city_network_index(
                    stops=stops,
                    stop_times=stop_times,
                    routes=routes,
                    trips=trips,
                    calendar_date_rows=[],
                    calendar_rows=calendars,
                    output=root,
                    city_id="berlin",
                    region=region,
                )

        build("2026-12-03")
        overlapping_path = root / "transit/vbb/berlin/20261204-08.json"
        original_bytes = overlapping_path.read_bytes()
        payload = json.loads(original_bytes)
        self.assertEqual(payload["version"], "2026-12-04")
        self.assertEqual(
            [stop["id"] for stop in payload["stops"]],
            sorted(stop_ids),
        )

        build("2026-12-04")
        self.assertEqual(overlapping_path.read_bytes(), original_bytes)
        self.assertTrue((root / "transit/vbb/berlin/20261206-08.json").is_file())

    def test_rnv_static_proof_requires_linked_trips_and_published_cities(self):
        root = self.release / "stop-data"
        path = root / "transit/rnv/network.json"
        path.parent.mkdir(parents=True)
        path.write_text('{"routes":[{"id":"r"}],"trips":[{"id":"t","routeID":"r"}]}')
        self.assertFalse(reuse.rnv_static_output(root, {}))
        self.assertTrue(reuse.rnv_static_output(root, {"generatedCities": ["kyiv"]}))
        path.write_text('{"routes":[{"id":"r"}],"trips":[{"id":"t","routeID":"unknown"}]}')
        self.assertFalse(reuse.rnv_static_output(root, {"generatedCities": ["kyiv"]}))

    def test_swiss_proof_requires_index_and_city_linkage(self):
        from datetime import date

        from scripts.incremental_build_planner import Window

        root = self.release / "stop-data"
        (self.release / "config").mkdir()
        (self.release / "config/swiss-cities.json").write_text('[{"id":"kyiv"}]')
        (root / "swiss-static/stops").mkdir(parents=True)
        (root / "departures").mkdir(exist_ok=True)
        (root / "swiss-static/manifest.json").write_text(
            '{"schemaVersion":1,"stopCount":1,"stops":{"stop":"index.json"}}'
        )
        (root / "swiss-static/stops/index.json").write_text('{"departures":[]}')
        city = root / "departures/kyiv.json"
        city.write_text('{"coveredDates":["2026-12-03"],"stops":{"stop":[{"p":"08:00:00"}]}}')
        requested = Window(date(2026, 12, 3), date(2026, 12, 3))
        self.assertEqual(reuse.swiss_window(root, self.release, requested), requested)
        city.write_text('{"coveredDates":["2026-12-03"],"stops":{"foreign":[{"p":"08:00:00"}]}}')
        self.assertIsNone(reuse.swiss_window(root, self.release, requested))

    def test_dutch_generator_bootstrap_and_verification_checkpoint_cycle(self):
        import shutil
        import sqlite3
        import zipfile
        from datetime import date, datetime

        from scripts import bootstrap_incremental_baseline as bootstrap
        from scripts import build_stop_packages as packages
        from scripts import release_state
        from scripts import verified_upstream_manifest as upstream
        from scripts.preserve_nl_assets import preserve_nl_assets
        from tests import test_incremental_unified_sqlite as fixtures

        class FixedDateTime(datetime):
            @classmethod
            def now(cls, tz=None):
                return cls(2026, 11, 29, 12, tzinfo=tz)

        complete = fixtures.UnifiedSQLiteTests("test_noop_and_preserved_stale")
        self.addCleanup(complete.doCleanups)
        complete.setUp()
        release = complete.release
        stop_data = release / "stop-data"
        for directory in release_state.REQUIRED_DIRECTORIES:
            (stop_data / directory).mkdir(parents=True, exist_ok=True)
        for filename in ("transit-radar-cities.json", "swiss-static/manifest.json"):
            (stop_data / filename).write_text("{}")
        cities = [{"id": "amsterdam", "name": "Amsterdam", "aliases": [], "latitude": 48.2,
                   "longitude": 16.3, "radiusMeters": 30000, "transitRadar": {"adapter": "netherlands"}}]
        raw = release / "netherlands.zip"
        from scripts.build_stop_packages import load_cities, nl_city_ids

        configured_cities = load_cities(upstream.REPO / "config/cities.json")
        dutch_cities = [city for city in configured_cities if str(city["id"]) in nl_city_ids(configured_cities)]
        stop_rows = [{
            "stop_id": f"dutch-{index}",
            "stop_name": str(city["name"]),
            "stop_lat": str(city["latitude"]),
            "stop_lon": str(city["longitude"]),
        } for index, city in enumerate(dutch_cities)]
        stop_rows.append({"stop_id": "s1", "stop_name": "Fixture", "stop_lat": "48.2", "stop_lon": "16.3"})
        with zipfile.ZipFile(raw, "w", compression=zipfile.ZIP_DEFLATED) as archive:
            archive.writestr("agency.txt", "agency_id,agency_name\na,Fixture\n")
            archive.writestr("routes.txt", "route_id,route_short_name,route_type,agency_id\nr,7,3,a\n")
            archive.writestr("stops.txt", "stop_id,stop_name,stop_lat,stop_lon\n" + "".join(
                f"{row['stop_id']},{row['stop_name']},{row['stop_lat']},{row['stop_lon']}\n"
                for row in stop_rows
            ))
            archive.writestr("trips.txt", "route_id,service_id,trip_id\n" + "".join(
                f"r,svc,t{index}\n" for index in range(len(stop_rows))
            ))
            archive.writestr("stop_times.txt", "trip_id,stop_id,stop_sequence,departure_time\n" + "".join(
                f"t{index},{row['stop_id']},1,08:00:00\n" for index, row in enumerate(stop_rows)
            ))
            archive.writestr("calendar.txt",
                             "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n"
                             "svc,1,1,1,1,1,1,1,20261101,20261231\n")
            archive.writestr("calendar_dates.txt", "service_id,date,exception_type\nsvc,20261129,2\nsvc,20261204,1\n")
        with zipfile.ZipFile(raw) as archive, patch.object(packages, "datetime", FixedDateTime):
            generated = packages.build_nl_stop_packages(archive, cities, stop_data)
            packages.build_nl_route_index(archive, cities, stop_data)
            packages.build_nl_departure_index(archive, cities, stop_data)
            packages.record_input_provenance(stop_data, "netherlands", str(raw), archive)
        with zipfile.ZipFile(raw) as archive:
            packages.record_input_provenance(stop_data, "another-generator", str(raw), archive,
                                             generated_cities={"amsterdam"})
        # The external stage runs after the Dutch generator even when its configured source is unavailable.
        from scripts.external_gtfs import process_external_gtfs_sources

        fixture_config = self.release / "config"
        fixture_config.mkdir()
        (fixture_config / "cities.json").write_text(json.dumps([{
            **cities[0], "id": "external-fixture", "packageMode": "external", "externalGTFSProvider": "fixture",
        }]))
        registry = fixture_config / "external.json"
        registry.write_text(json.dumps([{
            "id": "fixture", "classification": "optional", "cities": "config/cities.json",
            "timezone": "UTC", "country": "US", "identifierPrefix": "fixture:",
        }]))
        stage = dict(repository_root=self.release, sources_path=registry, url_by_provider={}, output=stop_data,
                     load_gtfs_archive=packages.load_gtfs_archive, environ={})
        process_external_gtfs_sources(**stage)
        receipt_path = stop_data / "provenance/input-artifacts.json"
        first_receipt = receipt_path.read_bytes()
        process_external_gtfs_sources(**stage)
        self.assertEqual(receipt_path.read_bytes(), first_receipt)
        merged = json.loads(first_receipt)
        self.assertIn("fixture", merged["skipped"])
        from scripts.artifact_provenance import update_input_provenance

        scoped = self.release / "scoped-generation"
        shutil.copytree(stop_data, scoped)
        update_input_provenance(scoped, sources={
            "fixture:old-catalog": {"sourceID": "fixture:old-catalog"},
        })
        process_external_gtfs_sources(**(stage | {"output": scoped, "selected_source_ids": {"fixture"}}))
        scoped_provenance = json.loads((scoped / "provenance/input-artifacts.json").read_text())
        self.assertEqual(scoped_provenance, merged)
        self.assertEqual(merged["sources"]["another-generator"]["generatedCities"], ["amsterdam"])
        changed_raw = self.release / "new-netherlands.zip"
        fixtures.make_feed(changed_raw, "Changed", exceptions=True)
        changed = reuse.file_record(changed_raw)
        with zipfile.ZipFile(changed_raw) as archive:
            with self.assertRaisesRegex(ValueError, "conflicting input provenance for netherlands"):
                packages.record_input_provenance(stop_data, "netherlands", str(changed_raw), archive)
            fresh_output = self.release / "next-generation"
            packages.record_input_provenance(fresh_output, "netherlands", str(changed_raw), archive)
        self.assertEqual(receipt_path.read_bytes(), first_receipt)
        self.assertFalse(reuse.matches_generator_receipt(release, "netherlands", changed["sha256"]))
        new_receipts = json.loads((fresh_output / "provenance/input-artifacts.json").read_text())["sources"]
        self.assertEqual(set(new_receipts), {"netherlands"})
        self.assertEqual(new_receipts["netherlands"]["sha256"], changed["sha256"])

        checksum = reuse.file_record(raw)
        (release / "gtfs-artifacts.json").write_text(json.dumps({"sources": {
            "netherlands": checksum | {"path": str(raw)},
        }}))
        (release / "custom-gtfs-artifacts.json").write_text('{"sources":{}}')
        metadata = {"releaseID": release.name, "stopManifestVersion": "fixture",
                    "sourceArtifacts": {"netherlands": checksum}, "inputProvenance": {}}
        (release / "release-metadata.json").write_text(json.dumps(metadata))
        (stop_data / "manifest.json").write_text(json.dumps(metadata | {"version": "fixture", "cities": generated}))
        with sqlite3.connect(complete.db) as db:
            db.executemany("INSERT INTO metadata VALUES(?,?)", [
                ("releaseID", release.name), ("stopDataReleaseID", release.name),
                ("stopDataManifestVersion", "fixture"),
            ])
        release_state.write_state(release, release_id=release.name, completed_stage="candidate-validation",
                                  build_fingerprint="fixture")
        release_state.write_state(release, release_id=release.name, completed_stage="static-departures",
                                  build_fingerprint="fixture", bootstrap_repository=upstream.REPO)
        release_state.write_state(release, release_id=release.name, completed_stage="commit",
                                  build_fingerprint="fixture")
        _, inventory, baseline = upstream.load_baseline(release)
        self.assertIsNotNone(baseline)
        required = upstream.Window(date(2026, 11, 29), date(2026, 11, 30))
        config = upstream.configured_inputs(upstream.REPO)
        entry = upstream.verify_source("netherlands", checksum | {"path": str(raw)}, config, release, required,
                                       baseline.sources["netherlands"], baseline.sources["netherlands"].dependencies)
        self.assertEqual(entry["calendarEvidence"]["serviceDates"], ["2026-11-30"])
        built = bootstrap.read_object(release / "release-metadata.json")["incrementalBuild"]
        self.assertEqual(built["sources"]["netherlands"]["publishedOutputEvidence"]["generatorInputSHA256"],
                         checksum["sha256"])
        candidate = Manifest.parse(built | {"sources": {"netherlands": entry}}, baseline=False)
        with patch.object(packages, "nl_city_ids", return_value={"amsterdam"}):
            verified = reuse.verified_baseline(release, baseline, candidate, upstream.REPO)
        self.assertEqual(build_plan(candidate, verified, inventory, set())["operation"], Operation.NOOP)

        cities_path = self.release / "fixture-cities.json"
        cities_path.write_text(json.dumps(cities))
        previous = self.release / "previous"
        shutil.copytree(stop_data, previous)
        preserve_nl_assets(previous, stop_data, cities_path)
        self.assertFalse(reuse.matches_generator_receipt(release, "netherlands", checksum["sha256"]))

    def test_corrupt_or_conflicting_provenance_does_not_replace_receipts(self):
        from scripts.artifact_provenance import update_input_provenance

        output = self.release / "stop-data"
        path = output / "provenance/input-artifacts.json"
        original = path.read_bytes()
        with self.assertRaisesRegex(ValueError, "accepted and skipped"):
            update_input_provenance(output, skipped={self.catalog: {"sourceID": self.catalog}})
        self.assertEqual(path.read_bytes(), original)
        for malformed in ('{"sources":', '{"sources":{},"sources":{}}', '{"sources":[]}'):
            with self.subTest(malformed=malformed):
                path.write_text(malformed)
                with self.assertRaises(ValueError):
                    update_input_provenance(output, sources={"new": {"sourceID": "new"}})
                self.assertEqual(path.read_text(), malformed)
        self.assertEqual(list(path.parent.glob(".input-artifacts-*")), [])

    def test_swiss_generator_writes_index_receipt_and_off_day_coverage(self):
        import sys
        import zipfile
        from datetime import date, datetime

        from scripts import build_stop_packages, build_swiss_departure_index
        from scripts.incremental_build_planner import Window
        from tests.test_incremental_unified_sqlite import make_feed

        class FixedDateTime(datetime):
            @classmethod
            def now(cls, tz=None):
                return cls(2026, 11, 30, 12, tzinfo=tz)

        config = self.release / "config"
        config.mkdir()
        cities_path = config / "swiss-cities.json"
        cities = [{"id": "bern", "name": "Bern", "packageMode": "swiss", "latitude": 48.2,
                   "longitude": 16.3, "radiusMeters": 30000}]
        cities_path.write_text(json.dumps(cities))
        raw = self.release / "swiss.zip"
        make_feed(raw, "Fixture", exceptions=True)
        root = self.release / "stop-data"
        with zipfile.ZipFile(raw) as archive:
            build_stop_packages.build_swiss_stop_packages(archive, cities, root)
        with patch.object(sys, "argv", ["swiss", "--gtfs-url", str(raw), "--cities", str(cities_path),
                                       "--output", str(root / "swiss-static")]), patch.object(
            build_swiss_departure_index, "datetime", FixedDateTime,
        ):
            build_swiss_departure_index.main()
        checksum = reuse.file_record(raw)["sha256"]
        self.assertTrue(reuse.matches_generator_receipt(self.release, "swiss", checksum))
        requested = Window(date(2026, 11, 29), date(2026, 11, 30))
        self.assertEqual(reuse.swiss_window(root, self.release, requested), requested)

    def test_kyiv_systems_matching_digest_does_not_prove_dated_coverage(self):
        path = self.release / "stop-data/transit/kyiv-systems.json"
        path.parent.mkdir()
        one_stop = {"id": "st", "name": "Station", "latitude": 50, "longitude": 30}
        schedule = {"topology": [], "interchanges": [], "stopTimes": [{"stationID": "st", "trainID": "t"}]}
        metro = schedule | {"stations": [one_stop], "periods": [], "calendar": []}
        digest = source()["sha256"]
        path.write_text(json.dumps({
            "schemaVersion": 1, "cityID": "kyiv", "source": {"contentDigest": digest, "contentSize": 10},
            "systems": {"metro": metro, "funicular": metro, "cityExpress": schedule | {"platforms": [one_stop]}},
        }))
        with self.assertRaisesRegex(ValueError, "fingerprint"):
            reuse.validate_kyiv_systems_provenance(self.release / "stop-data", "different")
        key = "kyiv-systems"
        old = Manifest.parse(evidence({key: source(baseline=True, publishedWindow=None, operations=[])}),
                             baseline=True)
        candidate = Manifest.parse(evidence({key: source(requiredWindow=None)}), baseline=False)
        with patch.object(reuse, "verify_output_seals"):
            verified = reuse.verified_baseline(self.release, old, candidate, self.release)
        self.assertEqual(build_plan(candidate, verified, {key}, set())["operation"], Operation.NOOP)
