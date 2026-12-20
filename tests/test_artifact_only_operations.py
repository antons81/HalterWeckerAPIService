"""Validate artifact-only planning independently from SQLite operations."""

import json
import sqlite3
import tempfile
from contextlib import closing
from datetime import date
import unittest
from pathlib import Path
from unittest.mock import patch

from scripts.artifact_only_operations import (
    ADAPTERS,
    artifact_calendar_windows,
    classify_artifact_operation,
    configured_artifact_sources,
    json_artifact_semantic_fingerprints,
    load_artifact_source_registry,
    output_paths_for_source,
    rnv_dependency_evidence,
    validate_rnv_dependency_evidence,
)
from scripts.incremental_build_planner import Manifest, Operation, build_plan
from scripts.incremental_unified_sqlite import source_registry
from scripts.artifact_reuse_evidence import source_matrix
from tests.test_incremental_build_planner import evidence, semantic_payload, sha, source


class ArtifactOnlyOperationTests(unittest.TestCase):
    repository = Path(__file__).resolve().parents[1]

    def test_inventory_is_derived_from_current_configuration(self):
        sqlite_registry = source_registry(self.repository)
        artifacts = configured_artifact_sources(self.repository, sqlite_registry)
        self.assertEqual(len(sqlite_registry) + len(artifacts), 115)
        self.assertEqual(set(artifacts), {
            "netherlands", "rnv", "swiss", "vbb", "kyiv-systems",
            "kyiv:supplemental-stop-catalog",
        })
        self.assertIn("kyiv", sqlite_registry)
        self.assertEqual(sqlite_registry["kyiv"]["source"]["artifactAdapter"], "kyiv-external-package")
        self.assertEqual(len(load_artifact_source_registry(self.repository)), 4)
        self.assertTrue(set(ADAPTERS) >= {
            "netherlands-stop-packages", "rnv-network-overlay", "vbb-network-index",
            "swiss-departure-index", "kyiv-systems", "kyiv-supplemental-stop-catalog",
            "kyiv-external-package",
        })
        rows = list(source_matrix(self.repository))
        self.assertEqual(len(rows), 115)
        matrix = {row["sourceID"]: row for row in rows}
        self.assertIn("BKG municipality fingerprint", matrix["rnv"]["artifactReusePrerequisite"])
        self.assertIn("conditional detached rebuild", matrix["rnv"]["artifactPublication"])
        self.assertEqual(sum(row["scopedImplementation"] == "unsupported" for row in rows), 7)
        self.assertEqual(len({row["mergeGroup"] for row in rows if row["mergeGroup"]}), 7)
        self.assertEqual(len({row["sourceID"] for row in rows if row["mergeGroup"]}), 40)
        self.assertTrue(all(
            row["artifactExecution"].startswith("independent SQLite backup")
            for row in rows if row["artifactAdapter"]
        ))
        self.assertEqual(matrix["kyiv"]["scopedImplementation"], "unsupported")
        self.assertNotEqual(matrix["kyiv"]["role"], "not-applicable")

    def test_rolling_artifact_windows_match_existing_generators(self):
        reference = date(2026, 12, 19)
        swiss = (date(2026, 12, 18), date(2026, 12, 20))
        target = (date(2026, 12, 19), date(2026, 12, 21))
        self.assertEqual(artifact_calendar_windows(ADAPTERS["swiss-departure-index"], reference), (swiss, swiss))
        self.assertEqual(artifact_calendar_windows(ADAPTERS["netherlands-stop-packages"], reference), (target, target))
        self.assertEqual(artifact_calendar_windows(ADAPTERS["vbb-network-index"], reference),
                         (target, (date(2026, 12, 18), date(2026, 12, 21))))
        self.assertIsNone(artifact_calendar_windows(ADAPTERS["kyiv-external-package"], reference))

    def test_kyiv_sqlite_board_requires_ownership_and_radar_contract(self):
        with tempfile.TemporaryDirectory() as temporary:
            release = Path(temporary)
            (release / "stop-data").mkdir()
            radar = release / "stop-data/transit-radar-cities.json"
            radar.write_text(json.dumps({"cities": [{
                "cityID": "kyiv-ua", "appCityID": "kyiv", "providers": [
                    {"providerID": "kyiv", "boardURL": "https://example.test/board"},
                ],
            }]}))
            with closing(sqlite3.connect(release / "departures.sqlite")) as connection:
                connection.execute("CREATE TABLE metadata(key TEXT, value TEXT)")
                connection.execute("INSERT INTO metadata VALUES('releaseID', ?)", (release.name,))
                connection.execute("CREATE TABLE provider_entities(provider_id TEXT, entity_type TEXT)")
                connection.execute("INSERT INTO provider_entities VALUES('kyiv', 'trips')")
                connection.commit()
            for source_id, adapter in (("kyiv", "kyiv-external-package"),
                                       ("kyiv:supplemental-stop-catalog", "kyiv-supplemental-stop-catalog")):
                paths = output_paths_for_source(source_id, adapter, self.repository, release, {})
                self.assertIn("stop-data/radar/kyiv.json", paths)
                self.assertNotIn("stop-data/departures/kyiv.json", paths)
                self.assertNotIn("stop-data/transit/kyiv", paths)
            with closing(sqlite3.connect(release / "departures.sqlite")) as connection:
                connection.execute("DELETE FROM provider_entities")
                connection.commit()
            paths = output_paths_for_source("kyiv", "kyiv-external-package", self.repository, release, {})
            self.assertIn("stop-data/departures/kyiv.json", paths)

    def _source(self, *, status="verified", semantic_changes=None, raw="input",
                adapter="netherlands-stop-packages", dependencies=None, baseline=False):
        value = source(raw, baseline=baseline, operations=["REUSE", "CALENDAR_ONLY", "SCOPED_UPDATE"])
        value.update({
            "sourceRole": ADAPTERS[adapter].role,
            "expectsSqlTripOwnership": False,
            "sqlOwnershipWitness": False,
            "namespace": {"identifierPrefix": ""},
            "artifactAdapter": adapter,
            "artifactDependencies": dependencies or sha("artifact-dependencies"),
            "artifactOperations": ["REUSE", "CALENDAR_ONLY", "ARTIFACT_REBUILD"] if baseline else None,
        })
        if baseline:
            value["artifactOperations"] = ["REUSE", "CALENDAR_ONLY", "ARTIFACT_REBUILD"]
            value["publishedOutputEvidence"] = {
                "artifactEvidence": {"schemaVersion": 1},
                "artifactEvidenceVerified": True,
                "artifactReuseVerified": True,
            }
        value["semanticFingerprints"] = semantic_payload(
            value, content="same-input", changes=semantic_changes, status=status,
        )
        return value

    def _parsed_pair(self, old_source, new_source):
        previous = Manifest.parse(evidence({"netherlands": old_source}), baseline=True)
        candidate = Manifest.parse(evidence({"netherlands": new_source}), baseline=False)
        return candidate, previous

    def test_reuse_uses_input_checksums_and_sealed_outputs(self):
        old = self._source(baseline=True, raw="old-zip")
        new = self._source(raw="new-zip")
        decision = classify_artifact_operation(
            Manifest.parse(evidence({"netherlands": new}), baseline=False).sources["netherlands"],
            Manifest.parse(evidence({"netherlands": old}), baseline=True).sources["netherlands"],
            output_evidence_valid=True, output_reuse_verified=True,
        )
        self.assertEqual(decision["operation"], "ARTIFACT_REBUILD")

        unchanged = self._source(baseline=False, raw="old-zip", status="unverified")
        decision = classify_artifact_operation(
            Manifest.parse(evidence({"netherlands": unchanged}), baseline=False).sources["netherlands"],
            Manifest.parse(evidence({"netherlands": old}), baseline=True).sources["netherlands"],
            output_evidence_valid=True, output_reuse_verified=True,
        )
        self.assertEqual(decision["operation"], "REUSE")

        unknown = self._source(raw="old-zip", status="unverified")
        decision = classify_artifact_operation(
            Manifest.parse(evidence({"netherlands": unknown}), baseline=False).sources["netherlands"],
            Manifest.parse(evidence({"netherlands": old}), baseline=True).sources["netherlands"],
            output_evidence_valid=True, output_reuse_verified=False,
        )
        self.assertEqual(decision["operation"], "ARTIFACT_REBUILD")

    def test_rnv_reuse_requires_current_bkg_and_gateway_dependency_evidence(self):
        old = self._source(adapter="rnv-network-overlay", baseline=True)
        old["publishedOutputEvidence"].update({
            "artifactEvidenceVerified": True,
            "artifactReuseVerified": False,
            "artifactReuseBlocker": "rnv-bkg-municipality-or-gateway-dependency-unproven",
        })
        new = self._source(adapter="rnv-network-overlay")
        previous_source = Manifest.parse(evidence({"rnv": old}), baseline=True).sources["rnv"]
        candidate_source = Manifest.parse(evidence({"rnv": new}), baseline=False).sources["rnv"]

        decision = classify_artifact_operation(
            candidate_source, previous_source,
            output_evidence_valid=True, output_reuse_verified=False,
        )
        self.assertEqual(decision["operation"], "ARTIFACT_REBUILD")
        self.assertEqual(
            decision["reason"], "rnv-bkg-municipality-or-gateway-dependency-unverified",
        )

    def test_rnv_dependency_change_blocks_reuse_but_allows_proven_rebuild_classification(self):
        old = self._source(adapter="rnv-network-overlay", baseline=True)
        new = self._source(adapter="rnv-network-overlay", dependencies=sha("new-generator-config"))
        new_evidence = rnv_dependency_evidence([{
            "code": "12345678", "name": "RNV", "state": "BW", "bbox": [8.0, 48.0, 9.0, 49.0],
            "geometry": {"type": "Polygon", "coordinates": [[[8.0, 48.0], [9.1, 48.0],
                                                                         [9.1, 49.0], [8.0, 48.0]]]},
        }], "https://gateway.example/rnv")
        new["semanticFingerprints"].update({
            "rnvDependencyEvidence": new_evidence,
            "rnvDependencyFingerprint": new_evidence["fingerprint"],
        })
        old_evidence = rnv_dependency_evidence([{
            "code": "12345678", "name": "RNV", "state": "BW", "bbox": [8.0, 48.0, 9.0, 49.0],
            "geometry": {"type": "Polygon", "coordinates": [[[8.0, 48.0], [9.0, 48.0],
                                                                         [9.0, 49.0], [8.0, 48.0]]]},
        }], "https://gateway.example/rnv")
        old["publishedOutputEvidence"].update({
            "rnvDependencyEvidence": old_evidence,
            "rnvDependencyFingerprint": old_evidence["fingerprint"],
        })
        previous_source = Manifest.parse(evidence({"rnv": old}), baseline=True).sources["rnv"]
        candidate_source = Manifest.parse(evidence({"rnv": new}), baseline=False).sources["rnv"]
        reuse = classify_artifact_operation(
            candidate_source, previous_source,
            output_evidence_valid=True, output_reuse_verified=False,
        )
        self.assertEqual(reuse["operation"], "ARTIFACT_REBUILD")
        self.assertEqual(reuse["reason"], "artifact-generator-or-configuration-changed")

    def test_rnv_verified_bkg_dependency_change_allows_rebuild_but_not_reuse(self):
        municipalities = [{
            "code": "12345678", "name": "RNV", "state": "BW", "bbox": [8.0, 48.0, 9.0, 49.0],
            "geometry": {"type": "Polygon", "coordinates": [[[8.0, 48.0], [9.0, 48.0],
                                                                          [9.0, 49.0], [8.0, 48.0]]]},
        }]
        old_dependency = rnv_dependency_evidence(municipalities, "https://gateway.example/rnv")
        changed_municipalities = [municipalities[0] | {
            "geometry": {"type": "Polygon", "coordinates": [[[8.0, 48.0], [9.1, 48.0],
                                                                          [9.1, 49.0], [8.0, 48.0]]]},
        }]
        new_dependency = rnv_dependency_evidence(changed_municipalities, "https://gateway.example/rnv")
        old = self._source(adapter="rnv-network-overlay", baseline=True)
        old["publishedOutputEvidence"].update({
            "rnvDependencyEvidence": old_dependency,
            "rnvDependencyFingerprint": old_dependency["fingerprint"],
        })
        new = self._source(adapter="rnv-network-overlay")
        new_semantic = dict(new["semanticFingerprints"])
        new_semantic.update({
            "rnvDependencyEvidence": new_dependency,
            "rnvDependencyFingerprint": new_dependency["fingerprint"],
        })
        new["semanticFingerprints"] = new_semantic
        previous_source = Manifest.parse(evidence({"rnv": old}), baseline=True).sources["rnv"]
        candidate_source = Manifest.parse(evidence({"rnv": new}), baseline=False).sources["rnv"]
        decision = classify_artifact_operation(
            candidate_source, previous_source,
            output_evidence_valid=True, output_reuse_verified=False,
        )
        self.assertEqual(decision["operation"], "ARTIFACT_REBUILD")
        self.assertEqual(decision["reason"], "rnv-bkg-or-gateway-dependency-changed")

    def test_calendar_and_structural_changes_have_distinct_artifact_operations(self):
        old = self._source(baseline=True, raw="same-input")
        previous = Manifest.parse(evidence({"netherlands": old}), baseline=True).sources["netherlands"]
        current_window = source("same-input")
        current_window["requiredWindow"] = {
            "validFrom": "2026-12-01", "validThrough": "2026-12-31",
        }
        current = self._source(raw="same-input")
        current["requiredWindow"] = current_window["requiredWindow"]
        for value, expected in (
            (current, "CALENDAR_ONLY"),
            (self._source(raw="changed-input"), "ARTIFACT_REBUILD"),
        ):
            source_value = Manifest.parse(evidence({"netherlands": value}), baseline=False).sources["netherlands"]
            decision = classify_artifact_operation(source_value, previous, output_evidence_valid=True)
            self.assertEqual(decision["operation"], expected)

    def test_unavailable_source_uses_sealed_stale_or_skips(self):
        old = self._source(baseline=True)
        previous = Manifest.parse(evidence({"netherlands": old}), baseline=True).sources["netherlands"]
        stale = self._source(status="verified")
        stale["status"] = "preserved-stale"
        stale_source = Manifest.parse(evidence({"netherlands": stale}), baseline=False).sources["netherlands"]
        self.assertEqual(classify_artifact_operation(
            stale_source, previous, output_evidence_valid=True,
        )["operation"], "PRESERVED_STALE")

        missing = dict(stale)
        missing["status"] = "unavailable"
        missing["sha256"] = None
        missing["semanticFingerprints"] = None
        missing_source = Manifest.parse(evidence({"netherlands": missing}), baseline=False).sources["netherlands"]
        self.assertEqual(classify_artifact_operation(
            missing_source, None, output_evidence_valid=False,
        )["operation"], "SKIPPED_UNAVAILABLE")

    def test_artifact_only_change_does_not_request_sqlite_rebuild(self):
        old = self._source(baseline=True, raw="old-zip")
        new = self._source(raw="changed-zip", semantic_changes={"structure": sha("new-network")})
        candidate, baseline = self._parsed_pair(old, new)
        plan = build_plan(candidate, baseline, {"netherlands"}, set())
        self.assertEqual(plan["sqliteOperation"], Operation.NOOP)
        self.assertEqual(plan["artifactOperation"], "ARTIFACT_REBUILD")
        self.assertTrue(plan["artifactOnly"])
        self.assertEqual(plan["candidateReadiness"], "READY_FOR_ARTIFACT_ONLY_ASSEMBLY")
        self.assertEqual(plan["artifactOnlyPublication"], "JOURNALED_IN_PLACE_ARTIFACT_UPDATE")
        self.assertTrue(plan["artifactPublicationSupported"])

    def test_verified_group_preservation_keeps_independent_scoped_work(self):
        members = {"kyiv": "kyiv-external-package",
                   "kyiv:supplemental-stop-catalog": "kyiv-supplemental-stop-catalog"}
        old, current = {}, {}
        for key, adapter in members.items():
            previous = self._source(adapter=adapter, baseline=True, raw=key + "-old")
            incoming = self._source(adapter=adapter, raw=key + "-new")
            for row in (previous, incoming):
                row["artifactGroup"] = "kyiv-surface-package"
                row["expectsSqlTripOwnership"] = key == "kyiv"
            previous["publishedOutputEvidence"] = {"artifactEvidenceVerified": False}
            previous["artifactOperations"] = []
            old[key], current[key] = previous, incoming
        old["independent"] = source("old", baseline=True, operations=["REUSE", "SCOPED_UPDATE"])
        current["independent"] = source("new")
        baseline = Manifest.parse(evidence(old), baseline=True)
        candidate = Manifest.parse(evidence(current), baseline=False)
        blocked = build_plan(candidate, baseline, set(old), set())
        self.assertEqual(len(blocked["artifactBlockers"]), 2)
        preserved = build_plan(candidate, baseline, set(old), set(),
                               preserved_artifact_groups=frozenset({"kyiv-surface-package"}))
        self.assertFalse(preserved["artifactBlockers"])
        self.assertEqual(preserved["operation"], Operation.SCOPED_UPDATE)
        self.assertEqual(preserved["sources"]["independent"]["effectiveWork"], Operation.SCOPED_UPDATE)
        for key in members:
            self.assertEqual(preserved["sources"][key]["effectiveWork"], Operation.REUSE)
            self.assertEqual(preserved["artifactSources"][key]["operation"], "PRESERVED_STALE")
            self.assertTrue(preserved["artifactSources"][key]["publishedOutputVerified"])

    def test_changed_kyiv_surface_requires_full_rebuild_but_unchanged_kyiv_does_not_block_other_artifacts(self):
        def artifact_source(source_id, adapter_id, *, baseline):
            value = source(source_id, baseline=baseline, operations=["REUSE", "SCOPED_UPDATE"])
            value.update({
                "sourceRole": ADAPTERS[adapter_id].role,
                "expectsSqlTripOwnership": adapter_id == "kyiv-external-package",
                "sqlOwnershipWitness": baseline if adapter_id == "kyiv-external-package" else False,
                "namespace": {"identifierPrefix": "kyiv:"},
                "artifactAdapter": adapter_id,
                "artifactDependencies": sha("artifact-dependencies"),
                "artifactOperations": ["REUSE", "CALENDAR_ONLY", "ARTIFACT_REBUILD"] if baseline else None,
            })
            if baseline:
                value["publishedOutputEvidence"] = {"artifactEvidenceVerified": True, "artifactReuseVerified": True}
            return value

        old = {
            "kyiv": artifact_source("kyiv", "kyiv-external-package", baseline=True),
            "rnv": self._source(adapter="rnv-network-overlay", baseline=True),
        }
        current = {
            "kyiv": artifact_source("kyiv", "kyiv-external-package", baseline=False),
            "rnv": self._source(adapter="rnv-network-overlay"),
        }
        baseline = Manifest.parse(evidence(old), baseline=True)
        candidate = Manifest.parse(evidence(current), baseline=False)
        with patch("scripts.incremental_build_planner.artifact_source_decision", side_effect=lambda src, _prev, _e:
                   {"operation": "ARTIFACT_REBUILD", "reason": "fixture-change", "blockers": []}
                   if src.artifact_adapter == "rnv-network-overlay" else
                   {"operation": "REUSE", "reason": "unchanged", "blockers": []}):
            other_source_plan = build_plan(candidate, baseline, set(old), set())
        self.assertEqual(other_source_plan["operation"], Operation.NOOP)
        self.assertTrue(other_source_plan["artifactOnly"])

        current["kyiv"] = artifact_source("kyiv", "kyiv-external-package", baseline=False)
        candidate = Manifest.parse(evidence(current), baseline=False)
        with patch("scripts.incremental_build_planner.artifact_source_decision", return_value={
            "operation": "ARTIFACT_REBUILD", "reason": "fixture-change", "blockers": [],
        }):
            kyiv_plan = build_plan(candidate, baseline, set(old), set())
        self.assertEqual(kyiv_plan["operation"], Operation.FULL_REBUILD)
        self.assertTrue(any("kyiv:unified-sqlite-and-dependent-stop-artifacts" in reason
                            for reason in kyiv_plan["fullRebuildReasons"]))

    def test_changed_kyiv_systems_artifact_does_not_require_sqlite_full_rebuild(self):
        def artifact_source(source_id, adapter_id, *, baseline):
            value = source(source_id, baseline=baseline, operations=["REUSE", "SCOPED_UPDATE"])
            value.update({
                "sourceRole": ADAPTERS[adapter_id].role,
                "expectsSqlTripOwnership": False,
                "sqlOwnershipWitness": False,
                "namespace": {"identifierPrefix": ""},
                "artifactAdapter": adapter_id,
                "artifactDependencies": sha("artifact-dependencies"),
                "artifactOperations": ["REUSE", "CALENDAR_ONLY", "ARTIFACT_REBUILD"] if baseline else None,
            })
            if baseline:
                value["publishedOutputEvidence"] = {
                    "artifactEvidenceVerified": True,
                    "artifactReuseVerified": True,
                }
            return value

        old = {"kyiv-systems": artifact_source("kyiv-systems", "kyiv-systems", baseline=True)}
        current = {"kyiv-systems": artifact_source("kyiv-systems", "kyiv-systems", baseline=False)}
        baseline = Manifest.parse(evidence(old), baseline=True)
        candidate = Manifest.parse(evidence(current), baseline=False)
        with patch("scripts.incremental_build_planner.artifact_source_decision", return_value={
            "operation": "ARTIFACT_REBUILD", "reason": "fixture-change", "blockers": [],
        }):
            plan = build_plan(candidate, baseline, set(old), set())

        self.assertEqual(plan["operation"], Operation.NOOP)
        self.assertEqual(plan["sqliteOperation"], Operation.NOOP)
        self.assertTrue(plan["artifactOnly"])
        self.assertEqual(plan["artifactSources"]["kyiv-systems"]["operation"], "ARTIFACT_REBUILD")
        self.assertFalse(plan["fullRebuildReasons"])

    def test_artifact_output_contract_excludes_unrelated_shared_files(self):
        with tempfile.TemporaryDirectory() as root:
            repository = Path(root) / "repository"
            release = Path(root) / "release"
            repository.mkdir()
            release.mkdir()
            (repository / "config").mkdir()
            (repository / "config/cities.json").write_text("[]")
            (repository / "config/swiss-cities.json").write_text(
                json.dumps([{"id": "zurich"}])
            )

            netherlands = output_paths_for_source(
                "netherlands", "netherlands-stop-packages", repository, release, {},
            )
            rnv = output_paths_for_source(
                "rnv", "rnv-network-overlay", repository, release,
                {"generatedCities": ["mannheim"]},
            )

        self.assertIn("stop-data/cities.json", netherlands)
        self.assertIn("stop-data/transit-radar-cities.json", netherlands)
        self.assertNotIn("stop-data/attributions.json", netherlands)
        self.assertEqual(rnv, ["stop-data/transit/rnv/network.json", "stop-data/transit-radar-cities.json"])

    def test_json_artifact_semantics_are_content_stable_but_keep_geometry_and_metadata(self):
        dependencies = {key: sha(key) for key in ("config", "namespace", "ownership", "stops", "shapes", "indexes", "calendar")}
        first = [{"uid": "a", "label": "Central", "lat": 50.4, "lon": 30.5, "type": 0}]
        second = [{"uid": "a", "label": "Central 2", "lat": 50.4, "lon": 30.5, "type": 0}]
        source_config = {
            "idField": "uid", "nameField": "label", "latitudeField": "lat",
            "longitudeField": "lon", "typeField": "type",
        }
        old = json_artifact_semantic_fingerprints(
            source_id="kyiv:supplemental-stop-catalog", adapter_id="kyiv-supplemental-stop-catalog",
            payload=first, source_config=source_config, raw_sha256=sha("raw-1"),
            content_sha256=sha("content-1"), dependencies=dependencies,
        )
        new = json_artifact_semantic_fingerprints(
            source_id="kyiv:supplemental-stop-catalog", adapter_id="kyiv-supplemental-stop-catalog",
            payload=second, source_config=source_config, raw_sha256=sha("raw-2"),
            content_sha256=sha("content-2"), dependencies=dependencies,
        )
        self.assertEqual(old["geometryFingerprint"], new["geometryFingerprint"])
        self.assertNotEqual(old["metadataFingerprint"], new["metadataFingerprint"])
        self.assertEqual(old["status"], "verified")
        self.assertEqual(new["semanticKind"], "STATIC_CATALOG")

    def test_rnv_dependency_evidence_tracks_bkg_geometry_and_gateway_without_storing_url(self):
        municipalities = [{
            "code": "12345678", "name": "RNV", "state": "BW", "bbox": [8.0, 48.0, 9.0, 49.0],
            "geometry": {"type": "Polygon", "coordinates": [[[8.0, 48.0], [9.0, 48.0],
                                                                          [9.0, 49.0], [8.0, 48.0]]]},
        }]
        first = rnv_dependency_evidence(municipalities, "https://gateway.example/rnv")
        stable = rnv_dependency_evidence(list(reversed(municipalities)), "https://gateway.example/rnv")
        changed_geometry = [municipalities[0] | {
            "geometry": {"type": "Polygon", "coordinates": [[[8.0, 48.0], [9.1, 48.0],
                                                                          [9.1, 49.0], [8.0, 48.0]]]}
        }]
        changed = rnv_dependency_evidence(changed_geometry, "https://gateway.example/rnv")
        changed_gateway = rnv_dependency_evidence(municipalities, "https://gateway.example/other")
        self.assertEqual(first, stable)
        self.assertTrue(validate_rnv_dependency_evidence(first))
        self.assertNotEqual(first["fingerprint"], changed["fingerprint"])
        self.assertNotEqual(first["fingerprint"], changed_gateway["fingerprint"])
        self.assertNotIn("gateway.example", json.dumps(first))


if __name__ == "__main__":
    unittest.main()
