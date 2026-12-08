"""Validate artifact-only planning independently from SQLite operations."""

import json
import unittest
from pathlib import Path

from scripts.artifact_only_operations import (
    ADAPTERS,
    classify_artifact_operation,
    configured_artifact_sources,
    json_artifact_semantic_fingerprints,
    load_artifact_source_registry,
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
        self.assertIn("unsupported", matrix["rnv"]["artifactPublication"])
        self.assertEqual(sum(row["scopedImplementation"] == "unsupported" for row in rows), 7)
        self.assertEqual(len({row["mergeGroup"] for row in rows if row["mergeGroup"]}), 7)
        self.assertEqual(len({row["sourceID"] for row in rows if row["mergeGroup"]}), 40)
        self.assertTrue(all(
            row["artifactExecution"].startswith("planning-and-evidence-only")
            for row in rows if row["artifactAdapter"]
        ))
        self.assertEqual(matrix["kyiv"]["scopedImplementation"], "unsupported")
        self.assertNotEqual(matrix["kyiv"]["role"], "not-applicable")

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

    def test_reuse_requires_verified_semantics_and_sealed_outputs(self):
        old = self._source(baseline=True, raw="old-zip")
        new = self._source(raw="new-zip")
        decision = classify_artifact_operation(
            Manifest.parse(evidence({"netherlands": new}), baseline=False).sources["netherlands"],
            Manifest.parse(evidence({"netherlands": old}), baseline=True).sources["netherlands"],
            output_evidence_valid=True, output_reuse_verified=True,
        )
        self.assertEqual(decision["operation"], "REUSE")

        decision = classify_artifact_operation(
            Manifest.parse(evidence({"netherlands": new}), baseline=False).sources["netherlands"],
            Manifest.parse(evidence({"netherlands": old}), baseline=True).sources["netherlands"],
            output_evidence_valid=False, output_reuse_verified=False,
        )
        self.assertEqual(decision["operation"], "UNSUPPORTED")

        unknown = self._source(status="unverified")
        decision = classify_artifact_operation(
            Manifest.parse(evidence({"netherlands": unknown}), baseline=False).sources["netherlands"],
            Manifest.parse(evidence({"netherlands": old}), baseline=True).sources["netherlands"],
            output_evidence_valid=True, output_reuse_verified=False,
        )
        self.assertEqual(decision["operation"], "UNSUPPORTED")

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
        self.assertEqual(decision["operation"], "UNSUPPORTED")
        self.assertEqual(
            decision["reason"], "rnv-bkg-municipality-or-gateway-dependency-unproven",
        )

    def test_calendar_and_structural_changes_have_distinct_artifact_operations(self):
        old = self._source(baseline=True)
        previous = Manifest.parse(evidence({"netherlands": old}), baseline=True).sources["netherlands"]
        for changes, expected in (
            ({"calendar": sha("calendar-changed")}, "CALENDAR_ONLY"),
            ({"structure": sha("structure-changed")}, "ARTIFACT_REBUILD"),
        ):
            current = self._source(semantic_changes=changes)
            source_value = Manifest.parse(evidence({"netherlands": current}), baseline=False).sources["netherlands"]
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
        self.assertEqual(plan["candidateReadiness"], "BLOCKED_ARTIFACT_PUBLICATION_UNSUPPORTED")
        self.assertFalse(plan["artifactPublicationSupported"])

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
