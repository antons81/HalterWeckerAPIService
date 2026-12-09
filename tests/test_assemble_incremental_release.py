"""Test the detached production-layout assembly on a frozen fixture."""

import json
import os
import sqlite3
import shutil
import unittest
from tempfile import TemporaryDirectory
from pathlib import Path
from unittest.mock import patch

from scripts import assemble_incremental_release as assembly
from scripts.incremental_artifacts import BuildBlocked, record
from scripts.validate_release_consistency import validate_release
from tests import test_incremental_unified_sqlite as fixtures


class AssemblyTests(unittest.TestCase):
    def test_consistency_and_independent_package_files(self):
        f = fixtures.UnifiedSQLiteTests("test_noop_and_preserved_stale")
        self.addCleanup(f.doCleanups)
        f.setUp()
        f.set_feed("cta-chicago", 5, "updated")
        f.write_inputs()
        payload = json.loads(f.input.read_text())
        payload["diskEstimates"]["artifactsBytes"] = 1048576
        f.input.write_text(json.dumps(payload))
        package = f.root / "package"
        files = package / "stop-data/stops"
        files.mkdir(parents=True)
        shared = {
            "releaseID": f.output.name,
            "sourceArtifacts": {key: {"sha256": item["sha256"]} for key, item in f.sources.items()},
            "inputProvenance": {},
            "sourceCalendarWindows": {key: item["requiredWindow"] for key, item in f.sources.items()},
        }
        documents = {
            "release-metadata.json": shared | {"stopManifestVersion": "fixture"},
            "gtfs-artifacts.json": {"sources": shared["sourceArtifacts"]},
            "stop-data/manifest.json": shared | {
                "version": "fixture", "cities": [{"id": "berlin", "url": "stops/berlin.json"}],
            },
            "stop-data/cities.json": [{"id": "berlin"}],
            "stop-data/transit-radar-cities.json": {"cities": []},
            "stop-data/stops/berlin.json": [{"id": "s1"}],
        }
        for name, body in documents.items():
            (package / name).write_text(json.dumps(body))
        inventory = {name: record(package / name) for name in documents}
        bad = inventory | {"stop-data/stops/berlin.json": {"sha256": "wrong", "size": 1}}
        with self.assertRaisesRegex(BuildBlocked, "checksum"):
            assembly.assemble(f.data, f.input, package, bad, f.output)
        self.assertFalse(f.output.exists())
        with self.assertRaisesRegex(BuildBlocked, "consumer preflight"):
            assembly.assemble(f.data, f.input, package, inventory, f.output,
                              consumer_preflight=lambda *_: {"status": "FAIL"})
        self.assertFalse(f.output.exists())
        report = assembly.assemble(f.data, f.input, package, inventory, f.output)
        self.assertEqual(report["status"], "ASSEMBLED_CONSISTENCY_CHECKED")
        self.assertEqual(fixtures.content(f.db), f.baseline_sha)
        shutil.rmtree(package)
        shutil.rmtree(f.release)
        validate_release(f.output)
        self.assertTrue((f.output / "stop-data/stops/berlin.json").is_file())

    def test_artifact_only_assembles_reused_and_rebuilt_files_with_independent_sqlite(self):
        f = fixtures.UnifiedSQLiteTests("test_noop_and_preserved_stale")
        self.addCleanup(f.doCleanups)
        f.setUp()
        candidate_id = f.output.name
        old_network = f.release / "stop-data/transit/rnv/network.json"
        old_network.parent.mkdir(parents=True)
        old_network.write_text('{"routes":[{"id":"old"}],"trips":[]}', encoding="utf-8")
        old_stop = f.release / "stop-data/stops/berlin.json"
        old_stop.parent.mkdir(parents=True)
        old_stop.write_text('[{"id":"unchanged-stop"}]', encoding="utf-8")
        with sqlite3.connect(f.db) as connection:
            connection.executemany(
                "INSERT INTO metadata(key, value) VALUES(?, ?)",
                (("releaseID", f.release.name), ("stopDataReleaseID", f.release.name),
                 ("stopDataManifestVersion", "fixture-v1")),
            )

        package = f.root / "artifact-package"
        (package / "stop-data/stops").mkdir(parents=True)
        (package / "stop-data/transit/rnv").mkdir(parents=True)
        shared = {
            "releaseID": candidate_id,
            "sourceArtifacts": {key: {"sha256": item["sha256"]} for key, item in f.sources.items()},
            "inputProvenance": {},
            "sourceCalendarWindows": {key: item["requiredWindow"] for key, item in f.sources.items()},
        }
        documents = {
            "release-metadata.json": shared | {"stopManifestVersion": "fixture-v1"},
            "gtfs-artifacts.json": {"sources": shared["sourceArtifacts"]},
            "stop-data/manifest.json": shared | {
                "version": "fixture-v1", "cities": [{"id": "berlin", "url": "stops/berlin.json"}],
            },
            "stop-data/cities.json": [{"id": "berlin"}],
            "stop-data/transit-radar-cities.json": {"cities": []},
            "stop-data/stops/berlin.json": '[{"id":"unchanged-stop"}]',
            "stop-data/transit/rnv/network.json": '{"routes":[{"id":"new"}],"trips":[]}',
        }
        for name, body in documents.items():
            destination = package / name
            destination.parent.mkdir(parents=True, exist_ok=True)
            destination.write_text(body if isinstance(body, str) else json.dumps(body), encoding="utf-8")
        inventory = {name: record(package / name) for name in documents}
        inputs = json.loads(f.input.read_text())
        inputs["diskEstimates"] = {
            "candidateDatabaseBytes": 2 * 1024**3, "artifactsBytes": 1024**2,
            "beforeCloneWorkspaceBytes": 0, "workspaceBytes": 1024**2,
        }
        f.input.write_text(json.dumps(inputs), encoding="utf-8")

        plan = {
            "operation": "NOOP", "artifactOnly": True,
            "artifactOperation": "ARTIFACT_REBUILD", "artifactBlockers": [],
            "artifactSources": {"rnv": {"operation": "ARTIFACT_REBUILD", "artifactAdapter": "rnv-network-overlay"}},
            "blockers": [], "fullRebuildReasons": [],
            "sources": {
                key: {"effectiveWork": "REUSE", "reason": "unchanged", "changedDependencies": []}
                for key in f.sources
            },
        }

        def pass_preflight(candidate, _baseline):
            return {"status": "PASS", "candidate": candidate.name}

        def fail_preflight(_candidate, _baseline):
            return {"status": "FAIL", "reason": "fixture rejection"}

        with patch.object(assembly.stage, "build_plan", return_value=plan), \
                patch.object(
                    assembly, "artifact_output_contracts",
                    return_value=(assembly.RELEASE_METADATA_OUTPUTS |
                                  {"stop-data/transit/rnv/network.json"}),
                ):
            with self.assertRaisesRegex(BuildBlocked, "consumer preflight"):
                assembly.assemble(f.data, f.input, package, inventory, f.output,
                                  consumer_preflight=fail_preflight)
            self.assertFalse(f.output.exists())
            self.assertEqual(list(f.root.glob(".phase41-release-*")), [])
            result = assembly.assemble(f.data, f.input, package, inventory, f.output,
                                       consumer_preflight=pass_preflight)

        self.assertEqual(result["status"], "ASSEMBLED_CONSISTENCY_CHECKED")
        self.assertEqual(result["candidateReadiness"], "READY")
        self.assertEqual(result["artifactMetrics"]["artifactsReused"], 1)
        self.assertEqual(result["artifactMetrics"]["artifactsRebuilt"], 1)
        self.assertEqual(result["artifactMetrics"]["metadataFilesUpdated"], 5)
        self.assertTrue(os.path.samefile(old_stop, f.output / "stop-data/stops/berlin.json"))
        self.assertFalse(os.path.samefile(old_network, f.output / "stop-data/transit/rnv/network.json"))
        self.assertTrue((f.output / "departures.sqlite").stat().st_nlink == 1)
        self.assertEqual((f.output / "stop-data/transit/rnv/network.json").read_text(), documents[
            "stop-data/transit/rnv/network.json"
        ])
        shutil.rmtree(f.release)
        self.assertEqual((f.output / "stop-data/stops/berlin.json").read_text(), '[{"id":"unchanged-stop"}]')

    def test_rnv_rebuild_requires_current_dependency_receipt_and_output_ownership(self):
        from scripts.artifact_only_operations import (
            configured_artifact_adapters,
            rnv_dependency_evidence,
            source_dependency_fingerprint,
        )
        from scripts.incremental_build_planner import Manifest
        from tests.test_incremental_build_planner import evidence as manifest_evidence
        from tests.test_incremental_build_planner import semantic_payload, source, sha

        with TemporaryDirectory(prefix="haltewecker-rnv-rebuild-test-") as temporary:
            root = Path(temporary)
            baseline_release = root / "baseline"
            package = root / "package"
            for path in (baseline_release / "stop-data/provenance", baseline_release / "stop-data/transit/rnv",
                         baseline_release / "stop-data/transit/city-lines", package / "stop-data/provenance",
                         package / "stop-data/transit/rnv", package / "stop-data/transit/city-lines"):
                path.mkdir(parents=True, exist_ok=True)
            registry = assembly.stage.source_registry(assembly.stage.REPO)
            configured = configured_artifact_adapters(assembly.stage.REPO, registry)["rnv"]
            adapter = configured["artifactAdapter"]
            config_fingerprint = source_dependency_fingerprint(
                adapter, assembly.stage.REPO, configured["source"],
            )
            municipality = [{
                "code": "12345678", "name": "RNV", "state": "BW", "bbox": [8.0, 48.0, 9.0, 49.0],
                "geometry": {"type": "Polygon", "coordinates": [[[8.0, 48.0], [9.0, 48.0],
                                                                              [9.0, 49.0], [8.0, 48.0]]]},
            }]
            old_dependency = rnv_dependency_evidence(municipality, "https://gateway.example/rnv")
            new_dependency = rnv_dependency_evidence([municipality[0] | {
                "geometry": {"type": "Polygon", "coordinates": [[[8.0, 48.0], [9.1, 48.0],
                                                                              [9.1, 49.0], [8.0, 48.0]]]},
            }], "https://gateway.example/rnv")

            def rnv_source(*, baseline, dependency):
                value = source("rnv-test-input", baseline=baseline, operations=["REUSE"])
                value.update({
                    "sourceRole": "rnv-network-overlay", "expectsSqlTripOwnership": False,
                    "sqlOwnershipWitness": False, "namespace": {"identifierPrefix": "rnv:"},
                    "artifactAdapter": adapter, "artifactDependencies": config_fingerprint,
                    "artifactOperations": ["REUSE", "ARTIFACT_REBUILD"] if baseline else None,
                })
                semantic = semantic_payload(value)
                semantic.update({
                    "rnvDependencyFingerprint": dependency["fingerprint"],
                    "rnvDependencyEvidence": dependency,
                })
                value["semanticFingerprints"] = semantic
                if baseline:
                    value["publishedOutputEvidence"] = {
                        "artifactEvidenceVerified": True, "artifactReuseVerified": False,
                        "rnvDependencyEvidence": old_dependency,
                        "rnvDependencyFingerprint": old_dependency["fingerprint"],
                    }
                return value

            previous = Manifest.parse(
                manifest_evidence({"rnv": rnv_source(baseline=True, dependency=old_dependency)}),
                baseline=True,
            )
            candidate = Manifest.parse(
                manifest_evidence({"rnv": rnv_source(baseline=False, dependency=new_dependency)}),
                baseline=False,
            )

            def write_receipt(destination, dependency):
                (destination / "stop-data/provenance/input-artifacts.json").write_text(json.dumps({
                    "sources": {"rnv": {
                        "sha256": candidate.sources["rnv"].archive.sha256,
                        "generatedCities": ["mannheim"],
                        "rnvDependencyEvidence": dependency,
                    }},
                }))
                (destination / "stop-data/transit/rnv/network.json").write_text('{"routes":[],"trips":[]}')
                (destination / "stop-data/transit/city-lines/mannheim.json").write_text("[]")
                (destination / "stop-data/transit-radar-cities.json").write_text('{"cities":[]}')

            write_receipt(baseline_release, old_dependency)
            write_receipt(package, new_dependency)
            inventory = {
                "stop-data/provenance/input-artifacts.json": record(
                    package / "stop-data/provenance/input-artifacts.json"),
                "stop-data/transit/rnv/network.json": record(package / "stop-data/transit/rnv/network.json"),
                "stop-data/transit/city-lines/mannheim.json": record(
                    package / "stop-data/transit/city-lines/mannheim.json"),
                "stop-data/transit-radar-cities.json": record(
                    package / "stop-data/transit-radar-cities.json"),
            }
            inspected = {
                "candidate": candidate, "baseline": previous, "release": baseline_release,
            }
            plan = {"artifactSources": {"rnv": {
                "operation": "ARTIFACT_REBUILD", "artifactAdapter": adapter,
            }}}
            contracts = assembly.artifact_output_contracts(plan, inspected, package, inventory)
            self.assertIn("stop-data/transit/rnv/network.json", contracts)
            receipt = json.loads((package / "stop-data/provenance/input-artifacts.json").read_text())
            receipt["sources"]["rnv"]["rnvDependencyEvidence"] = old_dependency
            (package / "stop-data/provenance/input-artifacts.json").write_text(json.dumps(receipt))
            with self.assertRaisesRegex(BuildBlocked, "fresh municipality, gateway"):
                assembly.artifact_output_contracts(plan, inspected, package, inventory)
