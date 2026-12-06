"""Test the detached production-layout assembly on a frozen fixture."""

import json
import shutil
import unittest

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
