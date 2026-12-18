"""Verify the detached Phase 2 path with local GTFS archives.

Created by Anton on 2026-11-30.
"""

import json
import os
import shutil
import subprocess
import unittest
import zipfile
from argparse import Namespace
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from scripts import incremental_artifacts as artifacts
from scripts.incremental_build_planner import GIB, Operation
from tests.test_incremental_build_planner import evidence, sha, source, window


PROVIDERS = {
    "cta-chicago": (41.8781, -87.6298),
    "stm-montreal": (45.5019, -73.5674),
}


def feed(path: Path, provider: str, generation: int = 0) -> None:
    latitude, longitude = PROVIDERS[provider]
    with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        for name, payload in {
            "agency": "agency_id,agency_name,agency_url,agency_timezone\na,Agency,https://example.invalid,UTC\n",
            "routes": "route_id,agency_id,route_short_name,route_long_name,route_type\nr,a,1,Test Route,3\n",
            "stops": f"stop_id,stop_name,stop_lat,stop_lon\ns1,Stop {generation},{latitude},{longitude}\n"
                     f"s2,Terminal,{latitude + .001},{longitude}\n",
            "trips": "route_id,service_id,trip_id,shape_id\nr,svc,t,shape\n",
            "stop_times": "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"
                          "t,24:10:00,24:10:00,s1,1\nt,24:20:00,24:20:00,s2,2\n",
            "calendar": "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n"
                        "svc,1,1,1,1,1,1,1,20261101,20261231\n",
            "shapes": f"shape_id,shape_pt_lat,shape_pt_lon,shape_pt_sequence\nshape,{latitude},{longitude},1\n",
        }.items():
            archive.writestr(name + ".txt", payload)


class ReuseTests(unittest.TestCase):
    def setUp(self):
        temporary = TemporaryDirectory(prefix="haltewecker-phase2-test-")
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.data = self.root / "data"
        self.release = self.data / "releases" / "baseline"
        self.release.mkdir(parents=True)
        self.pointer = self.data / "current-release"
        self.pointer.symlink_to("releases/baseline")
        (self.release / "departures.sqlite").write_bytes(b"immutable baseline sqlite fixture")
        self.raw = self.root / "inputs.json"
        self.output = self.root / "result"
        self.payload = evidence({}, diskEstimates={
            "candidateDatabaseBytes": GIB, "artifactsBytes": GIB,
            "workspaceBytes": GIB, "beforeCloneWorkspaceBytes": GIB,
        })
        for provider in PROVIDERS:
            path = self.root / f"{provider}.zip"
            feed(path, provider)
            self.payload["sources"][provider] = source(path=path.name, sha256=artifacts.record(path)["sha256"])
        self.write_inputs()
        self.write_baseline()
        self.args = Namespace(data_root=self.data, inputs=self.raw, output=self.output, seed=True, minimum_free_gib=25)
        if artifacts.free_bytes(self.root) < 34 * GIB:
            self.skipTest("local disk guard requires 34 GiB free for renderer fixtures")
        report, status = artifacts.execute(self.args)
        self.assertEqual(status, 0)
        self.seed_metrics = report["metrics"]
        for name in ("phase2-artifacts", artifacts.RECEIPT):
            (self.output / name).rename(self.release / name)
        self.output.rmdir()
        self.args.seed = False

    def write_inputs(self):
        self.raw.write_text(json.dumps(self.payload), encoding="utf-8")

    def write_baseline(self):
        raw_sources = self.payload["sources"]
        previous = {
            name: {**value, "publishedWindow": value["requiredWindow"]} for name, value in raw_sources.items()
        }
        for value in previous.values():
            value["operations"] = ["REUSE", "CALENDAR_ONLY", "SCOPED_UPDATE"]
            value["expectsSqlTripOwnership"] = True
            value["sqlOwnershipWitness"] = True
        (self.release / "release-metadata.json").write_text(json.dumps({
            "releaseID": self.release.name,
            "sourceArtifacts": {name: {"sha256": value["sha256"]} for name, value in raw_sources.items()},
            "incrementalBuild": evidence(previous),
        }), encoding="utf-8")

    def change(self, provider):
        entry = self.payload["sources"][provider]
        path = self.root / entry["path"]
        feed(path, provider, 1)
        entry["sha256"] = artifacts.record(path)["sha256"]
        self.write_inputs()

    def test_noop_http_304_200_same_hash_and_preserved_stale(self):
        self.payload["sources"]["cta-chicago"]["httpStatus"] = 304
        self.payload["sources"]["stm-montreal"].update(httpStatus=200, etag="updated")
        self.write_inputs()
        with patch.object(artifacts, "prepare_source", side_effect=AssertionError("heavy work on noop")):
            report, status = artifacts.execute(self.args)
            self.payload["sources"]["cta-chicago"].update(status="preserved-stale", httpStatus=503)
            self.write_inputs()
            stale, _ = artifacts.execute(self.args)
        self.assertEqual(status, 0)
        self.assertEqual(report["plan"]["operation"], Operation.NOOP)
        self.assertEqual(stale["metrics"]["sources_preserved_stale"], 1)
        self.assertEqual(report["metrics"]["bytes_written"], 0)
        self.assertGreater(report["metrics"]["bytes_reused"], 0)
        self.assertFalse(self.output.exists())
        self.assertEqual(self.pointer.readlink(), Path("releases/baseline"))

    def test_scoped_and_multiple_updates(self):
        self.change("cta-chicago")
        first, _ = artifacts.execute(self.args)
        self.assertEqual(first["artifactWork"], {"cta-chicago": Operation.SCOPED_UPDATE, "stm-montreal": Operation.REUSE})
        self.assertGreater(first["metrics"]["artifacts_rebuilt"], 0)
        self.assertGreater(first["metrics"]["artifacts_reused"], 0)
        self.args.output = self.root / "second"
        self.change("stm-montreal")
        both, _ = artifacts.execute(self.args)
        self.assertEqual(both["metrics"]["sources_changed"], 2)
        self.assertEqual(both["metrics"]["artifacts_reused"], 0)

    def test_geometry_dependency_rebuilds_only_geometry(self):
        self.payload["sources"]["cta-chicago"]["dependencies"]["shapes"] = sha("new shape index dependency")
        self.write_inputs()
        report, _ = artifacts.execute(self.args)
        self.assertEqual(report["structuralWork"], {"cta-chicago": ["geometry"], "stm-montreal": []})
        self.assertEqual(report["metrics"]["artifacts_rebuilt"], 2)
        self.assertGreater(report["metrics"]["bytes_reused"], 0)

    def test_archive_calendar_exception_blocks_even_when_manifest_claims_coverage(self):
        path = self.root / "cta-chicago.zip"
        with zipfile.ZipFile(path, "a") as archive:
            archive.writestr("calendar_dates.txt", "service_id,date,exception_type\nsvc,20261130,2\n")
        self.payload["sources"]["cta-chicago"]["sha256"] = artifacts.record(path)["sha256"]
        self.write_inputs()
        with self.assertRaisesRegex(artifacts.BuildBlocked, "calendars do not cover"):
            artifacts.execute(self.args)
        self.assertFalse(self.output.exists())

    def test_calendar_only_and_independent_file_inodes_after_removal(self):
        self.payload["sources"]["cta-chicago"]["requiredWindow"] = window("2026-12-01", "2026-12-16")
        self.write_inputs()
        with patch.object(artifacts, "run_guarded", side_effect=AssertionError("renderer ran for calendar-only")):
            report, _ = artifacts.execute(self.args)
        self.assertEqual(report["artifactWork"]["cta-chicago"], Operation.CALENDAR_ONLY)
        self.assertEqual(report["metrics"]["artifacts_rebuilt"], 1)
        relative = "phase2-artifacts/cta-chicago/structural/geometry/shapes.txt"
        original, copied = self.release / relative, self.output / relative
        self.assertFalse(os.path.samefile(original, copied))
        checksum = artifacts.record(original)
        original_mode = original.stat().st_mode
        copied.chmod(0o600)
        self.assertEqual(original.stat().st_mode, original_mode)
        copied.write_bytes(b"in-place mutation attempt")
        self.assertEqual(artifacts.record(original), checksum)
        self.assertNotEqual(artifacts.record(copied), checksum)
        shutil.rmtree(self.release)
        self.assertTrue((self.output / "phase2-artifacts/cta-chicago/structural/normalized.sqlite").is_file())
        self.assertTrue((self.output / artifacts.RECEIPT).is_file())

    def test_bad_or_missing_evidence_blocks_noop(self):
        path = self.release / "phase2-artifacts/cta-chicago/structural/normalized.sqlite"
        path.write_bytes(b"broken")
        with self.assertRaisesRegex(artifacts.BuildBlocked, "checksum mismatch"):
            artifacts.execute(self.args)
        path.unlink()
        with self.assertRaises(FileNotFoundError):
            artifacts.execute(self.args)
        feed(self.root / "cta-chicago.zip", "cta-chicago", 9)
        with self.assertRaisesRegex(artifacts.BuildBlocked, "archive checksum mismatch"):
            artifacts.execute(self.args)
        self.assertFalse(self.output.exists())

    def test_global_manifest_fingerprint_does_not_rebuild_unchanged_sources(self):
        self.payload["sharedInputsFingerprint"] = sha("changed global dependencies")
        self.write_inputs()
        with patch.object(artifacts, "run_guarded", side_effect=AssertionError("silent rebuild")):
            report, status = artifacts.execute(self.args)
        self.assertEqual(status, 0)
        self.assertEqual(report["metrics"]["sources_reused"], len(self.payload["sources"]))
        self.assertEqual(report["metrics"]["artifacts_rebuilt"], 0)
        self.assertFalse(self.output.exists())

    def test_disk_shortage_and_interrupted_renderer_leave_no_workspace(self):
        self.change("cta-chicago")
        with patch.object(artifacts, "free_bytes", return_value=24 * GIB):
            with self.assertRaisesRegex(artifacts.BuildBlocked, "disk forecast INSUFFICIENT"):
                artifacts.execute(self.args)
        def interrupted_worker(_command, destination, *_args, **_kwargs):
            (destination / "structural" / "partial-output").write_bytes(b"incomplete")
            return 143

        with patch.object(artifacts, "run_guarded", side_effect=interrupted_worker):
            with self.assertRaisesRegex(artifacts.BuildBlocked, "structural renderer failed"):
                artifacts.execute(self.args)
        self.assertFalse(self.output.exists())
        self.assertEqual(list(self.root.glob(".phase2-artifacts-*")), [])
        self.assertTrue(self.pointer.is_symlink())
        self.assertEqual((self.release / "departures.sqlite").read_bytes(), b"immutable baseline sqlite fixture")

    def test_shell_entrypoint_emits_json_on_noop(self):
        process = subprocess.run([
            "bash", str(artifacts.REPOSITORY / "scripts/run_stop_data_pipeline.sh"), "--reuse-artifacts",
            "--data-root", str(self.data), "--inputs", str(self.raw), "--output", str(self.output),
        ], capture_output=True, text=True, check=True)
        report = json.loads(process.stdout)
        self.assertTrue(report["metrics"]["noop_reason"])
        self.assertFalse(self.output.exists())
