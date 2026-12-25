"""Regression coverage for the raw-input manifest and planner boundary."""

import io
import contextlib
import json
import os
import subprocess
import sys
import time
import unittest
import urllib.error
import zipfile
from dataclasses import replace
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import patch

from scripts import verified_upstream_manifest as builder
from scripts.artifact_provenance import artifact_provenance
from scripts.gtfs_early_validation import UnusableGTFS
from scripts.gtfs_source_cache import GTFSArtifactCache
from scripts.incremental_build_planner import Manifest, Operation, Window, build_plan
from tests.test_gtfs_source_cache import FakeResponse
from tests.test_incremental_build_planner import evidence, sha
from tests.test_incremental_unified_sqlite import make_feed


class VerifiedUpstreamTests(unittest.TestCase):
    def test_online_collection_preserves_cache_policy_after_failure(self):
        args = SimpleNamespace(seed_cache=None, seed_kyiv_cache=None, mvo_env=self.root / ".env",
                               valid_from="2026-12-15", valid_through="2027-01-04")
        environment = {
            "GTFS_URL": "https://example.test/germany.zip",
            "SWISS_GTFS_URL": "https://example.test/swiss.zip",
            "NL_GTFS_URL": "https://example.test/nl.zip",
            "HALTEWECKER_EXTERNAL_BUILD_CACHE_PROVIDERS": "cta-chicago",
        }

        def fail_launcher(*_args, **_kwargs):
            self.assertEqual(os.environ["HALTEWECKER_EXTERNAL_BUILD_CACHE_PROVIDERS"], "cta-chicago")
            self.assertEqual(os.environ["HALTEWECKER_UPSTREAM_VALID_FROM"], args.valid_from)
            self.assertEqual(os.environ["HALTEWECKER_UPSTREAM_VALID_THROUGH"], args.valid_through)
            raise RuntimeError("launcher failed")

        with patch.dict(os.environ, environment), patch.object(builder.subprocess, "run"), patch.object(
            builder.runpy, "run_path", side_effect=fail_launcher,
        ):
            with self.assertRaisesRegex(RuntimeError, "launcher failed"):
                builder.collect_online(args, self.root)
            self.assertEqual(os.environ["HALTEWECKER_EXTERNAL_BUILD_CACHE_PROVIDERS"], "cta-chicago")

    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        env = patch.dict(os.environ, {
            "HALTEWECKER_GTFS_VALIDATION_WORKSPACE": str(self.root),
            "HALTEWECKER_UPSTREAM_VERIFICATION": "1",
        })
        env.start()
        self.addCleanup(env.stop)
        self.window = Window(date(2026, 12, 3), date(2026, 12, 4))
        self.configs = {"germany": {"kind": "germany"}}
        self.dependencies = {key: sha(key) for key in ("config", "namespace", "ownership", "stops", "shapes", "indexes", "calendar")}

    def receipt(self, name="feed", **fields):
        path = self.root / f"{name}.zip"
        make_feed(path, name)
        checksum, size = artifact_provenance(path)
        return {"sha256": checksum, "size": size, "path": str(path), **fields}

    def verify(self, entry, previous=None):
        return builder.verify_source("germany", entry, self.configs, self.root,
                                     self.window, previous, self.dependencies)

    @staticmethod
    def artifact_source_id(adapter_id):
        return builder.adapter_source_ids(builder.REPO, {adapter_id})[adapter_id]

    def test_inventory_covers_production_and_detects_unsupported_supplement(self):
        inventory = builder.configured_inputs(builder.REPO)
        catalog = self.artifact_source_id("kyiv-supplemental-stop-catalog")
        systems = self.artifact_source_id("kyiv-systems")
        self.assertEqual(len(inventory), 115)
        self.assertTrue({"poland-pila", "poland-suwalki", "vbb", "rnv", "swiss", "netherlands",
                         catalog, systems} <= inventory.keys())
        grouped = {
            key: builder.merge_group_fields(key, inventory)
            for key in inventory
            if builder.merge_group_fields(key, inventory)["mergeGroup"]
        }
        self.assertEqual(len(grouped), 40)
        self.assertEqual(len({entry["mergeGroup"] for entry in grouped.values()}), 7)
        for key, fields in grouped.items():
            self.assertIn(key, fields["mergeGroupMembers"])

        extended = inventory | {"new-feed": {"source": {"mergeGroup": "toronto"}}}
        self.assertEqual(
            builder.merge_group_fields("new-feed", extended)["mergeGroupMembers"],
            ["new-feed", "ttc-subway", "ttc-surface"],
        )

        registry = builder.source_registry(builder.REPO)
        with patch.object(builder, "source_registry", return_value=registry | {
            "new-feed": {"source": {"supplementalStopCatalog": {"resourceID": "new-resource"}}},
        }):
            with self.assertRaisesRegex(ValueError, "new-feed:supplemental-stop-catalog"):
                builder.configured_inputs(builder.REPO)

    def test_online_missing_configuration_stops_before_download(self):
        with patch.dict(os.environ, {}, clear=True):
            with self.assertRaisesRegex(ValueError, "SWEDEN_GTFS_URL"):
                builder.require_online_configuration(SimpleNamespace(mvo_env=None))

    def test_online_configuration_uses_rnv_and_vbb_registry_defaults(self):
        env_file = self.root / "mvo.env"
        env_file.write_text("", encoding="utf-8")
        values = {
            "GTFS_URL": "https://example.test/germany.zip",
            "SWEDEN_GTFS_URL": "https://example.test/sweden.zip",
            "NL_GTFS_URL": "https://example.test/netherlands.zip",
            "SWISS_GTFS_URL": "https://example.test/switzerland.zip",
        }
        with patch.dict(os.environ, values, clear=True):
            builder.require_online_configuration(SimpleNamespace(mvo_env=env_file))
            registry = builder.load_artifact_source_registry(builder.REPO)
            self.assertEqual(
                builder.artifact_source_url(registry["rnv"]),
                "https://gtfs-sandbox-dds.rnv-online.de/latest/gtfs.zip",
            )
            self.assertEqual(
                builder.artifact_source_url(registry["vbb"]),
                "https://unternehmen.vbb.de/fileadmin/user_upload/VBB/Dokumente/API-Datensaetze/gtfs-mastscharf/GTFS.zip",
            )

    def test_artifact_source_environment_override_takes_precedence(self):
        registry = builder.load_artifact_source_registry(builder.REPO)
        with patch.dict(os.environ, {"RNV_GTFS_URL": "https://override.test/rnv.zip"}, clear=True):
            self.assertEqual(
                builder.artifact_source_url(registry["rnv"]),
                "https://override.test/rnv.zip",
            )

    def test_http_and_checksum_and_planner_roundtrip(self):
        entry = self.receipt()
        first = self.verify(entry)
        prior = Manifest.parse(evidence({"germany": first | {
            "publishedWindow": first["coverage"], "operations": ["REUSE", "SCOPED_UPDATE"],
            "sqlOwnershipWitness": True,
        }}), baseline=True)
        for status, decision in ((304, "HTTP 304"), (200, "checksum")):
            with self.subTest(status=status):
                result = self.verify(entry | {"httpStatus": status, "cacheDecision": decision},
                                     prior.sources["germany"])
                self.assertEqual(result["cacheReuseStatus"], decision)
                self.assertEqual(result["httpStatus"], status)
                plan = build_plan(Manifest.parse(evidence({"germany": result}), baseline=False),
                                  prior, {"germany"}, set())
                self.assertEqual(plan["operation"], Operation.NOOP)
        changed = self.verify(self.receipt("replacement", httpStatus=200), prior.sources["germany"])
        self.assertEqual(changed["reason"], "input-checksum-changed")
        result = build_plan(Manifest.parse(evidence({"germany": changed}), baseline=False),
                            prior, {"germany"}, set())
        self.assertEqual(result["operation"], Operation.SCOPED_UPDATE)

    def test_external_geometry_evidence_is_attached_to_the_verified_source(self):
        entry = self.receipt()
        verified = self.verify(entry)
        previous = Manifest.parse(evidence({"germany": verified | {
            "publishedWindow": verified["coverage"],
            "operations": ["REUSE", "SCOPED_UPDATE"],
        }}), baseline=True)
        contract = self.root / "geometry-contract.json"
        contract.write_text("{}", encoding="utf-8")
        geometry_report = {
            "registrySHA256": sha("registry"),
            "providers": {
                "fixture-shapes": {
                    "status": "VERIFIED",
                    "classification": "SEMANTICALLY_UNCHANGED",
                    "candidateArchiveSHA256": entry["sha256"],
                    "geometryOperation": "REUSE_CURRENT",
                    "runtimeIndexOperation": "REUSE_CURRENT",
                    "geometryReuseAllowed": True,
                    "indexReuseAllowed": True,
                    "candidateReadiness": "REQUIRES_CONSUMER_PREFLIGHT",
                    "upstreamBinding": {"sourceID": "germany"},
                },
            },
        }
        args = SimpleNamespace(
            baseline=self.root, offline_inputs=self.root,
            valid_from="2026-12-03", valid_through="2026-12-04",
            external_geometry_contract=contract,
        )
        with patch.object(builder, "configured_inputs", return_value=self.configs), patch.object(
            builder, "load_baseline", return_value=("baseline", {"germany"}, previous),
        ), patch.object(builder, "collect_local", return_value={"germany": entry}), patch.object(
            builder, "source_dependencies", return_value=self.dependencies,
        ), patch.object(builder, "OperationMonitor", wraps=builder.OperationMonitor) as monitor, patch.object(
            builder, "emit_event", wraps=builder.emit_event,
        ) as progress, patch("scripts.external_geometry_compatibility.planner_evidence", return_value=geometry_report):
            payload = builder.build_manifest(args, self.root)

        monitor.assert_called_once_with("verify-upstream-source", stage="incremental-preflight", provider_id="germany")
        progress.assert_called_once_with("PROGRESS", operation="verify-upstream-source", stage="incremental-preflight",
                                         provider_id="germany", details={"processedSources": 0, "totalSources": 1})
        self.assertEqual(payload["externalGeometryEvidenceSchemaVersion"], 1)
        self.assertEqual(payload["externalGeometryRegistrySHA256"], geometry_report["registrySHA256"])
        self.assertEqual(
            payload["sources"]["germany"]["externalGeometryEvidence"]["fixture-shapes"]["candidateArchiveSHA256"],
            entry["sha256"],
        )
        Manifest.parse(payload, baseline=False)

    def test_corrupt_mismatched_and_empty_inputs_block(self):
        entry = self.receipt(httpStatus=304)
        with self.assertRaisesRegex(ValueError, "checksum"):
            self.verify(entry | {"sha256": sha("unrelated")})
        with self.assertRaises((ValueError, OSError)):
            self.verify({
                "path": str(self.root / "missing.zip"),
                "sha256": sha("missing"),
                "size": 1,
                "httpStatus": 304,
            })
        path = Path(entry["path"])
        path.write_bytes(b"not a zip")
        with self.assertRaises(zipfile.BadZipFile):
            self.verify(entry)
        make_feed(path, "empty", count=0)
        checksum, size = artifact_provenance(path)
        with self.assertRaises(UnusableGTFS):
            self.verify(entry | {"sha256": checksum, "size": size})

    def test_cache_seed_does_not_share_mutable_files_and_304_fallback_is_validated(self):
        source = self.root / "source-cache"
        copy = self.root / "isolated"
        old = self.receipt()
        active = GTFSArtifactCache(source)
        url = "https://example.test/gtfs"
        with patch("scripts.gtfs_source_cache.urllib.request.urlopen", return_value=FakeResponse(
            Path(old["path"]).read_bytes(), headers={"ETag": '"stable"'},
        )):
            head = active.resolve("germany", url, metadata_probe=False)
        from scripts.build_stop_packages import BKG_MUNICIPALITIES_URL

        municipality_name = "municipalities-" + __import__("hashlib").sha256(
            BKG_MUNICIPALITIES_URL.encode("utf-8"),
        ).hexdigest() + ".json"
        municipality_cache = source / "bkg" / municipality_name
        municipality_cache.parent.mkdir(parents=True)
        municipality_cache.write_text('{"fixture":true}')
        builder.cache_seed(source, copy)
        cache = GTFSArtifactCache(copy)
        self.assertFalse(head.path.samefile(copy / "germany/current.zip"))
        self.assertEqual((copy / "bkg" / municipality_name).read_bytes(), municipality_cache.read_bytes())
        self.assertFalse(municipality_cache.samefile(copy / "bkg" / municipality_name))
        self.assertTrue((copy / "germany/.lock").is_file())
        seeded_cache = cache.state("germany")
        self.assertEqual(seeded_cache["fileIdentity"], cache._file_identity(copy / "germany/current.zip"))
        with patch("scripts.gtfs_source_cache.validate_gtfs_archive", side_effect=AssertionError):
            self.assertTrue(cache.validate_cached_archive("germany"))
        state_file = head.path.with_name("state.json")
        original_state = state_file.read_bytes()
        validator = lambda path: builder.validate_timetable(
            path, timezone_name="Europe/Berlin", today=self.window.start, days=2,
        )
        with patch("scripts.gtfs_source_cache.urllib.request.urlopen", side_effect=urllib.error.HTTPError(
            url, 304, "unchanged", {}, None,
        )):
            accepted = cache.resolve("germany", url, metadata_probe=False, validator=validator)
        self.assertEqual(accepted.reason, "HTTP 304")
        transport = old | {"status": accepted.status}
        builder.attach_transport(transport, accepted.path.parent)
        self.assertEqual((transport["httpStatus"], transport["cacheDecision"]), (304, "HTTP 304"))
        with patch("scripts.gtfs_source_cache.urllib.request.urlopen", return_value=FakeResponse(
            Path(old["path"]).read_bytes(), headers={"ETag": '"new-validator"'},
        )):
            identical = cache.resolve("germany", url, metadata_probe=False, validator=validator)
        self.assertEqual(identical.reason, "checksum")
        builder.attach_transport(transport, identical.path.parent)
        self.assertEqual((transport["httpStatus"], transport["cacheDecision"]), (200, "checksum"))
        self.assertEqual(state_file.read_bytes(), original_state)
        with patch("scripts.gtfs_source_cache.urllib.request.urlopen", return_value=FakeResponse(b"corrupt")):
            fallback = cache.resolve("germany", url, allow_stale=True, metadata_probe=False, validator=validator)
        self.assertEqual(fallback.status, "preserved-stale")
        stale = self.verify(old | {"status": fallback.status})
        self.assertEqual(stale["status"], "preserved-stale")
        self.assertEqual(head.path.read_bytes(), Path(old["path"]).read_bytes())

    def test_cache_seed_does_not_trust_digest_when_archive_changed(self):
        source = self.root / "source-cache"
        destination = self.root / "isolated"
        active = GTFSArtifactCache(source)
        receipt = self.receipt()
        with patch("scripts.gtfs_source_cache.urllib.request.urlopen", return_value=FakeResponse(
            Path(receipt["path"]).read_bytes(), headers={"ETag": '"stable"'},
        )):
            active.resolve("germany", "https://example.test/gtfs", metadata_probe=False)

        archive = source / "germany/current.zip"
        original = archive.read_bytes()
        archive.write_bytes(bytes([original[0] ^ 0xFF]) + original[1:])
        builder.cache_seed(source, destination)

        seeded = GTFSArtifactCache(destination)
        state = seeded.state("germany")
        self.assertNotIn("fileIdentity", state)
        self.assertFalse(seeded.validate_cached_archive("germany"))

    def test_isolated_cache_seed_keeps_configured_annual_components_only(self):
        source = self.root / "production-cache"
        destination = self.root / "isolated-cache"
        for parent, cache_id in (
            (Path("."), "germany"),
            (Path("austria"), "vor-2026"),
            (Path("austria"), "retired-feed-2026"),
        ):
            entry = source / parent / cache_id
            entry.mkdir(parents=True)
            (entry / "current.zip").write_bytes(b"archive")
            (entry / "state.json").write_text("{}", encoding="utf-8")

        builder.cache_seed(source, destination, {"germany", "vor"})

        self.assertTrue((destination / "germany/current.zip").is_file())
        self.assertTrue((destination / "austria/vor-2026/current.zip").is_file())
        self.assertFalse((destination / "austria/retired-feed-2026").exists())
        self.assertNotEqual(
            (source / "austria/vor-2026/current.zip").stat().st_ino,
            (destination / "austria/vor-2026/current.zip").stat().st_ino,
        )

    def test_verified_workspace_cache_heads_survive_disposable_workspace_cleanup(self):
        workspace_cache_root = self.root / "workspace-cache"
        persistent_cache_root = self.root / "persistent-cache"
        source_cache = GTFSArtifactCache(workspace_cache_root / "austria")
        source_feed = self.receipt("annual-current")
        with patch("scripts.gtfs_source_cache.urllib.request.urlopen", return_value=FakeResponse(
            Path(source_feed["path"]).read_bytes(), headers={"ETag": '"current"'},
        )):
            resolved = source_cache.resolve(
                "vor-2027", "https://example.test/vor/2027.zip",
                source_version={"year": 2027, "version": "current"},
                metadata_probe=False,
            )
        state = source_cache.state("vor-2027")
        state["earlyValidation"] = {"rawSHA256": state["sha256"], "complete": True}
        archive, state_path, lock_path = source_cache._paths("vor-2027")
        with lock_path.open("r") as lock:
            import fcntl
            fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
            source_cache._write_state(state_path, state)

        summary = builder.persist_verified_cache_heads(
            workspace_cache_root, persistent_cache_root,
            already_allocated_bytes=0,
            maximum_additional_bytes=1024**3,
            minimum_free_bytes=0,
        )
        promoted_cache = GTFSArtifactCache(persistent_cache_root / "austria")
        promoted_archive, _, _ = promoted_cache._paths("vor-2027")
        promoted_state = promoted_cache.state("vor-2027")

        self.assertEqual(summary["promoted"], 1)
        self.assertEqual(summary["bytesCopied"], archive.stat().st_blocks * 512)
        self.assertEqual(promoted_archive.read_bytes(), archive.read_bytes())
        self.assertFalse(promoted_archive.samefile(archive))
        self.assertEqual(promoted_state["sourceVersion"], {"year": 2027, "version": "current"})
        self.assertEqual(promoted_state["earlyValidation"], state["earlyValidation"])
        self.assertTrue(promoted_cache.validate_cached_archive("vor-2027"))

        repeated = builder.persist_verified_cache_heads(
            workspace_cache_root, persistent_cache_root,
            already_allocated_bytes=0,
            maximum_additional_bytes=1024**3,
            minimum_free_bytes=0,
        )
        self.assertEqual(repeated["bytesCopied"], 0)
        self.assertEqual(repeated["unchanged"], 1)

    def test_verified_workspace_cache_promotion_respects_disk_reserve(self):
        workspace_cache_root = self.root / "workspace-cache"
        persistent_cache_root = self.root / "persistent-cache"
        source_cache = GTFSArtifactCache(workspace_cache_root)
        source_feed = self.receipt("disk-guard")
        with patch("scripts.gtfs_source_cache.urllib.request.urlopen", return_value=FakeResponse(
            Path(source_feed["path"]).read_bytes(), headers={"ETag": '"guard"'},
        )):
            source_cache.resolve("germany", "https://example.test/germany.zip", metadata_probe=False)
        with patch.object(builder, "free_bytes", return_value=0):
            summary = builder.persist_verified_cache_heads(
                workspace_cache_root, persistent_cache_root,
                already_allocated_bytes=0,
                maximum_additional_bytes=1024**3,
                minimum_free_bytes=1,
            )

        self.assertEqual(summary["status"], "PARTIAL")
        self.assertEqual(summary["reasons"], {"disk-budget": 1})
        self.assertFalse((persistent_cache_root / "germany/current.zip").exists())

    def test_verified_cache_promotion_logs_sanitized_error_detail(self):
        workspace_cache_root = self.root / "workspace-cache"
        persistent_cache_root = self.root / "persistent-cache"
        source_cache = GTFSArtifactCache(workspace_cache_root)
        source_feed = self.receipt("promotion-diagnostic")
        with patch("scripts.gtfs_source_cache.urllib.request.urlopen", return_value=FakeResponse(
            Path(source_feed["path"]).read_bytes(), headers={"ETag": '"diagnostic"'},
        )):
            source_cache.resolve("germany", "https://example.test/germany.zip", metadata_probe=False)
        output = io.StringIO()
        with contextlib.redirect_stderr(output), patch.object(
            GTFSArtifactCache,
            "resolve",
            side_effect=ValueError("invalid state at https://account.example/feed?token=private"),
        ):
            summary = builder.persist_verified_cache_heads(
                workspace_cache_root, persistent_cache_root,
                already_allocated_bytes=0,
                maximum_additional_bytes=1024**3,
                minimum_free_bytes=0,
            )

        events = [json.loads(line.removeprefix("[Pipeline] "))
                  for line in output.getvalue().splitlines() if line.startswith("[Pipeline] ")]
        skipped = next(event for event in events if event.get("providerID") == "germany")
        self.assertEqual(summary["reasons"], {"promotion-failed:ValueError": 1})
        self.assertEqual(skipped["errorDetail"], "invalid state at <url>")
        self.assertNotIn("account.example", output.getvalue())
        self.assertNotIn("private", output.getvalue())

    def test_calendar_exclusion_does_not_remove_rule_coverage(self):
        path = self.root / "exceptions.zip"
        make_feed(path, "exceptions", exceptions=True)
        checksum, size = artifact_provenance(path)
        self.window = Window(date(2026, 11, 29), date(2026, 11, 30))
        result = self.verify({"path": str(path), "sha256": checksum, "size": size})
        self.assertEqual(result["calendarEvidence"]["serviceDates"], ["2026-11-30"])
        self.assertEqual(result["coverage"], result["requiredWindow"])
        self.assertEqual(result["calendarEvidence"]["coverageStatus"], "confirmed-full")
        self.assertEqual(result["calendarEvidence"]["rawSHA256"], checksum)
        self.assertEqual(result["calendarEvidence"]["noServiceDates"], ["2026-11-29"])

    def test_vbb_input_includes_previous_service_day_without_claiming_extra_output_day(self):
        configs = {"vbb": {"kind": "artifact", "artifactAdapter": "vbb-network-index",
                           "source": {"classification": "required"}, "timezone": "Europe/Berlin"}}
        input_window = Window(date(2026, 12, 18), date(2026, 12, 21))
        output_window = Window(date(2026, 12, 19), date(2026, 12, 21))
        with patch.object(builder, "artifact_validation_cities", return_value=([], None)):
            verified = builder.verify_source("vbb", self.receipt("vbb-window"), configs, self.root,
                                             input_window, None, self.dependencies, output_window=output_window)
        self.assertEqual(verified["requiredWindow"], {"validFrom": "2026-12-18", "validThrough": "2026-12-21"})
        self.assertEqual(verified["artifactOutputWindow"], {"validFrom": "2026-12-19", "validThrough": "2026-12-21"})
        self.assertTrue(verified["calendarEvidence"]["complete"])
        Manifest.parse(evidence({"vbb": verified}), baseline=False)

    def test_calendar_evidence_must_match_archive_and_requested_window(self):
        result = self.verify(self.receipt())
        payload = evidence({"germany": result})
        payload["sources"]["germany"]["calendarEvidence"]["rawSHA256"] = sha("different archive")
        with self.assertRaisesRegex(ValueError, "does not match the verified archive"):
            Manifest.parse(payload, baseline=False)

    def test_calendar_evidence_must_partition_partial_coverage(self):
        result = self.verify(self.receipt())
        payload = evidence({"germany": result})
        calendar = payload["sources"]["germany"]["calendarEvidence"]
        calendar["coverageDates"] = ["2026-11-30"]
        calendar["serviceDates"] = ["2026-11-30"]
        calendar["noServiceDates"] = []
        calendar["uncoveredDates"] = []
        calendar["coverageStatus"] = "partial"
        calendar["complete"] = False
        payload["sources"]["germany"]["coverage"] = None
        with self.assertRaisesRegex(ValueError, "calendar evidence does not partition its requested window"):
            Manifest.parse(payload, baseline=False)

    def test_required_calendar_failure_reports_provider_without_input_details(self):
        configs = {"cta-chicago": {"kind": "external", "source": {"classification": "required"}}}
        previous = SimpleNamespace(database_schema=sha("schema"), sources={}, skipped_sources={})
        args = SimpleNamespace(baseline=self.root, offline_inputs=None, valid_from="2026-12-03",
                               valid_through="2026-12-04")
        records = {"cta-chicago": {"path": "https://example.test/?secret=hidden"}}
        cases = (
            ({"requiredWindow": {"validFrom": args.valid_from}, "coverage": None,
              "calendarEvidence": {"coverageStatus": "partial"}}, None, "partial"),
            (None, builder.CalendarCoverageUnproven("expired", {}, "secret=hidden"), "expired"),
        )
        for result, error, status in cases:
            with self.subTest(status=status), patch.object(builder, "configured_inputs", return_value=configs), \
                    patch.object(builder, "load_baseline", return_value=("baseline", set(), previous)), \
                    patch.object(builder, "source_dependencies", return_value=self.dependencies), \
                    patch.object(builder, "verify_source", return_value=result, side_effect=error), \
                    patch.object(builder, "emit_event") as event:
                with self.assertRaisesRegex(ValueError, "cta-chicago"):
                    builder.build_manifest(args, self.root, records=records)
                failures = [call for call in event.call_args_list if call.args[0] == "FAIL"]
                self.assertEqual(len(failures), 1)
                self.assertEqual(failures[0].kwargs["provider_id"], "cta-chicago")
                self.assertEqual(failures[0].kwargs["details"]["coverageStatus"], status)
                self.assertNotIn("hidden", repr(failures))

    def test_incremental_manifest_preserves_a_failed_required_provider_and_continues(self):
        configs = {
            "germany": {"kind": "germany"},
            "cta-chicago": {
                "kind": "external",
                "sqlEnabled": True,
                "source": {"classification": "required"},
            },
        }
        good = self.receipt("required-germany")
        verified = self.verify(good)
        previous = SimpleNamespace(
            database_schema=sha("schema"),
            sources={},
            skipped_sources={},
            ownership_verified=False,
        )
        args = SimpleNamespace(
            baseline=self.root,
            offline_inputs=None,
            valid_from="2026-12-03",
            valid_through="2026-12-04",
        )
        records = {"germany": good}
        with patch.object(builder, "configured_inputs", return_value=configs), \
                patch.object(builder, "load_baseline", return_value=(
                    "baseline", {"germany", "cta-chicago"}, previous,
                )), \
                patch.object(builder, "source_dependencies", return_value=self.dependencies), \
                patch.object(builder, "verify_source", return_value=verified), \
                patch.object(builder, "emit_event"):
            payload = builder.build_manifest(
                args,
                self.root,
                records=records,
                preserve_required_source_failures=True,
            )

        candidate = Manifest.parse(payload, baseline=False)
        self.assertEqual(candidate.skipped_sources["cta-chicago"]["classification"], "preserved")
        plan = build_plan(candidate, None, {"germany", "cta-chicago"}, set())
        self.assertEqual(plan["operation"], Operation.SCOPED_UPDATE)
        self.assertEqual(plan["blockers"], [])
        self.assertEqual(plan["sources"]["germany"]["effectiveWork"], Operation.SCOPED_UPDATE)

    def test_calendar_metadata_precheck_only_rejects_proven_required_gaps(self):
        configs = {
            key: {"kind": "external", "source": {"classification": classification}}
            for key, classification in (("gap", "required"), ("extended", "required"),
                                        ("optional", "optional"), ("invalid", "required"))
        }
        records = {}
        for key in ("gap", "extended", "optional"):
            path = self.root / f"{key}.zip"
            with zipfile.ZipFile(path, "w") as archive:
                archive.writestr(
                    "calendar.txt",
                    "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n"
                    "S,1,1,1,1,1,1,1,20261201,20261203\n",
                )
                if key == "extended":
                    archive.writestr("calendar_dates.txt", "service_id,date,exception_type\nS,20261204,1\n")
            records[key] = {"path": str(path)}
        records["invalid"] = {"path": str(self.root / "missing.zip")}
        self.assertEqual(builder.required_calendar_metadata_gaps(records, configs, self.root, self.window),
                         {"gap": ["2026-12-04"]})

    def test_expired_optional_pila_and_suwalki_become_skipped_without_full_rebuild(self):
        inputs = self.root / "inputs"
        inputs.mkdir()
        expired = inputs / "expired-optional.zip"
        with zipfile.ZipFile(expired, "w", compression=zipfile.ZIP_DEFLATED) as archive:
            archive.writestr("agency.txt", "agency_id,agency_name\nA,Transit\n")
            archive.writestr("routes.txt", "route_id,agency_id,route_type\nR,A,3\n")
            archive.writestr("stops.txt", "stop_id,stop_name,stop_lat,stop_lon\nS,Stop,48.2,16.3\n")
            archive.writestr("trips.txt", "route_id,service_id,trip_id\nR,SVC,T\n")
            archive.writestr("stop_times.txt", "trip_id,stop_id,stop_sequence,departure_time\nT,S,1,08:00:00\n")
            archive.writestr(
                "calendar.txt",
                "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n"
                "SVC,1,1,1,1,1,1,1,20261001,20261130\n",
            )
        checksum, size = artifact_provenance(expired)
        good = self.receipt("required-germany")
        configs = {
            "germany": {"kind": "germany"},
            "poland-pila": {
                "kind": "external", "sqlEnabled": False, "timezone": "Europe/Warsaw",
                "source": {"classification": "optional"},
            },
            "poland-suwalki": {
                "kind": "external", "sqlEnabled": False, "timezone": "Europe/Warsaw",
                "source": {"classification": "optional"},
            },
        }
        published = self.verify(good)
        previous = Manifest.parse(evidence({"germany": published | {
            "publishedWindow": published["coverage"], "operations": ["REUSE", "SCOPED_UPDATE"],
        }}), baseline=True)
        records = {
            "germany": good,
            "poland-pila": {"path": expired.name, "sha256": checksum, "size": size,
                            "status": "preserved-stale"},
            "poland-suwalki": {"path": expired.name, "sha256": checksum, "size": size,
                                "status": "preserved-stale"},
        }
        (inputs / "gtfs-artifacts.json").write_text(json.dumps({"external": records}))
        args = SimpleNamespace(baseline=self.root, offline_inputs=inputs, valid_from="2026-12-03",
                               valid_through="2026-12-04")
        with patch.object(builder, "configured_inputs", return_value=configs), patch.object(
            builder, "load_baseline", return_value=("baseline", {"germany"}, previous),
        ), patch.object(builder, "collect_local", return_value=records), patch.object(
            builder, "source_dependencies", return_value=self.dependencies,
        ), patch.object(builder, "load_external_cities", return_value=[]):
            payload = builder.build_manifest(args, self.root)

        self.assertNotIn("poland-pila", payload["sources"])
        self.assertNotIn("poland-suwalki", payload["sources"])
        for provider in ("poland-pila", "poland-suwalki"):
            with self.subTest(provider=provider):
                skipped = payload["skippedSources"][provider]
                self.assertEqual(skipped["status"], "skipped-unavailable")
                self.assertEqual(skipped["calendarEvidence"]["coverageStatus"], "expired")
                self.assertEqual(skipped["reason"], "preserved-stale-calendar-expired")
        candidate = Manifest.parse(payload, baseline=False)
        compatible_baseline = replace(
            previous,
            importer=payload["importerFingerprint"],
            database_schema=payload["databaseSchemaFingerprint"],
            shared_inputs=payload["sharedInputsFingerprint"],
            calendar_window=candidate.calendar_window,
        )
        plan = build_plan(candidate, compatible_baseline, {"germany"}, set())
        self.assertEqual(plan["operation"], Operation.NOOP, plan)
        self.assertEqual(set(plan["skippedSources"]), {"poland-pila", "poland-suwalki"})

    def test_components_are_verified_and_changes_are_reported(self):
        self.configs["germany"]["components"] = ["first", "second"]
        one, two = self.receipt("one"), self.receipt("two")
        components = [one | {"componentID": "first"}, two | {"componentID": "second"}]
        bundle = self.receipt("bundle", componentSources=components)
        original = self.verify(bundle)
        old = Manifest.parse(evidence({"germany": original | {
            "publishedWindow": original["coverage"],
        }}), baseline=True)
        updated_components = [components[0], self.receipt("three", componentID="second")]
        updated = self.verify(bundle | {"componentSources": updated_components}, old.sources["germany"])
        self.assertEqual(updated["reason"], "input-checksum-changed")
        self.assertNotEqual(updated["components"]["second"]["sha256"], original["components"]["second"]["sha256"])
        with self.assertRaisesRegex(ValueError, "inventory"):
            self.verify(bundle | {"componentSources": components[:1]})

    def test_offline_optional_skip_and_recovery(self):
        good = self.receipt()
        configs = self.configs | {
            key: {"source": {"classification": "optional"}, "kind": "external", "sqlEnabled": False}
            for key in ("poland-pila", "poland-suwalki")
        }
        baseline = Manifest.parse(evidence({"germany": self.verify(good) | {
            "publishedWindow": self.verify(good)["coverage"],
        }}, skippedSources={key: {"status": "skipped-unavailable", "classification": "optional", "reason": "old"}
                            for key in configs.keys() - self.configs.keys()}), baseline=True)
        skipped = {"status": "skipped-unavailable", "reason": "HTTP 404 with credential-looking text"}
        records = {"germany": good, "poland-pila": skipped, "poland-suwalki": skipped}
        inputs = self.root / "inputs"
        inputs.mkdir()
        (inputs / "gtfs-artifacts.json").write_text(json.dumps({"external": records}))
        args = SimpleNamespace(baseline=self.root, offline_inputs=inputs, valid_from="2026-12-03",
                               valid_through="2026-12-04")
        with patch.object(builder, "configured_inputs", return_value=configs), patch.object(
            builder, "load_baseline", return_value=("baseline", {"germany"}, baseline),
        ), patch.object(builder, "collect_online", side_effect=AssertionError("offline must not use upstream")):
            payload = builder.build_manifest(args, self.root)
            self.assertEqual(set(payload["skippedSources"]), {"poland-pila", "poland-suwalki"})
            self.assertNotIn("credential", json.dumps(payload))
            with patch.object(builder, "collect_local", return_value=records | {"poland-pila": good}), patch.object(
                builder, "load_external_cities", return_value=[],
            ):
                recovered = builder.build_manifest(args, self.root)
            self.assertEqual(recovered["sources"]["poland-pila"]["reason"], "optional-source-recovered")
            with patch.object(builder, "collect_local", return_value={"germany": good}):
                with self.assertRaisesRegex(ValueError, "inventory mismatch"):
                    builder.build_manifest(args, self.root)

    def test_supplemental_catalog_fingerprint_changes_with_content(self):
        configs = builder.configured_inputs(builder.REPO)
        settings = configs["kyiv"]["source"]["supplementalStopCatalog"]
        path = self.root / "catalog.json"
        row = {settings["idField"]: "10", settings["nameField"]: "Stop", settings["latitudeField"]: 50.45,
               settings["longitudeField"]: 30.52, settings.get("typeField", "type"): settings["allowedTypes"][0]}
        path.write_text(json.dumps([row]))
        catalog = self.artifact_source_id("kyiv-supplemental-stop-catalog")
        old, _, _ = builder.verify_catalog(catalog, path, configs)
        path.write_text(json.dumps([row | {settings["nameField"]: "New name"}]))
        new, _, _ = builder.verify_catalog(catalog, path, configs)
        self.assertNotEqual(old, new)

    def test_offline_cli_verifies_full_configured_inventory_without_building(self):
        inputs = self.root / "inputs"
        inputs.mkdir()
        workspace = self.root / "work"
        workspace.mkdir()
        inventory = builder.configured_inputs(builder.REPO)
        systems = self.artifact_source_id("kyiv-systems")
        catalog = self.artifact_source_id("kyiv-supplemental-stop-catalog")
        records = {}
        for key, config in inventory.items():
            if key in {systems, catalog}:
                continue
            if key in {"poland-pila", "poland-suwalki"}:
                records[key] = {"status": "skipped-unavailable", "reason": "HTTP 404"}
                continue
            options = config.get("source")
            route_types = (options or {}).get("routeTypes")
            adapter = builder.adapter_for_source(key, config)
            if adapter is not None and adapter.adapter_id in {
                "netherlands-stop-packages", "swiss-departure-index", "vbb-network-index",
            }:
                cities, _ = builder.artifact_validation_cities(adapter.adapter_id, builder.REPO)
            else:
                cities = builder.load_external_cities(options, builder.REPO) if options and options.get("cities") else []
            positions = [(city["latitude"], city["longitude"]) for city in cities] or [(48.2, 16.3)]
            agency = config.get("agencyID") or "default"
            path = inputs / f"{key}.zip"
            with zipfile.ZipFile(path, "w") as archive:
                archive.writestr("agency.txt", f"agency_id,agency_name\n{agency},Fixture\n")
                route_type = (route_types or ["3"])[0]
                archive.writestr("routes.txt", f"route_id,route_type,agency_id\nr,{route_type},{agency}\n")
                archive.writestr("stops.txt", "stop_id,stop_code,stop_name,stop_lat,stop_lon\n" + "".join(
                    f"s{i},code-{i},Stop {i},{lat},{lon}\n" for i, (lat, lon) in enumerate(positions)
                ))
                archive.writestr("trips.txt", "route_id,service_id,trip_id\nr,svc,t\n")
                archive.writestr("stop_times.txt", "trip_id,stop_id,stop_sequence,departure_time\n" + "".join(
                    f"t,s{i},{i + 1},08:00:00\n" for i in range(len(positions))
                ))
                archive.writestr("calendar.txt",
                                 "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n"
                                 "svc,1,1,1,1,1,1,1,20261201,20261231\n")
            checksum, size = artifact_provenance(path)
            record = {"path": path.name, "sha256": checksum, "size": size}
            record["componentSources"] = [
                record.copy() | {"componentID": component} for component in config.get("components", [])
            ]
            records[key] = record

        settings = inventory["kyiv"]["source"]["supplementalStopCatalog"]
        (inputs / "kyiv-supplemental-stop-catalog.json").write_text(json.dumps([{
            settings["idField"]: "10", settings["nameField"]: "Stop", settings["latitudeField"]: 50.45,
            settings["longitudeField"]: 30.52, settings.get("typeField", "type"): settings["allowedTypes"][0],
        }]))
        station = {"id": "st", "name": "Fixture", "latitude": 50.45, "longitude": 30.52}
        schedule = {"topology": [], "interchanges": [], "stopTimes": [{"stationID": "st", "trainID": "t"}]}
        metro = schedule | {"stations": [station], "periods": [], "calendar": []}
        (inputs / "kyiv-systems.json").write_text(json.dumps({
            "schemaVersion": 1, "cityID": "kyiv", "source": {"contentDigest": sha("systems"), "contentSize": 10},
            "systems": {"metro": metro, "funicular": metro, "cityExpress": schedule | {"platforms": [station]}},
        }))
        records[systems] = {"artifactSha256": artifact_provenance(inputs / "kyiv-systems.json")[0]}
        (inputs / "gtfs-artifacts.json").write_text(json.dumps({"external": records}))
        baseline = self.root / "baseline"
        baseline.mkdir()
        prior = evidence({"germany": self.verify(self.receipt()) | {
            "publishedWindow": {"validFrom": "2026-12-03", "validThrough": "2026-12-04"},
        }})
        (baseline / "release-metadata.json").write_text(json.dumps({
            "releaseID": baseline.name, "incrementalBuild": prior,
            "sourceArtifacts": {"germany": {"sha256": prior["sources"]["germany"]["sha256"]}},
        }))
        output = self.root / "result.json"
        command = [
            sys.executable, "-B", "-m", "scripts.verified_upstream_manifest",
            "--offline-inputs", str(inputs), "--baseline", str(baseline), "--workspace-parent", str(workspace),
            "--valid-from", "2026-12-03", "--valid-through", "2026-12-04", "--output", str(output),
        ]
        lock_root = self.root / "operation-locks"
        lock_paths = os.pathsep.join(str(lock_root / f"lock-{index}") for index in range(3))
        environment = os.environ | {"HALTEWECKER_INCREMENTAL_LOCK_PATHS": lock_paths}
        run = subprocess.run(command, cwd=builder.REPO, env=environment,
                             capture_output=True, text=True, timeout=30)
        self.assertEqual(run.returncode, 0, (run.stdout, run.stderr))
        manifest = Manifest.parse(json.loads(output.read_text()), baseline=False)
        self.assertEqual(manifest.sources.keys() | manifest.skipped_sources.keys(), inventory.keys())
        self.assertEqual(len(manifest.sources), 113)
        payload = json.loads(output.read_text())
        self.assertEqual(payload["semanticFingerprintSchemaVersion"], 1)
        self.assertEqual(payload["requiredCalendarWindow"], {
            "validFrom": "2026-12-03", "validThrough": "2026-12-04",
        })
        for source_id, record in payload["sources"].items():
            with self.subTest(source_id=source_id):
                self.assertEqual(record["semanticFingerprints"]["schemaVersion"], 1)
                self.assertIn(record["semanticFingerprints"]["status"], {"verified", "unverified"})
                self.assertIn(record["semanticChange"]["classification"], {
                    "ZIP_REPACK_ONLY", "SEMANTICALLY_UNCHANGED", "METADATA_ONLY",
                    "CALENDAR_ONLY", "SCHEDULE_CHANGED", "STRUCTURE_CHANGED",
                    "SOURCE_ADDED_OR_REMOVED", "UNVERIFIED",
                })
        for source_id, record in payload["skippedSources"].items():
            with self.subTest(skipped_source_id=source_id):
                self.assertEqual(record["semanticFingerprints"]["status"], "unverified")
                self.assertEqual(record["semanticChange"]["classification"], "UNVERIFIED")
        self.assertEqual(list(workspace.iterdir()), [])
        self.assertFalse(any(self.root.rglob("*.sqlite")))
        (inputs / "kyiv-systems.json").write_text((inputs / "kyiv-systems.json").read_text() + "\n")
        second_output = self.root / "must-not-exist.json"
        failed = subprocess.run([*command[:-1], str(second_output)], cwd=builder.REPO, env=environment,
                                capture_output=True, text=True, timeout=30)
        self.assertNotEqual(failed.returncode, 0)
        self.assertIn("kyiv-systems", failed.stderr)
        self.assertFalse(second_output.exists())
        self.assertEqual(list(workspace.iterdir()), [])

    def test_sigkill_orphan_cleanup_preserves_active_and_unknown_workspaces(self):
        parent = self.root / "workspace-parent"
        parent.mkdir()

        def create_owned_workspace(name):
            path = parent / name
            path.mkdir(mode=0o700)
            lock_fd = builder.acquire_workspace_lock(path)
            (path / "spill.bin").write_bytes(b"temporary spill")
            return path, lock_fd

        stale, stale_lock = create_owned_workspace("verified-upstream-stale")
        os.close(stale_lock)
        active, active_lock = create_owned_workspace("verified-upstream-active")
        unknown = parent / "verified-upstream-unknown"
        unknown.mkdir()
        (unknown / "user-file.bin").write_bytes(b"keep")

        process = subprocess.Popen(
            [sys.executable, "-c", "import time; time.sleep(60)"],
            pass_fds=(active_lock,),
        )
        os.close(active_lock)
        try:
            removed = builder.cleanup_orphaned_workspaces(parent)
            self.assertEqual(removed, (stale.name,))
            self.assertFalse(stale.exists())
            self.assertTrue(active.is_dir())
            self.assertTrue(unknown.is_dir())
        finally:
            process.kill()
            process.wait(timeout=5)

        self.assertEqual(builder.cleanup_orphaned_workspaces(parent), (active.name,))
        self.assertFalse(active.exists())
        self.assertTrue((unknown / "user-file.bin").is_file())

    def test_disk_guard_passes_workspace_lock_to_worker_process(self):
        workspace = self.root / "verified-upstream-lock-test"
        workspace.mkdir(mode=0o700)
        lock_fd = builder.acquire_workspace_lock(workspace)
        try:
            command = [
                sys.executable,
                "-c",
                "import os,sys; os.fstat(int(sys.argv[1]))",
                str(lock_fd),
            ]
            status = builder.run_guarded(command, workspace, pass_fds=(lock_fd,))
            self.assertEqual(status, 0)
        finally:
            os.close(lock_fd)

    def test_worker_stops_after_supervisor_sigkill_and_workspace_is_reaped(self):
        parent = self.root / "supervisor-workspaces"
        parent.mkdir()
        supervisor_code = r'''import os, subprocess, sys, time
from pathlib import Path
from scripts.verified_upstream_manifest import acquire_workspace_lock
parent = Path(sys.argv[1])
workspace = parent / "verified-upstream-supervised"
workspace.mkdir(mode=0o700)
lock_fd = acquire_workspace_lock(workspace)
child_code = r"""import sys, time
from pathlib import Path
from scripts.disk_budget import supervised_worker
supervisor_pid = int(sys.argv[1])
workspace = Path(sys.argv[2])
with supervised_worker(supervisor_pid):
    (workspace / "worker-started").write_text("ready")
    while True: time.sleep(1)
"""
child = subprocess.Popen([sys.executable, "-c", child_code, str(os.getpid()), str(workspace)],
                         pass_fds=(lock_fd,))
os.close(lock_fd)
(parent / "child.pid").write_text(str(child.pid))
(parent / "supervisor-ready").write_text("ready")
while True: time.sleep(1)
'''
        env = os.environ.copy()
        env["PYTHONPATH"] = str(builder.REPO)
        env["PYTHONDONTWRITEBYTECODE"] = "1"
        supervisor = subprocess.Popen([sys.executable, "-c", supervisor_code, str(parent)],
                                      cwd=builder.REPO, env=env)
        workspace = parent / "verified-upstream-supervised"
        child_pid_path = parent / "child.pid"
        try:
            deadline = time.monotonic() + 10
            while time.monotonic() < deadline and not child_pid_path.is_file():
                if supervisor.poll() is not None:
                    self.fail("supervisor exited before launching its worker")
                time.sleep(0.05)
            self.assertTrue(child_pid_path.is_file())
            deadline = time.monotonic() + 10
            while time.monotonic() < deadline and not (workspace / "worker-started").is_file():
                time.sleep(0.05)
            self.assertTrue((workspace / "worker-started").is_file())
            supervisor.kill()
            supervisor.wait(timeout=5)

            deadline = time.monotonic() + 10
            removed = ()
            while time.monotonic() < deadline and not removed:
                removed = builder.cleanup_orphaned_workspaces(parent)
                if not removed:
                    time.sleep(0.05)
            self.assertEqual(removed, (workspace.name,))
            self.assertFalse(workspace.exists())
        finally:
            if supervisor.poll() is None:
                supervisor.kill()
                supervisor.wait(timeout=5)
            if workspace.exists():
                try:
                    child_pid = int(child_pid_path.read_text())
                    os.kill(child_pid, 9)
                except (OSError, ValueError):
                    pass
                builder.cleanup_orphaned_workspaces(parent)
