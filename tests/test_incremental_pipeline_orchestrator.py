import json
import os
import sqlite3
import sys
import tempfile
import unittest
from contextlib import ExitStack, closing
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPOSITORY_ROOT))

from scripts import incremental_pipeline_orchestrator as orchestrator  # noqa: E402
from scripts import native_reader_coordination as reader_coordination  # noqa: E402
from scripts.incremental_build_planner import Operation  # noqa: E402
from scripts.incremental_workspace import workspace  # noqa: E402


class IncrementalPipelineOrchestratorTests(unittest.TestCase):
    def test_orchestrator_defaults_to_the_shared_anchored_window(self):
        args = orchestrator.parse_args([
            "--repository", "/repository",
            "--data-root", "/data",
            "--release-id", "candidate",
            "--baseline", "/data/current-release",
            "--workspace-parent", "/data",
            "--seed-cache", "/data/cache",
            "--seed-kyiv-cache", "/data/kyiv-cache",
            "--mvo-env", "/data/austria/.env",
            "--provider-ids", "ttc-surface",
            "--runtime-provider-ids", "",
            "--normalized-cache-root", "/data/normalized",
            "--static-artifact-root", "/data/static",
            "--result", "/data/result.json",
        ])

        self.assertEqual(args.window_days, orchestrator.DEFAULT_WINDOW_DAYS)

    def test_external_stop_package_fingerprint_ignores_schedule_only_changes(self):
        import zipfile

        stops = "stop_id,stop_name,stop_lat,stop_lon\nA,Alpha,48.1,16.1\nB,Beta,48.2,16.2\n"
        stop_times = (
            "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"
            "T1,08:00:00,08:00:00,A,1\nT1,08:10:00,08:10:00,B,2\n"
        )

        def write_feed(path, *, feed_stops=stops, routes=None, trips=None, feed_times=stop_times):
            with zipfile.ZipFile(path, "w") as archive:
                archive.writestr("stops.txt", feed_stops)
                archive.writestr("stop_times.txt", feed_times)
                if routes is not None:
                    archive.writestr("routes.txt", routes)
                if trips is not None:
                    archive.writestr("trips.txt", trips)

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            baseline_path = root / "baseline.zip"
            schedule_path = root / "schedule.zip"
            stop_changed_path = root / "stop-change.zip"
            served_changed_path = root / "served-change.zip"
            write_feed(baseline_path)
            write_feed(
                schedule_path,
                routes="route_id,route_type\nR2,3\n",
                trips="route_id,service_id,trip_id,trip_headsign\nR2,S2,T2,Later\n",
                feed_times=stop_times.replace("08:00:00", "09:00:00"),
            )
            write_feed(stop_changed_path, feed_stops=stops.replace("Alpha", "Alpha Central"))
            write_feed(served_changed_path, feed_times=stop_times.replace(",B,2", ",C,2"))

            def fingerprint(path):
                with zipfile.ZipFile(path) as archive:
                    return orchestrator.external_stop_package_dependency_fingerprint(archive)

            original = fingerprint(baseline_path)
            self.assertEqual(fingerprint(schedule_path), original)
            self.assertNotEqual(fingerprint(stop_changed_path), original)
            self.assertNotEqual(fingerprint(served_changed_path), original)

    def test_failure_diagnostic_includes_detail_without_urls_or_credentials(self):
        detail = orchestrator.safe_exception_detail(ValueError(
            "invalid response https://example.test/feed?token=hidden X-API-Key: secret-value"
        ))

        self.assertIn("invalid response <url>", detail)
        self.assertIn("X-API-Key=<redacted>", detail)
        self.assertNotIn("hidden", detail)
        self.assertNotIn("secret-value", detail)

    def test_error_diagnostics_keep_sanitized_cause_and_source_location(self):
        try:
            try:
                raise KeyError("provider_field")
            except KeyError as cause:
                raise RuntimeError("collector failed https://example.test/feed?token=hidden") from cause
        except RuntimeError as error:
            diagnostics = orchestrator.safe_exception_diagnostics(error)

        self.assertEqual([item["type"] for item in diagnostics], ["RuntimeError", "KeyError"])
        self.assertIn("collector failed <url>", diagnostics[0]["detail"])
        self.assertEqual(diagnostics[1]["detail"], "'provider_field'")
        self.assertNotIn("hidden", json.dumps(diagnostics))
        self.assertTrue(all(item["frames"] for item in diagnostics))

    def test_attached_input_paths_are_relative_to_owned_workspace(self):
        from scripts.incremental_unified_sqlite import verified_input

        root = self.workspace_parent / "input-paths"
        (root / "cache/provider").mkdir(parents=True)
        archive = root / "cache/provider/archive.zip"
        archive.write_bytes(b"verified archive fixture")
        import hashlib

        digest = hashlib.sha256(archive.read_bytes()).hexdigest()
        payload = {
            "sources": {
                "provider": {
                    "path": "unused.zip",
                    "sha256": digest,
                    "size": archive.stat().st_size,
                },
            },
        }
        records = {"provider": {"path": str(archive)}}

        orchestrator.attach_input_paths(payload, records, root)

        self.assertEqual(payload["sources"]["provider"]["path"], "cache/provider/archive.zip")
        self.assertEqual(verified_input(root, payload["sources"]["provider"]), archive)

    def test_input_path_outside_workspace_is_rejected(self):
        root = self.workspace_parent / "input-paths"
        root.mkdir()
        outside = self.root / "outside.zip"
        outside.write_bytes(b"verified archive fixture")
        payload = {"sources": {"provider": {}}}

        with self.assertRaisesRegex(ValueError, "outside its owned workspace"):
            orchestrator.attach_input_paths(payload, {"provider": {"path": str(outside)}}, root)

    def test_diagnostics_can_refresh_native_budget_before_writer(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            path = orchestrator.persist_plan_diagnostics(directory, "candidate", {"schemaVersion": 1})
            orchestrator.persist_plan_diagnostics(directory, "candidate", {
                "schemaVersion": 1, "nativeDiskBudget": {"status": "PASS"},
            }, update=True)
            self.assertEqual(json.loads(path.read_text())["nativeDiskBudget"]["status"], "PASS")

    def test_native_input_failure_preserves_atomic_peers(self):
        payload = {"sources": {
            "one": {"mergeGroupMembers": ["one", "two"]},
            "two": {"mergeGroupMembers": ["one", "two"], "artifactGroup": "shared"},
            "three": {"artifactGroup": "shared"},
            "independent": {},
        }, "skippedSources": {}}
        orchestrator.preserve_failed_native_inputs(payload, {"one": "bad archive"}, {"one", "two", "three"})
        self.assertEqual(set(payload["sources"]), {"independent"})
        self.assertEqual(set(payload["skippedSources"]), {"one", "two", "three"})
        self.assertTrue(all(entry["classification"] == "preserved" for entry in payload["skippedSources"].values()))

    def test_writer_preflight_runs_before_artifact_generation(self):
        from scripts.incremental_artifacts import BuildBlocked

        plan = self.plan(Operation.SCOPED_UPDATE)
        plan["artifactOperation"] = "ARTIFACT_REBUILD"
        plan["artifactSources"] = {"netherlands": {"operation": "ARTIFACT_REBUILD"}}
        with mock.patch.object(
            orchestrator,
            "inspect_sqlite_plan",
            side_effect=BuildBlocked("invalid artifact path"),
        ), mock.patch.object(
            orchestrator, "prepare_sqlite_memberships",
            side_effect=AssertionError("membership generation ran before native preflight"),
        ), mock.patch(
            "scripts.incremental_artifact_rebuild.prepare_artifact_rebuilds",
            side_effect=AssertionError("artifact generation ran before native preflight"),
        ):
            report = self.run_with_plan(plan)

        self.assertEqual(report["status"], "FULL_FALLBACK")
        self.assertIn("invalid artifact path", report["reason"])
        self.assertEqual(report["errorDiagnostics"][0]["type"], "BuildBlocked")

    def test_plan_only_persists_blockers_and_skip_reasons_before_workspace_cleanup(self):
        plan = self.plan(Operation.SCOPED_UPDATE)
        plan["artifactBlockers"] = ["group:artifact-group-member-capability-unproven:provider"]
        plan["skippedSources"] = {
            "previous": {"operation": "SKIPPED_UNAVAILABLE", "reason": "optional-calendar-partial"},
            "absent": {"operation": "SKIPPED_UNAVAILABLE", "reason": "HTTP 401"},
        }
        args = self.args()
        args.plan_only = True
        args.diagnostics_directory = self.data_root / "pipeline-diagnostics" / "incremental-plans"
        with mock.patch.object(self, "args", return_value=args):
            report = self.run_with_plan(plan, extra_patches=(
                mock.patch.object(orchestrator, "inspect_sqlite_plan", side_effect=AssertionError("writer planning ran")),
                mock.patch.object(orchestrator, "execute_native_candidate", side_effect=AssertionError("writer ran")),
            ))
        self.assertEqual(report["status"], "PLAN_ONLY")
        report["errorDiagnostics"] = [{"type": "KeyError", "detail": "provider_field", "frames": []}]
        saved = json.loads((args.diagnostics_directory / f"{args.release_id}.plan.json").read_text())
        self.assertEqual(saved["artifactBlockers"], plan["artifactBlockers"])
        self.assertEqual(saved["skippedSources"]["previous"]["reason"], "optional-calendar-partial")
        self.assertEqual(saved["skippedSources"]["absent"]["reason"], "HTTP 401")
        self.assertEqual(saved["providerOperationCounts"]["SKIPPED_UNAVAILABLE"], 2)
        self.assertEqual(list(self.workspace_parent.iterdir()), [])
        orchestrator.persist_final_outcome(args, report)
        saved = json.loads((args.diagnostics_directory / f"{args.release_id}.plan.json").read_text())
        self.assertEqual(saved["outcome"]["status"], "PLAN_ONLY")
        self.assertEqual(saved["outcome"]["errorDiagnostics"][0]["detail"], "provider_field")
        self.assertEqual(saved["artifactBlockers"], plan["artifactBlockers"])

    def test_deferred_group_inputs_are_not_published_as_new_freshness(self):
        payload = {"sources": {"kyiv": {"sha256": "a" * 64}, "independent": {"sha256": "b" * 64}}}
        artifacts = {"external": {"kyiv": {"sha256": "a" * 64}, "independent": {"sha256": "b" * 64}}}
        report = orchestrator.source_freshness_payload(payload, artifacts, deferred_sources=frozenset({"kyiv"}))
        self.assertNotIn("kyiv", report["verifiedSources"])
        self.assertNotIn("kyiv", report["external"])
        self.assertEqual(report["skippedSources"]["kyiv"]["classification"], "preserved")
        self.assertIn("independent", report["verifiedSources"])

    def test_skipped_provider_keeps_previous_sealed_receipt_and_freshness(self):
        old = {"sha256": "a" * 64, "path": "/old/archive.zip"}
        new = {"sha256": "b" * 64, "path": "/new/archive.zip"}
        skipped = {"provider": {"status": "skipped-unavailable", "classification": "preserved", "reason": "partial"}}
        report = orchestrator.source_freshness_payload(
            {"skippedSources": skipped}, {"external": {"provider": new}},
            published_artifact_manifest={"external": {"provider": old}, "verifiedSources": {"provider": old}},
        )
        self.assertEqual(report["external"]["provider"], {"sha256": old["sha256"]})
        self.assertEqual(report["verifiedSources"]["provider"], {"sha256": old["sha256"]})
        self.assertEqual(report["skippedSources"], skipped)

    def test_registered_artifact_rebuilds_do_not_block_native_scoped_execution(self):
        plan = self.plan(Operation.SCOPED_UPDATE)
        plan["artifactOperation"] = "ARTIFACT_REBUILD"
        plan["artifactSources"] = {
            "netherlands": {"operation": "ARTIFACT_REBUILD"},
            "rnv": {"operation": "ARTIFACT_REBUILD"},
            "swiss": {"operation": "ARTIFACT_REBUILD"},
            "vbb": {"operation": "ARTIFACT_REBUILD"},
            "kyiv-systems": {"operation": "ARTIFACT_REBUILD"},
            "poland-unavailable": {"operation": "SKIPPED_UNAVAILABLE"},
        }

        self.assertTrue(orchestrator.artifact_rebuilds_supported(plan))
        self.assertEqual(
            set(orchestrator.artifact_rebuild_sources(plan)),
            {"netherlands", "rnv", "swiss", "vbb", "kyiv-systems"},
        )
        self.assertEqual(orchestrator.eligible_for_scoped_update(plan),
                         (True, "scoped-update-capabilities-proven"))

        plan["artifactSources"]["unsupported"] = {"operation": "ARTIFACT_REBUILD"}
        self.assertFalse(orchestrator.artifact_rebuilds_supported(plan))

    def test_calendar_and_scoped_eligibility_accept_operation_enum_values(self):
        calendar_plan = self.plan(Operation.CALENDAR_ONLY)
        calendar_plan["sources"] = {
            "germany": {"effectiveWork": Operation.CALENDAR_ONLY},
            "unchanged": {"effectiveWork": Operation.REUSE},
        }
        self.assertEqual(
            orchestrator.eligible_for_calendar_only(calendar_plan),
            (True, "calendar-only-capabilities-proven"),
        )

        scoped_plan = self.plan(Operation.SCOPED_UPDATE)
        scoped_plan["sources"] = {
            "germany": {"effectiveWork": Operation.SCOPED_UPDATE},
            "unchanged": {"effectiveWork": Operation.REUSE},
            "calendar": {"effectiveWork": Operation.CALENDAR_ONLY},
        }
        self.assertEqual(
            orchestrator.eligible_for_scoped_update(scoped_plan),
            (True, "scoped-update-capabilities-proven"),
        )

    def test_artifact_only_plan_uses_active_journal_without_sqlite_copy(self):
        plan = self.plan(Operation.NOOP, artifact_only=True)
        plan["artifactOperation"] = "ARTIFACT_REBUILD"
        plan["artifactSources"] = {"kyiv-systems": {"operation": "ARTIFACT_REBUILD"}}

        def prepare(_repository, _release, work_root, _payload, _plan):
            from scripts.native_incremental_transaction import ArtifactReplacement

            staged = work_root / "prepared-kyiv.json"
            staged.write_text("{}\n", encoding="utf-8")
            source = {
                "sha256": "a" * 64,
                "size": 2,
                "status": "verified",
                "artifactAdapter": "kyiv-systems",
                "artifactDependencies": "b" * 64,
            }
            return [ArtifactReplacement(staged, "stop-data/transit/kyiv-systems.json")], {
                "kyiv-systems": {
                    "adapter": "kyiv-systems",
                    "inputSHA256": "a" * 64,
                    "dependencySHA256": "b" * 64,
                    "outputPaths": ["stop-data/transit/kyiv-systems.json"],
                    "sourceRecord": source,
                },
            }

        with mock.patch.dict(os.environ, {"HALTEWECKER_ACTIVATION_DRY_RUN": "0"}), \
             mock.patch("scripts.incremental_artifact_rebuild.prepare_artifact_rebuilds", side_effect=prepare), \
             mock.patch.object(orchestrator, "verify_native_readers"), \
             mock.patch.object(orchestrator, "disk_plan", return_value={"status": "PASS"}), \
             mock.patch("scripts.native_incremental_transaction.apply_active_update",
                        return_value=self.root / "journal") as writer, \
             mock.patch.object(orchestrator, "execute_sqlite_plan",
                               side_effect=AssertionError("SQLite copy ran")), \
             mock.patch.object(orchestrator, "build_incremental_candidate",
                               side_effect=AssertionError("release assembly ran")):
            report = self.run_with_plan(plan)

        self.assertEqual(report["status"], "ACTIVE_UPDATED")
        self.assertFalse(report["disk"]["activeSQLiteCopied"])
        self.assertEqual(writer.call_args.args[3], [])
        self.assertTrue(any(
            item.target_relative_path == "stop-data/transit/kyiv-systems.json"
            for item in writer.call_args.args[4]
        ))

    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix="haltewecker-phase510-test-")
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.repository = self.root / "repository"
        self.repository.mkdir()
        self.data_root = self.root / "data"
        self.data_root.mkdir()
        self.releases = self.data_root / "releases"
        self.active = self.releases / "baseline"
        self.active.mkdir(parents=True)
        self.active = self.active.resolve()
        self.stop_data = self.active / "stop-data"
        self.stop_data.mkdir()
        self.fingerprint = "a" * 64
        self._write_valid_release(self.active, "baseline", "fixture-v1", self.fingerprint)
        self.pointer = self.data_root / "current-release"
        self.pointer.symlink_to(Path("releases") / "baseline")
        self.workspace_parent = self.root / "work"
        self.workspace_parent.mkdir()
        self.baseline_state = {
            "inventory": {"germany"},
            "baseline": object(),
            "releaseID": "baseline",
            "database": self.active / "departures.sqlite",
            "stopData": self.stop_data,
            "stopDataFingerprint": self.fingerprint,
            "releaseManifest": {
                "stopData": {
                    "releaseID": "stop-data-baseline",
                    "snapshotFingerprint": self.fingerprint,
                },
            },
        }

    def args(self):
        return SimpleNamespace(
            repository=self.repository,
            data_root=self.data_root,
            baseline=self.pointer,
            release_id="candidate-1",
            window_days=21,
            provider_ids="germany",
            runtime_provider_ids="germany",
            workspace_parent=self.workspace_parent,
            seed_cache=self.root / "cache",
            seed_kyiv_cache=self.root / "kyiv-cache",
            mvo_env=self.root / "mvo.env",
            external_geometry_contract=None,
            normalized_cache_root=self.root / "normalized",
            static_artifact_root=self.root / "static",
            minimum_free_gib=25,
            incremental_releases_root=self.data_root / "releases" / "incremental",
        )

    @staticmethod
    def _write_valid_release(release, release_id, version, fingerprint):
        from scripts.static_departures_ownership import ensure_ownership_schema, ensure_provider_entity_lookup_index

        release.mkdir(parents=True, exist_ok=True)
        stop_data = release / "stop-data"
        stop_data.mkdir(exist_ok=True)
        database = release / "departures.sqlite"
        with closing(sqlite3.connect(database)) as connection:
            connection.execute("CREATE TABLE metadata(key TEXT PRIMARY KEY, value TEXT NOT NULL) WITHOUT ROWID")
            connection.executemany("INSERT INTO metadata VALUES(?, ?)", (
                ("releaseID", release_id), ("stopDataReleaseID", release_id),
                ("stopDataManifestVersion", version),
            ))
            ensure_ownership_schema(connection)
            connection.execute("CREATE TABLE trips(route_id TEXT, service_id TEXT)")
            connection.execute("CREATE TABLE stop_times(trip_id TEXT, stop_id TEXT, departure_time TEXT)")
            connection.execute("CREATE TABLE raw_stops(stop_id TEXT, canonical_stop_id TEXT)")
            connection.execute("CREATE INDEX trips_by_route ON trips(route_id)")
            connection.execute("CREATE INDEX trips_by_service ON trips(service_id)")
            connection.execute("CREATE INDEX stop_times_by_trip ON stop_times(trip_id)")
            connection.execute("CREATE INDEX stop_times_by_stop_departure ON stop_times(stop_id, departure_time)")
            connection.execute("CREATE INDEX raw_stops_by_canonical ON raw_stops(canonical_stop_id)")
            ensure_provider_entity_lookup_index(connection)
            connection.commit()
        provenance = {"germany": {"sha256": "a" * 64}}
        manifest = {
            "releaseID": release_id, "version": version,
            "stopDataFingerprint": fingerprint, "sourceArtifacts": provenance,
            "inputProvenance": provenance, "skippedSources": {},
        }
        (stop_data / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
        (release / "release-metadata.json").write_text(json.dumps({
            "releaseID": release_id, "stopManifestVersion": version,
            "sourceArtifacts": provenance, "inputProvenance": provenance,
            "skippedSources": {},
        }), encoding="utf-8")
        (release / "gtfs-artifacts.json").write_text(json.dumps({"sources": provenance}), encoding="utf-8")
        (release / "release.json").write_text(json.dumps({
            "releaseID": release_id,
            "stopData": {"releaseID": release_id, "snapshotFingerprint": fingerprint},
        }), encoding="utf-8")

    @staticmethod
    def plan(operation, *, artifact_only=False):
        return {
            "operation": operation,
            "sqliteOperation": operation,
            "artifactOperation": "REUSE",
            "artifactOnly": artifact_only,
            "blockers": [],
            "fullRebuildReasons": [],
            "artifactBlockers": [],
            "geometryBlockers": [],
            "sources": {"germany": {"effectiveWork": operation.value}},
            "skippedSources": {},
        }

    def run_with_plan(self, plan, *, extra_patches=()):
        def collect(_args, work_root):
            inputs = work_root / "inputs"
            inputs.mkdir()
            archive = work_root / "verified.zip"
            archive.write_bytes(b"verified archive fixture")
            (inputs / "gtfs-artifacts.json").write_text(json.dumps({
                "external": {
                    "germany": {
                        "path": str(archive),
                        "sha256": "b" * 64,
                        "sourceRefresh": {
                            "status": "warning",
                            "calendarStatus": "expired",
                            "serviceThrough": "2026-12-10",
                            "reason": "provider refresh returned HTTP 503",
                        },
                    },
                },
            }), encoding="utf-8")
            return {"germany": {"path": str(archive)}}

        payload = {
            "sources": {
                "germany": {
                    "sourceRole": "dated-schedule",
                    "status": "verified",
                    "sha256": "b" * 64,
                    "requiredWindow": {"validFrom": "2026-12-11", "validThrough": "2026-12-25"},
                    "components": {},
                    "provenance": {"mode": "online-verification"},
                },
            },
            "skippedSources": {},
            "requiredCalendarWindow": {"validFrom": "2026-12-11", "validThrough": "2026-12-25"},
        }
        patchers = [
            mock.patch.object(
                orchestrator, "baseline_compatibility",
                return_value=(self.active, self.baseline_state, "compatible"),
            ),
            mock.patch.object(orchestrator, "workspace", workspace),
            mock.patch.object(orchestrator, "collect_online", side_effect=collect),
            mock.patch.object(orchestrator, "build_manifest", return_value=payload),
            mock.patch.object(orchestrator, "plan_candidate", return_value=plan),
        ]
        patchers.extend(extra_patches)
        with ExitStack() as stack:
            for patcher in patchers:
                stack.enter_context(patcher)
            report = orchestrator.run(self.args())
        self.assertEqual(list(self.workspace_parent.iterdir()), [])
        return report

    def test_noop_returns_before_sqlite_staging_or_release_assembly(self):
        report = self.run_with_plan(
            self.plan(Operation.NOOP),
            extra_patches=(
                mock.patch.object(orchestrator, "execute_sqlite_plan", side_effect=AssertionError("staging ran")),
                mock.patch.object(orchestrator, "build_incremental_candidate", side_effect=AssertionError("assembly ran")),
            ),
        )
        self.assertEqual(report["status"], "NOOP")
        self.assertEqual(self.pointer.resolve(), self.active.resolve())

    def test_unified_sqlite_scope_accepts_no_runtime_provider_shards(self):
        args = self.args()
        args.runtime_provider_ids = ""
        with mock.patch.object(self, "args", return_value=args):
            report = self.run_with_plan(
                self.plan(Operation.NOOP),
                extra_patches=(
                    mock.patch.object(
                        orchestrator, "execute_sqlite_plan",
                        side_effect=AssertionError("SQLite staging ran"),
                    ),
                    mock.patch.object(
                        orchestrator, "build_incremental_candidate",
                        side_effect=AssertionError("release assembly ran"),
                    ),
                ),
            )
        self.assertEqual(report["status"], "NOOP")
        self.assertEqual(self.pointer.resolve(), self.active.resolve())

    def test_noop_with_full_rebuild_reason_falls_back_before_staging(self):
        plan = self.plan(Operation.NOOP)
        plan["fullRebuildReasons"] = ["provider-ownership-witness-missing"]
        report = self.run_with_plan(
            plan,
            extra_patches=(
                mock.patch.object(
                    orchestrator,
                    "execute_sqlite_plan",
                    side_effect=AssertionError("staging ran"),
                ),
                mock.patch.object(
                    orchestrator,
                    "build_incremental_candidate",
                    side_effect=AssertionError("assembly ran"),
                ),
            ),
        )
        self.assertEqual(report["status"], "FULL_FALLBACK")
        self.assertEqual(report["reason"], "noop-plan-has-unresolved-blockers")
        self.assertEqual(self.pointer.resolve(), self.active.resolve())

    def test_incompatible_bootstrap_baseline_falls_back_before_online_work(self):
        metadata_path = self.active / "release-metadata.json"
        metadata_path.write_text(json.dumps({"releaseID": "baseline"}), encoding="utf-8")
        with mock.patch.object(
            orchestrator, "collect_online", side_effect=AssertionError("network verification ran"),
        ):
            report = orchestrator.run(self.args())
        self.assertEqual(report["status"], "FULL_FALLBACK")
        self.assertTrue(report["reason"].startswith("bootstrap-baseline-invalid:"))
        self.assertEqual(list(self.workspace_parent.iterdir()), [])
        self.assertEqual(self.pointer.resolve(), self.active.resolve())

    def test_legacy_baseline_recovers_manifest_digest_from_committed_checkpoint(self):
        from scripts.artifact_reuse_evidence import file_record

        (self.active / "release.json").unlink()
        freshness = self.active / "gtfs-artifacts.json"
        freshness.write_text("{}", encoding="utf-8")
        sealed = {name: file_record(self.active / name) for name in (
            "release-metadata.json", "gtfs-artifacts.json",
        )}
        checkpoint = {"completedStage": "commit", "candidateIntegrity": {"files": sealed}}
        with mock.patch("scripts.release_state.read_state", return_value=checkpoint):
            resolved, state, status = orchestrator.baseline_compatibility(
                self.data_root, self.pointer, self.repository,
            )
            self.assertEqual(status, "compatible")
            self.assertEqual(resolved, self.active)
            self.assertEqual(state["artifactDigests"], {"gtfs-artifacts.json": sealed["gtfs-artifacts.json"]})
            freshness.write_text('{"changed":true}', encoding="utf-8")
            resolved, _, status = orchestrator.baseline_compatibility(
                self.data_root, self.pointer, self.repository,
            )
            self.assertIsNone(resolved)
            self.assertEqual(status, "legacy-release-checkpoint-mismatch:gtfs-artifacts.json")

    def test_baseline_compatibility_accepts_a_published_incremental_release(self):
        release_id = "incremental-20261214"
        release = self.releases / "incremental" / release_id
        stop_data_fingerprint = "c" * 64
        self._write_valid_release(release, release_id, "fixture-v1", stop_data_fingerprint)
        metadata_path = release / "release-metadata.json"
        metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
        metadata["incrementalBuild"] = {"sources": {}}
        metadata_path.write_text(json.dumps(metadata), encoding="utf-8")
        self.pointer.unlink()
        self.pointer.symlink_to(Path("releases") / "incremental" / release_id)

        with mock.patch.object(
            orchestrator, "load_baseline",
            return_value=(release_id, {"inventory": True}, SimpleNamespace(
                sources={"germany": {}}, skipped_sources={}, database_schema="d" * 64, artifact_digests={},
            )),
        ), mock.patch.object(orchestrator, "configured_inputs", return_value={"germany": {}}):
            resolved, state, status = orchestrator.baseline_compatibility(
                self.data_root, self.pointer, self.repository,
            )

        self.assertEqual(status, "compatible")
        self.assertEqual(resolved, release.resolve())
        self.assertEqual(state["releaseID"], release_id)
        self.assertEqual(state["stopData"], (release / "stop-data").resolve())

    def test_temporary_processing_paths_are_scoped_and_restored(self):
        original_environment = os.environ.copy()
        original_tempdir = tempfile.tempdir
        with orchestrator.workspace_environment(self.workspace_parent):
            self.assertEqual(Path(tempfile.gettempdir()), self.workspace_parent.resolve())
            self.assertEqual(Path(os.environ["TMPDIR"]), self.workspace_parent.resolve())
            self.assertEqual(Path(os.environ["SQLITE_TMPDIR"]), self.workspace_parent.resolve())
            self.assertEqual(
                Path(os.environ["HALTEWECKER_GTFS_VALIDATION_WORKSPACE"]),
                self.workspace_parent.resolve(),
            )
        self.assertEqual(os.environ, original_environment)
        self.assertEqual(tempfile.tempdir, original_tempdir)

    def test_scoped_update_without_native_evidence_does_not_copy_database(self):
        report = self.run_with_plan(
            self.plan(Operation.SCOPED_UPDATE),
            extra_patches=(
                mock.patch.object(
                    orchestrator, "prepare_sqlite_memberships",
                    return_value={"providers": 0, "cities": 0, "stops": 0},
                ),
                mock.patch.object(orchestrator, "inspect_sqlite_plan", side_effect=ValueError("missing evidence")),
                mock.patch.object(orchestrator, "execute_sqlite_plan", side_effect=AssertionError("SQLite copy ran")),
                mock.patch.object(orchestrator, "build_incremental_candidate", side_effect=AssertionError("assembly ran")),
            ),
        )
        self.assertEqual(report["status"], "FULL_FALLBACK")
        self.assertEqual(
            report["reason"],
            "native-writer-preflight-failed:ValueError:missing evidence",
        )
        self.assertEqual(report["errorDiagnostics"][0]["detail"], "missing evidence")
        self.assertTrue(report["errorDiagnostics"][0]["frames"])
        self.assertEqual(self.pointer.resolve(), self.active.resolve())

    def test_scoped_update_with_unresolved_or_geometry_blockers_fails_closed(self):
        for field, value, reason in (
            ("fullRebuildReasons", ["ownership-missing"], "planner-fullRebuildReasons-present"),
        ):
            with self.subTest(field=field):
                plan = self.plan(Operation.SCOPED_UPDATE)
                plan[field] = value
                report = self.run_with_plan(
                    plan,
                    extra_patches=(
                        mock.patch.object(
                            orchestrator, "execute_sqlite_plan",
                            side_effect=AssertionError("blocked plan must not stage"),
                        ),
                    ),
                )
                self.assertEqual(report["status"], "FULL_FALLBACK")
                self.assertEqual(report["reason"], reason)

    def test_calendar_without_native_evidence_does_not_copy_database(self):
        report = self.run_with_plan(
            self.plan(Operation.CALENDAR_ONLY),
            extra_patches=(
                mock.patch.object(orchestrator, "inspect_sqlite_plan", side_effect=ValueError("missing evidence")),
                mock.patch.object(orchestrator, "execute_sqlite_plan", side_effect=AssertionError("SQLite copy ran")),
                mock.patch.object(orchestrator, "build_incremental_candidate", side_effect=AssertionError("assembly ran")),
            ),
        )
        self.assertEqual(report["status"], "FULL_FALLBACK")
        self.assertEqual(
            report["reason"],
            "native-writer-preflight-failed:ValueError:missing evidence",
        )
        self.assertEqual(report["errorDiagnostics"][0]["detail"], "missing evidence")
        self.assertEqual(self.pointer.resolve(), self.active.resolve())

    def test_scoped_update_uses_native_writer_and_sealed_freshness(self):
        self.baseline_state["releaseManifest"]["sourceFreshness"] = {"path": "gtfs-artifacts.json"}
        verified_archive = lambda sha: SimpleNamespace(sha256=sha, status="verified")
        previous = SimpleNamespace(
            archive=verified_archive("a" * 64), components={}, dependencies={
                "namespace": "n" * 64, "ownership": "o" * 64,
            }, archives=lambda: {"archive": verified_archive("a" * 64)},
        )
        current = SimpleNamespace(
            archive=verified_archive("b" * 64), components={}, dependencies={
                "namespace": "n" * 64, "ownership": "o" * 64,
            }, archives=lambda: {"archive": verified_archive("b" * 64)},
            window=None, semantic_fingerprints={"status": "unverified"},
        )
        inspected = {
            "work": {"germany": Operation.SCOPED_UPDATE},
            "baseline": SimpleNamespace(sources={"germany": previous}),
            "candidate": SimpleNamespace(sources={"germany": current}),
            "payload": {"sources": {"germany": {"validation": "passed", "calendarEvidence": {
                "rawSHA256": "b" * 64, "complete": True,
            }}}},
            "database": self.active / "departures.sqlite", "releaseID": "baseline",
            "baselineIdentity": [1, 2, 3, 4, 5], "manifestRecord": {"sha256": "a" * 64, "size": 1},
            "adapters": {"germany": object()}, "calendarAdapters": {},
            "windows": {"germany": {"validFrom": "2026-12-11", "validThrough": "2026-12-25"}},
            "calendarEvidence": {},
        }
        with mock.patch.dict(os.environ, {"HALTEWECKER_ACTIVATION_DRY_RUN": "0"}), \
             mock.patch.object(orchestrator, "inspect_sqlite_plan", return_value=inspected), \
             mock.patch.object(
                 orchestrator, "prepare_sqlite_memberships",
                 return_value={"providers": 0, "cities": 0, "stops": 0},
             ) as membership_preparation, \
             mock.patch.object(orchestrator, "_baseline_manifest_payload", return_value={}), \
             mock.patch.object(orchestrator, "verify_native_readers"), \
             mock.patch.object(orchestrator, "disk_plan", return_value={"status": "PASS"}), \
             mock.patch.object(orchestrator, "execute_native_candidate", return_value={
                 "status": "ACTIVE_UPDATED", "journal": "/journal", "metrics": {},
             }) as writer, \
             mock.patch.object(orchestrator, "execute_sqlite_plan", side_effect=AssertionError("SQLite copy ran")):
            report = self.run_with_plan(self.plan(Operation.SCOPED_UPDATE))
        self.assertEqual(report["status"], "ACTIVE_UPDATED")
        self.assertEqual(
            membership_preparation.call_args.kwargs["baseline_database"],
            self.active / "departures.sqlite",
        )
        job = writer.call_args.args[2]
        self.assertEqual(job["resealEvidence"]["scopedSources"]["germany"],
                         {"previousSHA256": "a" * 64, "inputSHA256": "b" * 64})
        self.assertEqual(writer.call_args.args[4][0].target_relative_path, "gtfs-artifacts.json")

    def test_scoped_static_outputs_require_matching_verified_projection(self):
        plan = self.plan(Operation.SCOPED_UPDATE)
        plan["geometryOperation"] = "REBUILD_DETACHED"
        self.assertEqual(orchestrator.eligible_for_scoped_update(plan),
                         (True, "scoped-update-capabilities-proven"))

    def test_calendar_only_uses_native_writer_without_sqlite_copy_or_candidate_assembly(self):
        plan = self.plan(Operation.CALENDAR_ONLY)
        current_source = SimpleNamespace(
            archive=SimpleNamespace(sha256="b" * 64),
            content_matches=lambda previous: True,
            archives=lambda: {"archive": SimpleNamespace(sha256="b" * 64, status="verified")},
        )
        baseline_source = SimpleNamespace(
            archive=SimpleNamespace(sha256="b" * 64),
            archives=lambda: {"archive": SimpleNamespace(sha256="b" * 64, status="verified")},
        )
        inspected = {
            "work": {"germany": Operation.CALENDAR_ONLY},
            "candidate": SimpleNamespace(sources={"germany": current_source}),
            "baseline": SimpleNamespace(sources={"germany": baseline_source}),
            "database": self.active / "departures.sqlite",
            "releaseID": "baseline",
            "baselineIdentity": [1, 2, 3, 4, 5],
            "manifestRecord": {"sha256": "a" * 64, "size": 1},
            "adapters": {},
            "calendarAdapters": {"germany": object()},
            "windows": {"germany": {"validFrom": "2026-12-11", "validThrough": "2026-12-25"}},
            "calendarEvidence": {},
        }
        native_result = {
            "status": "ACTIVE_UPDATED",
            "journal": "/data/.native-incremental-transactions/calendar-test",
            "metrics": {"exclusiveSeconds": 0.1},
        }
        with mock.patch.dict(os.environ, {"HALTEWECKER_ACTIVATION_DRY_RUN": "0"}), mock.patch.object(
            orchestrator, "inspect_sqlite_plan", return_value=inspected,
        ) as inspect, mock.patch.object(
            orchestrator, "_baseline_manifest_payload", return_value={},
        ), mock.patch.object(
            orchestrator, "verify_native_readers",
        ), mock.patch.object(
            orchestrator, "disk_plan", return_value={"status": "PASS"},
        ) as budget, mock.patch.object(
            orchestrator, "execute_native_candidate", return_value=native_result,
        ) as native_writer, mock.patch.object(
            orchestrator, "execute_sqlite_plan", side_effect=AssertionError("SQLite copy path ran"),
        ), mock.patch.object(
            orchestrator, "build_incremental_candidate", side_effect=AssertionError("release assembly ran"),
        ):
            report = self.run_with_plan(plan)
            (self.active / "release.json").unlink()
            legacy_report = self.run_with_plan(plan)
            legacy_job = native_writer.call_args.args[2]

        self.assertEqual(report["status"], "ACTIVE_UPDATED")
        self.assertEqual(legacy_report["status"], "ACTIVE_UPDATED")
        self.assertTrue(legacy_job["resealEvidence"]["legacyCommittedRelease"])
        self.assertEqual(report["activeReleaseID"], "baseline")
        self.assertFalse(report["disk"]["activeSQLiteCopied"])
        self.assertEqual(inspect.call_count, 2)
        self.assertTrue(budget.call_args.kwargs["native_writer"])
        self.assertEqual(native_writer.call_args.kwargs["allow_active"], True)
        self.assertEqual(native_writer.call_args.args[2]["resealEvidence"]["calendarProviders"], ["germany"])


class NativeReaderMountTests(unittest.TestCase):
    def test_unknown_reader_mounted_through_release_symlink_is_blocked(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            release = root / "releases" / "active"
            release.mkdir(parents=True)
            (release / "departures.sqlite").touch()
            (root / ".native-incremental-update.lock").touch()
            alias = root / "current-release"
            alias.symlink_to(release, target_is_directory=True)
            inventory = [{"Name": "/unknown-reader", "Mounts": [
                {"Source": str(alias), "Destination": "/data", "RW": False},
            ]}]
            with mock.patch.object(reader_coordination, "_command", side_effect=["abc", json.dumps(inventory)]):
                with self.assertRaisesRegex(reader_coordination.ReaderCoordinationError, "unverified database mount"):
                    reader_coordination.verify_native_readers(root)


if __name__ == "__main__":
    unittest.main()
