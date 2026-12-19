import hashlib
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch
from zoneinfo import ZoneInfo

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

from release_state import ResumeError
from release_state import detect_activation_state
from release_state import inspect_resume
from release_state import write_state
from release_state import bootstrap_active_release


REPOSITORY_ROOT = Path(__file__).resolve().parents[1]


class ReleaseStateTests(unittest.TestCase):
    release_id = "candidate-1"
    build_fingerprint = "test-fingerprint"

    def setUp(self) -> None:
        self.temporary_directory = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary_directory.name)
        self.releases_root = self.root / "releases"
        self.releases_root.mkdir()
        self.candidate = self.releases_root / self.release_id
        self._write_candidate()
        self.current = self.root / "current"
        self.current_release = self.root / "current-release"
        self.static_departures_release = self.root / "static-departures-release"
        self.departures_current = self.root / "departures-current.sqlite"
        self.previous = self.root / "previous" / "stop-data"

    def tearDown(self) -> None:
        self.temporary_directory.cleanup()

    def _write_candidate(self) -> None:
        stop_data = self.candidate / "stop-data"
        for relative in (
            "stops",
            "routes",
            "departures",
            "trips",
            "transit",
            "radar",
            "swiss-static",
            "provenance",
        ):
            (stop_data / relative).mkdir(parents=True, exist_ok=True)

        artifact_path = self.candidate / "germany.zip"
        artifact_path.write_bytes(b"germany")
        digest = hashlib.sha256(artifact_path.read_bytes()).hexdigest()
        artifact = {
            "path": str(artifact_path),
            "sha256": digest,
            "size": artifact_path.stat().st_size,
        }
        manifest = {
            "version": "test-version",
            "releaseID": self.release_id,
            "cities": [{"id": "test-city", "url": "stops/test-city.json"}],
            "sourceArtifacts": {"germany": {"sha256": digest, "size": artifact["size"]}},
            "inputProvenance": {},
        }
        (stop_data / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
        (stop_data / "stops" / "test-city.json").write_text("{}", encoding="utf-8")
        (stop_data / "transit-radar-cities.json").write_text("{}", encoding="utf-8")
        (stop_data / "swiss-static" / "manifest.json").write_text("{}", encoding="utf-8")
        (stop_data / "provenance" / "input-artifacts.json").write_text("{}", encoding="utf-8")
        (self.candidate / "gtfs-artifacts.json").write_text(
            json.dumps({"sources": {"germany": artifact}, "external": {}}),
            encoding="utf-8",
        )
        custom_sources = {}
        for source_id in ("vbb", "rnv"):
            custom_artifact_path = self.candidate / f"{source_id}.zip"
            custom_artifact_path.write_bytes(source_id.encode("utf-8"))
            custom_digest = hashlib.sha256(custom_artifact_path.read_bytes()).hexdigest()
            custom_sources[source_id] = {
                "sourceID": source_id,
                "path": str(custom_artifact_path),
                "sha256": custom_digest,
                "size": custom_artifact_path.stat().st_size,
            }
        (self.candidate / "custom-gtfs-artifacts.json").write_text(
            json.dumps({"sources": custom_sources}),
            encoding="utf-8",
        )
        (self.candidate / "release-metadata.json").write_text(
            json.dumps(
                {
                    "releaseID": self.release_id,
                    "buildFingerprint": self.build_fingerprint,
                    "stopManifestVersion": "test-version",
                    "sourceArtifacts": manifest["sourceArtifacts"],
                    "inputProvenance": {},
                }
            ),
            encoding="utf-8",
        )
        connection = sqlite3.connect(self.candidate / "departures.sqlite")
        connection.execute(
            "CREATE TABLE metadata (key TEXT PRIMARY KEY, value TEXT NOT NULL)"
        )
        connection.executemany(
            "INSERT INTO metadata VALUES (?, ?)",
            [
                ("releaseID", self.release_id),
                ("stopDataReleaseID", self.release_id),
                ("stopDataManifestVersion", "test-version"),
            ],
        )
        connection.commit()
        connection.close()

    def _link(self, path: Path, target: Path) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.symlink_to(os.path.relpath(target, path.parent))

    def _write_state(self, stage: str) -> None:
        write_state(
            self.candidate,
            release_id=self.release_id,
            completed_stage=stage,
            build_fingerprint=self.build_fingerprint,
        )

    def _write_bootstrap_state(self):
        write_state(
            self.candidate,
            release_id=self.release_id,
            completed_stage="static-departures",
            build_fingerprint=self.build_fingerprint,
            bootstrap_repository=REPOSITORY_ROOT,
        )

    def test_legacy_checkpoint_hash_validates_stop_data_and_detects_mutation(self):
        from unittest.mock import patch
        import release_state as rs
        root = self.candidate / "stop-data"
        (root / "stops-extra").write_bytes(b"old")
        sha, size = rs.stop_data_artifact_provenance(root, legacy_path_order=True)
        self.assertNotEqual(sha, rs.stop_data_artifact_provenance(root)[0])
        entry = {"sha256": sha, "size": size}
        metadata = self.candidate / "release-metadata.json"
        metadata.write_text(json.dumps({"releaseID": self.candidate.name,
            "incrementalBuild": {"artifactDigests": {"stop-data": entry}}}))
        digest, length = rs.artifact_provenance(metadata)
        state = {"completedStage": "commit", "candidateIntegrity": {"files": {
            "stop-data": entry, "release-metadata.json": {"sha256": digest, "size": length}}}}
        with patch.object(rs, "read_state", return_value=state):
            rs.verify_candidate_stop_data(self.candidate)
            (root / "stops-extra").write_bytes(b"new")
            with self.assertRaisesRegex(ResumeError, "integrity evidence mismatch: stop-data"):
                rs.verify_candidate_stop_data(self.candidate)

    def test_canonical_checkpoint_hash_validates_stop_data_and_detects_mutation(self):
        from unittest.mock import patch
        import release_state as rs
        root = self.candidate / "stop-data"
        (root / "stops-extra").write_bytes(b"old")
        sha, size = rs.stop_data_artifact_provenance(root)
        self.assertNotEqual(sha, rs.stop_data_artifact_provenance(root, legacy_path_order=True)[0])
        state = {"completedStage": "commit", "candidateIntegrity": {"files": {
            "stop-data": {"sha256": sha, "size": size}}}}
        with patch.object(rs, "read_state", return_value=state):
            rs.verify_candidate_stop_data(self.candidate)
            (root / "stops-extra").write_bytes(b"new")
            with self.assertRaisesRegex(ResumeError, "integrity evidence mismatch: stop-data"):
                rs.verify_candidate_stop_data(self.candidate)

    def test_bootstrap_refuses_preexisting_metadata_tampering(self):
        self._write_state("candidate-validation")
        path = self.candidate / "release-metadata.json"
        original = path.read_text()
        state = (self.candidate / "release-state.json").read_bytes()
        for change in ({"unrelated": True}, {"releaseID": "different"}, {"incrementalBuild": {}}):
            with self.subTest(change=change):
                path.write_text(json.dumps(json.loads(original) | change))
                with patch("scripts.bootstrap_incremental_baseline.bootstrap") as bootstrap:
                    with self.assertRaisesRegex(ResumeError, "integrity evidence mismatch"):
                        self._write_bootstrap_state()
                    bootstrap.assert_not_called()
                self.assertEqual((self.candidate / "release-state.json").read_bytes(), state)

    def test_import_transition_seals_only_receipts_bound_to_original_austrian_inputs(self):
        path = self.candidate / "austrian-artifacts.json"
        component = {"year": 2027, "sha256": "a" * 64, "size": 42}
        source = {"source": "vor", **component}
        original = {"sources": [source]}
        path.write_text(json.dumps(original, ensure_ascii=False, indent=2))
        self._write_state("candidate-validation")
        receipt = {
            "schemaVersion": 1,
            "inputComponents": [{"componentID": "2027", **component}],
            "preparedArchive": {"sha256": "b" * 64, "size": 24},
        }

        def publish(entry):
            path.write_text(json.dumps({"sources": [entry]}, ensure_ascii=False, indent=2) + "\n")

        publish({**source, "size": 43, "rolloverPreparationEvidence": receipt})
        with self.assertRaisesRegex(ResumeError, "austrian-artifacts"):
            self._write_state("static-departures")
        publish({**source, "rolloverPreparationEvidence": {**receipt, "inputComponents": []}})
        with self.assertRaisesRegex(ResumeError, "austrian-artifacts"):
            self._write_state("static-departures")
        publish({**source, "rolloverPreparationEvidence": receipt})
        self._write_bootstrap_state()
        state = json.loads((self.candidate / "release-state.json").read_text())
        self.assertEqual(
            state["candidateIntegrity"]["files"][path.name]["sha256"],
            hashlib.sha256(path.read_bytes()).hexdigest(),
        )

    def test_bootstrap_rejects_unexpected_changes_during_transition(self):
        from scripts.bootstrap_incremental_baseline import bootstrap

        self._write_state("candidate-validation")
        metadata = self.candidate / "release-metadata.json"
        other = self.candidate / "custom-gtfs-artifacts.json"
        stop_manifest = self.candidate / "stop-data/manifest.json"
        original_metadata = metadata.read_bytes()
        original_other = other.read_bytes()
        original_stop_manifest = stop_manifest.read_bytes()
        original_state = (self.candidate / "release-state.json").read_bytes()

        def run_then_mutate(release, repository, **kwargs):
            evidence = bootstrap(release, repository, **kwargs)
            document = json.loads(metadata.read_text())
            if mutation == "change":
                document["buildFingerprint"] = "modified"
            elif mutation == "delete":
                document.pop("buildFingerprint")
            elif mutation == "addition":
                document["unrelated"] = True
            elif mutation == "baseline":
                document["incrementalBuild"]["ownershipVerified"] = True
            elif mutation == "other-artifact":
                other.write_text("{}")
            else:
                stop_manifest.write_text("{}")
            metadata.write_text(json.dumps(document, sort_keys=True, indent=2) + "\n")
            return evidence

        for mutation in ("change", "delete", "addition", "baseline", "other-artifact", "stop-data"):
            with self.subTest(mutation=mutation):
                metadata.write_bytes(original_metadata)
                other.write_bytes(original_other)
                stop_manifest.write_bytes(original_stop_manifest)
                with patch("scripts.bootstrap_incremental_baseline.bootstrap", side_effect=run_then_mutate):
                    with self.assertRaisesRegex(
                        ResumeError,
                        "bootstrap changed metadata|integrity evidence mismatch|tree changed during bootstrap|bootstrap changed stop-data manifest",
                    ):
                        self._write_bootstrap_state()
                self.assertEqual((self.candidate / "release-state.json").read_bytes(), original_state)

    def test_bootstrap_reuses_verified_stop_data_and_uses_identity_seal_for_database(self):
        import release_state as release_state_module
        from scripts import bootstrap_incremental_baseline
        from scripts.transaction_file_seal import TransactionFileSeal
        from scripts.artifact_provenance import artifact_provenance as original_artifact_provenance
        from scripts.artifact_provenance import stop_data_artifact_provenance as original_stop_provenance

        self._write_state("candidate-validation")
        database_path = self.candidate / "departures.sqlite"
        stop_data_calls = []
        database_artifact_calls = []

        def track_stop_data(path, **kwargs):
            stop_data_calls.append(Path(path))
            return original_stop_provenance(path, **kwargs)

        def track_artifact(path, **kwargs):
            if Path(path).name == "departures.sqlite":
                database_artifact_calls.append(Path(path))
            return original_artifact_provenance(path, **kwargs)

        with patch.object(TransactionFileSeal, "capture",
                          side_effect=AssertionError("Bootstrap must not hash the full SQLite")), \
             patch.object(TransactionFileSeal, "capture_identity",
                          wraps=TransactionFileSeal.capture_identity) as capture_identity, \
             patch.object(release_state_module, "stop_data_artifact_provenance",
                          side_effect=track_stop_data), \
             patch.object(bootstrap_incremental_baseline, "stop_data_artifact_provenance",
                          side_effect=AssertionError("bootstrap must reuse checkpoint digest")), \
             patch.object(bootstrap_incremental_baseline, "artifact_provenance", side_effect=track_artifact), \
             patch.object(bootstrap_incremental_baseline, "bootstrap",
                          wraps=bootstrap_incremental_baseline.bootstrap) as bootstrap_call, \
             patch.dict(os.environ, {
                 "HALTEWECKER_INCREMENTAL_PROVIDER_IDS": "germany",
             }):
            self._write_bootstrap_state()

        self.assertEqual(stop_data_calls, [])
        self.assertEqual(database_artifact_calls, [])
        capture_identity.assert_called_once_with(database_path)
        self.assertEqual(bootstrap_call.call_args.kwargs["provider_ids"], {"germany"})
        self.assertTrue(database_path.is_file())

    def test_bootstrap_evidence_is_retained_through_commit(self):
        self._write_state("candidate-validation")
        self._write_bootstrap_state()
        state_path = self.candidate / "release-state.json"
        evidence = json.loads(state_path.read_text())["candidateIntegrity"]
        for stage in ("handoff-readiness", "commit"):
            self._write_state(stage)
            state = json.loads(state_path.read_text())
            self.assertEqual(state["completedStage"], stage)
            self.assertEqual(state["candidateIntegrity"], evidence)

    def test_checkpoint_reuses_unchanged_stop_data_digest_without_reading_packages_again(self):
        import release_state as release_state_module

        self._write_state("candidate-validation")
        with patch.object(
            release_state_module,
            "_validate_integrity_tree",
            side_effect=AssertionError("unchanged stop packages must not be rescanned"),
        ):
            self._write_state("static-departures")

        state = json.loads((self.candidate / "release-state.json").read_text())
        stop_data_entry = state["candidateIntegrity"]["files"]["stop-data"]
        self.assertRegex(stop_data_entry["treeIdentity"], r"^[0-9a-f]{64}$")

    def test_resume_checks_stop_data_identity_without_rehashing_package_contents(self):
        import release_state as release_state_module

        self._write_state("candidate-validation")
        self._write_state("static-departures")
        state = json.loads((self.candidate / "release-state.json").read_text())
        with patch.object(
            release_state_module,
            "stop_data_artifact_provenance",
            side_effect=AssertionError("sealed stop packages must not be rehashed"),
        ):
            release_state_module._verify_candidate_integrity(
                self.candidate,
                "static-departures",
                state,
            )

    def test_bootstrap_cannot_run_again_or_change_evidence_after_import(self):
        self._write_state("candidate-validation")
        self._write_bootstrap_state()
        with self.assertRaisesRegex(ResumeError, "requires the candidate-validation"):
            self._write_bootstrap_state()
        path = self.candidate / "release-metadata.json"
        metadata = json.loads(path.read_text())
        metadata["incrementalBuild"]["ownershipVerified"] = True
        path.write_text(json.dumps(metadata))
        with self.assertRaisesRegex(ResumeError, "integrity evidence mismatch: release-metadata.json"):
            self._write_state("handoff-readiness")

    def _inspect(self, *, current_fingerprint: str | None = None):
        return inspect_resume(
            releases_root=self.releases_root,
            release_id=self.release_id,
            repository_root=REPOSITORY_ROOT,
            current_fingerprint=current_fingerprint or self.build_fingerprint,
            current=self.current,
            current_release=self.current_release,
            static_departures_release=self.static_departures_release,
            departures_current=self.departures_current,
            previous=self.previous,
        )

    def _resume_test_repository(self, *, unsafe_importer_change: bool = False) -> tuple[Path, str]:
        repository = self.root / "resume-repository"
        repository.mkdir()
        subprocess.run(["git", "init", "-q", "-b", "main", str(repository)], check=True)
        subprocess.run(["git", "-C", str(repository), "config", "user.name", "Test"], check=True)
        subprocess.run(["git", "-C", str(repository), "config", "user.email", "test@example.invalid"], check=True)
        (repository / "config").mkdir()
        (repository / "scripts").mkdir()
        (repository / "tests").mkdir()
        (repository / "config/external-gtfs-sources.json").write_text("[]", encoding="utf-8")
        (repository / "scripts/bootstrap_incremental_baseline.py").write_text("base\n", encoding="utf-8")
        (repository / "scripts/import_static_departures_database.py").write_text("base\n", encoding="utf-8")
        (repository / "tests/test_release_state.py").write_text("base\n", encoding="utf-8")
        subprocess.run(["git", "-C", str(repository), "add", "."], check=True)
        subprocess.run(["git", "-C", str(repository), "commit", "-qm", "base"], check=True)
        original_sha = subprocess.check_output(
            ["git", "-C", str(repository), "rev-parse", "HEAD"], text=True,
        ).strip()
        (repository / "scripts/bootstrap_incremental_baseline.py").write_text("updated\n", encoding="utf-8")
        (repository / "tests/test_release_state.py").write_text("updated\n", encoding="utf-8")
        if unsafe_importer_change:
            (repository / "scripts/import_static_departures_database.py").write_text("changed\n", encoding="utf-8")
        subprocess.run(["git", "-C", str(repository), "add", "."], check=True)
        subprocess.run(["git", "-C", str(repository), "commit", "-qm", "update"], check=True)
        return repository, original_sha

    def _write_resume_preflight(self, repository: Path, original_sha: str, *, valid_through_offset: int = 7) -> None:
        from gtfs_failure_report import _window_dates

        now = datetime.now(timezone.utc).timestamp()
        old_dates = _window_dates(repository, now - 86400)
        today = datetime.now(ZoneInfo("Europe/Berlin")).date()
        valid_through = today + timedelta(days=valid_through_offset)

        metadata_path = self.candidate / "release-metadata.json"
        metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
        metadata["validFrom"] = today.isoformat()
        metadata["validThrough"] = valid_through.isoformat()
        metadata_path.write_text(json.dumps(metadata), encoding="utf-8")

        database = self.candidate / "departures.sqlite"
        connection = sqlite3.connect(database)
        connection.execute("CREATE TABLE active_services (service_id TEXT, service_date TEXT)")
        connection.executemany(
            "INSERT INTO metadata VALUES (?, ?)",
            [("validFrom", today.isoformat()), ("validThrough", valid_through.isoformat())],
        )
        connection.execute(
            "INSERT INTO active_services VALUES (?, ?)",
            ("service-current", today.strftime("%Y%m%d")),
        )
        connection.commit()
        connection.close()
        (self.candidate / "gtfs-early-validation.json").write_text(
            json.dumps({"gitSHA": original_sha, "localBuildDates": old_dates}),
            encoding="utf-8",
        )

    def _write_old_primary_pointers(self, *, incremental: bool = False) -> None:
        old = self.releases_root / ("incremental/old" if incremental else "old")
        (old / "stop-data").mkdir(parents=True)
        (old / "stop-data" / "release-marker").write_text("old", encoding="utf-8")
        (old / "departures.sqlite").write_bytes(b"old")
        self._link(self.current_release, old)
        self._link(self.current, old / "stop-data")
        self._link(self.departures_current, old / "departures.sqlite")

    def test_crash_point_a_missing_state_is_refused(self) -> None:
        with self.assertRaisesRegex(ResumeError, "release state is missing"):
            self._inspect()

    def test_crash_point_b_incomplete_build_is_refused(self) -> None:
        self._write_state("build")
        (self.candidate / "stop-data" / "routes").rmdir()

        with self.assertRaisesRegex(ResumeError, "required stop-data directory"):
            self._inspect()

    def test_crash_point_c_intact_build_resumes_at_candidate_validation(self) -> None:
        self._write_state("build")

        info = self._inspect()

        self.assertEqual(info.status, "candidate-not-activated")
        self.assertEqual(info.completed_stage, "build")
        self.assertEqual(info.next_stage, "candidate-validation")

    def test_explicit_resume_accepts_sealed_candidate_covering_current_date(self) -> None:
        repository, original_sha = self._resume_test_repository()
        self._write_resume_preflight(repository, original_sha)
        self._write_state("static-departures")

        info = inspect_resume(
            releases_root=self.releases_root,
            release_id=self.release_id,
            repository_root=repository,
            current_fingerprint=self.build_fingerprint,
            current=self.current,
            current_release=self.current_release,
            static_departures_release=self.static_departures_release,
            departures_current=self.departures_current,
            previous=self.previous,
            allow_current_calendar_window_resume=True,
        )

        self.assertEqual(info.status, "candidate-not-activated")
        self.assertEqual(info.next_stage, "handoff-readiness")

    def test_explicit_resume_rejects_candidate_without_current_calendar_coverage(self) -> None:
        repository, original_sha = self._resume_test_repository()
        self._write_resume_preflight(repository, original_sha, valid_through_offset=-1)
        self._write_state("static-departures")

        with self.assertRaisesRegex(ResumeError, "GTFS preflight Git SHA mismatch"):
            inspect_resume(
                releases_root=self.releases_root,
                release_id=self.release_id,
                repository_root=repository,
                current_fingerprint=self.build_fingerprint,
                current=self.current,
                current_release=self.current_release,
                static_departures_release=self.static_departures_release,
                departures_current=self.departures_current,
                previous=self.previous,
                allow_current_calendar_window_resume=True,
            )

    def test_explicit_resume_rejects_changes_to_importer_code(self) -> None:
        repository, original_sha = self._resume_test_repository(unsafe_importer_change=True)
        self._write_resume_preflight(repository, original_sha)
        self._write_state("static-departures")

        with self.assertRaisesRegex(ResumeError, "GTFS preflight Git SHA mismatch"):
            inspect_resume(
                releases_root=self.releases_root,
                release_id=self.release_id,
                repository_root=repository,
                current_fingerprint=self.build_fingerprint,
                current=self.current,
                current_release=self.current_release,
                static_departures_release=self.static_departures_release,
                departures_current=self.departures_current,
                previous=self.previous,
                allow_current_calendar_window_resume=True,
            )

    def test_missing_previous_with_valid_current_allows_resume(self) -> None:
        self._write_state("build")
        self._write_old_primary_pointers()

        info = self._inspect()

        self.assertEqual(info.status, "candidate-not-activated")
        self.assertEqual(info.next_stage, "candidate-validation")

    def test_incremental_release_layout_is_valid_for_existing_primary_pointers(self) -> None:
        self._write_state("build")
        self._write_old_primary_pointers(incremental=True)

        info = self._inspect()

        self.assertEqual(info.status, "candidate-not-activated")
        self.assertEqual(info.next_stage, "candidate-validation")

    def test_incremental_release_can_resume_with_legacy_stop_data_pointer_and_no_departures_pointer(self) -> None:
        self._write_state("build")
        old = self.releases_root / "old"
        (old / "stop-data").mkdir(parents=True)
        (old / "stop-data" / "release-marker").write_text("old", encoding="utf-8")
        (old / "departures.sqlite").write_bytes(b"old")
        incremental = self.releases_root / "incremental" / "old"
        incremental.mkdir(parents=True)
        (incremental / "release.json").write_text(
            json.dumps({"releaseID": "old"}), encoding="utf-8"
        )
        (incremental / "stop-data").symlink_to(Path("../../old/stop-data"))
        (incremental / "departures.sqlite").symlink_to(Path("../../old/departures.sqlite"))
        self._link(self.current_release, incremental)
        self._link(self.current, self.current_release / "stop-data")

        info = self._inspect()

        self.assertEqual(info.status, "candidate-not-activated")
        self.assertEqual(info.completed_stage, "build")
        self.assertEqual(info.next_stage, "candidate-validation")

    def test_incremental_candidate_layout_is_recognized_as_fully_active(self) -> None:
        candidate = self.releases_root / "incremental" / self.release_id
        (candidate / "stop-data").mkdir(parents=True)
        (candidate / "departures.sqlite").write_bytes(b"candidate")
        (candidate / "release.json").write_text(
            json.dumps({"releaseID": self.release_id}), encoding="utf-8"
        )
        current = self.releases_root.parent / "current"
        current_release = self.releases_root.parent / "current-release"
        static_release = self.releases_root.parent / "static-departures-release"
        departures_current = self.releases_root.parent / "departures-current.sqlite"
        previous = self.releases_root.parent / "previous" / "stop-data"
        for pointer, target in (
            (current_release, candidate),
            (current, candidate / "stop-data"),
            (static_release, candidate),
            (departures_current, candidate / "departures.sqlite"),
        ):
            self._link(pointer, target)

        state = detect_activation_state(
            releases_root=self.releases_root,
            candidate_release_dir=self.candidate,
            current=current,
            current_release=current_release,
            static_departures_release=static_release,
            departures_current=departures_current,
            previous=previous,
        )

        self.assertEqual(state, "already-active")

    def test_dangling_previous_for_deleted_release_allows_resume(self) -> None:
        self._write_state("build")
        self._write_old_primary_pointers()
        self.previous.parent.mkdir(parents=True, exist_ok=True)
        self.previous.symlink_to(Path("../releases/deleted-release/stop-data"))

        info = self._inspect()

        self.assertEqual(info.status, "candidate-not-activated")
        self.assertEqual(info.next_stage, "candidate-validation")

    def test_dangling_previous_with_existing_release_but_missing_target_fails_closed(
        self,
    ) -> None:
        self._write_state("build")
        self._write_old_primary_pointers()
        malformed_release = self.releases_root / "malformed-release"
        malformed_release.mkdir()
        self.previous.parent.mkdir(parents=True, exist_ok=True)
        self.previous.symlink_to(Path("../releases/malformed-release/stop-data"))

        with self.assertRaisesRegex(ResumeError, "invalid or unsafe canonical pointer"):
            self._inspect()

    def test_malformed_previous_pointer_fails_closed(self) -> None:
        self._write_state("build")
        self._write_old_primary_pointers()
        outside = self.root / "outside"
        outside.mkdir()
        self.previous.parent.mkdir(parents=True, exist_ok=True)
        self.previous.symlink_to(outside / "stop-data")

        with self.assertRaisesRegex(ResumeError, "invalid or unsafe canonical pointer"):
            self._inspect()

    def test_valid_previous_release_remains_usable(self) -> None:
        self._write_state("build")
        self._write_old_primary_pointers()
        self._link(self.previous, self.releases_root / "old" / "stop-data")

        info = self._inspect()

        self.assertEqual(info.status, "candidate-not-activated")
        self.assertEqual(info.next_stage, "candidate-validation")

    def test_invalid_current_pointer_fails_closed_without_previous(self) -> None:
        self._write_state("build")
        self._write_old_primary_pointers()
        self.current_release.unlink()
        self._link(self.current_release, self.releases_root / "missing")

        with self.assertRaisesRegex(ResumeError, "invalid or unsafe canonical pointer"):
            self._inspect()

    def test_crash_point_d_provenance_mismatch_is_refused(self) -> None:
        self._write_state("candidate-validation")
        metadata_path = self.candidate / "release-metadata.json"
        metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
        metadata["buildFingerprint"] = "stale-fingerprint"
        metadata_path.write_text(json.dumps(metadata), encoding="utf-8")

        with self.assertRaisesRegex(ResumeError, "candidate integrity"):
            self._inspect()

    def test_crash_point_e_static_database_mismatch_is_refused(self) -> None:
        self._write_state("static-departures")
        database = sqlite3.connect(self.candidate / "departures.sqlite")
        database.execute(
            "UPDATE metadata SET value = ? WHERE key = ?",
            ("wrong-release", "releaseID"),
        )
        database.commit()
        database.close()

        with self.assertRaisesRegex(ResumeError, "candidate integrity"):
            self._inspect()

    def test_candidate_validation_manifest_mutation_is_refused(self) -> None:
        self._write_state("candidate-validation")
        manifest_path = self.candidate / "stop-data" / "manifest.json"
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        manifest["cities"][0]["name"] = "Changed after validation"
        manifest_path.write_text(json.dumps(manifest), encoding="utf-8")

        with self.assertRaisesRegex(ResumeError, "candidate integrity"):
            self._inspect()

    def test_candidate_package_corruption_is_refused(self) -> None:
        self._write_state("candidate-validation")
        package_path = self.candidate / "stop-data" / "stops" / "test-city.json"
        package_path.write_text('{"corrupted":true}', encoding="utf-8")

        with self.assertRaisesRegex(ResumeError, "candidate integrity"):
            self._inspect()

    def test_runtime_transit_manifest_created_after_snapshot_does_not_invalidate_release(self) -> None:
        self._write_state("static-departures")
        runtime_manifest = self.candidate / "stop-data" / "manifest" / "transit-radar-cities.json"
        runtime_manifest.parent.mkdir(parents=True)
        runtime_manifest.write_text(
            json.dumps({"schemaVersion": 1, "cities": [{"id": "updated-city"}]}),
            encoding="utf-8",
        )

        info = self._inspect()

        self.assertEqual(info.status, "candidate-not-activated")
        self.assertEqual(info.next_stage, "handoff-readiness")

    def test_runtime_transit_manifest_refresh_is_structurally_checked(self) -> None:
        runtime_manifest = self.candidate / "stop-data" / "manifest" / "transit-radar-cities.json"
        runtime_manifest.parent.mkdir(parents=True)
        runtime_manifest.write_text(
            json.dumps({"schemaVersion": 1, "cities": [{"id": "before"}]}),
            encoding="utf-8",
        )
        self._write_state("static-departures")
        runtime_manifest.write_text(
            json.dumps({"schemaVersion": 1, "cities": [{"id": "after"}]}),
            encoding="utf-8",
        )

        info = self._inspect()

        self.assertEqual(info.status, "candidate-not-activated")
        self.assertEqual(info.next_stage, "handoff-readiness")

    def test_invalid_runtime_transit_manifest_fails_integrity_check(self) -> None:
        self._write_state("static-departures")
        runtime_manifest = self.candidate / "stop-data" / "manifest" / "transit-radar-cities.json"
        runtime_manifest.parent.mkdir(parents=True)
        runtime_manifest.write_text("[]", encoding="utf-8")

        with self.assertRaisesRegex(ResumeError, "JSON artifact is not an object"):
            self._inspect()

    def test_candidate_fifo_is_refused_without_reading_it(self) -> None:
        self._write_state("candidate-validation")
        fifo_path = self.candidate / "stop-data" / "routes" / "unsupported.fifo"
        os.mkfifo(fifo_path)

        with self.assertRaisesRegex(ResumeError, r"unsupported filesystem entry.*FIFO"):
            self._inspect()

    def test_candidate_symlink_is_refused(self) -> None:
        self._write_state("candidate-validation")
        symlink_path = self.candidate / "stop-data" / "routes" / "unsupported.json"
        symlink_path.symlink_to(self.candidate / "stop-data" / "stops" / "test-city.json")

        with self.assertRaisesRegex(ResumeError, r"unsupported filesystem entry.*symlink"):
            self._inspect()

    def test_current_fingerprint_mismatch_is_refused(self) -> None:
        self._write_state("candidate-validation")

        with self.assertRaisesRegex(ResumeError, "build fingerprint"):
            self._inspect(current_fingerprint="different-fingerprint")

    def test_crash_point_f_fully_active_release_is_idempotent(self) -> None:
        self._write_state("handoff-readiness")
        self._link(self.current_release, self.candidate)
        self._link(self.current, self.candidate / "stop-data")
        self._link(self.static_departures_release, self.candidate)
        self._link(self.departures_current, self.candidate / "departures.sqlite")

        info = self._inspect()

        self.assertEqual(info.status, "already-active")
        self.assertEqual(info.next_stage, "already-active")

    def test_crash_point_g_partial_activation_is_refused(self) -> None:
        self._write_state("handoff-readiness")
        self._link(self.current_release, self.candidate)

        with self.assertRaisesRegex(ResumeError, "partial activation"):
            self._inspect()

    def test_crash_point_h_inconsistent_old_pointers_are_refused(self) -> None:
        self._write_state("handoff-readiness")
        self._write_old_primary_pointers()
        other = self.releases_root / "other"
        (other / "stop-data").mkdir(parents=True)
        (other / "departures.sqlite").write_bytes(b"other")
        self.departures_current.unlink()
        self._link(self.departures_current, other / "departures.sqlite")

        with self.assertRaisesRegex(ResumeError, "canonical pointers are inconsistent"):
            self._inspect()

    def test_crash_point_i_previous_candidate_is_refused(self) -> None:
        self._write_state("handoff-readiness")
        self._link(self.previous, self.candidate / "stop-data")

        with self.assertRaisesRegex(ResumeError, "previous pointer targets candidate"):
            self._inspect()

    def test_write_state_replaces_previous_state_atomically(self) -> None:
        self._write_state("build")
        first = json.loads((self.candidate / "release-state.json").read_text())
        self._write_state("candidate-validation")
        second = json.loads((self.candidate / "release-state.json").read_text())

        self.assertEqual(first["completedStage"], "build")
        self.assertEqual(second["completedStage"], "candidate-validation")
        self.assertFalse(list(self.candidate.glob(".release-state-*.tmp")))

    def _active_bootstrap_fixture(self) -> tuple[Path, dict[str, object]]:
        (self.root / "temp").mkdir(exist_ok=True)
        self._link(self.root / "current-release", self.candidate)
        self._write_state("commit")
        state_path = self.candidate / "release-state.json"
        metadata_path = self.candidate / "release-metadata.json"
        original_state = json.loads(state_path.read_text())
        original_metadata = json.loads(metadata_path.read_text())
        integrity = original_state["candidateIntegrity"]
        updated_metadata = dict(original_metadata)
        updated_metadata["incrementalBuild"] = {"testEvidence": "verified"}
        metadata_bytes = (json.dumps(updated_metadata, sort_keys=True, indent=2) + "\n").encode()
        integrity["files"]["release-metadata.json"] = {
            "sha256": hashlib.sha256(metadata_bytes).hexdigest(),
            "size": len(metadata_bytes),
        }

        return state_path, integrity

    def test_active_bootstrap_reseals_metadata_without_changing_sqlite(self) -> None:
        import release_state as release_state_module

        state_path, integrity = self._active_bootstrap_fixture()
        database = self.candidate / "departures.sqlite"
        original_database_bytes = database.read_bytes()
        original_database_identity = (database.stat().st_dev, database.stat().st_ino, database.stat().st_size)
        provider_ids = {"germany"}
        with patch.object(release_state_module, "_bootstrap_transition",
                          side_effect=self._active_bootstrap_transition()):
            result = bootstrap_active_release(
                self.root, self.release_id, REPOSITORY_ROOT, provider_ids=provider_ids,
            )

        self.assertEqual(result, "published")
        self.assertEqual(json.loads(state_path.read_text())["candidateIntegrity"], integrity)
        self.assertIn("incrementalBuild", json.loads((self.candidate / "release-metadata.json").read_text()))
        self.assertEqual(
            (database.stat().st_dev, database.stat().st_ino, database.stat().st_size),
            original_database_identity,
        )
        self.assertEqual(database.read_bytes(), original_database_bytes)
        self.assertFalse((self.root / "temp" / f".bootstrap-reseal-{self.release_id}").exists())

    def _active_bootstrap_transition(self):
        prepared: dict[str, bytes] = {}

        def transition(release, repository, previous, **kwargs):
            self.assertEqual(release, self.candidate.resolve())
            self.assertEqual(repository, REPOSITORY_ROOT.resolve())
            self.assertEqual(previous["completedStage"], "commit")
            self.assertFalse(kwargs["publish_metadata"])
            self.assertEqual(kwargs["provider_ids"], {"germany"})
            metadata = json.loads((release / "release-metadata.json").read_text())
            metadata["incrementalBuild"] = {"testEvidence": "verified"}
            value = (json.dumps(metadata, sort_keys=True, indent=2) + "\n").encode()
            kwargs["metadata_bytes_out"]["release-metadata.json"] = value
            old = previous["candidateIntegrity"]
            result = {
                "schemaVersion": old["schemaVersion"],
                "files": dict(old["files"]),
            }
            result["files"]["release-metadata.json"] = {
                "sha256": hashlib.sha256(value).hexdigest(),
                "size": len(value),
            }
            return result

        return transition

    def test_active_bootstrap_recovers_prepared_metadata_state_pair(self) -> None:
        import release_state as release_state_module

        state_path, integrity = self._active_bootstrap_fixture()
        publish = release_state_module._atomic_publish_reseal_file
        first_call = True

        def publish_metadata_then_interrupt(release, name, value):
            nonlocal first_call
            publish(release, name, value)
            if name == "release-metadata.json" and first_call:
                first_call = False
                raise OSError("simulated interruption after metadata replace")

        with patch.object(release_state_module, "_bootstrap_transition",
                          side_effect=self._active_bootstrap_transition()), \
             patch.object(release_state_module, "_atomic_publish_reseal_file",
                          side_effect=publish_metadata_then_interrupt):
            with self.assertRaisesRegex(ResumeError, "active baseline bootstrap failed"):
                bootstrap_active_release(
                    self.root, self.release_id, REPOSITORY_ROOT,
                    provider_ids={"germany"},
                )

        self.assertIn("incrementalBuild", json.loads((self.candidate / "release-metadata.json").read_text()))
        self.assertNotEqual(json.loads(state_path.read_text())["candidateIntegrity"], integrity)
        result = bootstrap_active_release(self.root, self.release_id, REPOSITORY_ROOT)
        self.assertEqual(result, "recovered-and-published")
        self.assertEqual(json.loads(state_path.read_text())["candidateIntegrity"], integrity)
        self.assertFalse((self.root / "temp" / f".bootstrap-reseal-{self.release_id}").exists())


if __name__ == "__main__":
    unittest.main()
