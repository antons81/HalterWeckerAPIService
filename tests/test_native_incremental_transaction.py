from __future__ import annotations

import os
import json
import signal
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from scripts import native_incremental_transaction as native
from scripts import release_state
from scripts.static_departures_ownership import ensure_ownership_schema


class NativeIncrementalTransactionTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory(
            prefix="phase61-native-transaction-"
        )
        self.root = Path(self.temporary.name)
        self.releases = self.root / "releases"
        self.releases.mkdir()
        self.active = self.releases / "active"
        self.active.mkdir()
        (self.active / "stop-data").mkdir()
        self.active_database = self.active / "departures.sqlite"
        with closing(sqlite3.connect(self.active_database)) as connection:
            connection.execute(
                "CREATE TABLE metadata(key TEXT PRIMARY KEY, value TEXT NOT NULL)"
            )
            connection.execute("INSERT INTO metadata VALUES('releaseID', 'active')")
            connection.execute("INSERT INTO metadata VALUES('stopDataReleaseID', 'active')")
            connection.execute("INSERT INTO metadata VALUES('stopDataManifestVersion', 'test-v1')")
            connection.execute(
                "CREATE TABLE rows(id TEXT PRIMARY KEY, value TEXT NOT NULL)"
            )
            connection.execute("INSERT INTO rows VALUES('one', 'old')")
            ensure_ownership_schema(connection)
            connection.commit()
        self.active_artifact = self.active / "stop-data" / "katowice.json"
        self.active_artifact.write_text('{"version":"old"}\n', encoding="utf-8")
        self._write_active_release_evidence()
        self.candidate = self.releases / "candidate-1"
        (self.candidate / "stop-data").mkdir(parents=True)
        self.pointer = self.root / "current-release"
        self.pointer.symlink_to(Path("releases") / "active")
        self.lock = self.root / native.LOCK_NAME
        self.lock.touch()
        self.database = self.candidate / "departures.sqlite"
        with closing(sqlite3.connect(self.database)) as connection:
            connection.execute(
                "CREATE TABLE metadata(key TEXT PRIMARY KEY, value TEXT NOT NULL)"
            )
            connection.execute(
                "INSERT INTO metadata VALUES('releaseID', 'candidate-1')"
            )
            connection.execute(
                "CREATE TABLE rows(id TEXT PRIMARY KEY, value TEXT NOT NULL)"
            )
            connection.execute("INSERT INTO rows VALUES('one', 'old')")
            connection.commit()
        self.artifact = self.candidate / "stop-data" / "katowice.json"
        self.artifact.write_text('{"version":"old"}\n', encoding="utf-8")
        self.replacement = self.root / "new-katowice.json"
        self.replacement.write_text('{"version":"new"}\n', encoding="utf-8")

    def tearDown(self) -> None:
        self.temporary.cleanup()

    def mutation(self) -> native.SQLMutation:
        return native.SQLMutation(
            "UPDATE rows SET value=? WHERE id=?",
            ("new", "one"),
            "UPDATE rows SET value=? WHERE id=?",
            ("old", "one"),
        )

    def apply(self, *, operation_id: str = "test-update", fault_hook=None) -> Path:
        return native.apply_candidate_update(
            self.root,
            self.candidate,
            operation_id,
            [self.mutation()],
            [native.ArtifactReplacement(self.replacement, "stop-data/katowice.json")],
            estimated_journal_bytes=1024 * 1024,
            minimum_free_bytes=0,
            fault_hook=fault_hook,
        )

    def apply_active(
        self,
        *,
        operation_id: str = "active-update",
        fault_hook=None,
        reseal_evidence=None,
        expected_active_baseline=None,
        mutations=None,
    ) -> Path:
        return native.apply_active_update(
            self.root,
            self.active,
            operation_id,
            [self.mutation()] if mutations is None else mutations,
            [native.ArtifactReplacement(self.replacement, "stop-data/katowice.json")],
            estimated_journal_bytes=1024 * 1024,
            minimum_free_bytes=0,
            fault_hook=fault_hook,
            reseal_evidence=reseal_evidence,
            expected_active_baseline=expected_active_baseline,
        )

    def test_undo_capture_reports_live_sqlite_and_rollback_journal_sizes(self) -> None:
        transaction_directory = self.root / "capture-progress"
        transaction_directory.mkdir()
        with closing(sqlite3.connect(self.database, isolation_level=None)) as connection:
            connection.execute("BEGIN IMMEDIATE")
            with (
                mock.patch.object(
                    native.time, "monotonic", side_effect=[0.0, 50.0, 51.0, 52.0]
                ),
                mock.patch("scripts.pipeline_observability.emit_event") as emit_event,
            ):
                native._capture_changes(
                    connection,
                    transaction_directory,
                    lambda database: database.execute(
                        "UPDATE rows SET value='new' WHERE id='one'"
                    ),
                    lambda: 0,
                )
            progress = [call for call in emit_event.call_args_list if call.args[0] == "PROGRESS"]
            self.assertEqual(len(progress), 1)
            details = progress[0].kwargs["details"]
            self.assertEqual(details["table"], "rows")
            self.assertEqual(details["mutation"], "UPDATE")
            self.assertGreater(details["undoLogicalBytes"], 0)
            self.assertGreater(details["rollbackJournalAllocatedBytes"], 0)
            self.assertGreater(details["freeBytes"], 0)
            connection.rollback()

    def test_undo_capture_compresses_repetitive_before_images(self) -> None:
        transaction_directory = self.root / "capture-compressed"
        transaction_directory.mkdir()
        with closing(sqlite3.connect(self.database, isolation_level=None)) as connection:
            connection.executemany(
                "INSERT INTO rows(id, value) VALUES (?, ?)",
                ((f"row-{index:05d}", "the same repeated provider row value") for index in range(10_000)),
            )
            connection.execute("BEGIN IMMEDIATE")
            evidence = native._capture_changes(
                connection,
                transaction_directory,
                lambda database: database.execute(
                    "UPDATE rows SET value='changed value' WHERE id LIKE 'row-%'"
                ),
                lambda: 0,
            )
            self.assertEqual(evidence["format"], native.UNDO_FORMAT)
            self.assertGreater(evidence["rawBytes"], 0)
            self.assertLess(evidence["bytes"], evidence["rawBytes"])
            connection.rollback()

    def test_undo_capture_batches_disk_guards_and_replays_in_reverse_order(self) -> None:
        transaction_directory = self.root / "capture-batched-undo"
        transaction_directory.mkdir()
        with closing(sqlite3.connect(self.database, isolation_level=None)) as connection:
            connection.executemany(
                "INSERT INTO rows(id, value) VALUES (?, 'old')",
                ((f"batch-{index:04d}",) for index in range(1_024)),
            )
            connection.commit()
            connection.execute("BEGIN IMMEDIATE")
            guard_calls = 0

            def guard() -> int:
                nonlocal guard_calls
                guard_calls += 1
                return 0

            def apply(database: sqlite3.Connection) -> None:
                database.execute(
                    "UPDATE rows SET value='updated' WHERE id LIKE 'batch-%'"
                )
                database.execute("INSERT INTO rows VALUES('batch-new', 'inserted')")
                database.execute(
                    "UPDATE rows SET value='updated-again' WHERE id='batch-new'"
                )
                database.execute("DELETE FROM rows WHERE id='batch-0000'")

            evidence = native._capture_changes(
                connection, transaction_directory, apply, guard
            )
            native._undo_changes(
                connection,
                transaction_directory,
                {"undo": evidence, "mutations": []},
            )
            connection.commit()

            self.assertEqual(guard_calls, 9)
            self.assertEqual(evidence["guardChecks"], guard_calls)
            self.assertEqual(
                connection.execute(
                    "SELECT COUNT(*) FROM rows WHERE id LIKE 'batch-%' AND value='old'"
                ).fetchone(),
                (1_024,),
            )
            self.assertIsNone(
                connection.execute(
                    "SELECT 1 FROM rows WHERE id='batch-new'"
                ).fetchone()
            )

    def active_baseline_evidence(self):
        information = self.active_database.stat()
        metadata_path = self.active / "release-metadata.json"
        metadata_digest, metadata_size = native._sha256(metadata_path)
        return {
            "databaseIdentity": [
                information.st_dev,
                information.st_ino,
                information.st_size,
                information.st_mtime_ns,
                information.st_ctime_ns,
            ],
            "releaseMetadata": {"sha256": metadata_digest, "size": metadata_size},
        }

    def _write_active_release_evidence(self) -> None:
        stop_data = self.active / "stop-data"
        for directory in release_state.REQUIRED_DIRECTORIES:
            (stop_data / directory).mkdir(parents=True, exist_ok=True)
        package = stop_data / "stops" / "test.json"
        package.write_text("[]\n", encoding="utf-8")
        manifest = {
            "releaseID": "active",
            "version": "test-v1",
            "cities": [{"id": "test", "url": "stops/test.json"}],
            "sourceArtifacts": {"fixture": {"sha256": "a" * 64, "size": 1}},
            "inputProvenance": {},
            "skippedSources": {},
        }
        (stop_data / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
        (stop_data / "transit-radar-cities.json").write_text("{}\n", encoding="utf-8")
        (stop_data / "swiss-static" / "manifest.json").write_text("{}\n", encoding="utf-8")
        (stop_data / "provenance" / "input-artifacts.json").write_text(
            '{"sources":{}}\n', encoding="utf-8"
        )
        (self.active / "gtfs-artifacts.json").write_text('{"sources":{}}\n', encoding="utf-8")
        (self.active / "custom-gtfs-artifacts.json").write_text('{"sources":{}}\n', encoding="utf-8")
        database_sha, database_size = native._sha256(self.active_database)
        metadata = {
            "releaseID": "active",
            "stopManifestVersion": "test-v1",
            "sourceArtifacts": {"fixture": {"sha256": "a" * 64, "size": 1}},
            "inputProvenance": {},
            "skippedSources": {},
            "incrementalBuild": {
                "artifactDigests": {
                    "departures.sqlite": {"sha256": database_sha, "size": database_size}
                }
            },
        }
        (self.active / "release-metadata.json").write_text(json.dumps(metadata), encoding="utf-8")
        (self.active / "release.json").write_text(json.dumps({
            "releaseID": "active",
            "fallbackDatabase": {
                "path": "departures.sqlite",
                "sha256": database_sha,
                "size": database_size,
            },
        }), encoding="utf-8")
        release_state.write_state(
            self.active,
            release_id="active",
            completed_stage="commit",
            build_fingerprint="fixture-fingerprint",
        )

    def row_value(self) -> str:
        with closing(sqlite3.connect(self.database)) as connection:
            return connection.execute(
                "SELECT value FROM rows WHERE id='one'"
            ).fetchone()[0]

    def active_row_value(self) -> str:
        with closing(sqlite3.connect(self.active_database)) as connection:
            return connection.execute(
                "SELECT value FROM rows WHERE id='one'"
            ).fetchone()[0]

    def test_legacy_committed_release_reseals_and_rolls_back_without_new_manifest(self):
        metadata_path = self.active / "release-metadata.json"
        metadata = json.loads(metadata_path.read_text())
        metadata.pop("incrementalBuild")
        metadata_path.write_text(json.dumps(metadata), encoding="utf-8")
        (self.active / "release.json").unlink()
        state = release_state.read_state(self.active, "active")
        state["candidateIntegrity"] = release_state._candidate_integrity_evidence(self.active, "commit")
        (self.active / release_state.STATE_FILE_NAME).write_text(json.dumps(state), encoding="utf-8")
        journal = self.apply_active(reseal_evidence={"legacyCommittedRelease": True})
        self.assertEqual(self.active_row_value(), "new")
        self.assertFalse((self.active / "release.json").exists())
        from scripts import artifact_reuse_evidence
        from scripts.transaction_file_seal import TransactionFileSeal

        with mock.patch.object(TransactionFileSeal, "capture", wraps=TransactionFileSeal.capture) as capture, \
             mock.patch.object(TransactionFileSeal, "capture_identity",
                                wraps=TransactionFileSeal.capture_identity) as capture_identity, \
             mock.patch.object(artifact_reuse_evidence, "file_record", wraps=artifact_reuse_evidence.file_record) as records:
            native._verify_active_commit(self.active, native._read_journal(journal))
        capture.assert_not_called()
        capture_identity.assert_called_once_with(self.active_database)
        self.assertNotIn(self.active_database, [call.args[0] for call in records.call_args_list])
        native.rollback_candidate_update(self.root, journal)
        self.assertEqual(self.active_row_value(), "old")
        self.assertFalse((self.active / "release.json").exists())
        native._verify_active_commit(self.active, native._read_journal(journal))

    def test_transaction_file_seal_rejects_changes_sidecars_and_links(self):
        from scripts.transaction_file_seal import TransactionFileSeal

        path = self.root / "sealed.sqlite"
        path.write_bytes(b"original")
        seal = TransactionFileSeal.capture(path)
        self.assertEqual(seal.record(path)["size"], 8)
        sidecar = Path(str(path) + "-wal")
        sidecar.touch()
        with self.assertRaisesRegex(ValueError, "sidecar"):
            seal.record(path)
        sidecar.unlink()
        link = self.root / "linked.sqlite"
        os.link(path, link)
        with self.assertRaisesRegex(ValueError, "independent"):
            seal.record(path)
        link.unlink()
        # Filesystem timestamps may have coarse resolution; set a distinct value.
        previous = path.stat()
        os.utime(path, ns=(previous.st_atime_ns, previous.st_mtime_ns - 2_000_000_000))
        with self.assertRaisesRegex(ValueError, "no longer valid"):
            seal.record(path)
        seal = TransactionFileSeal.capture(path)
        path.write_bytes(b"modified-content")
        with self.assertRaisesRegex(ValueError, "no longer valid"):
            seal.record(path)
        path.unlink()
        path.symlink_to(self.active_database)
        with self.assertRaisesRegex(ValueError, "independent"):
            TransactionFileSeal.capture(path)

    def test_legacy_release_rejects_missing_published_source_provenance(self):
        (self.active / "release.json").unlink()
        metadata_path = self.active / "release-metadata.json"
        metadata = json.loads(metadata_path.read_text())
        metadata["sourceArtifacts"] = {}
        metadata_path.write_text(json.dumps(metadata), encoding="utf-8")
        with self.assertRaisesRegex(native.NativeTransactionError, "legacy committed release provenance"):
            self.apply_active(reseal_evidence={"legacyCommittedRelease": True})

    def test_active_update_mutates_only_current_release_and_rolls_back(self):
        from scripts.transaction_file_seal import TransactionFileSeal

        original_inode = self.active_database.stat().st_ino

        journal = self.apply_active()

        self.assertEqual(self.active_row_value(), "new")
        self.assertTrue((self.root / native.TRANSACTION_ROOT / journal.name / "journal.json").is_file())
        self.assertEqual(
            self.active_artifact.read_text(encoding="utf-8"),
            '{"version":"new"}\n',
        )
        self.assertEqual(self.active_database.stat().st_ino, original_inode)
        self.assertEqual(self.pointer.resolve(), self.active.resolve())
        state = release_state.read_state(self.active, "active")
        release_state._verify_candidate_integrity(self.active, "commit", state)
        metadata = json.loads((self.active / "release-metadata.json").read_text())
        self.assertEqual(
            metadata["incrementalBuild"]["artifactDigests"]["departures.sqlite"],
            TransactionFileSeal.capture_identity(self.active_database).record(
                self.active_database,
            ),
        )
        journal_payload = native._read_journal(journal)
        self.assertTrue(journal_payload["sealVerified"])
        self.assertEqual(
            journal_payload["sealEvidence"]["release-state.json"]["sha256"],
            native._sha256(self.active / "release-state.json")[0],
        )
        native.rollback_candidate_update(self.root, journal)
        self.assertEqual(self.active_row_value(), "old")
        self.assertEqual(
            self.active_artifact.read_text(encoding="utf-8"),
            '{"version":"old"}\n',
        )

    def test_readers_are_blocked_after_interrupted_reseal(self):
        def interrupt(stage):
            if stage == "sqlite-committed":
                raise RuntimeError("interrupted")

        with self.assertRaisesRegex(RuntimeError, "interrupted"):
            self.apply_active(fault_hook=interrupt)
        directory = next((self.root / native.TRANSACTION_ROOT).iterdir())
        journal = native._read_journal(directory)
        journal["state"] = "RESEALING"
        native._write_journal(directory, journal)
        with self.assertRaisesRegex(native.NativeTransactionError, "requires recovery"):
            with native.reader_lease(self.root):
                pass
        self.assertEqual(native.recover_transaction(self.root, directory), "ROLLED_BACK")
        with native.reader_lease(self.root):
            pass

    def test_active_transaction_recovery_rolls_back_before_metadata_reseal(self):
        def fail_after_database_commit(stage):
            if stage == "sqlite-committed":
                raise RuntimeError("simulated process interruption")

        with self.assertRaisesRegex(RuntimeError, "simulated process interruption"):
            self.apply_active(fault_hook=fail_after_database_commit)

        transaction_root = self.root / native.TRANSACTION_ROOT
        journals = list(transaction_root.iterdir())
        self.assertEqual(len(journals), 1)
        self.assertEqual(
            native.recover_transaction(self.root, journals[0]), "ROLLED_BACK"
        )
        self.assertEqual(self.active_row_value(), "old")
        self.assertEqual(
            self.active_artifact.read_text(encoding="utf-8"),
            '{"version":"old"}\n',
        )
        state = release_state.read_state(self.active, "active")
        release_state._verify_candidate_integrity(self.active, "commit", state)

    def test_active_transaction_recovery_rolls_back_if_reseal_was_interrupted(self):
        def fail_after_metadata_publish(stage):
            if stage == "release-metadata-published":
                raise RuntimeError("simulated metadata publication interruption")

        with self.assertRaisesRegex(RuntimeError, "metadata publication interruption"):
            self.apply_active(fault_hook=fail_after_metadata_publish)

        transaction_root = self.root / native.TRANSACTION_ROOT
        journals = list(transaction_root.iterdir())
        self.assertEqual(len(journals), 1)
        self.assertEqual(native.recover_transaction(self.root, journals[0]), "ROLLED_BACK")
        self.assertEqual(self.active_row_value(), "old")
        state = release_state.read_state(self.active, "active")
        release_state._verify_candidate_integrity(self.active, "commit", state)

    def test_active_recovery_fails_closed_if_committed_seals_are_modified(self):
        journal = self.apply_active(operation_id="seal-drift")
        metadata_path = self.active / "release-metadata.json"
        metadata_path.write_text(metadata_path.read_text() + " ", encoding="utf-8")

        with self.assertRaisesRegex(native.NativeTransactionError, "artifact changed during rollback"):
            native.recover_transaction(self.root, journal)
        self.assertEqual(self.active_row_value(), "old")
        self.assertTrue((self.root / native.TRANSACTION_ROOT / journal.name / "journal.json").is_file())

    def test_active_recovery_and_rollback_fail_if_current_pointer_moves(self):
        journal = self.apply_active()
        self.pointer.unlink()
        self.pointer.symlink_to(Path("releases") / "candidate-1")

        with self.assertRaisesRegex(
            native.NativeTransactionError, "exclusively selected active release"
        ):
            native.rollback_candidate_update(self.root, journal)

        self.assertEqual(self.active_row_value(), "new")

    def test_calendar_reseal_updates_window_and_rollback_restores_previous_evidence(self):
        from scripts.transaction_file_seal import TransactionFileSeal

        old_window = {"validFrom": "2026-01-01", "validThrough": "2026-01-07"}
        new_window = {"validFrom": "2026-01-08", "validThrough": "2026-01-14"}
        with closing(sqlite3.connect(self.active_database)) as connection:
            connection.executemany(
                "INSERT INTO metadata VALUES(?, ?)",
                [("validFrom", old_window["validFrom"]),
                 ("validThrough", old_window["validThrough"])],
            )
            connection.commit()

        metadata_path = self.active / "release-metadata.json"
        metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
        source = {
            "sha256": "d" * 64,
            "publishedServiceDates": ["2026-01-01"],
            "publishedWindow": old_window,
            "calendarOnlyEvidence": {"publishedWindow": old_window},
        }
        metadata["incrementalBuild"]["databaseWindow"] = old_window
        metadata["incrementalBuild"]["sources"] = {"germany": source}
        metadata_path.write_text(json.dumps(metadata), encoding="utf-8")
        original_metadata = metadata_path.read_bytes()
        baseline = self.active_baseline_evidence()
        mutations = [
            self.mutation(),
            native.SQLMutation(
                "UPDATE metadata SET value=? WHERE key=?",
                (new_window["validFrom"], "validFrom"),
                "UPDATE metadata SET value=? WHERE key=?",
                (old_window["validFrom"], "validFrom"),
            ),
            native.SQLMutation(
                "UPDATE metadata SET value=? WHERE key=?",
                (new_window["validThrough"], "validThrough"),
                "UPDATE metadata SET value=? WHERE key=?",
                (old_window["validThrough"], "validThrough"),
            ),
        ]
        evidence = {
            "calendarProviders": ["germany"],
            "expectedInputSHA256": {"germany": "d" * 64},
            "calendarEvidence": {"germany": {
                "rawSHA256": "d" * 64,
                "complete": True,
                "coverageStatus": "confirmed-full",
                "serviceDates": ["2026-01-08", "2026-01-14"],
            }},
            "databaseWindow": new_window,
        }

        with mock.patch(
            "scripts.bootstrap_incremental_baseline.witness_dates",
            return_value=["2026-01-08", "2026-01-14"],
        ), mock.patch(
            "scripts.bootstrap_incremental_baseline.published_window",
            return_value=new_window,
        ):
            journal = self.apply_active(
                operation_id="calendar-reseal",
                reseal_evidence=evidence,
                expected_active_baseline=baseline,
                mutations=mutations,
            )

            sealed = json.loads(metadata_path.read_text(encoding="utf-8"))
            incremental = sealed["incrementalBuild"]
            self.assertEqual(incremental["databaseWindow"], new_window)
            self.assertEqual(incremental["sources"]["germany"]["publishedWindow"], new_window)
            self.assertEqual(
                incremental["sources"]["germany"]["publishedServiceDates"],
                ["2026-01-08", "2026-01-14"],
            )
            release_state._verify_candidate_integrity(
                self.active, "commit", release_state.read_state(self.active, "active")
            )

            native.rollback_candidate_update(self.root, journal)

        with closing(sqlite3.connect(self.active_database)) as connection:
            restored_metadata = dict(connection.execute("SELECT key, value FROM metadata"))
        self.assertEqual(restored_metadata["validFrom"], old_window["validFrom"])
        self.assertEqual(restored_metadata["validThrough"], old_window["validThrough"])
        rolled_back = json.loads(metadata_path.read_text(encoding="utf-8"))
        self.assertEqual(rolled_back["incrementalBuild"]["databaseWindow"], old_window)
        self.assertEqual(rolled_back["incrementalBuild"]["sources"]["germany"], source)
        self.assertEqual(
            rolled_back["incrementalBuild"]["artifactDigests"]["departures.sqlite"],
            TransactionFileSeal.capture_identity(self.active_database).record(
                self.active_database,
            ),
        )
        self.assertNotEqual(metadata_path.read_bytes(), original_metadata)

    def test_scoped_reseal_binds_freshness_and_rolls_back_without_forging_receipt(self):
        window = {"validFrom": "2026-01-08", "validThrough": "2026-01-14"}
        old_sha, new_sha = "d" * 64, "e" * 64
        with closing(sqlite3.connect(self.active_database)) as connection:
            connection.executemany("INSERT INTO metadata VALUES(?, ?)", window.items())
            connection.commit()
        freshness = self.active / "gtfs-artifacts.json"
        old_freshness = freshness.read_bytes()
        old_record = native._sha256(freshness)
        metadata_path = self.active / "release-metadata.json"
        metadata = json.loads(metadata_path.read_text())
        source = {"sha256": old_sha, "sourceRole": "germany", "dependencies": {}, "components": {}}
        metadata["incrementalBuild"]["sources"] = {"germany": source}
        metadata["incrementalBuild"]["artifactDigests"].update({
            "gtfs-artifacts.json": {"sha256": old_record[0], "size": old_record[1]},
            "stop-data": {"sha256": "a" * 64, "size": 1},
        })
        metadata_path.write_text(json.dumps(metadata))
        release_path = self.active / "release.json"
        release = json.loads(release_path.read_text())
        release["sourceFreshness"] = {"path": "gtfs-artifacts.json", "sha256": old_record[0], "size": old_record[1]}
        release_path.write_text(json.dumps(release))
        incoming = self.root / "freshness.json"
        incoming.write_text(json.dumps({"verifiedSources": {"germany": {
            "sha256": new_sha, "validation": "passed", "components": {},
            "semanticFingerprints": {"status": "verified"},
            "calendarEvidence": {
                "rawSHA256": new_sha,
                "complete": True,
                "coverageStatus": "confirmed-full",
                "serviceDates": ["2026-01-08"],
            },
        }}}))
        evidence = {"scopedSources": {"germany": {"previousSHA256": old_sha, "inputSHA256": new_sha}},
                    "freshnessSHA256": native._sha256(incoming)[0], "databaseWindow": window}
        baseline = self.active_baseline_evidence()
        with mock.patch("scripts.bootstrap_incremental_baseline.witness_dates", return_value=["2026-01-08"]), \
             mock.patch("scripts.bootstrap_incremental_baseline.published_window", return_value=window), \
             mock.patch("scripts.scoped_provider_operations.scoped_operation_evidence",
                        return_value={"supported": False, "blockers": ["generator-input-receipt-mismatch"]}):
            journal = native.apply_active_update(
                self.root, self.active, "scoped-reseal", [self.mutation()],
                [native.ArtifactReplacement(incoming, "gtfs-artifacts.json")],
                estimated_journal_bytes=1024 * 1024, minimum_free_bytes=0,
                reseal_evidence=evidence, expected_active_baseline=baseline,
            )
            sealed = json.loads(metadata_path.read_text())["incrementalBuild"]
            self.assertEqual(sealed["sources"]["germany"]["sha256"], new_sha)
            self.assertNotIn("calendarOnlyEvidence", sealed["sources"]["germany"])
            self.assertNotIn("scopedOperationEvidence", sealed["sources"]["germany"])
            self.assertEqual(json.loads(release_path.read_text())["sourceFreshness"]["sha256"], native._sha256(freshness)[0])
            native.rollback_candidate_update(self.root, journal)
        self.assertEqual(freshness.read_bytes(), old_freshness)
        self.assertEqual(json.loads(metadata_path.read_text())["incrementalBuild"]["sources"]["germany"], source)
        self.assertEqual(self.active_row_value(), "old")

    def test_artifact_only_active_update_reseals_receipt_freshness_and_output_evidence(self):
        metadata_path = self.active / "release-metadata.json"
        metadata = json.loads(metadata_path.read_text())
        old_sha = "a" * 64
        new_sha = "b" * 64
        dependency_sha = "c" * 64
        metadata["incrementalBuild"]["sources"] = {
            "fixture": {
                "sha256": old_sha,
                "sourceRole": "supplemental-transit-systems",
                "publishedOutputEvidence": {},
            },
        }
        freshness = self.active / "gtfs-artifacts.json"
        old_freshness_record = native._sha256(freshness)
        metadata["incrementalBuild"]["artifactDigests"]["gtfs-artifacts.json"] = {
            "sha256": old_freshness_record[0], "size": old_freshness_record[1],
        }
        metadata_path.write_text(json.dumps(metadata))
        release_path = self.active / "release.json"
        release = json.loads(release_path.read_text())
        release["sourceFreshness"] = {
            "path": "gtfs-artifacts.json",
            "sha256": old_freshness_record[0],
            "size": old_freshness_record[1],
        }
        release_path.write_text(json.dumps(release))

        receipt_path = self.root / "receipt.json"
        receipt_path.write_text(json.dumps({"sources": {
            "fixture": {"sourceID": "fixture", "sha256": new_sha, "size": 13, "status": "used"},
        }}))
        freshness_path = self.root / "freshness.json"
        freshness_path.write_text(json.dumps({"verifiedSources": {"fixture": {"sha256": new_sha}}}))
        self.replacement.write_text('{"version":"new"}\n')
        replacements = [
            native.ArtifactReplacement(self.replacement, "stop-data/katowice.json"),
            native.ArtifactReplacement(receipt_path, "stop-data/provenance/input-artifacts.json"),
            native.ArtifactReplacement(freshness_path, "gtfs-artifacts.json"),
        ]
        source_record = {
            "sha256": new_sha,
            "size": 13,
            "status": "verified",
            "artifactAdapter": "fixture-adapter",
            "artifactDependencies": dependency_sha,
            "sourceRole": "supplemental-transit-systems",
            "requiredWindow": {"validFrom": "2026-12-01", "validThrough": "2026-12-21"},
            "coverage": "complete",
        }
        evidence = {
            "artifactSources": {"fixture": {
                "adapter": "fixture-adapter",
                "inputSHA256": new_sha,
                "dependencySHA256": dependency_sha,
                "outputPaths": ["stop-data/katowice.json"],
                "sourceRecord": source_record,
            }},
            "freshnessSHA256": native._sha256(freshness_path)[0],
        }
        database_inode = self.active_database.stat().st_ino
        journal = native.apply_active_update(
            self.root, self.active, "artifact-only-reseal", [], replacements,
            estimated_journal_bytes=1024 * 1024,
            apply_rows=lambda _connection: None,
            scoped_validation=True,
            minimum_free_bytes=0,
            reseal_evidence=evidence,
            expected_active_baseline=self.active_baseline_evidence(),
        )

        sealed = json.loads(metadata_path.read_text())["incrementalBuild"]["sources"]["fixture"]
        self.assertEqual(sealed["sha256"], new_sha)
        self.assertEqual(sealed["publishedWindow"], source_record["requiredWindow"])
        self.assertEqual(sealed["coverage"], source_record["coverage"])
        self.assertTrue(sealed["publishedOutputEvidence"]["artifactReuseVerified"])
        self.assertEqual(sealed["publishedOutputEvidence"]["artifactEvidence"]["inputSHA256"], new_sha)
        self.assertEqual(json.loads(freshness.read_text())["verifiedSources"]["fixture"]["sha256"], new_sha)
        self.assertEqual(json.loads(release_path.read_text())["sourceFreshness"]["sha256"], native._sha256(freshness)[0])
        self.assertEqual(json.loads((self.active / "stop-data/provenance/input-artifacts.json").read_text())
                         ["sources"]["fixture"]["sha256"], new_sha)
        self.assertEqual(self.active_database.stat().st_ino, database_inode)
        native.rollback_candidate_update(self.root, journal)

    def test_bad_calendar_reseal_evidence_recovers_by_rolling_back(self):
        with closing(sqlite3.connect(self.active_database)) as connection:
            connection.executemany(
                "INSERT INTO metadata VALUES(?, ?)",
                [("validFrom", "2026-01-01"), ("validThrough", "2026-01-07")],
            )
            connection.commit()
        metadata_path = self.active / "release-metadata.json"
        metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
        metadata["incrementalBuild"]["sources"] = {
            "germany": {"sha256": "d" * 64, "publishedWindow": {}}
        }
        metadata_path.write_text(json.dumps(metadata), encoding="utf-8")
        baseline = self.active_baseline_evidence()
        mutations = [
            self.mutation(),
            native.SQLMutation(
                "UPDATE metadata SET value=? WHERE key=?",
                ("2026-01-08", "validFrom"),
                "UPDATE metadata SET value=? WHERE key=?",
                ("2026-01-01", "validFrom"),
            ),
            native.SQLMutation(
                "UPDATE metadata SET value=? WHERE key=?",
                ("2026-01-14", "validThrough"),
                "UPDATE metadata SET value=? WHERE key=?",
                ("2026-01-07", "validThrough"),
            ),
        ]
        evidence = {
            "calendarProviders": ["germany"],
            "expectedInputSHA256": {"germany": "f" * 64},
            "databaseWindow": {"validFrom": "2026-01-08", "validThrough": "2026-01-14"},
        }
        with mock.patch(
            "scripts.bootstrap_incremental_baseline.witness_dates",
            return_value=["2026-01-08"],
        ), mock.patch(
            "scripts.bootstrap_incremental_baseline.published_window",
            return_value={"validFrom": "2026-01-08", "validThrough": "2026-01-14"},
        ):
            with self.assertRaisesRegex(native.NativeTransactionError, "input no longer matches"):
                self.apply_active(
                    operation_id="bad-calendar-reseal",
                    reseal_evidence=evidence,
                    expected_active_baseline=baseline,
                    mutations=mutations,
                )
            journal = self.root / native.TRANSACTION_ROOT / "bad-calendar-reseal"
            self.assertEqual(native.recover_transaction(self.root, journal), "ROLLED_BACK")

        self.assertEqual(self.active_row_value(), "old")
        with closing(sqlite3.connect(self.active_database)) as connection:
            restored_metadata = dict(connection.execute("SELECT key, value FROM metadata"))
        self.assertEqual(restored_metadata["validFrom"], "2026-01-01")
        self.assertEqual(restored_metadata["validThrough"], "2026-01-07")
        restored_release_metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
        self.assertEqual(
            restored_release_metadata["incrementalBuild"]["sources"]["germany"]["sha256"],
            "d" * 64,
        )
        release_state._verify_candidate_integrity(
            self.active, "commit", release_state.read_state(self.active, "active")
        )

    def test_candidate_update_commits_in_place_and_rollback_restores_database_and_artifact(
        self,
    ):
        original_inode = self.database.stat().st_ino
        journal = self.apply()

        self.assertEqual(self.row_value(), "new")
        self.assertEqual(
            self.artifact.read_text(encoding="utf-8"), '{"version":"new"}\n'
        )
        self.assertEqual(self.database.stat().st_ino, original_inode)
        self.assertEqual(os.statvfs(self.root).f_bavail > 0, True)
        with closing(sqlite3.connect(self.database)) as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT value FROM metadata WHERE key=?",
                    (native.MARKER_PREFIX + "test-update",),
                ).fetchone(),
                ("COMMITTED",),
            )

        native.rollback_candidate_update(self.root, journal)
        self.assertEqual(self.row_value(), "old")
        self.assertEqual(
            self.artifact.read_text(encoding="utf-8"), '{"version":"old"}\n'
        )

    def test_writer_rejects_foreign_key_violations_before_commit(self):
        with closing(sqlite3.connect(self.database)) as connection:
            connection.executescript("""
                CREATE TABLE parent(id INTEGER PRIMARY KEY);
                CREATE TABLE child(parent_id INTEGER REFERENCES parent(id));
                INSERT INTO child VALUES(42);
            """)
        with self.assertRaisesRegex(native.NativeTransactionError, "foreign_key_check failed"):
            self.apply()
        with closing(sqlite3.connect(self.database)) as connection:
            self.assertEqual(connection.execute("SELECT value FROM rows").fetchone(), ("old",))
            self.assertIsNotNone(connection.execute("PRAGMA foreign_key_check").fetchone())

    def test_shared_reader_lease_blocks_candidate_writer(self):
        with (
            native.reader_lease(self.root),
            self.assertRaisesRegex(
                native.NativeTransactionError,
                "reader or writer",
            ),
        ):
            self.apply()

        self.assertEqual(self.row_value(), "old")
        self.assertEqual(
            self.artifact.read_text(encoding="utf-8"), '{"version":"old"}\n'
        )
        transaction_root = self.root / native.TRANSACTION_ROOT
        self.assertFalse(transaction_root.exists() and any(transaction_root.iterdir()))

    def test_candidate_must_not_be_selected_by_a_production_pointer(self):
        pointer = self.root / "rollback"
        pointer.symlink_to(Path("releases") / "candidate-1")

        with self.assertRaisesRegex(
            native.NativeTransactionError, "published or rollback"
        ):
            self.apply()

        self.assertEqual(self.row_value(), "old")

    def test_scoped_estimate_plus_artifacts_fits_shared_dynamic_budget(self):
        available = type("StatVFS", (), {"f_bavail": 80, "f_frsize": native.GIB})()
        with mock.patch.object(native.os, "statvfs", return_value=available):
            directory = native.apply_candidate_update(
                self.root, self.candidate, "scope-budget", [self.mutation()],
                [native.ArtifactReplacement(self.replacement, "stop-data/katowice.json")],
                estimated_journal_bytes=30 * native.GIB,
                maximum_staging_bytes=60 * native.GIB,
            )
        self.assertEqual(self.row_value(), "new")
        native.rollback_candidate_update(self.root, directory)
        self.assertEqual(self.row_value(), "old")

    def test_identical_replacement_keeps_target_inode_without_staged_copy(self):
        self.replacement.write_bytes(self.artifact.read_bytes())
        original = self.artifact.stat().st_ino
        directory = self.apply()
        journal = native._read_journal(directory)
        self.assertTrue(journal["artifacts"][0]["unchanged"])
        self.assertEqual(list((directory / "staged").iterdir()), [])
        self.assertEqual(self.artifact.stat().st_ino, original)
        native.rollback_candidate_update(self.root, directory)
        self.assertEqual(self.artifact.stat().st_ino, original)

    def test_free_space_guard_counts_only_future_bytes_against_free_space(self):
        available = type("StatVFS", (), {"f_bavail": 61, "f_frsize": native.GIB})()
        with mock.patch.object(native.os, "statvfs", return_value=available):
            native._guard_free_space(self.root, 30 * native.GIB, 25 * native.GIB,
                                     retained_journal_bytes=8 * native.GIB, maximum_staging_bytes=62 * native.GIB)
            with self.assertRaisesRegex(native.NativeTransactionError, "effective disk budget"):
                native._guard_free_space(self.root, 32 * native.GIB, 25 * native.GIB)
            with self.assertRaisesRegex(native.NativeTransactionError, "remaining shared disk budget"):
                native._guard_free_space(self.root, 30 * native.GIB, 25 * native.GIB,
                                         retained_journal_bytes=40 * native.GIB, maximum_staging_bytes=69 * native.GIB)

    def test_runtime_budget_keeps_reserve_and_five_gib_buffer(self):
        constrained = type("StatVFS", (), {"f_bavail": 29, "f_frsize": native.GIB})()
        with (
            mock.patch.object(native.os, "statvfs", return_value=constrained),
            self.assertRaisesRegex(
                native.NativeTransactionError,
                "reserve and runtime",
            ),
        ):
            native._guard_free_space(self.root, 0, 25 * native.GIB)

    def _run_crash_child(self, stage: str) -> subprocess.CompletedProcess:
        script = """
import os, signal, sys
from pathlib import Path
from scripts.native_incremental_transaction import ArtifactReplacement, SQLMutation, apply_candidate_update
root, candidate, replacement = map(Path, sys.argv[1:4]); stage = sys.argv[4]
def crash(current):
    if current == stage:
        os.kill(os.getpid(), signal.SIGKILL)
apply_candidate_update(
    root, candidate, 'crash-' + stage,
    [SQLMutation('UPDATE rows SET value=? WHERE id=?', ('new', 'one'),
                 'UPDATE rows SET value=? WHERE id=?', ('old', 'one'))],
    [ArtifactReplacement(replacement, 'stop-data/katowice.json')],
    estimated_journal_bytes=1048576, minimum_free_bytes=0, fault_hook=crash,
)
"""
        return subprocess.run(
            [
                sys.executable,
                "-c",
                script,
                str(self.root),
                str(self.candidate),
                str(self.replacement),
                stage,
            ],
            cwd=Path(__file__).resolve().parents[1],
            capture_output=True,
            text=True,
            check=False,
        )

    def _run_rollback_crash_child(
        self, operation_id: str, stage: str
    ) -> subprocess.CompletedProcess:
        script = """
import os, signal, sys
from pathlib import Path
from scripts.native_incremental_transaction import rollback_candidate_update
root, transaction = map(Path, sys.argv[1:3]); stage = sys.argv[3]
def crash(current):
    if current == stage:
        os.kill(os.getpid(), signal.SIGKILL)
rollback_candidate_update(root, transaction, fault_hook=crash)
"""
        transaction = self.root / native.TRANSACTION_ROOT / operation_id
        return subprocess.run(
            [sys.executable, "-c", script, str(self.root), str(transaction), stage],
            cwd=Path(__file__).resolve().parents[1],
            capture_output=True,
            text=True,
            check=False,
        )

    def test_sigkill_before_commit_recovers_sqlite_and_artifact(self):
        result = self._run_crash_child("artifacts-published")
        self.assertEqual(result.returncode, -signal.SIGKILL, result.stderr)

        recovered = native.recover_all(self.root)
        self.assertEqual(recovered, [("crash-artifacts-published", "ABORTED")])
        self.assertEqual(self.row_value(), "old")
        self.assertEqual(
            self.artifact.read_text(encoding="utf-8"), '{"version":"old"}\n'
        )

    def test_sigkill_after_commit_recovers_as_committed(self):
        result = self._run_crash_child("sqlite-committed")
        self.assertEqual(result.returncode, -signal.SIGKILL, result.stderr)

        recovered = native.recover_all(self.root)
        self.assertEqual(recovered, [("crash-sqlite-committed", "COMMITTED")])
        self.assertEqual(self.row_value(), "new")
        self.assertEqual(
            self.artifact.read_text(encoding="utf-8"), '{"version":"new"}\n'
        )

    def test_sigkill_during_rollback_retries_inverse_transaction_and_restores_artifacts(
        self,
    ):
        journal = self.apply(operation_id="rollback-crash")
        result = self._run_rollback_crash_child(journal.name, "rollback-mutated")
        self.assertEqual(result.returncode, -signal.SIGKILL, result.stderr)

        recovered = native.recover_all(self.root)
        self.assertEqual(recovered, [("rollback-crash", "ROLLED_BACK")])
        self.assertEqual(self.row_value(), "old")
        self.assertEqual(
            self.artifact.read_text(encoding="utf-8"), '{"version":"old"}\n'
        )

    def test_sigkill_after_rollback_commit_finishes_artifact_restore(self):
        journal = self.apply(operation_id="rollback-commit-crash")
        result = self._run_rollback_crash_child(journal.name, "rollback-committed")
        self.assertEqual(result.returncode, -signal.SIGKILL, result.stderr)

        recovered = native.recover_all(self.root)
        self.assertEqual(recovered, [("rollback-commit-crash", "ROLLED_BACK")])
        self.assertEqual(self.row_value(), "old")
        self.assertEqual(
            self.artifact.read_text(encoding="utf-8"), '{"version":"old"}\n'
        )

    def test_two_incremental_cycles_can_use_the_previous_result_as_baseline(self):
        first = self.apply(operation_id="cycle-1")
        second = native.apply_candidate_update(
            self.root,
            self.candidate,
            "cycle-2",
            [
                native.SQLMutation(
                    "UPDATE rows SET value=? WHERE id=?",
                    ("newer", "one"),
                    "UPDATE rows SET value=? WHERE id=?",
                    ("new", "one"),
                )
            ],
            [native.ArtifactReplacement(self.replacement, "stop-data/katowice.json")],
            estimated_journal_bytes=1024 * 1024,
            minimum_free_bytes=0,
        )
        self.assertEqual(self.row_value(), "newer")

        with self.assertRaisesRegex(native.NativeTransactionError, "latest transaction"):
            native.rollback_candidate_update(self.root, first)
        native.recover_all(self.root)
        self.assertEqual(self.row_value(), "newer")
        native.rollback_candidate_update(self.root, second)
        self.assertEqual(self.row_value(), "new")
        native.rollback_candidate_update(self.root, first)
        self.assertEqual(self.row_value(), "old")


if __name__ == "__main__":
    unittest.main()
