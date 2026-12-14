from __future__ import annotations

import os
import signal
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from scripts import native_incremental_transaction as native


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
        (self.active / "departures.sqlite").touch()
        self.candidate = self.releases / "candidate-1"
        (self.candidate / "stop-data").mkdir(parents=True)
        self.pointer = self.root / "current-release"
        self.pointer.symlink_to(Path("releases") / "active")
        self.lock = self.root / native.LOCK_NAME
        self.lock.touch()
        self.database = self.candidate / "departures.sqlite"
        with sqlite3.connect(self.database) as connection:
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

    def row_value(self) -> str:
        with sqlite3.connect(self.database) as connection:
            return connection.execute(
                "SELECT value FROM rows WHERE id='one'"
            ).fetchone()[0]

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
        with sqlite3.connect(self.database) as connection:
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
