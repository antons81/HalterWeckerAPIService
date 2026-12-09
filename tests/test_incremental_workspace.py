"""Only collect marked workspaces after the last inherited lease closes."""

import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from scripts.incremental_workspace import collect, workspace


class WorkspaceTests(unittest.TestCase):
    def _create_stale_owned(self, parent: Path, name: str) -> Path:
        directory = parent / name
        directory.mkdir()
        value = directory.stat()
        (directory / ".incremental-lease").write_text(
            json.dumps([directory.name, value.st_dev, value.st_ino]), encoding="utf-8",
        )
        return directory

    def test_live_nested_worker_and_unknown_directory_survive_collection(self):
        with tempfile.TemporaryDirectory() as root:
            parent = Path(root)
            unknown = parent / ".phase3-sqlite-unknown"
            unknown.mkdir()
            code = """
import subprocess,sys
from pathlib import Path
from scripts.incremental_workspace import workspace
with workspace(Path(sys.argv[1]), '.phase41-release-') as (outer, _):
    with workspace(outer, '.phase3-sqlite-') as (inner, lease):
        child = subprocess.Popen([sys.executable, '-B', '-c', 'import time; time.sleep(60)'],
                                 pass_fds=(lease,))
        print(outer, child.pid, flush=True)
        child.wait()
"""
            process = subprocess.Popen([sys.executable, "-B", "-c", code, root], stdout=subprocess.PIPE, text=True)
            child = None
            try:
                directory, child = process.stdout.readline().strip().rsplit(" ", 1)
                process.kill()
                process.wait(timeout=5)
                collect(parent)
                self.assertTrue(Path(directory).is_dir())
                import os
                import signal
                import time

                os.kill(int(child), signal.SIGKILL)
                child = None
                for _ in range(50):
                    collect(parent)
                    if not Path(directory).exists():
                        break
                    time.sleep(.02)
                self.assertFalse(Path(directory).exists())
                self.assertTrue(unknown.is_dir())
            finally:
                if child is not None:
                    import os
                    import signal

                    os.kill(int(child), signal.SIGKILL)
                if process.poll() is None:
                    process.kill()
                    process.wait(timeout=5)
                process.stdout.close()

    def test_recovers_phase2_and_detached_geometry_orphans_but_preserves_unknown_and_release_paths(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            artifacts = self._create_stale_owned(root, ".phase2-artifacts-orphan")
            geometry = self._create_stale_owned(root, ".detached-geometry-orphan")
            unknown = root / ".phase2-artifacts-unmarked"
            unknown.mkdir()

            releases = root / "releases"
            releases.mkdir()
            retained = self._create_stale_owned(releases, ".phase41-release-retained")

            collect(root)

            self.assertFalse(artifacts.exists())
            self.assertFalse(geometry.exists())
            self.assertTrue(unknown.exists())
            collect(releases)
            self.assertTrue(retained.exists())

    def test_recovers_abandoned_workspace_without_pid_metadata(self):
        with tempfile.TemporaryDirectory() as temporary:
            parent = Path(temporary)
            directory = self._create_stale_owned(parent, ".phase2-artifacts-no-pid")
            marker = json.loads((directory / ".incremental-lease").read_text(encoding="utf-8"))
            self.assertEqual(len(marker), 3)
            collect(parent)
            self.assertFalse(directory.exists())

    def test_preserves_workspace_when_mount_inventory_is_uncertain(self):
        with tempfile.TemporaryDirectory() as temporary:
            parent = Path(temporary)
            directory = self._create_stale_owned(parent, ".detached-geometry-uncertain")
            with patch("scripts.incremental_workspace._contains_mount", return_value=True):
                collect(parent)
            self.assertTrue(directory.is_dir())

    def test_workspace_is_removed_after_enospc_style_exception(self):
        with tempfile.TemporaryDirectory() as temporary:
            parent = Path(temporary)
            with self.assertRaises(OSError):
                with workspace(parent, ".phase2-artifacts-") as (directory, _lease):
                    candidate = directory / "partial-candidate"
                    candidate.write_text("partial", encoding="utf-8")
                    raise OSError("no space left on device")
            self.assertEqual(list(parent.iterdir()), [])
