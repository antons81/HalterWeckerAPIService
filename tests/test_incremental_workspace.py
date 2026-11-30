"""Only collect marked workspaces after the last inherited lease closes."""

import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from scripts.incremental_workspace import collect, workspace


class WorkspaceTests(unittest.TestCase):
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
