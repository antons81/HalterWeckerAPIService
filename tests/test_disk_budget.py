"""Disk reserve and owned build process cleanup.

Created by Anton on 2026-10-10.
"""

import signal
import subprocess
import os
import sys
import unittest
import contextlib
import io
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock, patch

from scripts.disk_budget import (
    GIB, MAX_INCREMENTAL_ADDITIONAL_BYTES, background_command, effective_budget_bytes,
    operation_context, run_guarded, terminate_build, _lock_paths, OperationLockUnavailable,
)


class DiskBudgetTests(unittest.TestCase):
    def run_fixture(self, free, status=0, minimum_gib=20):
        process = Mock(pid=12345)
        process.poll.return_value = status
        with patch("scripts.disk_budget.free_bytes", side_effect=free), \
             patch("scripts.disk_budget.subprocess.Popen", return_value=process) as start, \
             patch("scripts.disk_budget.os.killpg") as kill:
            result = run_guarded(["build"], Path("/tmp"), minimum_gib, interval=0)
        return result, process, start, kill

    def test_success_has_its_own_process_group(self):
        result, _process, start, kill = self.run_fixture([40 * GIB, 39 * GIB])
        self.assertEqual(result, 0)
        arguments = start.call_args.args
        options = start.call_args.kwargs
        self.assertEqual(arguments[0], background_command(["build"]))
        self.assertTrue(options["start_new_session"])
        self.assertEqual(options["env"]["PYTHONUNBUFFERED"], "1")
        kill.assert_not_called()

    def test_guarded_operation_emits_structured_start_and_pass(self):
        process = Mock(pid=12345)
        process.poll.return_value = 0
        output = io.StringIO()
        with patch("scripts.disk_budget.free_bytes", return_value=40 * GIB), \
             patch("scripts.disk_budget.subprocess.Popen", return_value=process), \
             patch.dict("os.environ", {
                 "HALTEWECKER_PIPELINE_OPERATION": "bootstrap",
                 "HALTEWECKER_PIPELINE_STAGE": "baseline-bootstrap",
                 "HALTEWECKER_PIPELINE_RELEASE_ID": "release-fixture",
             }), contextlib.redirect_stderr(output):
            result = run_guarded(["python3", "release_state.py"], Path("/tmp"), interval=0)
        self.assertEqual(result, 0)
        events = [json.loads(line.removeprefix("[Pipeline] "))
                  for line in output.getvalue().splitlines() if line.startswith("[Pipeline] ")]
        self.assertEqual([event["event"] for event in events], ["START", "PASS"])
        self.assertEqual(events[0]["operation"], "bootstrap")
        self.assertEqual(events[0]["releaseID"], "release-fixture")
        self.assertEqual(events[0]["stage"], "baseline-bootstrap")
        self.assertEqual(events[-1]["exitCode"], 0)

    def test_guarded_operation_emits_heartbeat_for_long_child(self):
        process = Mock(pid=12345)
        process.poll.side_effect = [None, 0, 0]
        output = io.StringIO()
        with patch("scripts.disk_budget.free_bytes", return_value=40 * GIB), \
             patch("scripts.disk_budget.subprocess.Popen", return_value=process), \
             patch("scripts.disk_budget.time.monotonic", side_effect=[0.0, 46.0, 47.0]), \
             patch("scripts.disk_budget.time.sleep"), contextlib.redirect_stderr(output):
            result = run_guarded(["python3", "importer.py"], Path("/tmp"), interval=0)
        self.assertEqual(result, 0)
        events = [json.loads(line.removeprefix("[Pipeline] "))
                  for line in output.getvalue().splitlines() if line.startswith("[Pipeline] ")]
        self.assertEqual([event["event"] for event in events], ["START", "HEARTBEAT", "PASS"])
        self.assertEqual(events[1]["operation"], "importer.py")
        self.assertEqual(events[1]["freeBytes"], 40 * GIB)

    def test_guarded_heartbeat_tracks_child_stage(self):
        output = io.StringIO()
        event = json.dumps({
            "event": "START",
            "operation": "sqlite-undo-capture",
            "stage": "native-write",
            "providerID": "provider-fixture",
        })
        command = [
            sys.executable,
            "-c",
            "import sys,time; "
            f"print('[Pipeline] {event}', file=sys.stderr, flush=True); "
            "time.sleep(1.2)",
        ]
        with patch("scripts.disk_budget.free_bytes", return_value=40 * GIB), \
             patch.dict("os.environ", {
                 "HALTEWECKER_PIPELINE_OPERATION": "incremental_pipeline_orchestrator",
                 "HALTEWECKER_PIPELINE_STAGE": "incremental-preflight",
             }), contextlib.redirect_stderr(output):
            result = run_guarded(
                command,
                Path("/tmp"),
                interval=0.01,
                heartbeat_seconds=1,
            )
        self.assertEqual(result, 0)
        events = [json.loads(line.removeprefix("[Pipeline] "))
                  for line in output.getvalue().splitlines() if line.startswith("[Pipeline] ")]
        heartbeat = next(event for event in events if event["event"] == "HEARTBEAT")
        self.assertEqual(heartbeat["stage"], "native-write")
        self.assertEqual(heartbeat["childOperation"], "sqlite-undo-capture")
        self.assertEqual(heartbeat["providerID"], "provider-fixture")

    def test_build_failure_is_propagated(self):
        result, *_ = self.run_fixture([30 * GIB, 30 * GIB], status=7)
        self.assertEqual(result, 7)

    def test_build_is_not_started_below_reserve_and_write_buffer(self):
        result, _process, start, _kill = self.run_fixture([24 * GIB])
        self.assertEqual(result, 75)
        start.assert_not_called()

    def test_budget_exhaustion_terminates_only_owned_process_group(self):
        result, process, _start, kill = self.run_fixture([30 * GIB, 24 * GIB])
        self.assertEqual(result, 75)
        kill.assert_called_once_with(process.pid, signal.SIGTERM)
        process.wait.assert_called_once_with(timeout=5)

    def test_planned_stage_peak_can_tighten_runtime_guard(self):
        process = Mock(pid=12345)
        process.poll.side_effect = [None, -signal.SIGTERM]
        observer = Mock()
        with patch("scripts.disk_budget.free_bytes", side_effect=[40 * GIB, 39 * GIB, 36 * GIB]), \
             patch("scripts.disk_budget.subprocess.Popen", return_value=process), \
             patch("scripts.disk_budget.os.killpg") as kill:
            result = run_guarded(
                ["build"], Path("/tmp"), interval=0,
                minimum_available_bytes=37 * GIB, observe_free=observer,
            )
        self.assertEqual(result, 75)
        self.assertEqual([entry.args[0] for entry in observer.call_args_list], [40 * GIB, 39 * GIB, 36 * GIB])
        kill.assert_called_once_with(process.pid, signal.SIGTERM)

    def test_failed_space_measurement_leaves_no_running_build(self):
        process = Mock(pid=12345)
        process.poll.return_value = None
        with patch("scripts.disk_budget.free_bytes", side_effect=[30 * GIB, OSError("unavailable")]), \
             patch("scripts.disk_budget.subprocess.Popen", return_value=process), \
             patch("scripts.disk_budget.os.killpg") as kill:
            with self.assertRaises(OSError):
                run_guarded(["build"], Path("/tmp"))
        kill.assert_called_once_with(process.pid, signal.SIGTERM)

    def test_stuck_build_is_killed_and_reaped(self):
        process = Mock(pid=12345)
        process.wait.side_effect = [subprocess.TimeoutExpired("build", 5), 0]
        with patch("scripts.disk_budget.os.killpg") as kill:
            terminate_build(process)
        self.assertEqual(kill.call_args_list[-1].args, (process.pid, signal.SIGKILL))
        self.assertEqual(process.wait.call_count, 2)

    def test_interruption_reaps_child_and_restores_signal_handlers(self):
        handlers = {signum: signal.getsignal(signum) for signum in (signal.SIGINT, signal.SIGTERM)}
        process = Mock(pid=12345)
        process.poll.return_value = None
        with patch("scripts.disk_budget.free_bytes", return_value=30 * GIB), \
             patch("scripts.disk_budget.subprocess.Popen", return_value=process), \
             patch("scripts.disk_budget.os.killpg") as kill, \
             patch("scripts.disk_budget.time.sleep", side_effect=InterruptedError("stop")):
            with self.assertRaises(InterruptedError):
                run_guarded(["build"], Path("/tmp"))
        kill.assert_called_once_with(process.pid, signal.SIGTERM)
        self.assertEqual({signum: signal.getsignal(signum) for signum in handlers}, handlers)

    def test_repeated_termination_during_cleanup_does_not_leak_child(self):
        process = Mock(pid=12345)
        process.poll.return_value = None
        def reap(timeout=None):
            self.assertEqual(signal.getsignal(signal.SIGTERM), signal.SIG_IGN)
            signal.raise_signal(signal.SIGTERM)
            return 0
        process.wait.side_effect = reap
        original = signal.getsignal(signal.SIGTERM)
        with patch("scripts.disk_budget.free_bytes", return_value=30 * GIB), \
             patch("scripts.disk_budget.subprocess.Popen", return_value=process), \
             patch("scripts.disk_budget.os.killpg") as kill, \
             patch("scripts.disk_budget.time.sleep", side_effect=InterruptedError("stop")):
            with self.assertRaises(InterruptedError):
                run_guarded(["build"], Path("/tmp"))
        kill.assert_called_once_with(process.pid, signal.SIGTERM)
        self.assertEqual(signal.getsignal(signal.SIGTERM), original)

    def test_floor_below_twenty_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "lower than 20"):
            run_guarded(["build"], Path("/tmp"), minimum_gib=19)

    def test_fifteen_gib_reserve_cannot_be_enabled_by_environment(self):
        with patch.dict("os.environ", {"HALTEWECKER_ALLOW_REDUCED_DISK_RESERVE": "1"}):
            with self.assertRaisesRegex(ValueError, "lower than 20"):
                self.run_fixture([40 * GIB], minimum_gib=15)

    def test_reserve_bypass_environment_is_ignored(self):
        with patch.dict("os.environ", {"HALTEWECKER_ALLOW_REDUCED_DISK_RESERVE": "1"}):
            with self.assertRaisesRegex(ValueError, "lower than 20"):
                run_guarded(["build"], Path("/tmp"), minimum_gib=14)


class BackgroundBuildPriorityTests(unittest.TestCase):
    def test_linux_build_uses_idle_io_and_low_cpu_priority(self):
        with patch("scripts.disk_budget.sys.platform", "linux"), \
             patch("scripts.disk_budget.shutil.which", side_effect=lambda name: "/usr/bin/" + name):
            self.assertEqual(background_command(["python3", "build.py"]),
                             ["/usr/bin/nice", "-n", "19", "--", "/usr/bin/ionice", "-c", "3", "--", "python3", "build.py"])

    def test_mac_build_does_not_require_linux_io_tool(self):
        with patch("scripts.disk_budget.sys.platform", "darwin"), \
             patch("scripts.disk_budget.shutil.which", return_value="/usr/bin/nice") as lookup:
            self.assertEqual(background_command(["build"]), ["/usr/bin/nice", "-n", "19", "--", "build"])
        lookup.assert_called_once_with("nice")

    def test_missing_linux_scheduler_fails_before_starting_build(self):
        with patch("scripts.disk_budget.sys.platform", "linux"), \
             patch("scripts.disk_budget.shutil.which", side_effect=["/usr/bin/nice", None]), \
             patch("scripts.disk_budget.free_bytes", return_value=30 * GIB), \
             patch("scripts.disk_budget.subprocess.Popen") as start:
            with self.assertRaisesRegex(RuntimeError, "ionice"):
                run_guarded(["build"], Path("/tmp"))
        start.assert_not_called()


class UnifiedOperationBudgetTests(unittest.TestCase):
    def test_effective_budget_uses_available_bytes_and_25_gib_reserve(self):
        self.assertEqual(effective_budget_bytes(100 * GIB), 70 * GIB)
        self.assertEqual(effective_budget_bytes(90 * GIB), 65 * GIB)
        self.assertEqual(effective_budget_bytes(24 * GIB), 0)
        self.assertEqual(MAX_INCREMENTAL_ADDITIONAL_BYTES, 70 * GIB)

    def test_runtime_threshold_is_reflected_in_the_usable_budget(self):
        from scripts.disk_budget import DiskBudgetExceeded, OperationBudget

        budget = OperationBudget(
            root=Path("/"),
            initial_available_bytes=95 * GIB,
            filesystem_device=0,
        )
        self.assertEqual(budget.effective_budget, 70 * GIB)
        self.assertEqual(budget.runtime_stop_threshold, 30 * GIB)
        self.assertEqual(budget.runtime_additional_budget, 65 * GIB)
        budget.observe(30 * GIB)
        with self.assertRaises(DiskBudgetExceeded):
            budget.observe(29 * GIB)

    def test_nested_context_reuses_one_lock_and_one_budget(self):
        with TemporaryDirectory(prefix="haltewecker-budget-lock-") as temporary:
            root = Path(temporary)
            lock_root = root / "locks"
            lock_paths = [lock_root / f"lock-{index}" for index in range(3)]
            env_value = os.pathsep.join(map(str, lock_paths))
            with patch.dict(os.environ, {"HALTEWECKER_INCREMENTAL_LOCK_PATHS": env_value}):
                with operation_context(root) as outer:
                    with operation_context(root) as nested:
                        self.assertIs(outer, nested)
                        self.assertEqual(nested.initial_available_bytes, outer.initial_available_bytes)
                    code = (
                        "import sys\n"
                        "from pathlib import Path\n"
                        "from scripts.disk_budget import operation_context, OperationLockUnavailable\n"
                        "try:\n"
                        "    with operation_context(Path(sys.argv[1])): pass\n"
                        "except OperationLockUnavailable:\n"
                        "    print('busy')\n"
                    )
                    child = subprocess.run(
                        [sys.executable, "-B", "-c", code, str(root)],
                        capture_output=True, text=True, env=os.environ.copy(), check=True,
                    )
                    self.assertIn("busy", child.stdout)

    def test_child_proves_inherited_lock_ownership_and_independent_child_is_blocked(self):
        with TemporaryDirectory(prefix="haltewecker-inherited-lock-") as temporary:
            root = Path(temporary)
            locks = [root / f"lock-{index}" for index in range(3)]
            environment = {"HALTEWECKER_INCREMENTAL_LOCK_PATHS": os.pathsep.join(map(str, locks))}
            code = "from scripts.disk_budget import operation_context; from pathlib import Path; import sys;\nwith operation_context(Path(sys.argv[1])): print('acquired')"
            with patch.dict(os.environ, environment):
                with operation_context(root) as budget:
                    inherited = os.environ | {"HALTEWECKER_INCREMENTAL_INHERITED_LOCK_FDS": ",".join(map(str, budget.lock_fds))}
                    result = subprocess.run([sys.executable, "-B", "-c", code, str(root)],
                                            env=inherited, pass_fds=budget.lock_fds, capture_output=True, text=True)
                    self.assertEqual(result.returncode, 0, result.stderr)
                    self.assertIn("acquired", result.stdout)
                    independent = subprocess.run([sys.executable, "-B", "-c", code, str(root)],
                                                 env=os.environ.copy(), capture_output=True, text=True)
                    self.assertNotEqual(independent.returncode, 0)
                    self.assertIn("already active", independent.stderr)
                    spoof = subprocess.run([sys.executable, "-B", "-c", code, str(root)],
                                           env=inherited, capture_output=True, text=True)
                    self.assertNotEqual(spoof.returncode, 0)

    def test_test_lock_override_cannot_replace_production_lock_set(self):
        configured = os.pathsep.join(("/tmp/lock-a", "/tmp/lock-b", "/tmp/lock-c"))
        with patch.dict(os.environ, {"HALTEWECKER_INCREMENTAL_LOCK_PATHS": configured}):
            with self.assertRaises(OperationLockUnavailable):
                _lock_paths(Path("/srv/haltewecker/data"))

    def test_preexisting_stage_inputs_share_the_same_70_gib_cap(self):
        with TemporaryDirectory(prefix="haltewecker-budget-input-") as temporary:
            root = Path(temporary)
            path = root / "prior-stage.bin"
            path.write_bytes(b"x" * 4096)
            linked = root / "prior-stage-link.bin"
            os.link(path, linked)
            allocated = path.stat().st_blocks * 512
            with patch("scripts.disk_budget.free_bytes", return_value=80 * GIB):
                from scripts.disk_budget import OperationBudget

                context = OperationBudget(
                    root=root,
                    initial_available_bytes=80 * GIB,
                    filesystem_device=root.stat().st_dev,
                    minimum_observed_available_bytes=80 * GIB,
                )
                accounted = context.account_paths((path, linked))
            self.assertEqual(accounted, allocated)
            self.assertEqual(context.preexisting_allocated_bytes, allocated)
            self.assertEqual(context.peak_additional_bytes, allocated)
            self.assertEqual(context.available_at_operation_entry_bytes, 80 * GIB)
            self.assertEqual(context.initial_available_bytes, 80 * GIB + allocated)

    def test_runtime_session_stops_owned_worker_before_crossing_reserve_or_cap(self):
        with TemporaryDirectory(prefix="haltewecker-budget-guard-") as temporary:
            root = Path(temporary)
            lock_root = root / "locks"
            env_value = os.pathsep.join(str(lock_root / f"lock-{index}") for index in range(3))
            process = Mock(pid=54321)
            process.poll.return_value = -signal.SIGTERM
            with patch.dict(os.environ, {"HALTEWECKER_INCREMENTAL_LOCK_PATHS": env_value}), \
                 patch("scripts.disk_budget.free_bytes", side_effect=[100 * GIB, 100 * GIB, 29 * GIB]), \
                 patch("scripts.disk_budget.subprocess.Popen", return_value=process), \
                 patch("scripts.disk_budget.os.killpg") as kill:
                with operation_context(root):
                    status = run_guarded(["worker"], root, interval=0)
            self.assertEqual(status, 75)
            kill.assert_called_once_with(process.pid, signal.SIGTERM)
