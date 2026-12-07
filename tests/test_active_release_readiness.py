"""Created by Anton Stremovskiy on 17.11.2026.

Regression tests for the static API activation gate executed inside the consumer.
"""

import io
import json
import os
import subprocess
import sys
import types
import unittest
from contextlib import redirect_stdout
from datetime import datetime, timedelta
from unittest import mock
from urllib.parse import parse_qs, urlsplit
from zoneinfo import ZoneInfo

from scripts import active_release_readiness as readiness


class RouteCapabilityTests(unittest.TestCase):
    @staticmethod
    def run_probe(api_module, transit_module):
        output = io.StringIO()
        with mock.patch.dict(sys.modules, {
            "routerecall_api": api_module,
            "routerecall_transit_revalidation": transit_module,
        }), mock.patch.dict(os.environ, {
            "ROUTERECALL_RELEASE_POINTER": "/data/haltewecker/current-release",
        }), redirect_stdout(output):
            try:
                exec(compile(readiness.ROUTE_CAPABILITY_PROBE, "<route-capability-probe>", "exec"), {})
            except SystemExit as error:
                if error.code not in (None, 0):
                    raise
        return output.getvalue().strip()

    def supported_modules(self):
        class TransitReleaseRepositoryPool:
            def repository(self):
                release = self.pointer.resolve()
                database = release / "departures.sqlite"
                stop_data = release / "stop-data"
                return database, stop_data

        namespace = {"TransitReleaseRepositoryPool": TransitReleaseRepositoryPool}
        exec(
            "def create_server(*, release_pointer=\"/data/haltewecker/current-release\"):\n"
            "    return TransitReleaseRepositoryPool(), {\"repository_pool\": True, \"push_subscriptions\": None}\n"
            "def serve():\n"
            "    return create_server()\n"
            "def do_GET(self):\n"
            "    return getattr(self, \"repository_pool\").repository()\n",
            namespace,
        )

        class RouteRecallHandler:
            do_GET = namespace["do_GET"]

        api = types.ModuleType("routerecall_api")
        api.TransitReleaseRepositoryPool = TransitReleaseRepositoryPool
        api.create_server = namespace["create_server"]
        api.serve = namespace["serve"]
        api.CURRENT_RELEASE_POINTER = "/data/haltewecker/current-release"
        api.RouteRecallHandler = RouteRecallHandler
        transit = types.ModuleType("routerecall_transit_revalidation")
        transit.TransitReleaseRepositoryPool = TransitReleaseRepositoryPool
        return api, transit

    def test_dynamic_capability_finds_repository_pool_inside_tuple_constant(self):
        api, transit = self.supported_modules()
        self.assertIn(("repository_pool", "push_subscriptions"), api.create_server.__code__.co_consts)
        self.assertEqual(self.run_probe(api, transit), "supported")

    def test_old_image_without_release_pool_is_explicitly_unsupported(self):
        api = types.ModuleType("routerecall_api")
        transit = types.ModuleType("routerecall_transit_revalidation")
        self.assertEqual(self.run_probe(api, transit), "unsupported")

    def test_unrecognized_pool_layout_is_unknown_and_fails_closed(self):
        api, transit = self.supported_modules()

        def create_server_without_pool():
            return {"other": True}

        api.create_server = create_server_without_pool
        self.assertEqual(self.run_probe(api, transit), "unknown")

    def test_release_pointer_mismatch_is_unknown_and_fails_closed(self):
        api, transit = self.supported_modules()
        api.CURRENT_RELEASE_POINTER = "/data/haltewecker/releases/pinned"
        self.assertEqual(self.run_probe(api, transit), "unknown")

    def test_route_capability_command_returns_unknown_on_inspection_failure(self):
        failure = subprocess.CompletedProcess(["docker", "exec"], 1, "", "")
        with mock.patch.object(readiness.subprocess, "run", return_value=failure):
            self.assertEqual(readiness.route_capability("routerecall-api"), "unknown")


class StaticReadinessTests(unittest.TestCase):
    def setUp(self):
        self.start = datetime(2026, 11, 17, tzinfo=ZoneInfo("Europe/Vienna"))
        self.end = self.start + timedelta(days=1)
        self.line_times = {"U1": self.start + timedelta(hours=10), "U3": self.start + timedelta(hours=11)}
        self.unscheduled_stops = set()
        self.missing_sql_lines = set()
        self.missing_api_lines = set()
        self.empty_api_stops = set()
        self.requests = []
        self.release_id = "fixture-release"
        self.http_status = 200

    def expectation(self, database_path, city, stop, limit, required_lines):
        self.assertEqual(database_path, "/data/current-release/departures.sqlite")
        scheduled = stop not in self.unscheduled_stops
        lines = {line: self.line_times[line].timestamp() for line in required_lines
                 if line not in self.missing_sql_lines} if scheduled else {}
        return self.start, self.end, "Europe/Vienna", scheduled, 0.001, lines

    def request(self, url, **kwargs):
        self.requests.append(url)
        path = urlsplit(url).path
        if path.endswith("/health"):
            payload = {"database": {"releaseID": self.release_id}}
        elif path.endswith(".json"):
            payload = [{"id": "fixture-stop"}]
        else:
            parameters = parse_qs(urlsplit(url).query)
            stop = parameters["stopID"][0]
            start = datetime.fromisoformat(parameters["from"][0])
            end = datetime.fromisoformat(parameters["to"][0])
            departures = [] if stop in self.empty_api_stops or stop in self.unscheduled_stops else [
                {"line": line, "when": value.isoformat()} for line, value in self.line_times.items()
                if line not in self.missing_api_lines and start <= value <= end
            ]
            payload = {"departures": departures}
        response = io.BytesIO(json.dumps(payload).encode())
        response.status = self.http_status
        return response

    def run_probe(self, purpose=None):
        # Execute the real embedded HTTP gate; SQL expectation has separate integration
        # coverage in test_nightly_activation using an actual SQLite fixture.
        self.assertTrue(readiness.STATIC_PROBE.startswith(readiness.LEGACY_SMOKE_EXPECTATION))
        probe = readiness.STATIC_PROBE[len(readiness.LEGACY_SMOKE_EXPECTATION):]
        api = types.ModuleType("static_departures_api")
        api.departure_datetime = lambda row, zone: datetime.fromisoformat(row["when"])
        namespace = {"smoke_expectation": self.expectation, "datetime": datetime,
                     "timedelta": timedelta, "ZoneInfo": ZoneInfo}
        environment = {"DEPARTURES_DATABASE": "/data/current-release/departures.sqlite",
                       "HALTEWECKER_STATIC_DEPARTURES_PROVIDER_IDS": ""}
        if purpose is not None:
            environment["HALTEWECKER_READINESS_PURPOSE"] = purpose
        with mock.patch.dict(sys.modules, {"static_departures_api": api}), \
                mock.patch.dict(os.environ, environment, clear=True), \
                mock.patch.object(sys, "argv", ["probe", "fixture-release", ""]), \
                mock.patch("urllib.request.urlopen", side_effect=self.request), mock.patch("builtins.print") as output:
            exec(compile(probe, "<static-readiness-probe>", "exec"), namespace)
        return output

    def test_success_requires_vienna_and_both_u1_u3_api_matches(self):
        self.run_probe()
        route_requests = [url for url in self.requests if "limit=100" in url]
        self.assertEqual(len(route_requests), 2)

    def test_missing_required_vienna_schedule_fails_for_each_stop(self):
        for stop in ("at:49:1876:0:1", "at:49:1320:5"):
            with self.subTest(stop=stop):
                self.unscheduled_stops = {stop}
                with self.assertRaisesRegex(RuntimeError, "missing required Vienna departures"):
                    self.run_probe()

    def test_missing_either_required_sql_line_fails(self):
        for missing in ({"U1"}, {"U3"}, {"U1", "U3"}):
            with self.subTest(missing=missing):
                self.missing_sql_lines = missing
                with self.assertRaisesRegex(RuntimeError, "missing required Vienna scheduled lines"):
                    self.run_probe()

    def test_empty_vienna_api_board_fails_even_with_valid_sql_schedule(self):
        self.empty_api_stops = {"at:49:1320:5"}
        with self.assertRaisesRegex(RuntimeError, "empty departures response"):
            self.run_probe()

    def test_missing_required_api_line_fails(self):
        self.missing_api_lines = {"U3"}
        with self.assertRaisesRegex(RuntimeError, "scheduled Wien line is missing from API board: U3"):
            self.run_probe()

    def test_unscheduled_optional_helsinki_stop_keeps_existing_behavior(self):
        self.unscheduled_stops = {"fi-hsl:1040401"}
        self.run_probe()

    def test_wrong_release_still_fails_before_departures(self):
        self.release_id = "stale-release"
        with self.assertRaisesRegex(RuntimeError, "runtime release mismatch"):
            self.run_probe()


    def test_existing_vienna_gap_allows_baseline_and_rollback_but_rejects_candidate(self):
        self.unscheduled_stops = {"at:49:1876:0:1", "at:49:1320:5"}
        for purpose in ("baseline", "rollback"):
            with self.subTest(purpose=purpose):
                output = self.run_probe(purpose)
                self.assertIn("status=WARN", str(output.call_args_list))
                self.assertIn("purpose=" + purpose, str(output.call_args_list))
        for purpose in (None, "candidate"):
            with self.subTest(purpose=purpose), self.assertRaisesRegex(RuntimeError, "missing required Vienna departures"):
                self.run_probe(purpose)

    def test_missing_sql_line_allows_existing_release_only(self):
        self.missing_sql_lines = {"U3"}
        for purpose in ("baseline", "rollback"):
            with self.subTest(purpose=purpose):
                self.run_probe(purpose)
        with self.assertRaisesRegex(RuntimeError, "missing required Vienna scheduled lines: U3"):
            self.run_probe("candidate")

    def test_existing_roles_still_require_api_departures_present_in_sql(self):
        self.empty_api_stops = {"at:49:1320:5"}
        for purpose in ("baseline", "rollback"):
            with self.subTest(purpose=purpose), self.assertRaisesRegex(RuntimeError, "empty departures response"):
                self.run_probe(purpose)

    def test_existing_roles_still_require_api_match_for_each_scheduled_line(self):
        self.missing_sql_lines = {"U3"}
        self.missing_api_lines = {"U1"}
        for purpose in ("baseline", "rollback"):
            with self.subTest(purpose=purpose), self.assertRaisesRegex(RuntimeError, "scheduled Wien line is missing from API board: U1"):
                self.run_probe(purpose)

    def test_existing_roles_still_reject_wrong_release(self):
        self.release_id = "wrong-release"
        for purpose in ("baseline", "rollback"):
            with self.subTest(purpose=purpose), self.assertRaisesRegex(RuntimeError, "runtime release mismatch"):
                self.run_probe(purpose)

    def test_all_roles_require_http_200(self):
        self.http_status = 503
        for purpose in ("candidate", "baseline", "rollback"):
            with self.subTest(purpose=purpose), self.assertRaisesRegex(RuntimeError, "endpoint did not return HTTP 200"):
                self.run_probe(purpose)

    def test_unknown_purpose_fails_closed(self):
        with self.assertRaisesRegex(RuntimeError, "invalid readiness purpose"):
            self.run_probe("typo")

    def test_cli_forwards_explicit_purpose_and_defaults_to_candidate(self):
        for purpose in (None, "candidate", "baseline", "rollback"):
            arguments = ["readiness", "haltewecker", "--container", "fixture-api", "--release-id", "fixture-release"]
            if purpose is not None:
                arguments += ["--purpose", purpose]
            with self.subTest(purpose=purpose), mock.patch.object(sys, "argv", arguments), \
                    mock.patch.object(readiness, "docker", return_value="PASS") as docker, mock.patch("builtins.print"):
                readiness.main()
            parameters = docker.call_args.args
            self.assertIn("HALTEWECKER_READINESS_PURPOSE=" + (purpose or "candidate"), parameters)
            self.assertIn("HALTEWECKER_EXPECTED_RUNTIME_MODE=legacy", parameters)
            self.assertIn(readiness.STATIC_PROBE, parameters)


if __name__ == "__main__":
    unittest.main()
