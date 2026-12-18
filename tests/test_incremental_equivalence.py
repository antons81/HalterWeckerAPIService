"""Frozen local full/incremental equivalence and sequential update checks.

Created by Anton on 2026-11-30.
"""

from __future__ import annotations

import json
import os
import shutil
import signal
import sqlite3
import subprocess
import sys
import unittest
import time
import zipfile
from collections import Counter
from contextlib import closing
from datetime import date, timedelta
from pathlib import Path
from urllib.parse import quote, urlencode
from unittest.mock import patch

from scripts import import_static_departures_database as full_import
from scripts import incremental_unified_sqlite as stage
from scripts import incremental_artifacts as artifacts
from tests import test_incremental_artifacts as artifact_fixtures
from tests import test_incremental_unified_sqlite as fixtures
from tests.test_incremental_build_planner import sha, window

ROOT = Path(__file__).resolve().parents[1]
ROUTERECALL = Path(os.environ.get("HALTEWECKER_ROUTERECALL_CHECKOUT", ROOT.with_name("RouteRecallAPI"))).resolve()
VOLATILE = {"databaseVersion", "releaseID", "generatedAt"}


def sqlite_content(path):
    """Compare SQLite values (including multiplicity) and schema SQL, ignoring physical layout."""
    with closing(stage.open_readonly(path)) as database:
        self_check = database.execute("PRAGMA integrity_check").fetchall()
        if self_check != [("ok",)] or list(database.execute("PRAGMA foreign_key_check")):
            raise AssertionError("candidate failed integrity checks")
        layout = stage.schema(database)
        contents = {}
        for kind, name, _, _ in layout:
            if kind != "table":
                continue
            escaped = name.replace('"', '""')
            rows = database.execute(f'SELECT * FROM "{escaped}"')
            contents[name] = Counter(row for row in rows if name != "metadata" or row[0] not in VOLATILE)
        return layout, contents


def fixture(test):
    case = fixtures.UnifiedSQLiteTests("test_noop_and_preserved_stale")
    test.addCleanup(case.doCleanups)
    case.setUp()
    return case


def freeze_dates(first="2026-11-30", last="2026-12-14"):
    start, end = date.fromisoformat(first), date.fromisoformat(last)
    return [start + timedelta(days=offset) for offset in range(-2, (end - start).days + 1)]


def comparable(value):
    if isinstance(value, dict):
        return {key: comparable(item) for key, item in value.items() if key not in VOLATILE | {"fetchedAt"}}
    if isinstance(value, list):
        return [comparable(item) for item in value]
    return value


def bridge(board_root: Path, package_root: Path, database: Path, query_paths: list[str], consumer: str) -> dict:
    if not board_root.is_dir():
        raise unittest.SkipTest(f"local consumer checkout missing: {board_root}")
    command = [sys.executable, "-B", str(ROOT / "tests/incremental_fixture_api.py"),
               consumer, str(database), str(package_root), json.dumps(query_paths)]
    env = os.environ | {
        "PYTHONPATH": os.pathsep.join((str(board_root), str(board_root / "services"), str(board_root / "scripts"), os.environ.get("PYTHONPATH", ""))),
        "ROUTERECALL_GTFS_V1_ADAPTER": "0", "ROUTERECALL_DISRUPTIONS_ENABLED": "0",
    }
    # Put the requested consumer first, without importing the other checkout's services.
    result = subprocess.run(command, cwd=board_root, env=env, capture_output=True, text=True, timeout=25)
    if result.returncode:
        raise AssertionError(f"{consumer} fixture API failed: {result.stderr[-3500:]}")
    return json.loads(result.stdout)


def pipeline_cli(mode, arguments):
    command = ["bash", str(ROOT / "scripts/run_stop_data_pipeline.sh"), mode,
               "--data-root", str(arguments.data_root), "--inputs", str(arguments.inputs)]
    if mode != "--plan-incremental":
        command += ["--output", str(arguments.output)]
    result = subprocess.run(command, cwd=ROOT, capture_output=True, text=True, timeout=30)
    if result.returncode:
        raise AssertionError(f"{mode} failed: {result.stderr[-3000:]} {result.stdout[-1500:]}")
    return json.loads(result.stdout.splitlines()[-1])


def berlin_packages(root):
    (root / "stops").mkdir(parents=True)
    city = {"id": "berlin", "name": "Berlin", "country": "DE", "url": "stops/berlin.json"}
    stops = [
        {"id": "s1", "name": "Central", "latitude": 52.52, "longitude": 13.40},
        {"id": "s2", "name": "Terminal", "latitude": 52.53, "longitude": 13.41},
    ]
    (root / "stops/berlin.json").write_text(json.dumps(stops))
    (root / "manifest.json").write_text(json.dumps({"cities": [city], "version": "frozen", "releaseID": "fixture"}))
    (root / "cities.json").write_text(json.dumps([city]))


class CanonicalEquivalenceTests(unittest.TestCase):
    def canonical(self, f, target, packages):
        config = f.root / "cities.json"
        swiss = f.root / "swiss.json"
        aliases = f.root / "aliases.json"
        config.write_text(json.dumps([{"id": "berlin", "name": "Berlin", "latitude": 52.52,
                                       "longitude": 13.40, "radiusMeters": 12000}]))
        aliases.write_text(json.dumps({"berlin-test": "berlin"}))
        args = ["canonical", "--gtfs-url", str(f.root / f.sources["germany"]["path"]),
                "--stop-data", str(packages), "--next", str(target), "--release-id", "fixture-comparison",
                "--cities", str(config), "--swiss-cities", str(swiss), "--city-id-aliases", str(aliases)]
        with patch.object(sys, "argv", args), patch.object(full_import, "service_window", return_value=freeze_dates()):
            full_import.main()

    def test_germany_scoped_update_matches_full_build_and_both_apis(self):
        f = fixture(self)
        f.sources = {"germany": f.sources["germany"]}
        packages = f.root / "stop-data"
        berlin_packages(packages)
        self.canonical(f, f.db, packages)
        f.save_baseline()
        f.baseline_sha = fixtures.content(f.db)
        f.set_feed("germany", 6, "updated")
        source = f.sources["germany"]
        archive = f.root / source["path"]
        with zipfile.ZipFile(archive, "a") as feed:
            feed.writestr("transfers.txt", "from_stop_id,to_stop_id,transfer_type,min_transfer_time\ns1,s2,2,180\n")
            feed.writestr("pathways.txt", "pathway_id,from_stop_id,to_stop_id,pathway_mode,is_bidirectional\np,s1,s2,1,1\n")
        source["sha256"] = fixtures.content(archive)
        f.write_inputs()
        f.args.output = f.root / "fixture-comparison"
        scoped_report = stage.execute(f.args)
        self.assertEqual(scoped_report["status"], "DETACHED_READY")
        self.assertEqual(scoped_report["plan"]["operation"], stage.Operation.SCOPED_UPDATE)
        self.assertEqual(fixtures.content(f.db), f.baseline_sha)
        self.assertEqual(f.pointer.readlink(), Path("releases/baseline"))
        canonical = f.root / "canonical" / stage.DATABASE
        self.canonical(f, canonical, packages)
        full_schema, full_tables = sqlite_content(canonical)
        scoped_schema, scoped_tables = sqlite_content(f.args.output / stage.DATABASE)
        self.assertEqual(full_schema, scoped_schema)
        self.assertEqual(set(full_tables), set(scoped_tables))
        for table in full_tables:
            with self.subTest(table=table):
                self.assertEqual(full_tables[table], scoped_tables[table])
        bounds = {"cityID": "berlin", "stopID": "s1", "from": "2026-12-01T00:00:00+01:00",
                  "to": "2026-12-01T01:00:00+01:00"}
        requests = [
            "/static-departures/board?" + urlencode(bounds),
            "/static-departures/lines?" + urlencode({"cityID": "berlin-test", "stopID": "s1"}),
            "/static-departures/trip?" + urlencode({"cityID": "berlin", "tripID": "t0", "serviceDate": "2026-11-30"}),
            "/static-stop-data/stops/berlin.json",
            "/static-stop-data/cities.json",
        ]
        full = bridge(ROOT, packages, canonical, requests, "haltewecker")
        rebuilt = bridge(ROOT, packages, f.args.output / stage.DATABASE, requests, "haltewecker")
        self.assertEqual(comparable(full["responses"]), comparable(rebuilt["responses"]))
        self.assertTrue(all(item[0] == 200 for item in full["responses"]))
        self.assertTrue(full["responses"][0][1]["departures"])
        requests = ["/routerecall/v1/cities?query=Berlin", "/routerecall/v1/lines/search?city=Berlin&line=7",
                    "/routerecall/v1/lines/r", "/routerecall/v1/lines/r/geometry?city=Berlin"]
        full = bridge(ROUTERECALL, packages, canonical, requests, "routerecall")
        rebuilt = bridge(ROUTERECALL, packages, f.args.output / stage.DATABASE, requests, "routerecall")
        self.assertEqual(comparable(full["responses"]), comparable(rebuilt["responses"]))
        self.assertTrue(all(item[0] == 200 for item in full["responses"]))
        line = full["responses"][1][1]["lines"][0]
        pattern_id = quote(line["patterns"][0]["id"], safe="")
        pattern = f"/routerecall/v1/lines/r/patterns/{pattern_id}?city=Berlin"
        full_pattern = bridge(ROUTERECALL, packages, canonical, [pattern], "routerecall")
        rebuilt_pattern = bridge(ROUTERECALL, packages, f.args.output / stage.DATABASE, [pattern], "routerecall")
        self.assertEqual(comparable(full_pattern["responses"]), comparable(rebuilt_pattern["responses"]))
        self.assertEqual(full_pattern["responses"][0][0], 200)
        self.assertTrue(full["responses"][3][1]["patterns"])


class IsolatedExternalConsumerEquivalenceTests(unittest.TestCase):
    def test_supported_scoped_update_matches_both_consumer_apis(self):
        f = fixture(self)
        provider = "poland-poznan"
        adapter = f.registry[provider]
        city = stage.load_external_cities(adapter["source"], ROOT)[0]
        city_id, city_name = city["id"], city["name"]
        fixtures.PROVIDERS[provider] = [city_id]
        self.addCleanup(fixtures.PROVIDERS.pop, provider)
        f.sources = {}
        f.set_feed(provider, 4, "equivalence-baseline")
        f.db.unlink()
        f.make_full(f.db, f.sources)
        f.save_baseline()
        f.baseline_sha = fixtures.content(f.db)
        f.set_feed(provider, 7, "equivalence-update")
        f.write_inputs()
        result = f.build()
        self.assertEqual(result["plan"]["sources"][provider]["operation"], "SCOPED_UPDATE")

        full = f.root / "frozen-reference.sqlite"
        f.make_full(full, f.sources)
        with sqlite3.connect(full) as database:
            database.execute("INSERT INTO metadata(key,value) VALUES('releaseID',?)", (f.output.name,))
        packages = f.root / "packages"
        (packages / "stops").mkdir(parents=True)
        city_entry = {"id": city_id, "name": city_name, "country": city.get("country", "PL"),
                      "url": f"stops/{city_id}.json"}
        stops = [
            {"id": adapter["stopPrefix"] + "s1", "name": "Central", "latitude": 52.4, "longitude": 16.9},
            {"id": adapter["stopPrefix"] + "s2", "name": "Terminal", "latitude": 52.41, "longitude": 16.9},
        ]
        (packages / f"stops/{city_id}.json").write_text(json.dumps(stops))
        (packages / "manifest.json").write_text(json.dumps({
            "version": "frozen", "releaseID": "fixture", "cities": [city_entry],
        }))
        (packages / "cities.json").write_text(json.dumps([city_entry]))
        stop_id = adapter["stopPrefix"] + "s1"
        board = "/static-departures/board?" + urlencode({
            "cityID": city_id, "stopID": stop_id, "from": "2026-12-02T00:00:00+01:00",
            "to": "2026-12-02T01:00:00+01:00",
        })
        haltewecker_requests = [
            board,
            "/static-departures/lines?" + urlencode({"cityID": city_id, "stopID": stop_id}),
            "/static-departures/trip?" + urlencode({
                "cityID": city_id, "tripID": adapter["identifierPrefix"] + "t0", "serviceDate": "2026-12-01",
            }),
            f"/static-stop-data/stops/{city_id}.json",
            "/static-stop-data/cities.json",
        ]
        expected = bridge(ROOT, packages, full, haltewecker_requests, "haltewecker")
        actual = bridge(ROOT, packages, f.output / stage.DATABASE, haltewecker_requests, "haltewecker")
        self.assertEqual(comparable(expected["responses"]), comparable(actual["responses"]))
        self.assertTrue(all(status == 200 for status, _ in actual["responses"]))
        route_id = quote(adapter["identifierPrefix"] + "r", safe="")
        routerecall_requests = [
            "/routerecall/v1/cities?query=" + quote(city_name),
            "/routerecall/v1/lines/search?" + urlencode({"city": city_name, "line": "7"}),
            f"/routerecall/v1/lines/{route_id}",
        ]
        expected = bridge(ROUTERECALL, packages, full, routerecall_requests, "routerecall")
        actual = bridge(ROUTERECALL, packages, f.output / stage.DATABASE, routerecall_requests, "routerecall")
        self.assertEqual(comparable(expected["responses"]), comparable(actual["responses"]))
        self.assertTrue(all(status == 200 for status, _ in actual["responses"]))


class AgencyFilteredConsumerEquivalenceTests(unittest.TestCase):
    def test_mbta_scoped_update_matches_both_consumer_apis(self):
        f = fixture(self)
        provider = "mbta-boston"
        adapter = f.registry[provider]
        city = stage.load_external_cities(adapter["source"], ROOT)[0]
        city_id, city_name = city["id"], city["name"]
        previous_cities = fixtures.PROVIDERS.get(provider)
        fixtures.PROVIDERS[provider] = [
            item["id"] for item in stage.load_external_cities(adapter["source"], ROOT)
        ]
        self.addCleanup(
            lambda: fixtures.PROVIDERS.pop(provider, None)
            if previous_cities is None else fixtures.PROVIDERS.__setitem__(provider, previous_cities)
        )
        f.sources = {}
        f.set_feed(provider, 3, "mbta-api-baseline", agency="1", other_agency="9")
        f.db.unlink()
        f.make_full(f.db, f.sources)
        f.save_baseline()
        f.baseline_sha = fixtures.content(f.db)
        f.set_feed(provider, 5, "mbta-api-update", agency="1", other_agency="9")
        f.write_inputs()
        report = f.build()
        self.assertEqual(report["plan"]["sources"][provider]["operation"], "SCOPED_UPDATE")

        full = f.root / "mbta-api-full.sqlite"
        f.make_full(full, f.sources)
        with sqlite3.connect(full) as database:
            database.execute("INSERT INTO metadata(key,value) VALUES('releaseID',?)", (f.output.name,))
        packages = f.root / "mbta-api-packages"
        (packages / "stops").mkdir(parents=True)
        city_entry = {
            "id": city_id,
            "name": city_name,
            "country": city.get("country", "US"),
            "url": f"stops/{city_id}.json",
        }
        stops = [
            {"id": adapter["stopPrefix"] + "s1", "name": "Central", "latitude": 42.35,
             "longitude": -71.06},
            {"id": adapter["stopPrefix"] + "s2", "name": "Terminal", "latitude": 42.36,
             "longitude": -71.06},
        ]
        (packages / f"stops/{city_id}.json").write_text(json.dumps(stops))
        (packages / "manifest.json").write_text(json.dumps({
            "version": "frozen", "releaseID": "fixture", "cities": [city_entry],
        }))
        (packages / "cities.json").write_text(json.dumps([city_entry]))
        stop_id = adapter["stopPrefix"] + "s1"
        board = "/static-departures/board?" + urlencode({
            "cityID": city_id, "stopID": stop_id, "from": "2026-12-02T00:00:00-05:00",
            "to": "2026-12-02T01:00:00-05:00",
        })
        haltewecker_requests = [
            board,
            "/static-departures/lines?" + urlencode({"cityID": city_id, "stopID": stop_id}),
            "/static-departures/trip?" + urlencode({
                "cityID": city_id, "tripID": adapter["identifierPrefix"] + "t0",
                "serviceDate": "2026-12-01",
            }),
        ]
        expected = bridge(ROOT, packages, full, haltewecker_requests, "haltewecker")
        actual = bridge(ROOT, packages, f.output / stage.DATABASE, haltewecker_requests, "haltewecker")
        self.assertEqual(comparable(expected["responses"]), comparable(actual["responses"]))
        self.assertTrue(all(status == 200 for status, _ in actual["responses"]))
        self.assertTrue(actual["responses"][0][1]["departures"])

        route_id = quote(adapter["identifierPrefix"] + "r", safe="")
        routerecall_requests = [
            "/routerecall/v1/cities?query=" + quote(city_name),
            "/routerecall/v1/lines/search?" + urlencode({"city": city_name, "line": "7"}),
            f"/routerecall/v1/lines/{route_id}",
        ]
        expected = bridge(ROUTERECALL, packages, full, routerecall_requests, "routerecall")
        actual = bridge(ROUTERECALL, packages, f.output / stage.DATABASE, routerecall_requests, "routerecall")
        self.assertEqual(comparable(expected["responses"]), comparable(actual["responses"]))
        self.assertTrue(all(status == 200 for status, _ in actual["responses"]))


class InternationalWindowTests(unittest.TestCase):
    def test_austria_calendar_and_finland_merge_group_updates_fail_closed(self):
        f = fixture(self)
        key = "finland-hsl"
        adapter = f.registry[key]
        fixtures.PROVIDERS[key] = [city["id"] for city in stage.load_external_cities(adapter["source"], ROOT)]
        self.addCleanup(fixtures.PROVIDERS.pop, key)
        f.set_feed(key)
        f.db.unlink()
        f.make_full(f.db, f.sources)
        f.save_baseline()
        f.baseline_sha = fixtures.content(f.db)
        f.set_feed(key, 4, "helsinki-update")
        f.sources["vor"]["requiredWindow"] = window("2026-12-01", "2026-12-16")
        f.write_inputs()
        with self.assertRaisesRegex(stage.BuildBlocked, "full rebuild required"):
            stage.execute(f.args)
        self.assertEqual(fixtures.content(f.db), f.baseline_sha)
        self.assertFalse(f.output.exists())
        self.assertEqual(f.pointer.readlink(), Path("releases/baseline"))
        packages = f.root / "packages"
        packages.mkdir()
        (packages / "manifest.json").write_text('{"cities":[]}')
        requests = []
        for city, stop, offset in (("wien", "austrian-s1", "+01:00"), ("helsinki", "fi-hsl:s1", "+02:00")):
            requests.append("/static-departures/board?" + urlencode({
                "cityID": city, "stopID": stop, "from": f"2026-12-02T00:00:00{offset}",
                "to": f"2026-12-02T01:00:00{offset}",
            }))
        actual = bridge(ROOT, packages, f.db, requests, "haltewecker")["responses"]
        for status, payload in actual:
            self.assertEqual(status, 200)
            self.assertTrue(payload["departures"])


class DetachedIntegrationTests(unittest.TestCase):
    def test_phase2_receipt_feeds_phase3_and_matches_clean_artifact_seed(self):
        art = artifact_fixtures.ReuseTests("test_noop_http_304_200_same_hash_and_preserved_stale")
        self.addCleanup(art.doCleanups)
        art.setUp()
        sql = fixture(self)
        sql.sources = art.payload["sources"]
        for provider, entry in sql.sources.items():
            raw_path = art.root / entry["path"]
            shutil.copyfile(raw_path, sql.root / entry["path"])
            members = sql.root / f"{provider}-phase4.json"
            prefix = sql.registry[provider]["stopPrefix"]
            city = fixtures.PROVIDERS[provider][0]
            members.write_text(json.dumps({city: [prefix + "s1", prefix + "s2"]}))
            entry["sqliteMemberships"] = {"path": members.name, "sha256": fixtures.content(members)}
        sql.db.unlink()
        sql.make_full(sql.db, sql.sources)
        sql.save_baseline()
        sql.baseline_sha = fixtures.content(sql.db)
        art.change("cta-chicago")
        original = art.root / sql.sources["cta-chicago"]["path"]
        shutil.copyfile(original, sql.root / original.name)

        preflight = pipeline_cli("--plan-incremental", art.args)
        self.assertTrue(preflight["ready"])
        self.assertEqual(preflight["operation"], "SCOPED_UPDATE")
        self.assertFalse(art.args.output.exists())
        scoped = pipeline_cli("--reuse-artifacts", art.args)
        self.assertEqual(scoped["artifactWork"], {"cta-chicago": "SCOPED_UPDATE", "stm-montreal": "REUSE"})
        output = art.args.output
        art.args.seed = True
        art.args.output = art.root / "fresh-artifacts"
        artifacts.execute(art.args)
        fresh = art.args.output
        comparison = []
        for path in sorted((output / "phase2-artifacts").rglob("*")):
            if path.is_file():
                relative = path.relative_to(output)
                peer = fresh / relative
                if path.suffix == ".sqlite":
                    self.assertEqual(sqlite_content(path), sqlite_content(peer))
                elif path.suffix == ".json":
                    self.assertEqual(json.loads(path.read_text()), json.loads(peer.read_text()))
                else:
                    self.assertEqual(path.read_bytes(), peer.read_bytes())
                comparison.append(relative.as_posix())
        self.assertTrue(any(name.endswith("shapes.txt") for name in comparison))
        self.assertTrue(any(name.endswith("trip-shapes.csv") for name in comparison))
        receipt_root = sql.root / "phase2-result"
        output.rename(receipt_root)
        sql.sources["cta-chicago"]["phase2Receipt"] = {
            "path": "phase2-result/phase2-artifacts.json",
            "sha256": fixtures.content(receipt_root / artifacts.RECEIPT),
        }
        sql.write_inputs()
        combined = pipeline_cli("--stage-unified-sqlite", sql.args)
        self.assertEqual(combined["status"], "DETACHED_READY")
        self.assertEqual(fixtures.content(sql.db), sql.baseline_sha)
        full = sql.root / "full-reference.sqlite"
        sql.make_full(full, sql.sources)
        expected_schema, expected_tables = sqlite_content(full)
        actual_schema, actual_tables = sqlite_content(sql.output / stage.DATABASE)
        self.assertEqual(expected_schema, actual_schema)
        self.assertEqual(expected_tables.keys(), actual_tables.keys())
        for table in expected_tables:
            with self.subTest(table=table):
                self.assertEqual(expected_tables[table], actual_tables[table])
        self.assertEqual({path.name for path in sql.output.iterdir()}, {stage.DATABASE, stage.RECEIPT})
        self.assertFalse(list(sql.root.glob(".phase3-sqlite-*")))
        packages = sql.root / "probe-packages"
        packages.mkdir()
        (packages / "manifest.json").write_text('{"cities":[]}')
        requests = [
            "/static-departures/board?" + urlencode({
                "cityID": city, "stopID": stop, "from": f"2026-12-02T00:00:00{offset}",
                "to": f"2026-12-02T01:00:00{offset}",
            })
            for city, stop, offset in (("chicago", "cta-chicago:s1", "-06:00"),
                                       ("montreal", "stm-montreal:s1", "-05:00"))
        ]
        expected = bridge(ROOT, packages, full, requests, "haltewecker")["responses"]
        actual = bridge(ROOT, packages, sql.output / stage.DATABASE, requests, "haltewecker")["responses"]
        self.assertEqual(expected, actual)
        for status, payload in actual:
            self.assertEqual(status, 200)
            self.assertTrue(payload["departures"])

    def test_corrupt_zip_with_matching_digest_is_discarded(self):
        f = fixture(self)
        path = f.root / "broken.zip"
        path.write_bytes(b"invalid ZIP with a pinned checksum")
        f.sources["cta-chicago"].update(path=path.name, sha256=fixtures.content(path))
        f.write_inputs()
        with self.assertRaisesRegex(stage.BuildBlocked, "worker failed"):
            f.build()
        f.assert_discarded()

    def test_killed_supervisor_cannot_leave_writing_worker_or_resume_orphan(self):
        f = fixture(self)
        orphan = f.root / ".phase3-sqlite-interrupted-test"
        orphan.mkdir()
        partial = orphan / stage.DATABASE
        worker_code = """
import os, sys, time
from pathlib import Path
from scripts.incremental_unified_sqlite import supervised_worker
with supervised_worker(os.getppid()):
    Path(sys.argv[1]).write_bytes(b'partial')
    while True:
        with open(sys.argv[1], 'ab') as target:
            target.write(b'.')
        time.sleep(.02)
"""
        supervisor_code = """
import subprocess, sys, time
worker = subprocess.Popen([sys.executable,'-B','-c',sys.argv[1],sys.argv[2]])
from pathlib import Path
for _ in range(200):
    if Path(sys.argv[2]).is_file():
        print(worker.pid, flush=True)
        break
    time.sleep(.025)
else:
    worker.kill()
    raise RuntimeError('worker failed to start')
worker.wait()
"""
        supervisor = subprocess.Popen([sys.executable, "-B", "-c", supervisor_code, worker_code, str(partial)],
                                      cwd=ROOT, stdout=subprocess.PIPE, text=True)
        with supervisor:
            try:
                self.assertGreater(int(supervisor.stdout.readline()), 0)
            finally:
                supervisor.send_signal(signal.SIGKILL)
                supervisor.wait(timeout=4)
        time.sleep(0.3)
        size = partial.stat().st_size
        time.sleep(0.2)
        self.assertEqual(partial.stat().st_size, size)
        self.assertFalse((orphan / stage.RECEIPT).exists())
        self.assertFalse(f.output.exists())
        f.set_feed("cta-chicago", 8, "fresh-after-kill")
        f.write_inputs()
        self.assertEqual(f.build()["status"], "DETACHED_READY")
        self.assertEqual(partial.stat().st_size, size)
        self.assertEqual(fixtures.content(f.db), f.baseline_sha)


class SequentialEquivalenceTests(unittest.TestCase):
    def test_thirty_cycles_and_sqlite_freelist(self):
        f = fixture(self)
        journal = []
        removed = {}
        board_root = f.root / "static"
        berlin_packages(board_root)
        query = "/static-departures/board?" + urlencode({
            "cityID": "berlin", "stopID": "s1", "from": "2026-12-02T00:00:00+01:00",
            "to": "2026-12-02T01:00:00+01:00",
        })
        def consumer_times():
            board = bridge(ROOT, board_root, f.db, [query], "haltewecker")
            routes = bridge(ROUTERECALL, board_root, f.db,
                            ["/routerecall/v1/lines/search?city=Berlin&line=7"], "routerecall")
            self.assertEqual(board["responses"][0][0], 200)
            self.assertTrue(board["responses"][0][1]["departures"])
            self.assertEqual(routes["responses"][0][0], 200)
            self.assertTrue(routes["responses"][0][1]["lines"])
            return {"board_seconds": board["seconds"][0], "route_search_seconds": routes["seconds"][0]}

        for index in range(1, 31):
            before = fixtures.content(f.db)
            previous_cta_source = None
            if index == 9:
                previous_cta_source = dict(f.sources["cta-chicago"])
            removal = []
            scenario = {
                1: "no-op", 2: "calendar", 3: "preserved-stale", 4: "source-recovered",
                5: "shrink", 6: "remove", 7: "add", 8: "multiple", 9: "ownership-blocked",
                10: "schema-blocked", 11: "no-op",
            }.get(index, "repeat")
            if index == 2:
                f.set_calendar_evidence("cta-chicago", window("2026-12-01", "2026-12-16"))
            elif index == 3:
                f.sources["cta-chicago"].update(status="preserved-stale", httpStatus=503)
            elif index in (4, 5, 8, 9) or index >= 12:
                f.set_feed("cta-chicago", {4: 800, 5: 5, 8: 70}.get(index, 30), str(index))
                if index == 8:
                    f.set_feed("stm-montreal", 240, str(index))
            elif index == 6:
                removed["stm-montreal"] = f.sources.pop("stm-montreal")
                removal = ["stm-montreal"]
            elif index == 7:
                f.sources["stm-montreal"] = removed["stm-montreal"]
            overrides = {"removedSources": removal}
            if index == 9:
                overrides["ownershipVerified"] = False
            if index == 10:
                overrides["databaseSchemaFingerprint"] = sha("incompatible SQLite schema")
            # Keep the source evidence complete and avoid overriding evidence() defaults in place.
            f.write_inputs(removedSources=removal)
            if index in (9, 10):
                payload = json.loads(f.input.read_text())
                payload.update(overrides)
                f.input.write_text(json.dumps(payload))
            if index == 9:
                with sqlite3.connect(f.db) as connection:
                    connection.execute(
                        "DELETE FROM provider_entities WHERE provider_id='cta-chicago'"
                    )
                before = fixtures.content(f.db)
            f.args.output = f.root / f"cycle-{index:02}"
            if index in (9, 10):
                with self.assertRaises(stage.BuildBlocked) as blocked:
                    stage.execute(f.args)
                expected_reason = (
                    "SQLite worker failed"
                    if index == 9 else "full rebuild"
                )
                self.assertIn(expected_reason, str(blocked.exception))
                self.assertEqual(fixtures.content(f.db), before)
                self.assertFalse(f.args.output.exists())
                if index == 9:
                    f.sources["cta-chicago"] = previous_cta_source
                    f.db.unlink()
                    f.make_full(f.db, f.sources)
                    f.save_baseline(release=f.db.parent)
                    f.baseline_sha = fixtures.content(f.db)
                    f.write_inputs()
                with closing(stage.open_readonly(f.db)) as sql:
                    stats = stage.database_stats(sql)
                journal.append({"cycle": index, "scenario": scenario, "status": "BLOCKED",
                                "bytes": f.db.stat().st_size, "pages": stats["page_count"],
                                "freelist": stats["freelist_count"], "peak_disk_bytes": 0,
                                "peak_rss_bytes": 0, "seconds": {}, "rows": {},
                                **consumer_times()})
                continue
            report = stage.execute(f.args)
            self.assertEqual(fixtures.content(f.db), before)
            metrics = report.get("metrics", {})
            if report["status"] == "DETACHED_READY":
                full = f.root / "verification.sqlite"
                try:
                    f.make_full(full, f.sources)
                    self.assertEqual(sqlite_content(f.args.output / stage.DATABASE), sqlite_content(full))
                finally:
                    full.unlink(missing_ok=True)
                adopted = f.data / "releases" / f.args.output.name
                f.args.output.rename(adopted)
                f.save_baseline(adopted)
                change = f.data / "next-test-pointer"
                change.symlink_to(f"releases/{adopted.name}")
                os.replace(change, f.pointer)
                # This is fixture-only: emulate old release unlink after adoption.
                shutil.rmtree(f.db.parent)
                f.db = adopted / stage.DATABASE
            else:
                self.assertFalse(f.args.output.exists())
            with closing(stage.open_readonly(f.db)) as sql:
                stats = stage.database_stats(sql)
            journal.append({
                **consumer_times(),
                "cycle": index, "scenario": scenario, "status": report["status"],
                "bytes": f.db.stat().st_size, "pages": stats["page_count"], "freelist": stats["freelist_count"],
                "peak_disk_bytes": report["peak_disk_usage"],
                "peak_rss_bytes": metrics.get("peak_worker_rss_bytes", 0),
                "seconds": metrics.get("seconds", {}), "rows": metrics.get("rows", {}),
            })
        self.assertEqual(len(journal), 30)
        self.assertEqual(journal[-1]["pages"], journal[11]["pages"])
        if output := os.environ.get("HALTEWECKER_PHASE4_METRICS"):
            Path(output).write_text(json.dumps(journal, indent=2) + "\n")
