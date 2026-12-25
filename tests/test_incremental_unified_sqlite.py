"""Local disposable SQLite and provider update regression fixtures.

Created by Anton on 2026-11-30.
"""

import fcntl
import hashlib
import io
import json
import os
import signal
import shutil
import sqlite3
import subprocess
import sys
import unittest
import zipfile
from argparse import Namespace
from contextlib import closing, redirect_stderr
from datetime import date, datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from scripts import incremental_unified_sqlite as stage
from scripts.build_german_departure_index import (
    connect,
    populate_gtfs,
    resolve_canonical_stops,
    update_terminal_stops,
)
from scripts.incremental_build_planner import GIB
from scripts.gtfs_early_validation import validate_timetable
from scripts.static_departures_ownership import register_city_mode, register_city_stops, register_entities, rebuild_city_departure_modes, rebuild_city_stops
from scripts.scoped_provider_operations import classify_sql_adapter
from services.gtfs_board_window import departure_instant
from tests.test_incremental_build_planner import evidence, sha, source, window


PROVIDERS = {"cta-chicago": ["chicago"], "stm-montreal": ["montreal"], "germany": ["berlin"], "vor": ["st-poelten", "wien"]}


def make_feed(
    path,
    label,
    count=2,
    *,
    missing_stop=False,
    exceptions=False,
    native_prefix="",
    agency="a",
    other_agency=None,
    route_type="3",
    public_stop_codes=False,
):
    with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        tables = {
            "agency": f"agency_id,agency_name\n{agency},{label}\n",
            "routes": f"route_id,route_short_name,route_type,agency_id\nr,7,{route_type},{agency}\n",
            "stops": f"stop_id,stop_name,stop_lat,stop_lon\ns1,{label},48.2,16.3\ns2,Terminal,48.3,16.4\n",
            "trips": "route_id,service_id,trip_id\n" + "".join(f"r,svc,t{i}\n" for i in range(count)),
            "stop_times": "trip_id,stop_id,stop_sequence,departure_time\n" + "".join(
                f"t{i},s1,1,24:10:00\nt{i},{'absent' if missing_stop else 's2'},2,24:20:00\n" for i in range(count)
            ),
            "calendar": "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n"
                        "svc,1,1,1,1,1,1,1,20261001,20261231\n",
        }
        if public_stop_codes:
            tables["stops"] = "stop_id,stop_code,stop_name,stop_lat,stop_lon\ns1,s1,First,48.2,16.3\ns2,s2,Terminal,48.3,16.4\n"
        if other_agency is not None:
            tables["agency"] += f"{other_agency},{label} Other\n"
            tables["routes"] += f"other-route,Other,3,{other_agency}\n"
            tables["trips"] += "other-route,other-svc,other-trip\n"
            tables["stop_times"] += "other-trip,s2,1,09:00:00\n"
            tables["calendar"] += "other-svc,1,1,1,1,1,1,1,20261001,20261231\n"
        if exceptions:
            tables["calendar_dates"] = "service_id,date,exception_type\nsvc,20261129,2\nsvc,20261204,1\n"
        for name, contents in tables.items():
            if name in ("stops", "stop_times"):
                contents = contents.replace(",s1,", f",{native_prefix}s1,").replace(",s2,", f",{native_prefix}s2,")
                if name == "stops":
                    contents = contents.replace("\ns1,", f"\n{native_prefix}s1,").replace("\ns2,", f"\n{native_prefix}s2,")
            archive.writestr(name + ".txt", contents)


def content(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def rewrite_calendar_feed(source, destination, *, calendar, calendar_dates):
    with zipfile.ZipFile(source) as original:
        members = {name: original.read(name) for name in original.namelist()}
    members["calendar.txt"] = calendar.encode("utf-8")
    if calendar_dates is None:
        members.pop("calendar_dates.txt", None)
    else:
        members["calendar_dates.txt"] = calendar_dates.encode("utf-8")
    with zipfile.ZipFile(destination, "w", compression=zipfile.ZIP_DEFLATED) as updated:
        for name, contents in members.items():
            updated.writestr(name, contents)


class UnifiedSQLiteTests(unittest.TestCase):
    def setUp(self):
        fixture = TemporaryDirectory(prefix="haltewecker-phase3-test-")
        self.addCleanup(fixture.cleanup)
        self.root = Path(fixture.name)
        self.data = self.root / "data"
        self.release = self.data / "releases/baseline"
        self.release.mkdir(parents=True)
        self.pointer = self.data / "current-release"
        self.pointer.symlink_to("releases/baseline")
        self.db = self.release / stage.DATABASE
        self.input = self.root / "inputs.json"
        self.output = self.root / "candidate"
        self.args = Namespace(data_root=self.data, inputs=self.input, output=self.output, minimum_free_gib=25)
        self.registry = stage.source_registry(stage.REPO)
        self.sources = {}
        for provider in ("cta-chicago", "stm-montreal", "germany", "vor"):
            self.set_feed(provider, exceptions=provider == "vor")
        self.make_full(self.db, self.sources)
        self.save_baseline()
        self.baseline_sha = content(self.db)
        self.write_inputs()

    def test_prepared_ownership_preflight_finds_shared_delta_keys(self):
        destination = self.root / "ownership-preflight-destination.sqlite"
        prepared = self.root / "ownership-preflight-provider.sqlite"
        with sqlite3.connect(destination) as connection:
            connection.execute("""CREATE TABLE provider_entities (
                entity_type TEXT NOT NULL,
                provider_id TEXT NOT NULL,
                key_1 TEXT NOT NULL,
                key_2 TEXT NOT NULL DEFAULT '',
                key_3 TEXT NOT NULL DEFAULT '',
                PRIMARY KEY(entity_type, provider_id, key_1, key_2, key_3)
            ) WITHOUT ROWID""")
            connection.executemany(
                "INSERT INTO provider_entities VALUES (?, ?, ?, ?, ?)",
                [
                    ("raw_stops", "cta-chicago", "shared-stop", "", ""),
                    ("raw_stops", "germany", "shared-stop", "", ""),
                    ("trips", "cta-chicago", "private-trip", "", ""),
                ],
            )
        with sqlite3.connect(prepared) as connection:
            connection.execute("CREATE TABLE provider_entities (provider_id TEXT)")

        shared = stage._validate_prepared_provider_collisions(
            destination,
            {"cta-chicago": prepared},
            scoped_delta_providers={"cta-chicago"},
        )
        self.assertEqual(shared, {"cta-chicago"})

        unshared = stage._validate_prepared_provider_collisions(
            destination,
            {"cta-chicago": prepared},
            scoped_delta_providers=set(),
        )
        self.assertEqual(unshared, set())

    def test_calendar_date_exception_change_keeps_service_date_ownership(self):
        provider = "511-bay-area"
        service_date = "20261224"
        destination = self.root / "calendar-date-ownership-destination.sqlite"
        prepared = self.root / "calendar-date-ownership-provider.sqlite"

        def create_schema(path):
            with sqlite3.connect(path) as connection:
                connection.execute("""CREATE TABLE provider_entities (
                    entity_type TEXT NOT NULL,
                    provider_id TEXT NOT NULL,
                    key_1 TEXT NOT NULL,
                    key_2 TEXT NOT NULL DEFAULT '',
                    key_3 TEXT NOT NULL DEFAULT '',
                    PRIMARY KEY(entity_type, provider_id, key_1, key_2, key_3)
                ) WITHOUT ROWID""")
                connection.execute("""CREATE TABLE calendar_dates (
                    service_id TEXT NOT NULL,
                    service_date TEXT NOT NULL,
                    exception_type INTEGER NOT NULL,
                    PRIMARY KEY(service_id, service_date)
                ) WITHOUT ROWID""")

        create_schema(destination)
        create_schema(prepared)
        with sqlite3.connect(destination) as connection:
            connection.execute(
                "INSERT INTO calendar_dates VALUES ('svc', ?, 1)", (service_date,),
            )
            connection.execute(
                "INSERT INTO provider_entities VALUES ('calendar_dates', ?, 'svc', ?, '1')",
                (provider, service_date),
            )
        with sqlite3.connect(prepared) as connection:
            connection.execute(
                "INSERT INTO calendar_dates VALUES ('svc', ?, 2)", (service_date,),
            )
            connection.execute(
                "INSERT INTO provider_entities VALUES ('calendar_dates', ?, 'svc', ?, '2')",
                (provider, service_date),
            )

        shared = stage._validate_prepared_provider_collisions(
            destination,
            {provider: prepared},
            scoped_delta_providers={provider},
        )
        self.assertEqual(shared, set())

        unowned_destination = self.root / "calendar-date-unowned-destination.sqlite"
        create_schema(unowned_destination)
        with sqlite3.connect(unowned_destination) as connection:
            connection.execute(
                "INSERT INTO calendar_dates VALUES ('svc', ?, 1)", (service_date,),
            )
            connection.execute(
                "INSERT INTO provider_entities VALUES ('calendar_dates', 'other-provider', 'svc', ?, '1')",
                (service_date,),
            )
        with self.assertRaisesRegex(
            stage.BuildBlocked,
            "prepared calendar_dates key conflicts with an unowned destination row",
        ):
            stage._validate_prepared_provider_collisions(
                unowned_destination,
                {provider: prepared},
                scoped_delta_providers={provider},
            )

    def test_native_calendar_and_scoped_cycles(self):
        from scripts.native_incremental_transaction import rollback_candidate_update

        candidate = self.data / "releases" / "private"
        candidate.mkdir()
        db = candidate / stage.DATABASE
        self.make_full(db, self.sources)
        with closing(sqlite3.connect(db)) as conn:
            conn.execute("INSERT INTO metadata VALUES('releaseID','private')")
            conn.commit()
        original = db.stat().st_ino
        def cycle(key):
            self.write_inputs()
            inspected = stage.inspect_plan(self.data, self.input)
            job = {name: inspected[name] for name in (
                "work", "adapters", "windows", "calendarEvidence", "calendarAdapters")}
            job.update(
                releaseID="private",
                databaseVersion="fixture",
                estimatedJournalBytes=1048576,
                databaseWindow=window("2026-12-01", "2026-12-16"),
            )
            with patch.object(stage, "validate_candidate", wraps=stage.validate_candidate) as validation:
                report = stage.execute_native_candidate(self.data, candidate, job, key)
            if report["status"] != "NOOP":
                self.assertTrue(validation.call_args.kwargs["defer_sqlite_checks"])
            return report

        self.assertEqual(cycle("none")["status"], "NOOP")
        self.sources["cta-chicago"]["requiredWindow"] = window("2026-12-01", "2026-12-16")
        self.set_calendar_evidence("cta-chicago", self.sources["cta-chicago"]["requiredWindow"])
        first = cycle("calendar")
        self.set_feed("stm-montreal", count=3, label="stm-revised")
        provider_archive = self.root / self.sources["stm-montreal"]["path"]
        with zipfile.ZipFile(provider_archive) as source_archive:
            provider_members = {name: source_archive.read(name) for name in source_archive.namelist()}
        optional_archive = self.root / "stm-montreal-optional-tables.zip"
        provider_members["transfers.txt"] = (
            b"from_stop_id,to_stop_id,transfer_type,min_transfer_time\n"
            b"s1,s2,2,300\n"
        )
        provider_members["pathways.txt"] = (
            b"pathway_id,from_stop_id,to_stop_id,pathway_mode,is_bidirectional\n"
            b"p1,s1,s2,1,0\n"
        )
        with zipfile.ZipFile(optional_archive, "w", compression=zipfile.ZIP_DEFLATED) as updated:
            for name, contents in provider_members.items():
                updated.writestr(name, contents)
        self.sources["stm-montreal"] |= {
            "path": optional_archive.name,
            "sha256": content(optional_archive),
        }
        self.sources["stm-montreal"]["requiredWindow"] = window(
            "2026-12-01", "2026-12-16",
        )
        self.apply_stop_time_fixture_delta("stm-montreal")
        self.set_calendar_evidence(
            "stm-montreal", self.sources["stm-montreal"]["requiredWindow"],
        )
        second = cycle("scope")
        delta = second["metrics"]["rows"]["stop_times_delta"]["stm-montreal"]
        self.assertEqual(delta["rowsRead"], 9)
        self.assertEqual(delta["rowsUnchanged"], 2)
        self.assertEqual(delta["rowsInserted"], 2)
        self.assertEqual(delta["rowsUpdated"], 1)
        self.assertEqual(delta["rowsDeleted"], 1)
        self.assertEqual(second["metrics"]["rows"]["provider_stop_times_before"], 4)
        self.assertEqual(second["metrics"]["rows"]["provider_stop_times_after_delete"], 4)
        self.assertEqual(second["metrics"]["rows"]["provider_stop_times_after_import"], 5)
        self.assertEqual(second["metrics"]["rows"]["deleted_stop_times"], 1)
        table_changes = second["metrics"]["providerTableChanges"]["stm-montreal"]
        for table in ("agencies", "raw_stops", "trips", "transfers", "pathways"):
            self.assertGreater(table_changes[table]["rowsReadBeforeWrite"], 0, table)
            self.assertGreaterEqual(table_changes[table]["rowsComparedBeforeWrite"], 0, table)
        self.assertEqual(table_changes["agencies"]["rowsChanged"], 1)
        self.assertEqual(table_changes["raw_stops"]["rowsChanged"], 1)
        self.assertEqual(table_changes["trips"]["rowsChanged"], 1)
        self.assertEqual(table_changes["routes"]["rowsChanged"], 0)
        self.assertEqual(table_changes["transfers"]["rowsChanged"], 1)
        self.assertEqual(table_changes["pathways"]["rowsChanged"], 1)
        ownership_changes = table_changes["ownership"]
        self.assertEqual(
            set(ownership_changes),
            {"provider_entities", "provider_city_stops", "provider_city_modes"},
        )
        self.assertGreater(
            ownership_changes["provider_entities"]["rowsReadBeforeWrite"], 0,
        )
        self.assertIn(
            "stm-montreal",
            second["metrics"]["preparedOwnershipTableDeltaCounts"],
        )
        calendar_update = second["metrics"]["calendarUpdates"]["stm-montreal"]
        self.assertEqual(calendar_update["processedDates"], 0)
        self.assertEqual(calendar_update["activeServiceRowsDeleted"], 1)
        self.assertEqual(calendar_update["activeServiceRowsInserted"], 0)
        self.set_feed("stm-montreal", count=4)
        self.apply_stop_time_fixture_delta("stm-montreal")
        third = cycle("scope-again")
        third_delta = third["metrics"]["rows"]["stop_times_delta"]["stm-montreal"]
        self.assertEqual(third_delta["rowsInserted"], 2)
        self.assertEqual(third_delta["rowsUnchanged"], 5)
        self.assertEqual(third_delta["rowsUpdated"], 0)
        self.assertEqual(third_delta["rowsDeleted"], 0)
        self.assertEqual(
            third["metrics"]["staleProviderRowsRemoved"],
            {"transfers": 1, "pathways": 1, "trips": 0, "routes": 0,
             "calendar_dates": 0, "calendar": 0, "raw_stops": 0},
        )
        reference = self.root / "reference.sqlite"
        self.make_full(reference, self.sources)
        with closing(sqlite3.connect(db)) as conn, closing(sqlite3.connect(reference)) as full:
            for table in ("trips", "stop_times", "raw_stops", "routes", "calendar", "active_services"):
                query = f"SELECT * FROM {table}"
                self.assertCountEqual(conn.execute(query).fetchall(), full.execute(query).fetchall(), table)
        self.assertEqual(original, db.stat().st_ino)
        for report in (third, second, first):
            rollback_candidate_update(self.data, report["journal"])
        with closing(sqlite3.connect(db)) as conn, closing(sqlite3.connect(self.db)) as active:
            for table in ("trips", "stop_times", "raw_stops", "routes", "calendar"):
                query = f"SELECT * FROM {table}"
                self.assertCountEqual(conn.execute(query).fetchall(), active.execute(query).fetchall())
        self.assertEqual(content(self.db), self.baseline_sha)

    def test_terminal_stop_recompute_can_be_scoped_to_changed_trips(self):
        database = self.root / "terminal-stop-scope.sqlite"
        with closing(sqlite3.connect(database)) as connection:
            connection.executescript("""
                CREATE TABLE trips(trip_id TEXT PRIMARY KEY, terminal_stop_id TEXT NOT NULL);
                CREATE TABLE stop_times(
                    trip_id TEXT NOT NULL, raw_stop_id TEXT NOT NULL,
                    stop_sequence INTEGER NOT NULL
                );
                CREATE TABLE provider_entities(
                    provider_id TEXT NOT NULL, entity_type TEXT NOT NULL,
                    key_1 TEXT NOT NULL
                );
                CREATE INDEX stop_times_by_trip ON stop_times(trip_id, stop_sequence);
                INSERT INTO trips VALUES('changed-trip', ''), ('untouched-trip', 'keep');
                INSERT INTO stop_times VALUES
                    ('changed-trip', 'stop-a', 1), ('changed-trip', 'stop-b', 2),
                    ('untouched-trip', 'stop-c', 1), ('untouched-trip', 'stop-d', 2);
            """)
            statements = []
            connection.set_trace_callback(statements.append)
            update_terminal_stops(connection, trip_ids=("changed-trip",), commit=False)
            self.assertEqual(
                connection.execute(
                    "SELECT trip_id,terminal_stop_id FROM trips ORDER BY trip_id"
                ).fetchall(),
                [("changed-trip", "stop-b"), ("untouched-trip", "keep")],
            )
            self.assertTrue(
                any("terminal_trip_scope" in statement for statement in statements)
            )

    def test_stop_time_delta_emits_completion_progress(self):
        destination = self.root / "germany-delta-destination.sqlite"
        prepared = self.root / "germany-delta-prepared.sqlite"
        self.make_full(destination, {"germany": self.sources["germany"]})
        self.make_full(prepared, {"germany": self.sources["germany"]})
        delta = self.root / "germany-stop-time-delta.sqlite"

        with patch.object(stage, "emit_event") as emit_event:
            metrics = stage._prepare_stop_times_delta(
                destination,
                {"germany": prepared},
                ("germany",),
                delta,
                data_root=self.root,
                reserved_staging_bytes=0,
                maximum_staging_bytes=1024 * 1024 * 1024,
                minimum_free_bytes=0,
            )

        completed = [
            call for call in emit_event.call_args_list
            if call.kwargs.get("operation") == "stop-time-delta-preparation"
            and call.kwargs.get("details", {}).get("state") == "completed"
        ]
        self.assertEqual(len(completed), 1)
        self.assertEqual(completed[0].kwargs["details"]["rowsRead"], metrics["rowsRead"])
        self.assertEqual(
            sum(metrics[name] for name in ("rowsUpdated", "rowsInserted", "rowsDeleted")),
            0,
        )

    def test_stop_time_delta_reports_changed_fields(self):
        destination = self.root / "germany-field-delta-destination.sqlite"
        prepared = self.root / "germany-field-delta-prepared.sqlite"
        self.make_full(destination, {"germany": self.sources["germany"]})
        self.make_full(prepared, {"germany": self.sources["germany"]})
        with sqlite3.connect(prepared) as connection:
            connection.execute(
                "UPDATE stop_times SET departure_time='25:00:00',departure_seconds=90000 "
                "WHERE trip_id='t0' AND stop_sequence=1"
            )
            connection.commit()

        metrics = stage._prepare_stop_times_delta(
            destination,
            {"germany": prepared},
            ("germany",),
            self.root / "germany-field-stop-time-delta.sqlite",
            data_root=self.root,
            reserved_staging_bytes=0,
            maximum_staging_bytes=1024 * 1024 * 1024,
            minimum_free_bytes=0,
        )

        self.assertEqual(metrics["rowsUpdated"], 1)
        self.assertEqual(metrics["changedFields"], {
            "raw_stop_id": 0,
            "arrival_time": 0,
            "departure_time": 1,
            "departure_seconds": 1,
        })

    def test_raw_stop_source_order_change_does_not_create_or_apply_update(self):
        provider = "germany"
        destination_path = self.root / "raw-stop-order-destination.sqlite"
        prepared_path = self.root / "raw-stop-order-prepared.sqlite"
        delta_path = self.root / "raw-stop-order-delta.sqlite"
        self.make_full(destination_path, {provider: self.sources[provider]})
        self.make_full(prepared_path, {provider: self.sources[provider]})

        with sqlite3.connect(destination_path) as connection:
            old_order = dict(connection.execute(
                "SELECT stop_id,source_order FROM raw_stops ORDER BY stop_id"
            ))
        with sqlite3.connect(prepared_path) as connection:
            connection.execute("UPDATE raw_stops SET source_order=source_order+100")
            connection.execute(
                "UPDATE raw_stops SET stop_name='Changed Terminal' WHERE stop_id='s2'"
            )

        with closing(sqlite3.connect(delta_path)) as delta:
            metrics = stage._prepare_structural_table_delta(
                destination_path,
                {provider: prepared_path},
                (provider,),
                delta,
                observe_staging=lambda: None,
                group_number=1,
                group_count=1,
            )

        stop_metrics = metrics["raw_stops"]
        self.assertEqual(stop_metrics["rowsUpdated"], 1)
        self.assertEqual(stop_metrics["changedFields"]["stop_name"], 1)
        self.assertNotIn("source_order", stop_metrics["changedFields"])

        with closing(sqlite3.connect(destination_path)) as destination:
            applied = stage._apply_prepared_structural_table_delta(
                destination,
                delta_path,
                "raw_stops",
                ("stop_id",),
                stop_metrics,
                (provider,),
            )
            destination.commit()
            current = dict(destination.execute(
                "SELECT stop_id,source_order FROM raw_stops ORDER BY stop_id"
            ))
            terminal_name = destination.execute(
                "SELECT stop_name FROM raw_stops WHERE stop_id='s2'"
            ).fetchone()[0]
        self.assertEqual(applied["rowsUpdated"], 1)
        self.assertEqual(current, old_order)
        self.assertEqual(terminal_name, "Changed Terminal")

    def test_native_delta_queries_are_provider_driven_and_deduplicate_shared_ownership(self):
        provider_scope = ("cta-chicago", "stm-montreal")
        with closing(sqlite3.connect(self.db)) as connection:
            shared_trip = connection.execute(
                "SELECT key_1 FROM provider_entities "
                "WHERE provider_id=? AND entity_type='trips' ORDER BY key_1 LIMIT 1",
                (provider_scope[0],),
            ).fetchone()[0]
            connection.execute(
                "INSERT INTO provider_entities VALUES ('trips',?,?, '', '')",
                (provider_scope[1], shared_trip),
            )
            connection.commit()
            expected_stop_times = connection.execute(
                "SELECT count(*) FROM stop_times WHERE trip_id IN ("
                "SELECT DISTINCT key_1 FROM provider_entities "
                "WHERE entity_type='trips' AND provider_id IN (?,?))",
                provider_scope,
            ).fetchone()[0]
            shared_trip_stop_times = connection.execute(
                "SELECT count(*) FROM stop_times WHERE trip_id=?", (shared_trip,),
            ).fetchone()[0]

        with closing(stage.open_readonly(self.db)) as destination:
            old_plan = [
                row[3] for row in destination.execute(
                    "EXPLAIN QUERY PLAN SELECT s.trip_id,s.stop_sequence FROM stop_times s "
                    "WHERE EXISTS (SELECT 1 FROM provider_entities p "
                    "WHERE p.entity_type='trips' AND p.key_1=s.trip_id "
                    "AND p.provider_id IN (?,?)) ORDER BY s.trip_id,s.stop_sequence",
                    provider_scope,
                )
            ]
            new_sql, parameters = stage._destination_stop_times_query(provider_scope)
            new_plan = [
                row[3] for row in destination.execute(
                    "EXPLAIN QUERY PLAN " + new_sql, parameters,
                )
            ]
            self.assertTrue(any("SCAN s" in step for step in old_plan), old_plan)
            self.assertFalse(any("SCAN s" in step for step in new_plan), new_plan)
            self.assertTrue(
                any("provider_entities_by_provider" in step for step in new_plan), new_plan,
            )
            self.assertTrue(
                any("stop_times_by_trip (trip_id=?)" in step for step in new_plan), new_plan,
            )
            agency_plan = [
                row[3] for row in destination.execute(
                    "EXPLAIN QUERY PLAN "
                    "WITH owned_routes(route_id) AS MATERIALIZED ("
                    "SELECT DISTINCT key_1 FROM provider_entities "
                    "INDEXED BY provider_entities_by_provider "
                    "WHERE provider_id IN (?,?) AND entity_type='routes') "
                    "SELECT DISTINCT route.agency_id FROM owned_routes owner "
                    "CROSS JOIN routes route WHERE route.route_id=owner.route_id "
                    "AND route.agency_id<>'' ORDER BY route.agency_id",
                    provider_scope,
                )
            ]
            self.assertTrue(
                any("provider_entities_by_provider" in step for step in agency_plan),
                agency_plan,
            )
            self.assertFalse(any(step.startswith("SCAN route") for step in agency_plan), agency_plan)
            rows = destination.execute(new_sql, parameters).fetchall()
            self.assertEqual(len(rows), expected_stop_times)
            self.assertEqual(
                sum(row[0] == shared_trip for row in rows), shared_trip_stop_times,
            )

            for table, entity_type, key_columns in stage._PREPARED_PROVIDER_TABLES:
                if table == "transfers":
                    continue
                columns = [
                    str(row[1]) for row in destination.execute(
                        f'PRAGMA table_info("{table}")'
                    )
                ]
                query, query_parameters = stage._destination_provider_table_query(
                    table, columns, key_columns, entity_type, provider_scope,
                )
                plan = [
                    row[3] for row in destination.execute(
                        "EXPLAIN QUERY PLAN " + query, query_parameters,
                    )
                ]
                self.assertTrue(
                    any("provider_entities_by_provider" in step for step in plan),
                    (table, plan),
                )
                self.assertFalse(
                    any(step.startswith("SCAN t") for step in plan), (table, plan),
                )

    def test_transfer_delta_reads_only_owned_rows_without_join_duplicates(self):
        provider_scope = ("cta-chicago", "stm-montreal")
        transfer_key = "s1\x1fs2\x1f\x1f\x1f\x1f"
        with closing(sqlite3.connect(self.db)) as connection:
            connection.execute(
                "INSERT INTO transfers VALUES ('s1','s2','','','','',2,60)"
            )
            connection.executemany(
                "INSERT INTO provider_entities VALUES ('transfers',?,?, '', '')",
                ((provider, transfer_key) for provider in provider_scope),
            )
            connection.commit()

        with closing(stage.open_readonly(self.db)) as destination:
            columns = [
                str(row[1]) for row in destination.execute(
                    'PRAGMA table_info("transfers")'
                )
            ]
            cursor, scope_table = stage._destination_provider_table_rows(
                destination,
                "transfers",
                columns,
                stage._PREPARED_PROVIDER_TABLES[-2][2],
                "transfers",
                provider_scope,
            )
            rows = cursor.fetchall()
            cursor.close()
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0][:6], ("s1", "s2", "", "", "", ""))
            self.assertEqual(
                destination.execute(
                    f'SELECT count(*) FROM temp."{scope_table}"'
                ).fetchone()[0],
                1,
            )

    def test_native_provider_input_cache_survives_late_failure_and_skips_reimport(self):
        provider = "germany"
        archive = self.root / "native-provider-cache-input.zip"
        make_feed(archive, "native-provider-cache", count=4)
        input_sha = content(archive)
        adapter = {
            "kind": "germany",
            "identifierPrefix": "",
            "stopPrefix": "",
            "timezone": "Europe/Berlin",
            "mode": "canonical",
            "publicIdentifierPrefix": "",
            "source": {},
            "archives": [str(archive)],
            "normalized": None,
            "cities": {"berlin": ["s1", "s2"]},
            "pinnedInputs": {str(archive): stage.identity(archive)},
            "inputSHA256": input_sha,
            "inputComponentsSHA256": {"archive": input_sha},
        }
        cache_root = self.root / "processed-cache" / "external-build"
        preparation_workspace = self.root / "native-provider-cache-workspace"
        preparation_workspace.mkdir()
        candidate = self.data / "releases" / "native-provider-cache-candidate"
        candidate.mkdir()
        shutil.copyfile(self.db, candidate / stage.DATABASE)
        job = {
            "releaseID": candidate.name,
            "work": {provider: stage.Operation.SCOPED_UPDATE},
            "adapters": {provider: adapter},
            "windows": {provider: {"start": "2026-12-19", "end": "2027-01-08"}},
            "estimatedJournalBytes": 1024 * 1024,
            "maximumStagingBytes": 1024 * 1024 * 1024,
            "minimumFreeBytes": 0,
            "preparationWorkspace": str(preparation_workspace),
            "providerInputCacheRoot": str(cache_root),
        }

        with (
            patch.object(stage, "_validate_prepared_provider_collisions", return_value=set()),
            patch.object(
                stage,
                "_prepare_stop_times_delta",
                side_effect=stage.BuildBlocked("simulated late delta failure"),
            ),
            self.assertRaisesRegex(stage.BuildBlocked, "simulated late delta failure"),
        ):
            stage.execute_native_candidate(
                self.data, candidate, job, "native-provider-cache-test",
            )

        cache_provider_root = cache_root / provider
        cache_entries = [path for path in cache_provider_root.iterdir() if path.is_dir()]
        self.assertEqual(len(cache_entries), 1)
        cached_database = cache_entries[0] / "provider.sqlite"
        self.assertTrue(cached_database.is_file())
        self.assertEqual(cached_database.stat().st_nlink, 1)
        manifest = json.loads((cache_entries[0] / "manifest.json").read_text(encoding="utf-8"))
        self.assertEqual(manifest["inputSHA256"], input_sha)
        self.assertEqual(manifest["cachedOutputs"][0]["path"], "provider.sqlite")
        from scripts.published_artifact_retention import Retention

        retention = Retention(
            self.data,
            cache_root.parent / "external-departure-partitions",
        )
        cached_entry = retention.capture(cache_entries[0].resolve(), provider, "transformed")
        self.assertTrue(cached_entry.complete, cached_entry.reason)

        job_retry = {
            "adapters": {provider: adapter},
            "providerInputCacheRoot": str(cache_root),
        }
        with patch.object(stage, "import_provider", side_effect=AssertionError("cache miss reimported")), \
                patch.object(stage, "emit_event") as events:
            prepared = stage.prepare_provider_datasets(job_retry, preparation_workspace)

        self.assertEqual(prepared[provider].resolve(), cached_database.resolve())
        self.assertTrue(any(
            call.kwargs.get("details", {}).get("cacheStatus") == "HIT"
            for call in events.call_args_list
        ))
        lock_path = cache_provider_root / ".lock"
        with lock_path.open("a+b") as lock, self.assertRaises(BlockingIOError):
            fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        stage._release_provider_input_cache_locks(job_retry)
        with lock_path.open("a+b") as lock:
            fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            fcntl.flock(lock.fileno(), fcntl.LOCK_UN)

        changed_adapter = adapter | {
            "agencyID": "a",
            "stopPrefix": "new:",
            "cities": {"berlin": ["new:s1", "new:s2"]},
        }
        changed_job = {
            "adapters": {provider: changed_adapter},
            "providerInputCacheRoot": str(cache_root),
        }
        with patch.object(stage, "import_provider", wraps=stage.import_provider) as import_provider, \
                patch.object(stage, "emit_event") as changed_events:
            changed_prepared = stage.prepare_provider_datasets(changed_job, preparation_workspace)

        self.assertEqual(import_provider.call_count, 1)
        self.assertNotEqual(changed_prepared[provider].resolve(), cached_database.resolve())
        self.assertTrue(any(
            call.kwargs.get("details", {}).get("cacheStatus") == "PUBLISHED"
            for call in changed_events.call_args_list
        ))
        stage._release_provider_input_cache_locks(changed_job)

    def test_native_preflight_accepts_absolute_upstream_records_after_workspace_binding(self):
        from scripts.incremental_pipeline_orchestrator import attach_input_paths

        self.set_feed("cta-chicago", count=3)
        self.write_inputs()
        payload = json.loads(self.input.read_text(encoding="utf-8"))
        records = payload["sources"]
        for entry in records.values():
            entry["path"] = str((self.root / entry["path"]).resolve())

        self.input.write_text(json.dumps(payload), encoding="utf-8")
        with self.assertRaisesRegex(stage.BuildBlocked, "invalid artifact path"):
            stage.inspect_plan(self.data, self.input)

        attach_input_paths(payload, records, self.root)
        self.input.write_text(json.dumps(payload), encoding="utf-8")
        inspected = stage.inspect_plan(self.data, self.input)

        self.assertEqual(inspected["work"]["cta-chicago"], stage.Operation.SCOPED_UPDATE)

    def test_stop_package_membership_handoff_reuses_processed_cache_and_updates_candidate(self):
        from scripts import external_gtfs
        from scripts.incremental_pipeline_orchestrator import prepare_sqlite_memberships
        from zoneinfo import ZoneInfo

        provider = "cta-chicago"
        archive_path = self.root / "cta-package-handoff.zip"
        make_feed(archive_path, "cta-package-handoff", 3, public_stop_codes=True)
        with zipfile.ZipFile(archive_path) as source_archive:
            members = {name: source_archive.read(name) for name in source_archive.namelist()}
        members["stops.txt"] = members["stops.txt"].replace(
            b"48.2,16.3", b"41.8781,-87.6298",
        ).replace(b"48.3,16.4", b"41.9000,-87.6100")
        members["calendar.txt"] = members["calendar.txt"].replace(
            b"20261231", b"20271231",
        )
        with zipfile.ZipFile(archive_path, "w", compression=zipfile.ZIP_DEFLATED) as updated:
            for name, contents in members.items():
                updated.writestr(name, contents)

        self.sources[provider] = source(
            sha256=content(archive_path),
            path=archive_path.name,
            validation="passed",
            sqliteMemberships=self.sources[provider]["sqliteMemberships"],
        )
        self.write_inputs()
        payload = json.loads(self.input.read_text(encoding="utf-8"))
        plan = {"sources": {provider: {"effectiveWork": stage.Operation.SCOPED_UPDATE}}}
        processed_cache = self.root / "processed-cache"

        class FixedDateTime(datetime):
            current = datetime(2026, 12, 10, 12, tzinfo=ZoneInfo("America/Chicago"))

            @classmethod
            def now(cls, tz=None):
                if tz is None:
                    return cls.current.replace(tzinfo=None)
                return cls.current.astimezone(tz)

        with patch.object(
            external_gtfs,
            "build_external_stop_packages",
            wraps=external_gtfs.build_external_stop_packages,
        ) as package_builder, patch.object(
            external_gtfs,
            "build_external_departure_index",
            wraps=external_gtfs.build_external_departure_index,
        ) as departure_builder, patch.object(
            external_gtfs, "datetime", FixedDateTime,
        ):
            first = prepare_sqlite_memberships(
                stage.REPO, payload, plan, self.root, processed_cache,
            )
            self.assertEqual(package_builder.call_count, 1)
            self.assertEqual(departure_builder.call_count, 0)

            # A failed publication must leave stop-only output reusable before a full cache exists.
            retried = prepare_sqlite_memberships(
                stage.REPO, payload, plan, self.root, processed_cache,
            )
            self.assertEqual(retried, first)
            self.assertEqual(package_builder.call_count, 1)
            self.assertEqual(departure_builder.call_count, 0)

            # Seed the existing full artifact cache as a previous completed build would.
            from scripts.external_build_cache import (
                FEATURE_GATE, PROVIDER_ALLOWLIST, TRANSFORMED_FEATURE_GATE,
            )
            from scripts.gtfs_source_cache import GTFSArtifactCache
            external_gtfs.process_external_gtfs_sources(
                repository_root=stage.REPO,
                sources_path=stage.REPO / "config/external-gtfs-sources.json",
                url_by_provider={provider: str(archive_path)},
                output=self.root / "seed-packages",
                load_gtfs_archive=lambda path, headers=None: zipfile.ZipFile(path),
                environ={FEATURE_GATE: "1", TRANSFORMED_FEATURE_GATE: "1", PROVIDER_ALLOWLIST: provider},
                selected_source_ids={provider}, gtfs_cache=GTFSArtifactCache(processed_cache),
            )
            previous_package_calls = package_builder.call_count
            previous_departure_calls = departure_builder.call_count
            second = prepare_sqlite_memberships(
                stage.REPO, payload, plan, self.root, processed_cache,
            )
            self.assertEqual(package_builder.call_count, previous_package_calls)
            self.assertEqual(departure_builder.call_count, previous_departure_calls)

            FixedDateTime.current += timedelta(days=1)
            shifted = prepare_sqlite_memberships(
                stage.REPO, payload, plan, self.root, processed_cache,
            )
            self.assertEqual(package_builder.call_count, previous_package_calls)
            self.assertEqual(departure_builder.call_count, previous_departure_calls)

        self.assertEqual(first["providers"], 1)
        self.assertEqual(second, first)
        self.assertEqual(shifted, first)
        membership = payload["sources"][provider]["sqliteMemberships"]
        membership_path = self.root / membership["path"]
        self.assertEqual(content(membership_path), membership["sha256"])
        cache_root = processed_cache / "external-build" / provider
        self.assertTrue(any(cache_root.glob("*/manifest.json")))

        self.input.write_text(json.dumps(payload), encoding="utf-8")
        inspected = stage.inspect_plan(self.data, self.input)
        self.assertEqual(inspected["work"][provider], stage.Operation.SCOPED_UPDATE)

        candidate = self.data / "releases" / "membership-handoff-candidate"
        candidate.mkdir()
        shutil.copyfile(self.db, candidate / stage.DATABASE)
        with sqlite3.connect(candidate / stage.DATABASE) as connection:
            connection.execute(
                "INSERT INTO metadata(key, value) VALUES('releaseID', ?) "
                "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (candidate.name,),
            )
        job = {
            key: inspected[key]
            for key in ("work", "adapters", "windows", "calendarEvidence", "calendarAdapters")
        }
        job.update(
            releaseID=candidate.name,
            databaseVersion="membership-handoff-fixture",
            estimatedJournalBytes=16 * 1024 * 1024,
        )
        result = stage.execute_native_candidate(
            self.data, candidate, job, "membership-handoff-fixture",
        )
        self.assertEqual(result["status"], "CANDIDATE_UPDATED")

        self.sources[provider] = payload["sources"][provider]
        reference = self.root / "membership-handoff-reference.sqlite"
        self.make_full(reference, self.sources)
        with closing(stage.open_readonly(candidate / stage.DATABASE)) as actual, \
                closing(stage.open_readonly(reference)) as expected:
            for table in (
                "raw_stops", "routes", "trips", "stop_times", "calendar",
                "active_services", "city_stops", "provider_entities", "city_departure_modes",
            ):
                with self.subTest(table=table):
                    self.assertCountEqual(
                        actual.execute(f"SELECT * FROM {table}").fetchall(),
                        expected.execute(f"SELECT * FROM {table}").fetchall(),
                    )
            self.assertEqual(actual.execute("PRAGMA integrity_check").fetchone(), ("ok",))
            self.assertIsNone(actual.execute("PRAGMA foreign_key_check").fetchone())

    def test_scoped_membership_handoff_keeps_merge_group_namespaces_separate(self):
        from scripts.incremental_pipeline_orchestrator import prepare_sqlite_memberships

        providers = ("ttc-surface", "ttc-subway")
        payload_sources = {}
        for provider in providers:
            archive_path = self.root / f"{provider}-toronto.zip"
            route_type = "1" if provider == "ttc-subway" else "3"
            with zipfile.ZipFile(
                archive_path, "w", compression=zipfile.ZIP_DEFLATED,
            ) as archive:
                archive.writestr(
                    "agency.txt",
                    "agency_id,agency_name\na,Fixture Toronto\n",
                )
                archive.writestr(
                    "routes.txt",
                    f"route_id,route_short_name,route_type,agency_id\nr,7,{route_type},a\n",
                )
                archive.writestr(
                    "stops.txt",
                    "stop_id,stop_code,stop_name,stop_lat,stop_lon\n"
                    "s1,s1,First stop,43.6532,-79.3832\n"
                    "s2,s2,Second stop,43.6600,-79.3800\n",
                )
                archive.writestr(
                    "trips.txt",
                    "route_id,service_id,trip_id,trip_headsign,direction_id\n"
                    "r,svc,t1,Fixture destination,0\n",
                )
                archive.writestr(
                    "stop_times.txt",
                    "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"
                    "t1,08:00:00,08:00:00,s1,1\n"
                    "t1,08:10:00,08:10:00,s2,2\n",
                )
                archive.writestr(
                    "calendar.txt",
                    "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,"
                    "start_date,end_date\nsvc,1,1,1,1,1,1,1,20261001,20261231\n",
                )
            payload_sources[provider] = source(
                sha256=content(archive_path),
                path=archive_path.name,
                validation="passed",
            )

        payload = {"sources": payload_sources}
        plan = {
            "sources": {
                provider: {"effectiveWork": stage.Operation.SCOPED_UPDATE}
                for provider in providers
            },
        }
        totals = prepare_sqlite_memberships(
            stage.REPO,
            payload,
            plan,
            self.root,
            self.root / "processed-cache",
        )

        self.assertEqual(totals["providers"], 2)
        self.assertEqual(totals["cities"], 2)
        self.assertFalse(
            any(self.root.glob("prepared-sqlite-packages-*/.external-namespaces"))
        )
        for provider in providers:
            membership = payload_sources[provider]["sqliteMemberships"]
            encoded = self.root.joinpath(membership["path"]).read_bytes()
            self.assertEqual(hashlib.sha256(encoded).hexdigest(), membership["sha256"])
            city_memberships = json.loads(encoded)
            self.assertEqual(
                set(city_memberships["toronto"]),
                {f"{provider}:s1", f"{provider}:s2"},
            )

    def test_scoped_membership_handoff_reuses_published_germany_and_austria_memberships(self):
        from scripts.incremental_pipeline_orchestrator import prepare_sqlite_memberships

        stop_data = self.release / "stop-data"
        packages = stop_data / "stops"
        packages.mkdir(parents=True)
        city_entries = []
        for city_id in ("wien", "st-poelten"):
            package_path = packages / f"{city_id}.json"
            package_path.write_text(json.dumps([
                {"id": "austrian-s1", "sourceStopIDs": ["austrian-s1"]},
                {"id": "austrian-s2", "sourceStopIDs": ["austrian-s2"]},
            ]))
            city_entries.append({"id": city_id, "url": f"stops/{city_id}.json"})
        (stop_data / "manifest.json").write_text(json.dumps({
            "version": "fixture", "cities": city_entries,
        }))

        providers = ("germany", "vor")
        for provider in providers:
            self.set_feed(provider, count=3)
            self.sources[provider]["validation"] = "passed"
            self.sources[provider].pop("sqliteMemberships", None)

        self.write_inputs()
        payload = json.loads(self.input.read_text(encoding="utf-8"))
        plan = {
            "sources": {
                provider: {"effectiveWork": stage.Operation.SCOPED_UPDATE}
                for provider in providers
            },
        }
        totals = prepare_sqlite_memberships(
            stage.REPO,
            payload,
            plan,
            self.root,
            self.root / "processed-cache",
            baseline_database=self.db,
        )

        self.assertEqual(totals["providers"], 2)
        self.assertGreater(totals["cities"], 0)
        self.assertGreater(totals["stops"], 0)
        for provider in providers:
            membership = payload["sources"][provider]["sqliteMemberships"]
            encoded = self.root.joinpath(membership["path"]).read_bytes()
            self.assertEqual(hashlib.sha256(encoded).hexdigest(), membership["sha256"])
            city_memberships = json.loads(encoded)
            with closing(stage.open_readonly(self.db)) as connection:
                expected = {}
                for city_id, stop_id in connection.execute(
                    "SELECT city_id, stop_id FROM provider_city_stops "
                    "WHERE provider_id=? ORDER BY city_id, stop_id",
                    (provider,),
                ):
                    expected.setdefault(city_id, []).append(stop_id)
            self.assertEqual(city_memberships, expected)
            self.sources[provider] = payload["sources"][provider]

        self.write_inputs()
        inspected = stage.inspect_plan(self.data, self.input)
        self.assertEqual(
            {provider: inspected["work"][provider] for provider in providers},
            {provider: stage.Operation.SCOPED_UPDATE for provider in providers},
        )

        candidate = self.data / "releases" / "membership-reuse-candidate"
        candidate.mkdir()
        shutil.copyfile(self.db, candidate / stage.DATABASE)
        with sqlite3.connect(candidate / stage.DATABASE) as connection:
            connection.execute(
                "INSERT INTO metadata(key, value) VALUES('releaseID', ?) "
                "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (candidate.name,),
            )
            connection.commit()
        job = {
            key: inspected[key]
            for key in (
                "work", "adapters", "windows", "calendarEvidence", "calendarAdapters",
                "releaseID", "manifestRecord",
            )
        }
        job.update(
            releaseID=candidate.name,
            databaseVersion="membership-reuse-fixture",
            estimatedJournalBytes=16 * 1024 * 1024,
        )
        report = stage.execute_native_candidate(
            self.data,
            candidate,
            job,
            "membership-reuse-fixture",
        )
        self.assertEqual(report["status"], "CANDIDATE_UPDATED")
        with closing(stage.open_readonly(candidate / stage.DATABASE)) as connection:
            self.assertEqual(
                connection.execute("PRAGMA integrity_check").fetchone(),
                ("ok",),
            )
            self.assertIsNone(connection.execute("PRAGMA foreign_key_check").fetchone())

    def test_austrian_membership_handoff_filters_current_ids_through_published_packages(self):
        from scripts.incremental_pipeline_orchestrator import prepare_sqlite_memberships

        stop_data = self.release / "stop-data"
        packages = stop_data / "stops"
        packages.mkdir(parents=True)
        city_entries = []
        for city_id in ("wien", "st-poelten"):
            package_path = packages / f"{city_id}.json"
            package_path.write_text(json.dumps([
                {"id": "austrian-s1", "sourceStopIDs": ["austrian-s1"]},
                {"id": "austrian-s2", "sourceStopIDs": ["austrian-s2"]},
            ]))
            city_entries.append({"id": city_id, "url": f"stops/{city_id}.json"})
        (stop_data / "manifest.json").write_text(json.dumps({
            "version": "fixture", "cities": city_entries,
        }))

        archive_path = self.root / "vor-new-stop.zip"
        make_feed(
            archive_path,
            "vor-new-stop",
            count=3,
            native_prefix="austrian-",
        )
        with zipfile.ZipFile(archive_path) as source_archive:
            members = {name: source_archive.read(name) for name in source_archive.namelist()}
        members["stops.txt"] += b"austrian-s3,New stop,48.25,16.35\n"
        with zipfile.ZipFile(archive_path, "w", compression=zipfile.ZIP_DEFLATED) as archive:
            for name, contents in members.items():
                archive.writestr(name, contents)
        self.sources["vor"] = source(
            sha256=content(archive_path),
            path=archive_path.name,
            validation="passed",
        )
        self.write_inputs()
        payload = json.loads(self.input.read_text(encoding="utf-8"))
        plan = {
            "sources": {
                "vor": {"effectiveWork": stage.Operation.SCOPED_UPDATE},
            },
        }

        totals = prepare_sqlite_memberships(
            stage.REPO,
            payload,
            plan,
            self.root,
            self.root / "processed-cache",
            baseline_database=self.db,
        )

        self.assertEqual(totals["providers"], 1)
        membership = payload["sources"]["vor"]["sqliteMemberships"]
        self.assertEqual(membership["generator"], "verified-published-stop-packages")
        city_memberships = json.loads(self.root.joinpath(membership["path"]).read_text())
        self.assertEqual(set(city_memberships), {"wien", "st-poelten"})
        self.assertEqual(set(city_memberships["wien"]), {"austrian-s1", "austrian-s2"})
        self.assertNotIn("austrian-s3", city_memberships["wien"])

    def test_published_membership_reuse_rejects_changed_provider_stop_identity(self):
        from scripts.incremental_pipeline_orchestrator import prepare_sqlite_memberships

        archive_path = self.root / "germany-stop-identity-changed.zip"
        make_feed(archive_path, "germany-new-stop", count=3)
        with zipfile.ZipFile(archive_path) as source_archive:
            members = {name: source_archive.read(name) for name in source_archive.namelist()}
        members["stops.txt"] = members["stops.txt"].replace(
            b"s2,Terminal", b"s3,Terminal",
        )
        members["stop_times.txt"] = members["stop_times.txt"].replace(
            b",s2,2,", b",s3,2,",
        )
        with zipfile.ZipFile(archive_path, "w", compression=zipfile.ZIP_DEFLATED) as archive:
            for name, contents in members.items():
                archive.writestr(name, contents)
        self.sources["germany"] = source(
            sha256=content(archive_path),
            path=archive_path.name,
            validation="passed",
        )
        self.write_inputs()
        payload = json.loads(self.input.read_text(encoding="utf-8"))
        plan = {
            "sources": {
                "germany": {"effectiveWork": stage.Operation.SCOPED_UPDATE},
            },
        }

        with self.assertRaisesRegex(
            ValueError,
            r"germany: published city package cannot classify new GTFS stops",
        ):
            prepare_sqlite_memberships(
                stage.REPO,
                payload,
                plan,
                self.root,
                self.root / "processed-cache",
                baseline_database=self.db,
            )

    def test_austrian_annual_components_use_prepared_bundle_and_remain_pinned(self):
        from scripts.incremental_unified_sqlite import adapter_inputs

        bundle_path = self.root / self.sources["vor"]["path"]
        component_paths = [
            self.root / "vor-2026-component.zip",
            self.root / "vor-2027-component.zip",
        ]
        for index, path in enumerate(component_paths):
            make_feed(path, f"vor component {index}", count=2, native_prefix="austrian-")
        raw = dict(self.sources["vor"])
        raw["components"] = {
            str(year): {
                "path": path.name,
                "sha256": content(path),
                "size": path.stat().st_size,
                "status": "verified",
            }
            for year, path in zip((2026, 2027), component_paths)
        }

        prepared = adapter_inputs(
            "vor", self.registry["vor"], raw, self.root, None,
        )
        calendar = stage.calendar_adapter_inputs("vor", self.registry["vor"], raw, self.root)
        self.assertEqual(calendar["archives"], prepared["archives"])
        self.assertEqual(set(calendar["pinnedInputs"]),
                         {str(bundle_path), *(str(path) for path in component_paths)})


        self.assertEqual(
            [Path(path).resolve() for path in prepared["archives"]],
            [bundle_path.resolve()],
        )
        pinned_paths = {Path(path).resolve() for path in prepared["pinnedInputs"]}
        self.assertEqual(
            pinned_paths,
            {bundle_path.resolve(), *(path.resolve() for path in component_paths),
             (self.root / raw["sqliteMemberships"]["path"]).resolve()},
        )

    def test_archive_preflight_does_not_require_generated_memberships(self):
        self.set_feed("cta-chicago", count=3)
        self.write_inputs()
        payload = json.loads(self.input.read_text(encoding="utf-8"))
        del payload["sources"]["cta-chicago"]["sqliteMemberships"]
        self.input.write_text(json.dumps(payload), encoding="utf-8")
        inspected = stage.inspect_plan(self.data, self.input, require_memberships=False)
        self.assertIn("cta-chicago", inspected["adapters"])
        with self.assertRaisesRegex(stage.BuildBlocked, "pinned input path required"):
            stage.inspect_plan(self.data, self.input)

    def test_archive_preflight_preserves_bad_provider_and_replans_independent_update(self):
        from scripts.incremental_pipeline_orchestrator import preserve_failed_native_inputs

        self.set_feed("cta-chicago", count=3)
        self.set_feed("stm-montreal", count=3)
        self.write_inputs()
        payload = json.loads(self.input.read_text(encoding="utf-8"))
        payload["sources"]["cta-chicago"]["path"] = "missing-archive.zip"
        self.input.write_text(json.dumps(payload), encoding="utf-8")
        inspected = stage.inspect_plan(self.data, self.input, require_memberships=False,
                                       collect_input_failures=True)
        self.assertEqual(set(inspected["inputFailures"]), {"cta-chicago"})
        self.assertIn("stm-montreal", inspected["adapters"])
        preserve_failed_native_inputs(payload, inspected["inputFailures"], inspected["inventory"])
        self.assertEqual(payload["skippedSources"]["cta-chicago"]["classification"], "preserved")
        self.input.write_text(json.dumps(payload), encoding="utf-8")
        replanned = stage.inspect_plan(self.data, self.input)
        self.assertNotIn("cta-chicago", replanned["work"])
        self.assertEqual(replanned["work"]["stm-montreal"], stage.Operation.SCOPED_UPDATE)

    def test_native_copy_on_write_keeps_open_reader_and_baseline_unchanged(self):
        source = self.root / "clone-source.sqlite"
        target = self.root / "clone-target.sqlite"
        with closing(sqlite3.connect(source)) as conn:
            conn.execute("CREATE TABLE sample (value TEXT)")
            conn.execute("INSERT INTO sample VALUES ('published')")
            conn.commit()
        with closing(stage.open_readonly(source)) as reader:
            if not stage.try_copy_on_write_clone(source, target):
                self.skipTest("filesystem does not offer native copy-on-write cloning")
            self.assertNotEqual(source.stat().st_ino, target.stat().st_ino)
            self.assertEqual(target.stat().st_nlink, 1)
            with closing(sqlite3.connect(target)) as writer:
                writer.execute("UPDATE sample SET value='staging'")
                writer.commit()
            self.assertEqual(reader.execute("SELECT value FROM sample").fetchone(), ("published",))
        with closing(stage.open_readonly(source)) as reader:
            self.assertEqual(reader.execute("SELECT value FROM sample").fetchone(), ("published",))

    def test_clone_falls_back_to_backup_when_filesystem_declines_reflink(self):
        target = self.root / "fallback.sqlite"
        with patch.object(stage, "try_copy_on_write_clone", return_value=False):
            with closing(stage.clone_database(self.db, target)) as cloned:
                self.assertEqual(cloned.execute("PRAGMA quick_check").fetchone(), ("ok",))
        self.assertNotEqual(self.db.stat().st_ino, target.stat().st_ino)

    def set_feed(self, provider, count=2, label=None, **kwargs):
        name = f"{provider}-{count}-{label or 'original'}.zip"
        path = self.root / name
        if provider in ("ttc-surface", "ttc-subway"):
            kwargs.setdefault("route_type", "1" if provider == "ttc-subway" else "3")
            kwargs.setdefault("public_stop_codes", True)
        make_feed(path, label or provider, count, native_prefix="austrian-" if provider == "vor" else "", **kwargs)
        members = self.root / f"{provider}-memberships.json"
        prefix = self.registry[provider]["stopPrefix"] + ("austrian-" if provider == "vor" else "")
        members.write_text(json.dumps({city: [prefix + "s1", prefix + "s2"] for city in PROVIDERS[provider]}))
        self.sources[provider] = source(sha256=content(path), path=name, sqliteMemberships={
            "path": members.name, "sha256": content(members),
        })

    def apply_stop_time_fixture_delta(self, provider):
        source_path = self.root / self.sources[provider]["path"]
        with zipfile.ZipFile(source_path) as source_archive:
            members = {name: source_archive.read(name) for name in source_archive.namelist()}
        stop_times = members["stop_times.txt"].decode("utf-8")
        stop_times = stop_times.replace("t0,s1,1,24:10:00", "t0,s1,1,24:11:00")
        stop_times = stop_times.replace("t1,s2,2,24:20:00\n", "")
        members["stop_times.txt"] = stop_times.encode("utf-8")
        updated_path = self.root / f"{provider}-delta.zip"
        with zipfile.ZipFile(updated_path, "w", compression=zipfile.ZIP_DEFLATED) as updated:
            for name, contents in members.items():
                updated.writestr(name, contents)
        self.sources[provider] = self.sources[provider] | {
            "path": updated_path.name,
            "sha256": content(updated_path),
        }

    def test_calendar_window_shift_changes_only_new_and_expired_dates(self):
        provider = "stm-montreal"
        previous = window("2026-12-01", "2026-12-16")
        requested = window("2026-12-02", "2026-12-17")
        with closing(sqlite3.connect(self.db)) as connection, connection:
            stage.update_window(connection, provider, previous)
            connection.executescript("""
                CREATE TEMP TABLE active_service_audit(action TEXT, service_date TEXT);
                CREATE TEMP TRIGGER audit_active_service_insert AFTER INSERT ON active_services
                BEGIN INSERT INTO active_service_audit VALUES ('INSERT', NEW.service_date); END;
                CREATE TEMP TRIGGER audit_active_service_delete AFTER DELETE ON active_services
                BEGIN INSERT INTO active_service_audit VALUES ('DELETE', OLD.service_date); END;
            """)
            metrics = {}
            stage.update_window(
                connection,
                provider,
                requested,
                previous_window=previous,
                update_metrics=metrics,
            )
            changes = connection.execute(
                "SELECT action, service_date FROM active_service_audit ORDER BY action"
            ).fetchall()
            self.assertEqual(
                changes,
                [("DELETE", "20261129"), ("INSERT", "20261217")],
            )
            self.assertEqual(metrics["mode"], "window-delta")
            self.assertEqual(metrics["processedDates"], 1)
            self.assertEqual(metrics["activeServiceRowsDeleted"], 1)
            self.assertEqual(metrics["activeServiceRowsInserted"], 1)

            connection.execute("DELETE FROM active_service_audit")
            unchanged_metrics = {}
            stage.update_window(
                connection,
                provider,
                requested,
                previous_window=requested,
                update_metrics=unchanged_metrics,
            )
            self.assertEqual(connection.execute(
                "SELECT count(*) FROM active_service_audit"
            ).fetchone(), (0,))
            self.assertEqual(unchanged_metrics["processedDates"], 0)
            self.assertEqual(unchanged_metrics["activeServiceRowsDeleted"], 0)
            self.assertEqual(unchanged_metrics["activeServiceRowsInserted"], 0)

    def test_calendar_only_reuses_same_calendar_rows_when_window_moves(self):
        provider = "cta-chicago"
        previous = window("2026-12-01", "2026-12-16")
        requested = window("2026-12-02", "2026-12-17")
        archive = self.root / self.sources[provider]["path"]
        adapter = self.registry[provider] | {
            "archives": [str(archive)],
            "pinnedInputs": {str(archive): stage.identity(archive)},
        }
        with closing(sqlite3.connect(self.db)) as connection, connection:
            stage.update_window(connection, provider, previous)
            connection.executescript("""
                CREATE TEMP TABLE calendar_update_audit(table_name TEXT, action TEXT);
                CREATE TEMP TRIGGER audit_calendar_update AFTER UPDATE ON calendar
                BEGIN INSERT INTO calendar_update_audit VALUES ('calendar', 'UPDATE'); END;
                CREATE TEMP TRIGGER audit_calendar_dates_update AFTER UPDATE ON calendar_dates
                BEGIN INSERT INTO calendar_update_audit VALUES ('calendar_dates', 'UPDATE'); END;
                CREATE TEMP TRIGGER audit_active_service_insert AFTER INSERT ON active_services
                BEGIN INSERT INTO calendar_update_audit VALUES ('active_services', 'INSERT'); END;
                CREATE TEMP TRIGGER audit_active_service_delete AFTER DELETE ON active_services
                BEGIN INSERT INTO calendar_update_audit VALUES ('active_services', 'DELETE'); END;
            """)
            changed_services = stage.import_provider_calendar(connection, provider, adapter)
            self.assertEqual(changed_services, set())
            metrics = {}
            stage.update_window(
                connection,
                provider,
                requested,
                previous_window=previous,
                reprocess_existing_dates=bool(changed_services),
                update_metrics=metrics,
            )
            self.assertEqual(metrics["mode"], "window-delta")
            self.assertEqual(metrics["processedDates"], 1)
            self.assertEqual(metrics["activeServiceRowsDeleted"], 1)
            self.assertEqual(metrics["activeServiceRowsInserted"], 1)
            self.assertEqual(connection.execute(
                "SELECT table_name, action FROM calendar_update_audit ORDER BY table_name, action"
            ).fetchall(), [
                ("active_services", "DELETE"),
                ("active_services", "INSERT"),
            ])

    def set_calendar_evidence(self, provider, required):
        archive = self.root / self.sources[provider]["path"]
        first = date.fromisoformat(required["validFrom"])
        last = date.fromisoformat(required["validThrough"])
        days = (last - first).days + 1
        timezone_name = self.registry[provider].get("timezone", "Europe/Berlin")
        raw = validate_timetable(archive, timezone_name=timezone_name, today=first, days=days)
        expected = [(first + timedelta(days=offset)).isoformat() for offset in range(days)]
        evidence = raw | {
            "schemaVersion": 1,
            "rawSHA256": content(archive),
            "requiredWindow": required,
            "timezone": timezone_name,
            "complete": raw["coverageDates"] == expected,
        }
        self.sources[provider]["requiredWindow"] = required
        self.sources[provider]["calendarEvidence"] = evidence

    def save_baseline(self, release=None, sources=None):
        release = release or self.release
        sources = sources or self.sources
        published = {}
        skipped_sources = {}
        registry = stage.source_registry(stage.REPO)
        for name, entry in sources.items():
            capabilities = ["REUSE"]
            adapter = registry.get(name, {})
            group_members = stage.configured_group_members(registry, name)
            grouped = len(group_members) > 1
            from scripts.bootstrap_incremental_baseline import source_role

            role, ownership = source_role(name, adapter)
            scope = classify_sql_adapter(adapter, role)
            if scope["implementationSupported"]:
                capabilities.extend(("CALENDAR_ONLY", "SCOPED_UPDATE"))
            published[name] = entry | {
                "publishedWindow": entry["requiredWindow"],
                "operations": capabilities,
                "expectsSqlTripOwnership": ownership,
                "sqlOwnershipWitness": ownership,
            }
            if grouped:
                active_members = sorted(member for member in sources if member in group_members)
                for missing_member in sorted(set(group_members) - set(active_members)):
                    skipped_sources[missing_member] = {
                        "status": "skipped-unavailable",
                        "classification": "optional",
                        "reason": "not-in-fixture-baseline",
                    }
                published[name].update({
                    "mergeGroup": adapter["mergeGroup"],
                    "mergeGroupMembers": list(group_members),
                    "mergeGroupActiveMembers": active_members,
                    "publishedOutputEvidence": {
                        "scopedCapability": True,
                        "mergeGroupMembers": list(group_members),
                        "mergeGroupActiveMembers": active_members,
                        "mergeGroupOwnershipMembers": active_members,
                        "mergeGroupOwnershipVerified": True,
                    },
                })
        (release / "release-metadata.json").write_text(json.dumps({
            "releaseID": release.name,
            "sourceArtifacts": {name: {"sha256": entry["sha256"]} for name, entry in sources.items()},
            "skippedSources": skipped_sources,
            "incrementalBuild": evidence(published, skippedSources=skipped_sources),
        }))

    def write_inputs(self, **overrides):
        candidate_sources = {}
        registry = stage.source_registry(stage.REPO)
        for provider, entry in self.sources.items():
            group_members = stage.configured_group_members(registry, provider)
            if len(group_members) > 1:
                entry = entry | {
                    "mergeGroup": registry[provider]["mergeGroup"],
                    "mergeGroupMembers": list(group_members),
                }
            candidate_sources[provider] = entry
        self.input.write_text(json.dumps(evidence(candidate_sources, diskEstimates={
            "candidateDatabaseBytes": 2 * GIB, "artifactsBytes": 0,
            "beforeCloneWorkspaceBytes": 20 * GIB, "workspaceBytes": 2 * GIB,
        }, **overrides)))

    def make_full(self, path, sources):
        with closing(connect(path)) as connection:
            connection.executescript("""
                CREATE INDEX raw_stops_by_canonical ON raw_stops(canonical_stop_id, stop_id);
                CREATE TABLE city_aliases(alias_city_id TEXT PRIMARY KEY,canonical_city_id TEXT);
                CREATE TABLE metadata(key TEXT PRIMARY KEY,value TEXT);
                CREATE TABLE city_departure_modes(city_id TEXT PRIMARY KEY, mode TEXT, timezone TEXT,
                    stop_id_prefix TEXT, identifier_prefix TEXT);
            """)
            for key, entry in sources.items():
                adapter = self.registry[key]
                with zipfile.ZipFile(self.root / entry["path"]) as raw_archive:
                    with closing(stage.scoped_adapter_archive(raw_archive, adapter)) as archive:
                        populate_gtfs(connection, archive, provider_id=key,
                                      identifier_prefix=adapter["identifierPrefix"],
                                      stop_id_prefix=adapter["stopPrefix"])
                for city, stops in json.loads((self.root / entry["sqliteMemberships"]["path"]).read_text()).items():
                    register_city_stops(connection, key, ((city, stop) for stop in stops))
                    register_city_mode(connection, key, city, adapter["mode"], adapter["timezone"],
                                       adapter["stopPrefix"] if adapter["kind"] == "external" else "",
                                       adapter.get("publicIdentifierPrefix", ""))
                stage.update_window(connection, key, entry["requiredWindow"])
            resolve_canonical_stops(connection)
            update_terminal_stops(connection)
            rebuild_city_stops(connection)
            rebuild_city_departure_modes(connection)
            connection.commit()

    def build(self):
        if stage.free_bytes(self.root) < 45 * GIB:
            self.skipTest("local space is below the configured fixture guard")
        result = stage.execute(self.args)
        self.assertEqual(content(self.db), self.baseline_sha)
        return result

    def assert_discarded(self):
        self.assertFalse(self.output.exists())
        self.assertEqual(list(self.root.glob(".phase3-sqlite-*")), [])
        self.assertEqual(content(self.db), self.baseline_sha)
        self.assertEqual(self.pointer.readlink(), Path("releases/baseline"))

    def test_noop_and_preserved_stale(self):
        self.sources["vor"].update(status="preserved-stale", httpStatus=503)
        self.write_inputs()
        with patch.object(stage, "run_guarded", side_effect=AssertionError("NOOP executed a worker")):
            report = stage.execute(self.args)
        self.assertEqual(report["status"], "NOOP")
        self.assertEqual(report["plan"]["sources"]["vor"]["operation"], "PRESERVED_STALE")
        self.assert_discarded()

    def test_geometry_only_does_not_build_sqlite(self):
        self.sources["cta-chicago"]["dependencies"]["shapes"] = sha("new geometry")
        self.write_inputs()
        with patch.object(stage, "run_guarded", side_effect=AssertionError("geometry started SQLite")):
            result = stage.execute(self.args)
        self.assertEqual(result["status"], "NOOP")
        self.assertEqual(result["sqliteWork"]["cta-chicago"], "REUSE")
        self.assert_discarded()

    def test_artifact_only_build_clones_sqlite_without_provider_import(self):
        candidate_release_id = self.output.name
        with sqlite3.connect(self.db) as connection:
            connection.executemany(
                "INSERT INTO metadata(key, value) VALUES(?, ?)",
                (("releaseID", self.release.name), ("stopDataReleaseID", self.release.name),
                 ("stopDataManifestVersion", "fixture-v1")),
            )
        self.baseline_sha = content(self.db)
        self.args.release_manifest = {
            "releaseID": candidate_release_id, "version": "fixture-v1",
            "cities": [{"id": "chicago", "url": "stops/chicago.json"}],
        }
        plan = {
            "blockers": [], "fullRebuildReasons": [], "operation": "NOOP",
            "artifactOnly": True, "artifactOperation": "ARTIFACT_REBUILD",
            "artifactBlockers": [], "sources": {
                key: {"effectiveWork": "REUSE", "reason": "unchanged", "changedDependencies": []}
                for key in self.sources
            },
        }
        with patch.object(stage, "build_plan", return_value=plan), \
                patch.object(stage, "import_provider", side_effect=AssertionError("unexpected SQLite import")), \
                patch.object(stage, "import_provider_calendar", side_effect=AssertionError("unexpected calendar import")):
            report = stage.execute(self.args)
        self.assertEqual(report["status"], "ARTIFACT_ONLY_SQLITE_STAGED")
        self.assertEqual(report["sqliteOperation"], "ARTIFACT_ONLY_CLONE")
        self.assertEqual(report["metrics"]["checksums"]["active"]["sha256"], self.baseline_sha)
        with closing(stage.open_readonly(self.db)) as original, \
                closing(stage.open_readonly(self.output / stage.DATABASE)) as candidate:
            self.assertEqual(report["metrics"]["logicalDataSHA256"],
                             stage.logical_database_equivalence(original, candidate))
        self.assertFalse(os.path.samefile(self.db, self.output / stage.DATABASE))
        self.assertEqual(content(self.db), self.baseline_sha)
        self.assertEqual(list(self.root.glob(".phase3-sqlite-*")), [])
        with closing(stage.open_readonly(self.output / stage.DATABASE)) as candidate:
            metadata = dict(candidate.execute("SELECT key, value FROM metadata"))
        self.assertEqual(metadata["releaseID"], candidate_release_id)
        self.assertEqual(metadata["stopDataReleaseID"], candidate_release_id)
        self.assertEqual(metadata["stopDataManifestVersion"], "fixture-v1")

    def test_artifact_only_worker_failure_discards_private_staging(self):
        plan = {
            "blockers": [], "fullRebuildReasons": [], "operation": "NOOP",
            "artifactOnly": True, "artifactOperation": "ARTIFACT_REBUILD",
            "artifactBlockers": [], "sources": {
                key: {"effectiveWork": "REUSE", "reason": "unchanged", "changedDependencies": []}
                for key in self.sources
            },
        }
        with patch.object(stage, "build_plan", return_value=plan), \
                patch.object(stage, "run_guarded", return_value=137):
            with self.assertRaisesRegex(stage.BuildBlocked, r"worker failed \(137\)"):
                stage.execute(self.args)
        self.assertFalse(self.output.exists())
        self.assertEqual(list(self.root.glob(".phase3-sqlite-*")), [])
        self.assertEqual(content(self.db), self.baseline_sha)

    def test_multiple_supported_sizes_and_full_equivalence(self):
        self.set_feed("cta-chicago", 3, "small")
        self.set_feed("stm-montreal", 2500, "large")
        self.write_inputs()
        report = self.build()
        self.assertEqual(report["status"], "DETACHED_READY")
        self.assertEqual(
            {key: report["metrics"]["rows"][key] for key in (
                "deleted_stop_times", "inserted_stop_times",
            )},
            {"deleted_stop_times": 0, "inserted_stop_times": 5006},
        )
        detached = self.output / stage.DATABASE
        self.assertEqual(detached.stat().st_nlink, 1)
        self.assertFalse(os.path.samefile(self.db, detached))
        full = self.root / "full.sqlite"
        self.make_full(full, self.sources)
        with closing(stage.open_readonly(detached)) as current, closing(stage.open_readonly(full)) as rebuilt:
            for table in ("raw_stops", "routes", "trips", "stop_times", "calendar", "calendar_dates",
                          "active_services", "city_stops", "provider_entities", "city_departure_modes", "agencies"):
                with self.subTest(table=table):
                    self.assertEqual(sorted(current.execute(f"SELECT * FROM {table}")),
                                     sorted(rebuilt.execute(f"SELECT * FROM {table}")))
            self.assertEqual(current.execute("PRAGMA integrity_check").fetchone(), ("ok",))
            self.assertIsNone(current.execute("PRAGMA foreign_key_check").fetchone())

    def test_generic_isolated_external_family_matches_full_build(self):
        provider = "poland-poznan"
        adapter = self.registry[provider]
        PROVIDERS[provider] = [city["id"] for city in stage.load_external_cities(adapter["source"], stage.REPO)]
        self.addCleanup(PROVIDERS.pop, provider)
        self.set_feed(provider, 4, "family-representative")
        self.db.unlink()
        self.make_full(self.db, self.sources)
        self.save_baseline()
        self.baseline_sha = content(self.db)
        self.set_feed(provider, 7, "family-updated")
        self.write_inputs()

        report = self.build()
        self.assertEqual(report["plan"]["sources"][provider]["operation"], "SCOPED_UPDATE")
        full = self.root / "family-full.sqlite"
        self.make_full(full, self.sources)
        with closing(stage.open_readonly(self.output / stage.DATABASE)) as scoped, \
                closing(stage.open_readonly(full)) as canonical:
            for table in ("raw_stops", "routes", "trips", "stop_times", "calendar", "calendar_dates",
                          "active_services", "city_stops", "provider_entities", "city_departure_modes", "agencies"):
                with self.subTest(table=table):
                    self.assertEqual(sorted(scoped.execute(f"SELECT * FROM {table}")),
                                     sorted(canonical.execute(f"SELECT * FROM {table}")))
            self.assertEqual(scoped.execute("PRAGMA integrity_check").fetchone(), ("ok",))
            self.assertIsNone(scoped.execute("PRAGMA foreign_key_check").fetchone())

    def test_mbta_agency_filtered_update_matches_full_build(self):
        provider = "mbta-boston"
        adapter = self.registry[provider]
        previous_cities = PROVIDERS.get(provider)
        PROVIDERS[provider] = [
            city["id"] for city in stage.load_external_cities(adapter["source"], stage.REPO)
        ]
        self.addCleanup(
            lambda: PROVIDERS.pop(provider, None)
            if previous_cities is None else PROVIDERS.__setitem__(provider, previous_cities)
        )
        self.sources = {}
        self.set_feed(provider, 3, "mbta-baseline", agency="1", other_agency="9")
        self.db.unlink()
        self.make_full(self.db, self.sources)
        self.save_baseline()
        self.baseline_sha = content(self.db)

        self.set_feed(provider, 5, "mbta-updated", agency="1", other_agency="9")
        self.write_inputs()
        result = self.build()
        self.assertEqual(result["plan"]["sources"][provider]["operation"], "SCOPED_UPDATE")

        full = self.root / "mbta-full.sqlite"
        self.make_full(full, self.sources)
        with closing(stage.open_readonly(self.output / stage.DATABASE)) as scoped, \
                closing(stage.open_readonly(full)) as canonical:
            for table in ("raw_stops", "routes", "trips", "stop_times", "calendar", "calendar_dates",
                          "active_services", "city_stops", "provider_entities", "city_departure_modes", "agencies"):
                with self.subTest(table=table):
                    self.assertEqual(sorted(scoped.execute(f"SELECT * FROM {table}")),
                                     sorted(canonical.execute(f"SELECT * FROM {table}")))
            self.assertEqual(scoped.execute("SELECT count(*) FROM routes WHERE agency_id='9'").fetchone(), (0,))
            self.assertEqual(scoped.execute("PRAGMA integrity_check").fetchone(), ("ok",))
            self.assertIsNone(scoped.execute("PRAGMA foreign_key_check").fetchone())

    def test_511_scoped_native_id_update_matches_full_build_with_ownership(self):
        provider = "511-bay-area"
        adapter = self.registry[provider]
        previous_cities = PROVIDERS.get(provider)
        PROVIDERS[provider] = [
            city["id"] for city in stage.load_external_cities(adapter["source"], stage.REPO)
        ]
        self.addCleanup(
            lambda: PROVIDERS.pop(provider, None)
            if previous_cities is None else PROVIDERS.__setitem__(provider, previous_cities)
        )
        self.sources = {}
        self.set_feed(provider, 3, "511-native-baseline")
        self.db.unlink()
        self.make_full(self.db, self.sources)
        self.save_baseline()
        self.baseline_sha = content(self.db)

        self.set_feed(provider, 5, "511-native-update")
        self.write_inputs()
        report = self.build()
        self.assertEqual(report["plan"]["sources"][provider]["operation"], "SCOPED_UPDATE")

        full = self.root / "511-full.sqlite"
        self.make_full(full, self.sources)
        with closing(stage.open_readonly(self.output / stage.DATABASE)) as scoped, \
                closing(stage.open_readonly(full)) as canonical:
            for table in ("raw_stops", "routes", "trips", "stop_times", "calendar", "calendar_dates",
                          "active_services", "city_stops", "provider_entities", "city_departure_modes", "agencies"):
                with self.subTest(table=table):
                    self.assertEqual(sorted(scoped.execute(f"SELECT * FROM {table}")),
                                     sorted(canonical.execute(f"SELECT * FROM {table}")))
            self.assertEqual(scoped.execute("SELECT route_id FROM routes").fetchall(), [("r",)])
            self.assertEqual(scoped.execute("PRAGMA integrity_check").fetchone(), ("ok",))
            self.assertIsNone(scoped.execute("PRAGMA foreign_key_check").fetchone())

    def test_mbta_calendar_only_import_applies_the_full_importer_agency_filter(self):
        provider = "mbta-boston"
        adapter = self.registry[provider]
        cities = PROVIDERS.get(provider)
        PROVIDERS[provider] = [
            city["id"] for city in stage.load_external_cities(adapter["source"], stage.REPO)
        ]
        self.addCleanup(
            lambda: PROVIDERS.pop(provider, None)
            if cities is None else PROVIDERS.__setitem__(provider, cities)
        )
        self.sources = {}
        self.set_feed(provider, 2, "mbta-calendar", agency="1", other_agency="9")
        self.db.unlink()
        self.make_full(self.db, self.sources)
        archive = self.root / self.sources[provider]["path"]
        calendar_adapter = {
            "kind": "external",
            "sqlEnabled": True,
            "agencyID": "1",
            "identifierPrefix": adapter["identifierPrefix"],
            "archives": [str(archive)],
            "pinnedInputs": {str(archive): stage.identity(archive)},
        }
        with sqlite3.connect(self.db) as connection:
            connection.execute("BEGIN IMMEDIATE")
            stage.import_provider_calendar(connection, provider, calendar_adapter)
            service_ids = {
                row[0] for row in connection.execute("SELECT service_id FROM calendar")
            }
            connection.rollback()
        self.assertEqual(service_ids, {"mbta-boston:svc"})

    def test_germany_calendar_only_matches_full_build_without_reimporting_structure(self):
        provider = "germany"
        structure_tables = ("raw_stops", "routes", "trips", "stop_times", "provider_entities")
        with closing(stage.open_readonly(self.db)) as baseline:
            before = {
                table: baseline.execute(f"SELECT * FROM {table} ORDER BY 1").fetchall()
                for table in structure_tables
            }

        self.sources[provider]["requiredWindow"] = window("2026-12-01", "2026-12-16")
        self.set_calendar_evidence(provider, self.sources[provider]["requiredWindow"])
        self.write_inputs()
        report = self.build()
        self.assertEqual(report["plan"]["sources"][provider]["operation"], "CALENDAR_ONLY")
        self.assertEqual(report["metrics"]["rows"]["inserted_stop_times"], 0)

        with closing(stage.open_readonly(self.output / stage.DATABASE)) as scoped:
            after = {
                table: scoped.execute(f"SELECT * FROM {table} ORDER BY 1").fetchall()
                for table in structure_tables
            }
        self.assertEqual(after, before)

        full = self.root / "germany-calendar-only-full.sqlite"
        self.make_full(full, self.sources)
        with closing(stage.open_readonly(self.output / stage.DATABASE)) as scoped, \
                closing(stage.open_readonly(full)) as canonical:
            for table in ("calendar", "calendar_dates", "active_services", "provider_entities"):
                with self.subTest(table=table):
                    self.assertEqual(sorted(scoped.execute(f"SELECT * FROM {table}")),
                                     sorted(canonical.execute(f"SELECT * FROM {table}")))

    def test_shared_merge_group_update_is_atomic_and_matches_full_build(self):
        providers = ("cta-chicago", "stm-montreal")
        previous_city_values = {provider: PROVIDERS[provider] for provider in providers}
        self.addCleanup(lambda: PROVIDERS.update(previous_city_values))
        for provider in providers:
            PROVIDERS[provider] = ["shared-group-city"]
            self.registry[provider] = self.registry[provider] | {
                "mergeGroup": "fixture-shared-city",
                "timezone": "Europe/Berlin",
                "mode": "canonical",
            }
            self.set_feed(provider, 2, f"{provider}-group-baseline")

        self.db.unlink()
        self.make_full(self.db, self.sources)
        self.set_feed("cta-chicago", 3, "cta-group-update")
        self.set_feed("stm-montreal", 2, "stm-group-unchanged")

        registry = stage.source_registry(stage.REPO)
        for provider in providers:
            registry[provider] = self.registry[provider]

        adapters = {}
        for provider in providers:
            config = self.registry[provider]
            archive = self.root / self.sources[provider]["path"]
            membership = self.root / self.sources[provider]["sqliteMemberships"]["path"]
            adapters[provider] = {
                "kind": "external",
                "identifierPrefix": config["identifierPrefix"],
                "stopPrefix": config["stopPrefix"],
                "timezone": config["timezone"],
                "mode": config["mode"],
                "publicIdentifierPrefix": config.get("publicIdentifierPrefix", ""),
                "agencyID": None,
                "archives": [str(archive)],
                "cities": json.loads(membership.read_text()),
                "normalized": None,
                "pinnedInputs": {
                    str(archive): stage.identity(archive),
                    str(membership): stage.identity(membership),
                },
            }

        candidate_directory = self.root / "shared-group-candidate"
        candidate_directory.mkdir()
        candidate_database = candidate_directory / stage.DATABASE
        job = {
            "work": {provider: stage.Operation.SCOPED_UPDATE for provider in providers},
            "adapters": adapters,
            "calendarAdapters": {},
            "calendarEvidence": {},
            "windows": {provider: self.sources[provider]["requiredWindow"] for provider in providers},
            "releaseID": "shared-group-candidate",
            "databaseVersion": "fixture-database-version",
        }
        with patch.object(stage, "source_registry", return_value=registry):
            metrics = stage.build_database(self.db, candidate_database, job)

        full = self.root / "shared-group-full.sqlite"
        self.make_full(full, self.sources)
        with closing(stage.open_readonly(candidate_database)) as scoped, \
                closing(stage.open_readonly(full)) as canonical:
            for table in ("raw_stops", "routes", "trips", "stop_times", "calendar", "calendar_dates",
                          "active_services", "city_stops", "provider_entities", "city_departure_modes", "agencies"):
                with self.subTest(table=table):
                    self.assertEqual(sorted(scoped.execute(f"SELECT * FROM {table}")),
                                     sorted(canonical.execute(f"SELECT * FROM {table}")))
            self.assertEqual(scoped.execute("PRAGMA integrity_check").fetchone(), ("ok",))
            self.assertIsNone(scoped.execute("PRAGMA foreign_key_check").fetchone())
        self.assertGreater(metrics["rows"]["deleted_stop_times"], 0)
        self.assertEqual(metrics["rows"]["stop_times_delta"], {})
        self.assertEqual(
            metrics["deltaFallbackReasons"],
            {
                "cta-chicago": "atomic-merge-group-requires-cross-provider-row-comparison",
                "stm-montreal": "atomic-merge-group-requires-cross-provider-row-comparison",
            },
        )

        # A failed second participant must roll back the entire staged group.
        baseline_sha = content(self.db)
        candidate_database.unlink()
        job["adapters"]["stm-montreal"]["archives"] = [
            str(self.root / "missing-group-member.zip"),
        ]
        with patch.object(stage, "source_registry", return_value=registry):
            with self.assertRaises(FileNotFoundError):
                stage.build_database(self.db, candidate_database, job)
        self.assertEqual(content(self.db), baseline_sha)
        with closing(stage.open_readonly(self.db)) as baseline, \
                closing(stage.open_readonly(candidate_database)) as rolled_back:
            for table in ("raw_stops", "routes", "trips", "stop_times", "calendar", "calendar_dates",
                          "active_services", "city_stops", "provider_entities", "city_departure_modes", "agencies"):
                with self.subTest(rollback_table=table):
                    self.assertEqual(sorted(rolled_back.execute(f"SELECT * FROM {table}")),
                                     sorted(baseline.execute(f"SELECT * FROM {table}")))
            self.assertEqual(rolled_back.execute("PRAGMA integrity_check").fetchone(), ("ok",))

    def test_scoped_gtfs_import_preserves_callers_transaction_for_rollback(self):
        transaction_database = self.root / "transaction-probe.sqlite"
        transaction_database.write_bytes(self.db.read_bytes())
        feed = self.root / "transaction-probe.zip"
        make_feed(feed, "transaction-probe", 2)

        connection = sqlite3.connect(transaction_database)
        try:
            connection.execute("BEGIN IMMEDIATE")
            connection.execute(
                "INSERT INTO metadata(key, value) VALUES ('rollbackProbe', 'pending')",
            )
            with zipfile.ZipFile(feed) as archive:
                populate_gtfs(
                    connection,
                    archive,
                    identifier_prefix="transaction:",
                    stop_id_prefix="transaction:",
                    provider_id="transaction-probe",
                    commit=False,
                )
            self.assertTrue(connection.in_transaction)
            connection.rollback()
        finally:
            connection.close()

        with closing(stage.open_readonly(transaction_database)) as reopened:
            self.assertIsNone(reopened.execute(
                "SELECT value FROM metadata WHERE key='rollbackProbe'",
            ).fetchone())
            self.assertIsNone(reopened.execute(
                "SELECT 1 FROM provider_entities WHERE provider_id='transaction-probe' LIMIT 1",
            ).fetchone())

    def test_shared_merge_group_execute_keeps_baseline_immutable_and_matches_full_build(self):
        providers = ("ttc-surface", "ttc-subway")
        previous_city_values = {provider: PROVIDERS.get(provider) for provider in providers}
        self.addCleanup(lambda: PROVIDERS.update(previous_city_values))
        for provider in providers:
            adapter = self.registry[provider]
            PROVIDERS[provider] = [
                city["id"] for city in stage.load_external_cities(adapter["source"], stage.REPO)
            ]
            self.set_feed(provider, 2, f"{provider}-group-baseline")

        self.db.unlink()
        self.make_full(self.db, self.sources)
        self.save_baseline()
        self.baseline_sha = content(self.db)

        self.set_feed("ttc-surface", 3, "ttc-surface-group-update")
        self.write_inputs()
        inspected = stage.inspect_plan(self.data, self.input)
        for provider in providers:
            self.assertEqual(
                inspected["work"][provider], stage.Operation.SCOPED_UPDATE,
            )

        candidate = self.data / "releases" / "private-ttc-group"
        candidate.mkdir()
        shutil.copyfile(self.db, candidate / stage.DATABASE)
        with sqlite3.connect(candidate / stage.DATABASE) as connection:
            connection.execute(
                "INSERT INTO metadata(key, value) VALUES('releaseID', ?) "
                "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (candidate.name,),
            )
            connection.commit()
        job = {
            key: inspected[key]
            for key in (
                "work", "adapters", "windows", "calendarEvidence", "calendarAdapters",
            )
        }
        job.update(
            releaseID=candidate.name,
            databaseVersion="ttc-group-delta-fixture",
            estimatedJournalBytes=16 * 1024 * 1024,
        )
        report = stage.execute_native_candidate(
            self.data, candidate, job, "ttc-group-delta-fixture",
        )
        self.assertEqual(report["status"], "CANDIDATE_UPDATED")
        self.assertIn(
            "ttc-subway|ttc-surface",
            report["metrics"]["rows"]["stop_times_delta"],
            str(report["metrics"]["deltaFallbackReasons"]),
        )
        self.assertEqual(report["metrics"]["preparedDeltaProviders"], sorted(providers))
        staged_group = report["metrics"]["preparedProviderTableDeltaCounts"][
            "ttc-subway|ttc-surface"
        ]
        self.assertIn("trips", staged_group)
        self.assertIn("raw_stops", staged_group)
        group_delta = report["metrics"]["rows"]["stop_times_delta"]["ttc-subway|ttc-surface"]
        self.assertGreater(group_delta["rowsComparedBeforeWrite"], 0)
        self.assertEqual(group_delta["rowsChanged"], 2)
        self.assertEqual(report["metrics"]["deltaFallbackReasons"], {})
        self.assertEqual(
            sorted(report["metrics"]["mergeGroupTableChanges"]["ttc-subway|ttc-surface"]["members"]),
            ["ttc-subway", "ttc-surface"],
        )
        self.assertEqual(
            set(report["metrics"]["mergeGroupTableChanges"]["ttc-subway|ttc-surface"]["ownership"]),
            {"provider_entities", "provider_city_stops", "provider_city_modes"},
        )

        full = self.root / "shared-group-execute-full.sqlite"
        self.make_full(full, self.sources)
        with closing(stage.open_readonly(candidate / stage.DATABASE)) as scoped, \
                closing(stage.open_readonly(full)) as canonical:
            for table in ("raw_stops", "routes", "trips", "stop_times", "calendar", "calendar_dates",
                          "active_services", "city_stops", "provider_entities", "city_departure_modes", "agencies"):
                with self.subTest(table=table):
                    self.assertEqual(sorted(scoped.execute(f"SELECT * FROM {table}")),
                                     sorted(canonical.execute(f"SELECT * FROM {table}")))
            self.assertEqual(scoped.execute("PRAGMA integrity_check").fetchone(), ("ok",))
            self.assertIsNone(scoped.execute("PRAGMA foreign_key_check").fetchone())
        self.assertEqual(content(self.db), self.baseline_sha)

    def test_independent_groups_accept_identical_shared_agency_update(self):
        providers = ("cta-chicago", "stm-montreal")
        for provider in providers:
            self.prepare_shared_agency_feed(provider, "shared-agency-update")

        self.write_inputs()
        inspected = stage.inspect_plan(self.data, self.input)
        for provider in providers:
            self.assertEqual(inspected["work"][provider], stage.Operation.SCOPED_UPDATE)

        candidate = self.data / "releases" / "private-shared-agency"
        candidate.mkdir()
        shutil.copyfile(self.db, candidate / stage.DATABASE)
        with sqlite3.connect(candidate / stage.DATABASE) as connection:
            connection.execute(
                "INSERT INTO metadata(key, value) VALUES('releaseID', ?) "
                "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (candidate.name,),
            )
            connection.commit()
        job = {
            key: inspected[key]
            for key in (
                "work", "adapters", "windows", "calendarEvidence", "calendarAdapters",
            )
        }
        for provider in providers:
            job["adapters"][provider]["identifierPrefix"] = "shared:"
        job.update(
            releaseID=candidate.name,
            baselineReleaseID=inspected["releaseID"],
            baselineManifestRecord=inspected["manifestRecord"],
            databaseVersion="shared-agency-delta-fixture",
            estimatedJournalBytes=16 * 1024 * 1024,
            providerInputCacheRoot=str(self.data / "cache" / "gtfs" / "external-build"),
        )
        prepare = stage._prepare_stop_times_delta
        preparation_calls = 0

        def fail_second_delta(*args, **kwargs):
            nonlocal preparation_calls
            preparation_calls += 1
            if preparation_calls == 2:
                raise stage.BuildBlocked("simulated interruption after first delta group")
            return prepare(*args, **kwargs)

        with patch.object(stage, "_prepare_stop_times_delta", side_effect=fail_second_delta), \
                self.assertRaisesRegex(stage.BuildBlocked, "simulated interruption"):
            stage.execute_native_candidate(
                self.data, candidate, job, "shared-agency-delta-fixture",
            )

        delta_cache_root = self.data / "cache" / "gtfs" / "external-build" / "native-incremental"
        delta_cache_entries = [path for path in delta_cache_root.iterdir() if path.is_dir()]
        self.assertEqual(len(delta_cache_entries), 1)
        partial_manifest = json.loads(
            (delta_cache_entries[0] / "manifest.json").read_text(encoding="utf-8")
        )
        self.assertEqual(len(partial_manifest["groups"]), 1)

        resumed_calls = 0

        def resume_missing_delta(*args, **kwargs):
            nonlocal resumed_calls
            resumed_calls += 1
            return prepare(*args, **kwargs)

        with patch.object(stage, "_prepare_stop_times_delta", side_effect=resume_missing_delta):
            report = stage.execute_native_candidate(
                self.data, candidate, job, "shared-agency-delta-fixture",
            )

        self.assertEqual(report["status"], "CANDIDATE_UPDATED")
        self.assertEqual(resumed_calls, 1)
        self.assertEqual(list(delta_cache_root.iterdir()), [delta_cache_root / ".lock"])

    def test_native_delta_cache_resumes_partial_groups_in_plan_order(self):
        from scripts.incremental_unified_sqlite import _publish_native_delta_cache

        provider_root = self.data / "cache" / "gtfs" / "external-build" / "native-incremental"
        provider_root.mkdir(parents=True)
        work = [("z-group", ("z-provider",)), ("a-group", ("a-provider",)),
                ("m-group", ("m-provider",))]
        context = {
            "providerRoot": provider_root,
            "directory": provider_root / ("f" * 64),
            "key": "f" * 64,
            "descriptor": {"groups": [{"groupID": key} for key, _ in work]},
        }

        def record_for(index):
            source = self.root / f"native-delta-{index}.sqlite"
            with sqlite3.connect(source) as connection:
                connection.execute("CREATE TABLE sample(value TEXT)")
                connection.execute("INSERT INTO sample VALUES(?)", (work[index][0],))
            return {
                "path": str(source),
                "identity": list(stage.identity(source)),
                "members": list(work[index][1]),
                "metrics": {"rowsRead": index + 1, "rowsChanged": 1},
            }

        cached_groups = {}
        for index in (0, 2):
            cached_groups[work[index][0]] = _publish_native_delta_cache(
                context, work, index, record_for(index),
            )
        resumed = stage._read_native_delta_cache(context, work)
        self.assertEqual(set(resumed), {"z-group", "m-group"})
        cached_groups["a-group"] = _publish_native_delta_cache(
            context, work, 1, record_for(1),
        )
        complete = stage._read_native_delta_cache(context, work)
        self.assertEqual(list(complete), ["z-group", "a-group", "m-group"])
        self.assertEqual(complete["a-group"]["metrics"]["rowsRead"], 2)
        from scripts.published_artifact_retention import Retention

        retention = Retention(
            self.data,
            self.data / "cache" / "gtfs" / "external-departure-partitions",
        )
        entry = retention.capture(context["directory"].resolve(), "native-incremental", "transformed")
        self.assertTrue(entry.complete, entry.reason)

    def test_structural_baseline_replay_and_conflict_guard_cover_all_tables(self):
        key_columns_by_table = {
            "agencies": ("agency_id",),
            "raw_stops": ("stop_id",),
            "routes": ("route_id",),
            "trips": ("trip_id",),
            "calendar": ("service_id",),
            "calendar_dates": ("service_id", "service_date"),
            "transfers": (
                "from_stop_id", "to_stop_id", "from_trip_id", "to_trip_id",
                "from_route_id", "to_route_id",
            ),
            "pathways": ("pathway_id",),
        }
        for table, keys in key_columns_by_table.items():
            with self.subTest(table=table):
                columns = (*keys, "payload")
                quoted_columns = ",".join(f'"{column}" TEXT NOT NULL' for column in columns)
                primary_key = ",".join(f'"{column}"' for column in keys)
                destination = sqlite3.connect(":memory:")
                destination.execute(
                    f'CREATE TABLE "{table}" ({quoted_columns}, PRIMARY KEY ({primary_key}))'
                )
                key_values = tuple(f"key-{index}" for index in range(len(keys)))
                baseline = (*key_values, "before")
                target = (*key_values, "after")
                destination.execute(
                    f'INSERT INTO "{table}" VALUES ({",".join("?" for _ in columns)})',
                    baseline,
                )
                delta_path = self.root / f"structural-{table}.sqlite"
                before_columns = tuple(f"__phase7_before_{column}" for column in columns)
                delta_columns = ("operation", *before_columns, *columns)
                with sqlite3.connect(delta_path) as delta:
                    delta.execute(
                        f'CREATE TABLE "structural_delta_{table}" ('
                        + ",".join(f'"{column}"' + (" TEXT" if index == 0 else " TEXT")
                                   for index, column in enumerate(delta_columns))
                        + ")"
                    )
                    delta.execute(
                        f'INSERT INTO "structural_delta_{table}" VALUES '
                        f'({",".join("?" for _ in delta_columns)})',
                        ("update", *baseline, *target),
                    )
                metrics = {"rowsRead": 1, "rowsChanged": 1, "rowsUpdated": 1}
                first = stage._apply_prepared_structural_table_delta(
                    destination, delta_path, table, keys, metrics, ("provider-one",),
                )
                replay = stage._apply_prepared_structural_table_delta(
                    destination, delta_path, table, keys, metrics, ("provider-two",),
                )
                self.assertEqual(first["rowsChanged"], 1)
                self.assertEqual(replay["rowsChanged"], 0)
                destination.execute(
                    f'UPDATE "{table}" SET payload=? WHERE {" AND ".join(f"{key}=?" for key in keys)}',
                    ("conflicting-value", *key_values),
                )
                with self.assertRaisesRegex(stage.BuildBlocked, f"table={table}"):
                    stage._apply_prepared_structural_table_delta(
                        destination, delta_path, table, keys, metrics, ("provider-three",),
                    )
                destination.close()

    def test_structural_agency_insert_reuses_identical_unowned_destination_row(self):
        destination = sqlite3.connect(":memory:")
        columns = ("agency_id", "agency_name", "agency_url", "agency_timezone")
        destination.execute(
            "CREATE TABLE agencies (agency_id TEXT PRIMARY KEY, agency_name TEXT, "
            "agency_url TEXT, agency_timezone TEXT)"
        )
        target = ("au-transperth:SCT-RRP", "Transperth", "https://example.test", "Australia/Perth")
        destination.execute("INSERT INTO agencies VALUES (?, ?, ?, ?)", target)
        delta_path = self.root / "structural-agency-identical-insert.sqlite"
        delta_columns = (
            "operation",
            *(f"__phase7_before_{column}" for column in columns),
            *columns,
        )
        with sqlite3.connect(delta_path) as delta:
            delta.execute(
                'CREATE TABLE structural_delta_agencies ('
                + ",".join(f'"{column}" TEXT' for column in delta_columns)
                + ")"
            )
            delta.execute(
                "INSERT INTO structural_delta_agencies VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                ("insert", *(None for _ in columns), *target),
            )

        applied = stage._apply_prepared_structural_table_delta(
            destination,
            delta_path,
            "agencies",
            ("agency_id",),
            {"rowsRead": 1, "rowsChanged": 1, "rowsInserted": 1},
            ("australia-transperth",),
        )
        self.assertEqual(applied["rowsChanged"], 0)
        self.assertEqual(applied["rowsInserted"], 0)
        self.assertEqual(
            destination.execute("SELECT * FROM agencies WHERE agency_id=?", (target[0],)).fetchone(),
            target,
        )

        destination.execute(
            "UPDATE agencies SET agency_name='Conflicting operator' WHERE agency_id=?",
            (target[0],),
        )
        with self.assertRaisesRegex(
            stage.BuildBlocked,
            r"prepared structural delta conflicts with an already-applied target: "
            r"table=agencies;providers=australia-transperth;key=\('au-transperth:SCT-RRP',\)",
        ):
            stage._apply_prepared_structural_table_delta(
                destination,
                delta_path,
                "agencies",
                ("agency_id",),
                {"rowsRead": 1, "rowsChanged": 1, "rowsInserted": 1},
                ("australia-transperth",),
            )
        destination.close()

    def test_independent_groups_reject_conflicting_shared_agency_updates(self):
        providers = ("cta-chicago", "stm-montreal")
        labels = {"cta-chicago": "CTA agency update", "stm-montreal": "STM agency update"}
        for provider in providers:
            self.prepare_shared_agency_feed(provider, labels[provider])

        self.write_inputs()
        inspected = stage.inspect_plan(self.data, self.input)
        for provider in providers:
            self.assertEqual(inspected["work"][provider], stage.Operation.SCOPED_UPDATE)

        candidate = self.data / "releases" / "private-conflicting-agency"
        candidate.mkdir()
        shutil.copyfile(self.db, candidate / stage.DATABASE)
        with sqlite3.connect(candidate / stage.DATABASE) as connection:
            connection.execute(
                "INSERT INTO metadata(key, value) VALUES('releaseID', ?) "
                "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (candidate.name,),
            )
            connection.commit()
        candidate_database = candidate / stage.DATABASE
        baseline_sha = content(candidate_database)
        job = {
            key: inspected[key]
            for key in (
                "work", "adapters", "windows", "calendarEvidence", "calendarAdapters",
            )
        }
        for provider in providers:
            job["adapters"][provider]["identifierPrefix"] = "shared:"
        job.update(
            releaseID=candidate.name,
            baselineReleaseID=inspected["releaseID"],
            baselineManifestRecord=inspected["manifestRecord"],
            databaseVersion="shared-agency-conflict-fixture",
            estimatedJournalBytes=16 * 1024 * 1024,
            providerInputCacheRoot=str(self.data / "cache" / "gtfs" / "external-build"),
        )
        first_output = io.StringIO()
        with redirect_stderr(first_output), self.assertRaisesRegex(
                stage.BuildBlocked,
                "prepared structural delta conflicts with an already-applied target: table=agencies",
        ):
            stage.execute_native_candidate(self.data, candidate, job, "shared-agency-conflict-fixture")
        self.assertIn('"cacheStatus":"PUBLISHED"', first_output.getvalue())
        delta_cache_root = self.data / "cache" / "gtfs" / "external-build" / "native-incremental"
        delta_cache_entries = [path for path in delta_cache_root.iterdir() if path.is_dir()]
        self.assertEqual(len(delta_cache_entries), 1)

        second_output = io.StringIO()
        with redirect_stderr(second_output), self.assertRaisesRegex(
                stage.BuildBlocked,
                "prepared structural delta conflicts with an already-applied target: table=agencies",
        ):
            stage.execute_native_candidate(self.data, candidate, job, "shared-agency-conflict-fixture")
        self.assertIn('"cacheStatus":"HIT"', second_output.getvalue())
        self.assertNotIn('"operation":"stop-time-delta-preparation"', second_output.getvalue())
        self.assertEqual(len([path for path in delta_cache_root.iterdir() if path.is_dir()]), 1)
        self.assertEqual(content(candidate_database), baseline_sha)

    def prepare_shared_agency_feed(self, provider, agency_name):
        self.set_feed(provider, 2, agency_name)
        original = self.root / self.sources[provider]["path"]
        rewritten = self.root / f"{provider}-shared-agency.zip"
        short = "cta" if provider == "cta-chicago" else "stm"
        with zipfile.ZipFile(original) as archive:
            members = {name: archive.read(name) for name in archive.namelist()}
        members["routes.txt"] = members["routes.txt"].decode("utf-8").replace(
            "\nr,", f"\nroute-{short},"
        ).encode("utf-8")
        members["trips.txt"] = members["trips.txt"].decode("utf-8").replace(
            "r,svc,t", f"route-{short},service-{short},trip-{short}-"
        ).encode("utf-8")
        stop_times = members["stop_times.txt"].decode("utf-8")
        for index in range(2):
            stop_times = stop_times.replace(f"t{index},", f"trip-{short}-{index},")
        members["stop_times.txt"] = stop_times.encode("utf-8")
        members["calendar.txt"] = members["calendar.txt"].decode("utf-8").replace(
            "\nsvc,", f"\nservice-{short},"
        ).encode("utf-8")
        with zipfile.ZipFile(rewritten, "w", compression=zipfile.ZIP_DEFLATED) as archive:
            for name, contents in members.items():
                archive.writestr(name, contents)
        self.sources[provider] = self.sources[provider] | {
            "path": rewritten.name,
            "sha256": content(rewritten),
        }

    def test_austrian_linz_sources_update_as_one_atomic_group(self):
        providers = ("ooevv", "linz-ag")
        previous_city_values = {provider: PROVIDERS.get(provider) for provider in providers}

        def restore_city_values():
            for provider, value in previous_city_values.items():
                if value is None:
                    PROVIDERS.pop(provider, None)
                else:
                    PROVIDERS[provider] = value

        self.addCleanup(restore_city_values)
        for provider in providers:
            PROVIDERS[provider] = ["linz"]
            self.set_feed(provider, 2, f"{provider}-linz-baseline")
        self.db.unlink()
        self.make_full(self.db, self.sources)
        self.save_baseline()
        self.baseline_sha = content(self.db)

        self.set_feed("ooevv", 3, "ooevv-linz-update")
        self.write_inputs()
        report = self.build()
        self.assertEqual(report["plan"]["operation"], stage.Operation.SCOPED_UPDATE)
        for provider in providers:
            self.assertEqual(report["sqliteWork"][provider], stage.Operation.SCOPED_UPDATE)
            self.assertEqual(report["plan"]["sources"][provider]["atomicMergeGroupMembers"],
                             sorted(providers))

        full = self.root / "austrian-linz-full.sqlite"
        self.make_full(full, self.sources)
        with closing(stage.open_readonly(self.output / stage.DATABASE)) as scoped, \
                closing(stage.open_readonly(full)) as canonical:
            for table in ("raw_stops", "routes", "trips", "stop_times", "calendar", "calendar_dates",
                          "active_services", "city_stops", "provider_entities", "city_departure_modes", "agencies"):
                with self.subTest(table=table):
                    self.assertEqual(sorted(scoped.execute(f"SELECT * FROM {table}")),
                                     sorted(canonical.execute(f"SELECT * FROM {table}")))
            self.assertEqual(scoped.execute("PRAGMA integrity_check").fetchone(), ("ok",))
            self.assertIsNone(scoped.execute("PRAGMA foreign_key_check").fetchone())

    def test_austrian_calendar_only_updates_window_without_reimporting_structure(self):
        provider = "vor"
        required = window("2026-12-01", "2026-12-16")
        archive = self.root / self.sources[provider]["path"]
        raw_calendar = validate_timetable(
            archive, timezone_name="Europe/Vienna", today=date(2026, 12, 1), days=16,
        )
        calendar_evidence = raw_calendar | {
            "schemaVersion": 1,
            "rawSHA256": content(archive),
            "requiredWindow": required,
            "timezone": "Europe/Vienna",
            "complete": raw_calendar["coverageDates"] == [
                (date(2026, 12, 1) + timedelta(days=offset)).isoformat() for offset in range(16)
            ],
        }
        self.sources[provider] |= {"requiredWindow": required, "calendarEvidence": calendar_evidence}
        with closing(stage.open_readonly(self.db)) as baseline:
            structure_before = {
                table: baseline.execute(f"SELECT * FROM {table} ORDER BY 1").fetchall()
                for table in ("raw_stops", "routes", "trips", "stop_times")
            }
        self.write_inputs()
        report = self.build()
        self.assertEqual(report["plan"]["sources"][provider]["operation"], stage.Operation.CALENDAR_ONLY)
        self.assertEqual(report["metrics"]["rows"]["inserted_stop_times"], 0)
        with closing(stage.open_readonly(self.output / stage.DATABASE)) as scoped:
            structure_after = {
                table: scoped.execute(f"SELECT * FROM {table} ORDER BY 1").fetchall()
                for table in ("raw_stops", "routes", "trips", "stop_times")
            }
        self.assertEqual(structure_after, structure_before)

        full = self.root / "austrian-calendar-full.sqlite"
        self.make_full(full, self.sources)
        with closing(stage.open_readonly(self.output / stage.DATABASE)) as scoped, \
                closing(stage.open_readonly(full)) as canonical:
            for table in ("calendar", "calendar_dates", "active_services", "provider_entities"):
                with self.subTest(table=table):
                    self.assertEqual(sorted(scoped.execute(f"SELECT * FROM {table}")),
                                     sorted(canonical.execute(f"SELECT * FROM {table}")))

    def test_optional_pila_recovery_uses_add_source_and_matches_full_build(self):
        provider = "poland-pila"
        adapter = self.registry[provider]
        PROVIDERS[provider] = [city["id"] for city in stage.load_external_cities(adapter["source"], stage.REPO)]
        self.addCleanup(PROVIDERS.pop, provider)
        skipped = {provider: {"status": "skipped-unavailable", "classification": "optional",
                              "sourceRole": "external", "reason": "no usable cache"}}
        metadata = json.loads((self.release / "release-metadata.json").read_text())
        metadata["skippedSources"] = skipped
        metadata["incrementalBuild"]["skippedSources"] = skipped
        (self.release / "release-metadata.json").write_text(json.dumps(metadata))
        self.baseline_sha = content(self.db)

        self.set_feed(provider, 3, "optional-source-returned")
        self.write_inputs(skippedSources={})
        report = self.build()
        self.assertEqual(report["plan"]["sources"][provider]["operation"], "ADD_SOURCE")
        full = self.root / "pila-full.sqlite"
        self.make_full(full, self.sources)
        with closing(stage.open_readonly(self.output / stage.DATABASE)) as restored, \
                closing(stage.open_readonly(full)) as canonical:
            for table in ("raw_stops", "routes", "trips", "stop_times", "calendar", "calendar_dates",
                          "active_services", "city_stops", "provider_entities", "city_departure_modes", "agencies"):
                with self.subTest(table=table):
                    self.assertEqual(sorted(restored.execute(f"SELECT * FROM {table}")),
                                     sorted(canonical.execute(f"SELECT * FROM {table}")))

    def test_calendar_window_can_contain_days_without_departures(self):
        with closing(sqlite3.connect(self.db)) as db, db:
            db.execute("UPDATE calendar SET saturday=0,sunday=0 WHERE service_id='cta-chicago:svc'")
            stage.update_window(db, "cta-chicago", window("2026-12-04", "2026-12-07"))
            dates = {row[0] for row in db.execute(
                "SELECT service_date FROM active_services WHERE service_id='cta-chicago:svc'"
            )}
            self.assertIn("20261204", dates)
            self.assertNotIn("20261206", dates)
            self.assertIn("20261207", dates)

    def test_calendar_only_accepts_a_fully_covered_window_with_no_active_service(self):
        provider = "cta-chicago"
        service_id = "cta-chicago:svc"
        requested = ["20261204", "20261205", "20261206"]
        with closing(sqlite3.connect(self.db)) as db, db:
            db.executemany(
                "INSERT INTO calendar_dates VALUES (?, ?, 2)",
                ((service_id, day) for day in requested),
            )
            register_entities(db, provider, "calendar_dates", ((service_id, day, "2") for day in requested))
            stage.update_window(db, provider, window("2026-12-04", "2026-12-06"))
            active_dates = db.execute(
                "SELECT service_date FROM active_services WHERE service_id=? AND service_date BETWEEN ? AND ?",
                (service_id, requested[0], requested[-1]),
            ).fetchall()
        self.assertEqual(active_dates, [])

    def test_calendar_only_rejects_an_uncovered_future_window(self):
        with closing(sqlite3.connect(self.db)) as db, db:
            with self.assertRaisesRegex(stage.BuildBlocked, "calendar coverage is unproven"):
                stage.update_window(db, "cta-chicago", window("2027-01-01", "2027-01-02"))

    def test_calendar_evidence_can_prove_a_no_service_window_outside_calendar_rows(self):
        requested = window("2027-01-01", "2027-01-02")
        dates = ["2027-01-01", "2027-01-02"]
        checksum = sha("verified no-service archive")
        evidence = {
            "schemaVersion": 1,
            "coverageStatus": "confirmed-no-service",
            "rawSHA256": checksum,
            "expectedRawSHA256": checksum,
            "requiredWindow": requested,
            "complete": True,
            "serviceDates": [],
            "noServiceDates": dates,
            "coverageDates": dates,
        }
        with closing(sqlite3.connect(self.db)) as db, db:
            stage.update_window(db, "cta-chicago", requested, evidence)
            active_dates = db.execute(
                "SELECT service_date FROM active_services WHERE service_id='cta-chicago:svc' "
                "AND service_date BETWEEN '20270101' AND '20270102'",
            ).fetchall()
        self.assertEqual(active_dates, [])

    def test_calendar_evidence_checksum_mismatch_fails_before_mutating_staging(self):
        requested = window("2027-01-01", "2027-01-02")
        evidence = {
            "schemaVersion": 1, "coverageStatus": "confirmed-no-service", "complete": True,
            "rawSHA256": sha("one"), "expectedRawSHA256": sha("two"),
            "requiredWindow": requested,
            "serviceDates": [], "noServiceDates": ["2027-01-01", "2027-01-02"],
            "coverageDates": ["2027-01-01", "2027-01-02"],
        }
        with closing(sqlite3.connect(self.db)) as db, db:
            before = db.execute("SELECT service_id, service_date FROM active_services ORDER BY 1,2").fetchall()
            with self.assertRaisesRegex(stage.BuildBlocked, "not bound to the verified input"):
                stage.update_window(db, "cta-chicago", requested, evidence)
            after = db.execute("SELECT service_id, service_date FROM active_services ORDER BY 1,2").fetchall()
        self.assertEqual(after, before)

    def test_calendar_only_replaces_calendar_rows_without_reimporting_structure(self):
        provider = "cta-chicago"
        original = self.root / self.sources[provider]["path"]
        updated = self.root / "cta-chicago-calendar-only.zip"
        calendar = (
            "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n"
            "svc,1,1,1,1,1,1,1,20261207,20261231\n"
        )
        calendar_dates = "service_id,date,exception_type\nsvc,20261208,2\n"
        rewrite_calendar_feed(original, updated, calendar=calendar, calendar_dates=calendar_dates)
        adapter = self.registry[provider] | {
            "archives": [str(updated)], "pinnedInputs": {str(updated): stage.identity(updated)},
        }
        structure_tables = ("raw_stops", "routes", "trips", "stop_times")
        with closing(sqlite3.connect(self.db)) as db, db:
            before = {table: db.execute(f"SELECT * FROM {table} ORDER BY 1").fetchall()
                      for table in structure_tables}
            changed_services = stage.import_provider_calendar(db, provider, adapter)
            self.assertEqual(changed_services, {"cta-chicago:svc"})
            stage.update_window(db, provider, window("2026-12-07", "2026-12-09"))
            after = {table: db.execute(f"SELECT * FROM {table} ORDER BY 1").fetchall()
                     for table in structure_tables}
            self.assertEqual(after, before)
            calendar_row = db.execute(
                "SELECT start_date, end_date FROM calendar WHERE service_id='cta-chicago:svc'",
            ).fetchone()
            active_dates = {row[0] for row in db.execute(
                "SELECT service_date FROM active_services WHERE service_id='cta-chicago:svc' "
                "AND service_date BETWEEN '20261207' AND '20261209'",
            )}

        self.assertEqual(calendar_row, ("20261207", "20261231"))
        self.assertEqual(active_dates, {"20261207", "20261209"})

        self.sources[provider] = self.sources[provider] | {
            "path": updated.name, "sha256": content(updated), "size": updated.stat().st_size,
            "requiredWindow": window("2026-12-07", "2026-12-09"),
        }
        full = self.root / "calendar-only-full.sqlite"
        self.make_full(full, self.sources)
        with closing(stage.open_readonly(self.db)) as scoped, closing(stage.open_readonly(full)) as canonical:
            for table in ("calendar", "calendar_dates", "active_services", "provider_entities"):
                with self.subTest(table=table):
                    self.assertEqual(sorted(scoped.execute(f"SELECT * FROM {table}")),
                                     sorted(canonical.execute(f"SELECT * FROM {table}")))

    def test_calendar_semantic_plan_pins_calendar_input_without_structural_adapter(self):
        provider = "cta-chicago"
        original = self.root / self.sources[provider]["path"]
        updated = self.root / "cta-chicago-calendar-plan.zip"
        calendar = (
            "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n"
            "svc,1,1,1,1,1,1,1,20261207,20261231\n"
        )
        calendar_dates = "service_id,date,exception_type\nsvc,20261208,2\n"
        rewrite_calendar_feed(original, updated, calendar=calendar, calendar_dates=calendar_dates)
        required = window("2026-12-07", "2026-12-09")
        raw_calendar = validate_timetable(
            updated, timezone_name="America/Chicago", today=date(2026, 12, 7), days=3,
        )
        calendar_evidence = raw_calendar | {
            "schemaVersion": 1,
            "rawSHA256": content(updated),
            "requiredWindow": required,
            "timezone": "America/Chicago",
            "complete": raw_calendar["coverageDates"] == [
                "2026-12-07", "2026-12-08", "2026-12-09",
            ],
        }
        source_entry = self.sources[provider] | {
            "path": updated.name,
            "sha256": content(updated),
            "size": updated.stat().st_size,
            "requiredWindow": required,
            "coverage": required,
            "calendarEvidence": calendar_evidence,
        }
        candidate = stage.Manifest.parse(evidence({provider: source_entry}), baseline=False)
        baseline = stage.load_baseline(self.release)[2]
        adapters, calendar_adapters, windows, proofs = stage.preparation(
            {"sources": {provider: source_entry}},
            {provider: stage.Operation.CALENDAR_ONLY}, baseline, candidate, self.root,
            {provider: {"changedDependencyGroups": ["calendar"]}},
        )

        self.assertEqual(adapters, {})
        self.assertEqual(windows[provider], required)
        self.assertEqual(calendar_adapters[provider]["archives"], [str(updated)])
        self.assertEqual(proofs[provider]["expectedRawSHA256"], content(updated))

    def test_calendar_only_import_merges_composite_members_without_merging_full_zips(self):
        provider = "cta-chicago"
        prefix = self.registry[provider]["identifierPrefix"]
        first = self.root / "calendar-component-a.zip"
        second = self.root / "calendar-component-b.zip"
        make_feed(first, "component-a", 2)
        make_feed(second, "component-b", 2)
        adapter = {
            "kind": "external",
            "sqlEnabled": True,
            "identifierPrefix": prefix,
            "archives": [str(first), str(second)],
            "pinnedInputs": {},
        }
        with closing(sqlite3.connect(self.db)) as connection:
            connection.execute("BEGIN IMMEDIATE")
            stage.import_provider_calendar(connection, provider, adapter)
            connection.commit()
        with closing(stage.open_readonly(self.db)) as connection:
            self.assertEqual(connection.execute(
                "SELECT count(*) FROM calendar WHERE service_id=?", (prefix + "svc",),
            ).fetchone(), (1,))
        self.assertFalse((self.root / "bundle.zip").exists())

        with closing(sqlite3.connect(self.db)) as connection:
            original_rows = connection.execute(
                "SELECT * FROM calendar WHERE service_id=?", (prefix + "svc",),
            ).fetchall()
        conflicting = self.root / "calendar-component-conflicting.zip"
        calendar = (
            "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n"
            "svc,0,1,1,1,1,1,1,20261001,20261231\n"
        )
        rewrite_calendar_feed(second, conflicting, calendar=calendar, calendar_dates=None)
        adapter["archives"] = [str(first), str(conflicting)]
        with closing(sqlite3.connect(self.db)) as connection:
            connection.execute("BEGIN IMMEDIATE")
            with self.assertRaisesRegex(stage.BuildBlocked, "conflicting duplicate calendar service"):
                stage.import_provider_calendar(connection, provider, adapter)
            connection.rollback()
        with closing(stage.open_readonly(self.db)) as connection:
            self.assertEqual(connection.execute(
                "SELECT * FROM calendar WHERE service_id=?", (prefix + "svc",),
            ).fetchall(), original_rows)

    def test_optional_source_removal_uses_recorded_row_ownership(self):
        baseline = json.loads(self.input.read_text())
        baseline["sources"].pop("cta-chicago")
        baseline["removedSources"] = ["cta-chicago"]
        baseline["ownershipVerified"] = True
        self.input.write_text(json.dumps(baseline))
        report = self.build()
        self.assertEqual(report["plan"]["sources"]["cta-chicago"]["operation"], stage.Operation.REMOVE_SOURCE)
        with closing(stage.open_readonly(self.output / stage.DATABASE)) as candidate:
            self.assertEqual(candidate.execute(
                "SELECT count(*) FROM provider_entities WHERE provider_id='cta-chicago'",
            ).fetchone(), (0,))
            self.assertEqual(candidate.execute("PRAGMA integrity_check").fetchone(), ("ok",))

    def test_merge_group_worker_rejects_partial_updates_and_removal(self):
        registry = stage.source_registry(stage.REPO)
        members = stage.configured_group_members(registry, "ttc-surface")
        self.assertEqual(set(members), {"ttc-surface", "ttc-subway"})
        with self.assertRaisesRegex(stage.BuildBlocked, "structural merge-group job is incomplete"):
            stage.validate_group_operation_closure({
                "ttc-surface": stage.Operation.SCOPED_UPDATE,
                "ttc-subway": stage.Operation.REUSE,
            }, registry)
        with self.assertRaisesRegex(stage.BuildBlocked, "merge-group source removal is not supported"):
            stage.validate_group_operation_closure({
                "ttc-surface": stage.Operation.REMOVE_SOURCE,
                "ttc-subway": stage.Operation.REUSE,
            }, registry)

    def test_calendar_only_keeps_structure_and_previous_service_date(self):
        provider = "cta-chicago"
        self.set_calendar_evidence(provider, window("2026-12-01", "2026-12-16"))
        self.write_inputs()
        report = self.build()
        self.assertEqual(report["plan"]["operation"], "CALENDAR_ONLY")
        self.assertEqual(report["metrics"]["rows"]["inserted_stop_times"], 0)
        with closing(stage.open_readonly(self.output / stage.DATABASE)) as db:
            self.assertEqual(db.execute("SELECT MIN(service_date),MAX(service_date) FROM active_services "
                                        "WHERE service_id='cta-chicago:svc'").fetchone(), ("20261129", "20261216"))
            self.assertEqual(db.execute("SELECT departure_seconds FROM stop_times WHERE trip_id='cta-chicago:t0' "
                                        "ORDER BY departure_seconds").fetchone(), (87000,))
        # API conversion across Vienna's fall DST boundary with GTFS 24:00+.
        value = departure_instant("2026-10-25", "24:10:00", "Europe/Vienna")
        self.assertEqual(value.replace(tzinfo=None), datetime(2026, 10, 26, 0, 10))

    def test_unproven_remove_blocks_without_mutating_active_database(self):
        # A second owner of one stop and one city survives removal of the first.
        with closing(sqlite3.connect(self.db)) as db, db:
            stop = self.registry["cta-chicago"]["stopPrefix"] + "s1"
            db.execute("INSERT INTO provider_entities(entity_type,provider_id,key_1) VALUES('raw_stops','germany',?)", (stop,))
            register_city_stops(db, "germany", [("chicago", stop)])
            rebuild_city_stops(db, ["chicago"])
        self.baseline_sha = content(self.db)
        del self.sources["cta-chicago"]
        self.write_inputs(removedSources=["cta-chicago"])
        report = self.build()
        self.assertEqual(report["plan"]["sources"]["cta-chicago"]["operation"], stage.Operation.REMOVE_SOURCE)
        self.assertEqual(content(self.db), self.baseline_sha)
        with closing(stage.open_readonly(self.output / stage.DATABASE)) as candidate:
            self.assertEqual(candidate.execute(
                "SELECT count(*) FROM provider_entities WHERE provider_id='cta-chicago'",
            ).fetchone(), (0,))
            self.assertEqual(candidate.execute(
                "SELECT count(*) FROM raw_stops WHERE stop_id=?",
                (self.registry["cta-chicago"]["stopPrefix"] + "s1",),
            ).fetchone(), (1,))
            self.assertEqual(candidate.execute(
                "SELECT count(*) FROM provider_entities WHERE provider_id='germany' AND entity_type='raw_stops'",
            ).fetchone()[0] > 0, True)

    def test_add_source(self):
        saved = self.sources.pop("cta-chicago")
        smaller = self.root / "smaller.sqlite"
        self.make_full(smaller, self.sources)
        os.replace(smaller, self.db)
        self.save_baseline()
        self.baseline_sha = content(self.db)
        self.sources["cta-chicago"] = saved
        self.write_inputs()
        result = self.build()
        self.assertEqual(result["plan"]["sources"]["cta-chicago"]["operation"], "ADD_SOURCE")
        self.assertEqual(result["metrics"]["rows"]["inserted_stop_times"], 4)

    def test_unavailable_merge_group_does_not_block_independent_agency_filtered_addition(self):
        for provider in ("mta-ny-nyct-bus", "mbta-boston"):
            adapter = self.registry[provider]
            PROVIDERS[provider] = [
                city["id"] for city in stage.load_external_cities(adapter["source"], stage.REPO)
            ]
            self.addCleanup(PROVIDERS.pop, provider)
            self.set_feed(provider, 3, agency=adapter.get("agencyID") or "a")
        compound = self.sources["mta-ny-nyct-bus"]
        component = {"path": compound["path"], "sha256": compound["sha256"], "status": "verified"}
        compound["components"] = {key: component for key in self.registry["mta-ny-nyct-bus"]["components"]}
        self.write_inputs()
        report = self.build()
        self.assertEqual(report["status"], "DETACHED_READY")
        self.assertEqual(report["sqliteWork"]["mbta-boston"], stage.Operation.ADD_SOURCE)
        for provider in stage.configured_group_members(self.registry, "mta-ny-nyct-bus"):
            if provider in report["sqliteWork"]:
                self.assertEqual(report["sqliteWork"][provider], stage.Operation.REUSE)
        with closing(stage.open_readonly(self.output / stage.DATABASE)) as candidate:
            self.assertEqual(candidate.execute(
                "SELECT count(*) FROM provider_entities WHERE provider_id='mta-ny-nyct-bus'",
            ).fetchone(), (0,))

    def test_bad_input_and_guard_rejection_clean_up(self):
        self.set_feed("cta-chicago", 3, "orphan", missing_stop=True)
        self.write_inputs()
        with patch.object(stage, "free_bytes", return_value=24 * GIB):
            with self.assertRaisesRegex(stage.BuildBlocked, "disk forecast"):
                stage.execute(self.args)
        with self.assertRaisesRegex(stage.BuildBlocked, "worker failed"):
            self.build()
        self.assert_discarded()

    def test_sql_errors_during_stop_time_insert_discard_candidate_and_skip_full_delete(self):
        for operation in ("INSERT", "DELETE"):
            with self.subTest(operation=operation):
                with closing(sqlite3.connect(self.db)) as db, db:
                    db.execute("DROP TRIGGER IF EXISTS injected_abort")
                    db.execute(f"CREATE TRIGGER injected_abort BEFORE {operation} ON stop_times "
                               "BEGIN SELECT RAISE(ABORT, 'fixture write fault'); END")
                self.baseline_sha = content(self.db)
                self.set_feed("cta-chicago", 3, "fault-" + operation)
                self.write_inputs()
                if operation == "INSERT":
                    with self.assertRaisesRegex(stage.BuildBlocked, "worker failed"):
                        self.build()
                    self.assert_discarded()
                else:
                    report = self.build()
                    self.assertEqual(report["status"], "DETACHED_READY")
                    self.assertEqual(
                        report["metrics"]["rows"]["stop_times_delta"]["cta-chicago"]["rowsInserted"],
                        2,
                    )

    def test_phase2_receipt_opens_normalized_input_without_copying_it(self):
        self.set_feed("cta-chicago", 8, "normalized")
        provider = "cta-chicago"
        base = self.root / "phase2"
        directory = base / "phase2-artifacts" / provider / "structural"
        directory.mkdir(parents=True)
        normalized = directory / "normalized.sqlite"
        with zipfile.ZipFile(self.root / self.sources[provider]["path"]) as archive:
            stage.NormalizedProviderContext.from_archive(archive, database_path=normalized).close()
        normalized_sha = content(normalized)
        row = self.registry[provider]["source"]
        recipe = {"componentIDs": [], "fingerprint": stage.content_key({
            "config": row,
            "cities": stage.load_external_cities(row, stage.REPO),
            "mergeGroupMembers": (),
        }, "phase2-provider-config")}
        manifest = stage.Manifest.parse(evidence(self.sources), baseline=False)
        receipt = base / "phase2-artifacts.json"
        receipt.write_text(json.dumps({
            "schemaVersion": 1,
            "generatorFingerprint": stage.content_key({
                name: stage.record(stage.REPO / "scripts" / name)["sha256"] for name in stage.GENERATORS
            }, "phase2-generator-files"),
            "sources": {provider: {
                "structuralKeys": stage.structural_keys(manifest.sources[provider], recipe),
                "files": {"structural/normalized.sqlite": stage.record(normalized)},
            }},
        }))
        self.sources[provider]["phase2Receipt"] = {"path": "phase2/phase2-artifacts.json", "sha256": content(receipt)}
        self.write_inputs()
        result = self.build()
        self.assertEqual(result["metrics"]["rows"]["inserted_stop_times"], 16)
        self.assertEqual(content(normalized), normalized_sha)
        self.assertEqual({item.name for item in self.output.iterdir()}, {stage.DATABASE, stage.RECEIPT})

    def test_shared_structural_collision_blocks_instead_of_overwriting(self):
        with closing(sqlite3.connect(self.db)) as db, db:
            stop = self.registry["cta-chicago"]["stopPrefix"] + "s1"
            db.execute("INSERT INTO provider_entities(entity_type,provider_id,key_1) VALUES('raw_stops','germany',?)", (stop,))
        self.baseline_sha = content(self.db)
        self.set_feed("cta-chicago", 3, "collision")
        self.write_inputs()
        with self.assertRaisesRegex(stage.BuildBlocked, "worker failed"):
            self.build()
        self.assert_discarded()

    def test_declared_foreign_key_violation_rejects_detached_result(self):
        with closing(sqlite3.connect(self.db)) as db, db:
            db.execute("CREATE TABLE fixture_reference(id TEXT REFERENCES raw_stops(stop_id))")
            db.execute("INSERT INTO fixture_reference VALUES ('invalid')")
        self.baseline_sha = content(self.db)
        self.set_feed("cta-chicago", 3, "foreign")
        self.write_inputs()
        with self.assertRaisesRegex(stage.BuildBlocked, "worker failed"):
            self.build()
        self.assert_discarded()

    def test_guard_reaps_killed_worker_and_discards_corrupt_bytes(self):
        self.set_feed("cta-chicago", 3, "interrupted")
        self.write_inputs()

        def fail(_command, directory, *_args, **_kwargs):
            worker = subprocess.run([sys.executable, "-B", "-c",
                "from pathlib import Path; import os,signal,sys; "
                "from scripts.incremental_unified_sqlite import clone_database; "
                "db=clone_database(Path(sys.argv[1]),Path(sys.argv[2])); "
                "db.execute('PRAGMA cache_size=1'); db.execute('BEGIN'); "
                "db.execute('DELETE FROM stop_times'); os.kill(os.getpid(),signal.SIGKILL)",
                str(self.db), str(directory / "result" / stage.DATABASE)], check=False)
            return 128 - worker.returncode

        with patch.object(stage, "run_guarded", side_effect=fail):
            with self.assertRaisesRegex(stage.BuildBlocked, "worker failed \\(137\\)"):
                self.build()
        self.assert_discarded()

    def test_sequential_updates_record_freelist(self):
        self.set_feed("cta-chicago", 20, "first")
        self.write_inputs()
        first = self.build()
        adopted = self.data / "releases" / "candidate"
        self.output.rename(adopted)
        self.save_baseline(adopted)
        self.pointer.unlink()
        self.pointer.symlink_to("releases/candidate")
        first_sha = content(adopted / stage.DATABASE)
        self.set_feed("cta-chicago", 20, "second")
        self.write_inputs()
        self.args.output = self.root / "next-candidate"
        second = stage.execute(self.args)
        self.assertEqual(first["metrics"]["after"], second["metrics"]["before"])
        self.assertEqual(content(adopted / stage.DATABASE), first_sha)
