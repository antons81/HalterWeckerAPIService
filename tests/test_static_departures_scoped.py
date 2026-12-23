import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest
import zipfile
from datetime import date
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "services"))

import static_departures_scoped as scoped
from build_german_departure_index import (
    connect,
    populate_active_services,
    populate_gtfs,
    resolve_canonical_stops,
    update_terminal_stops,
)
from static_departures_ownership import (
    delete_provider_data,
    rebuild_city_departure_modes,
    rebuild_city_stops,
    register_city_mode,
    register_city_stops,
)
from import_static_departures_database import main as import_static_database
from static_departures_api import Database


REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
SCOPED_SCRIPT = REPOSITORY_ROOT / "scripts" / "run_static_departures_scoped.sh"
ACTIVE_DATE = date(2026, 8, 10)


def write_feed(path: Path, provider_prefix: str, version: str) -> None:
    stop = f"{provider_prefix}:stop-{version}"
    terminal = f"{provider_prefix}:terminal-{version}"
    route = f"route-{version}"
    trip = f"trip-{version}"
    service = f"service-{version}"
    with zipfile.ZipFile(path, "w") as archive:
        archive.writestr(
            "stops.txt",
            "stop_id,stop_name,stop_lat,stop_lon,parent_station\n"
            f"{stop},Stop {version},50.0,8.0,\n"
            f"{terminal},Terminal {version},50.1,8.1,\n",
        )
        archive.writestr(
            "routes.txt",
            "route_id,route_short_name,route_long_name\n"
            f"{route},{version},Provider {provider_prefix}\n",
        )
        archive.writestr(
            "trips.txt",
            "route_id,service_id,trip_id,trip_headsign,direction_id\n"
            f"{route},{service},{trip},Terminal,0\n",
        )
        archive.writestr(
            "calendar.txt",
            "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n"
            f"{service},1,1,1,1,1,1,1,20200101,20301231\n",
        )
        archive.writestr(
            "calendar_dates.txt",
            "service_id,date,exception_type\n"
            f"{service},20260811,2\n",
        )
        archive.writestr(
            "stop_times.txt",
            "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"
            f"{trip},08:00:00,08:00:00,{stop},1\n"
            f"{trip},08:10:00,08:10:00,{terminal},2\n",
        )


def write_511_fixture_feed(path: Path) -> None:
    with zipfile.ZipFile(path, "w") as archive:
        archive.writestr(
            "stops.txt",
            "stop_id,stop_name,stop_lat,stop_lon,parent_station\n"
            "17874,Union Square/Market St Station Southbound,37.78713,-122.40652,\n"
            "terminal-17874,San Francisco Terminal,37.78,-122.40,\n",
        )
        archive.writestr(
            "routes.txt",
            "route_id,route_short_name,route_long_name\n"
            "route-17874,38R,Geary Rapid\n",
        )
        archive.writestr(
            "trips.txt",
            "route_id,service_id,trip_id,trip_headsign,direction_id\n"
            "route-17874,service-17874,trip-17874,Terminal,0\n",
        )
        archive.writestr(
            "calendar.txt",
            "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n"
            "service-17874,1,1,1,1,1,1,1,20200101,20301231\n",
        )
        archive.writestr(
            "stop_times.txt",
            "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"
            "trip-17874,08:00:00,08:00:00,17874,1\n"
            "trip-17874,08:10:00,08:10:00,terminal-17874,2\n",
        )


def write_cta_fixture_feed(path: Path) -> None:
    with zipfile.ZipFile(path, "w") as archive:
        archive.writestr(
            "stops.txt",
            "stop_id,stop_name,stop_lat,stop_lon,location_type,parent_station\n"
            "15049,Wacker & Randolph,41.8871,-87.6278,0,\n"
            "16000,CTA Terminal,41.9000,-87.6300,0,\n",
        )
        archive.writestr(
            "routes.txt",
            "route_id,route_short_name,route_long_name,route_type\n"
            "20,20,Madison,3\n",
        )
        archive.writestr(
            "trips.txt",
            "route_id,service_id,trip_id,trip_headsign,direction_id\n"
            "20,service-20,trip-20,Terminal,0\n",
        )
        archive.writestr(
            "calendar.txt",
            "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n"
            "service-20,1,1,1,1,1,1,1,20200101,20301231\n",
        )
        archive.writestr(
            "stop_times.txt",
            "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"
            "trip-20,25:30:00,25:30:00,15049,1\n"
            "trip-20,25:40:00,25:40:00,16000,2\n",
        )


def create_database(path: Path, feed_specs: list[tuple[str, str, Path]]) -> None:
    connection = connect(path)
    connection.executescript(
        """
        CREATE TABLE city_aliases (
            alias_city_id TEXT PRIMARY KEY,
            canonical_city_id TEXT NOT NULL
        ) WITHOUT ROWID;
        CREATE TABLE metadata (key TEXT PRIMARY KEY, value TEXT NOT NULL) WITHOUT ROWID;
        CREATE TABLE city_departure_modes (
            city_id TEXT PRIMARY KEY,
            mode TEXT NOT NULL,
            timezone TEXT NOT NULL,
            stop_id_prefix TEXT NOT NULL DEFAULT '',
            identifier_prefix TEXT NOT NULL DEFAULT ''
        ) WITHOUT ROWID;
        """
    )
    for provider_id, prefix, feed_path in feed_specs:
        with zipfile.ZipFile(feed_path) as archive:
            populate_gtfs(
                connection,
                archive,
                identifier_prefix=f"{prefix}:",
                stop_id_prefix=f"{prefix}:",
                provider_id=provider_id,
            )
        register_city_stops(
            connection,
            provider_id,
            (
                ("fixture-city", f"{prefix}:stop-{feed_path.stem.split('-')[-1]}"),
                ("fixture-city", f"{prefix}:terminal-{feed_path.stem.split('-')[-1]}"),
            ),
        )
        register_city_mode(
            connection,
            provider_id,
            "fixture-city",
            "canonical",
            "Europe/Berlin",
        )
    resolve_canonical_stops(connection)
    populate_active_services(connection, [ACTIVE_DATE])
    update_terminal_stops(connection)
    rebuild_city_stops(connection)
    rebuild_city_departure_modes(connection)
    connection.executemany(
        "INSERT INTO metadata(key, value) VALUES (?, ?)",
        (("databaseVersion", "fixture"), ("releaseID", "fixture")),
    )
    connection.commit()
    connection.close()


class StaticDepartureScopeTests(unittest.TestCase):
    def test_provider_scope_resolves_one_canonical_provider(self) -> None:
        label, providers = scoped.resolve_scope(
            REPOSITORY_ROOT,
            provider_id="translink",
        )

        self.assertEqual(label, "provider translink")
        self.assertEqual([provider.provider_id for provider in providers], ["translink"])

    def test_country_scope_resolves_only_static_canadian_providers(self) -> None:
        _label, providers = scoped.resolve_scope(REPOSITORY_ROOT, country="ca")

        self.assertEqual(
            [provider.provider_id for provider in providers],
            ["translink", "ttc-surface", "ttc-subway", "stm-montreal"],
        )

    def test_unknown_provider_is_rejected(self) -> None:
        with self.assertRaisesRegex(ValueError, "Unknown static-departures provider"):
            scoped.resolve_scope(REPOSITORY_ROOT, provider_id="not-a-real-provider")

    def test_us_scope_resolves_the_511_static_source(self) -> None:
        _label, providers = scoped.resolve_scope(REPOSITORY_ROOT, country="US")
        self.assertEqual(
            [provider.provider_id for provider in providers],
            [
                "511-bay-area",
                "cta-chicago",
                "king-county-metro",
                "mta-ny-subway",
                "mta-ny-nyct-bus",
                "mta-ny-mta-bus",
                "mbta-boston",
                "wmata-bus",
                "wmata-rail",
            ],
        )

    def test_australia_scope_resolves_only_australian_sources(self) -> None:
        _label, providers = scoped.resolve_scope(REPOSITORY_ROOT, country="AU")
        self.assertTrue(providers)
        self.assertTrue(all(provider.country == "AU" for provider in providers))
        self.assertEqual(
            {provider.provider_id for provider in providers},
            {
                "australia-translink-seq",
                "australia-adelaide",
                "australia-translink-cairns",
                "australia-translink-bowen",
                "australia-translink-innisfail",
                "australia-translink-fraser-coast",
                "australia-transperth",
                "australia-tasmania",
                "australia-nt-darwin",
                "australia-nt-alice-springs",
                "australia-transport-nsw",
                "australia-transport-canberra",
            },
        )

    def test_scoped_cta_rebuild_publishes_native_membership_and_board(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            config = root / "config"
            config.mkdir()
            (config / "cta-chicago-cities.json").write_text(
                json.dumps(
                    [{
                        "id": "chicago",
                        "name": "Chicago",
                        "country": "US",
                        "latitude": 41.8781,
                        "longitude": -87.6298,
                        "radiusMeters": 55000,
                        "packageMode": "external",
                        "externalGTFSProvider": "cta-chicago",
                    }]
                ),
                encoding="utf-8",
            )
            source = {
                "id": "cta-chicago",
                "url": "https://example.test/cta-chicago.zip",
                "cities": "config/cta-chicago-cities.json",
                "timezone": "America/Chicago",
                "identifierPrefix": "cta-chicago:",
                "namespace": "",
                "stopIDMode": "exact",
                "publishPassengerStopIDs": True,
                "buildStops": True,
                "buildRoutes": True,
                "buildDepartures": True,
                "buildTripIndex": False,
                "importIntoStaticDepartures": True,
                "staticIdentifierPrefix": "cta-chicago:",
                "staticStopIDPrefix": "cta-chicago:",
                "country": "US",
            }
            (config / "external-gtfs-sources.json").write_text(
                json.dumps([source]),
                encoding="utf-8",
            )

            feed = root / "cta-chicago.zip"
            write_cta_fixture_feed(feed)
            provider = scoped.StaticProvider(
                "cta-chicago",
                "US",
                "external",
                {**source, "localPath": str(feed)},
            )

            data_root = root / "data"
            source_release = data_root / "releases" / "source"
            source_stop_data = source_release / "stop-data"
            (source_stop_data / "stops").mkdir(parents=True)
            (source_stop_data / "manifest.json").write_text(
                json.dumps({"cities": []}),
                encoding="utf-8",
            )
            source_release.mkdir(parents=True, exist_ok=True)
            connection = connect(source_release / "departures.sqlite")
            connection.executescript(
                """
                CREATE TABLE city_aliases (
                    alias_city_id TEXT PRIMARY KEY,
                    canonical_city_id TEXT NOT NULL
                ) WITHOUT ROWID;
                CREATE TABLE metadata (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL
                ) WITHOUT ROWID;
                CREATE TABLE city_departure_modes (
                    city_id TEXT PRIMARY KEY,
                    mode TEXT NOT NULL,
                    timezone TEXT NOT NULL,
                    stop_id_prefix TEXT NOT NULL DEFAULT '',
                    identifier_prefix TEXT NOT NULL DEFAULT ''
                ) WITHOUT ROWID;
                """
            )
            connection.commit()
            connection.close()
            (data_root / "current-release").parent.mkdir(parents=True, exist_ok=True)
            (data_root / "current-release").symlink_to("releases/source")

            with mock.patch.object(scoped, "run_readiness"):
                release = scoped.scoped_rebuild(
                    root,
                    data_root,
                    [provider],
                    {"STATIC_DEPARTURES_DAYS": "15"},
                )

            connection = sqlite3.connect(release / "departures.sqlite")
            try:
                self.assertEqual(
                    connection.execute(
                        "SELECT COUNT(*) FROM raw_stops WHERE stop_id=?",
                        ("cta-chicago:15049",),
                    ).fetchone()[0],
                    1,
                )
                self.assertGreater(
                    connection.execute(
                        "SELECT COUNT(*) FROM provider_city_stops WHERE provider_id=? AND city_id=?",
                        ("cta-chicago", "chicago"),
                    ).fetchone()[0],
                    0,
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT COUNT(*) FROM city_stops WHERE city_id=? AND stop_id=?",
                        ("chicago", "15049"),
                    ).fetchone()[0],
                    1,
                )
            finally:
                connection.close()

            database = Database(str(release / "departures.sqlite"), ttl=0)
            try:
                board = database.board("chicago", "15049", 30)
            finally:
                database.close()
            self.assertGreater(len(board), 0)
            self.assertEqual(board[0]["stopID"], "15049")
            self.assertEqual(board[0]["scheduledTime"], "25:30:00")

    def test_external_scoped_memberships_use_provider_stop_namespace(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            feed = root / "feed.zip"
            write_feed(feed, "native", "current")
            connection = connect(root / "departures.sqlite")
            with zipfile.ZipFile(feed) as archive:
                populate_gtfs(
                    connection,
                    archive,
                    stop_id_prefix="511-bay-area:",
                    provider_id="511-bay-area",
                )
            stop_data = root / "stop-data"
            (stop_data / "stops").mkdir(parents=True)
            (stop_data / "manifest.json").write_text(
                json.dumps(
                    {
                        "cities": [
                            {"id": "fixture-city", "url": "stops/fixture-city.json"}
                        ]
                    }
                ),
                encoding="utf-8",
            )
            (stop_data / "stops" / "fixture-city.json").write_text(
                json.dumps([{"id": "native:stop-current"}]),
                encoding="utf-8",
            )
            provider = scoped.StaticProvider(
                "511-bay-area",
                "US",
                "external",
                {
                    "identifierPrefix": "",
                    "staticStopIDPrefix": "511-bay-area:",
                },
            )
            with mock.patch.object(
                scoped,
                "add_external_gtfs",
                return_value={"fixture-city"},
            ):
                scoped.import_external(
                    connection,
                    [provider],
                    stop_data,
                    root,
                    {},
                    15,
                    artifacts={"511-bay-area": feed},
                )

            self.assertEqual(
                connection.execute(
                    """
                    SELECT stop_id
                    FROM provider_city_stops
                    WHERE provider_id=? AND city_id=?
                    """,
                    ("511-bay-area", "fixture-city"),
                ).fetchone(),
                ("511-bay-area:native:stop-current",),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT stop_id FROM city_stops WHERE city_id=?",
                    ("fixture-city",),
                ).fetchone(),
                ("native:stop-current",),
            )
            connection.close()

    def test_511_scoped_import_preserves_public_membership_after_namespaced_gtfs_import(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            feed = root / "511-bay-area.zip"
            write_511_fixture_feed(feed)

            config = root / "config"
            config.mkdir(parents=True)
            (config / "511-bay-area-cities.json").write_text(
                json.dumps(
                    [
                        {
                            "id": "san-francisco",
                            "name": "San Francisco",
                            "country": "US",
                            "latitude": 37.7749,
                            "longitude": -122.4194,
                            "radiusMeters": 42000,
                            "packageMode": "external",
                            "externalGTFSProvider": "511-bay-area",
                        }
                    ]
                ),
                encoding="utf-8",
            )
            source = {
                "id": "511-bay-area",
                "scopedURL": "https://api.511.org/transit/datafeeds?operator_id=RG",
                "cities": "config/511-bay-area-cities.json",
                "timezone": "America/Los_Angeles",
                "identifierPrefix": "",
                "namespace": "",
                "preserveNativeIDs": True,
                "stopIDMode": "exact",
                "buildStops": True,
                "buildRoutes": True,
                "buildDepartures": True,
                "buildTripIndex": True,
                "importIntoStaticDepartures": True,
                "staticIdentifierPrefix": "",
                "staticStopIDPrefix": "511-bay-area:",
                "country": "US",
            }
            (config / "external-gtfs-sources.json").write_text(
                json.dumps([source]),
                encoding="utf-8",
            )

            stop_data = root / "stop-data"
            (stop_data / "stops").mkdir(parents=True)
            (stop_data / "manifest.json").write_text(
                json.dumps(
                    {
                        "cities": [
                            {
                                "id": "san-francisco",
                                "url": "stops/san-francisco.json",
                            }
                        ]
                    }
                ),
                encoding="utf-8",
            )
            (stop_data / "stops" / "san-francisco.json").write_text(
                json.dumps(
                    [
                        {
                            "id": "17874",
                            "name": "Union Square/Market St Station Southbound",
                        }
                    ]
                ),
                encoding="utf-8",
            )

            connection = connect(root / "departures.sqlite")
            connection.executescript(
                """
                CREATE TABLE city_departure_modes (
                    city_id TEXT PRIMARY KEY,
                    mode TEXT NOT NULL,
                    timezone TEXT NOT NULL,
                    stop_id_prefix TEXT NOT NULL DEFAULT '',
                    identifier_prefix TEXT NOT NULL DEFAULT ''
                ) WITHOUT ROWID;
                """
            )
            provider = scoped.StaticProvider(
                "511-bay-area",
                "US",
                "external",
                source,
            )

            scoped.import_external(
                connection,
                [provider],
                stop_data,
                root,
                {},
                15,
                artifacts={"511-bay-area": feed},
            )
            resolve_canonical_stops(connection, provider_ids=["511-bay-area"])
            update_terminal_stops(connection, provider_ids=["511-bay-area"])
            rebuild_city_stops(connection, {"san-francisco"})
            rebuild_city_departure_modes(connection, {"san-francisco"})

            self.assertEqual(
                connection.execute(
                    "SELECT COUNT(*) FROM raw_stops WHERE stop_id=?",
                    ("511-bay-area:17874",),
                ).fetchone()[0],
                1,
            )
            self.assertEqual(
                connection.execute(
                    "SELECT stop_id_prefix FROM provider_city_modes WHERE provider_id=? AND city_id=?",
                    ("511-bay-area", "san-francisco"),
                ).fetchone(),
                ("511-bay-area:",),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT COUNT(*) FROM provider_city_stops WHERE provider_id=? AND city_id=? AND stop_id=?",
                    ("511-bay-area", "san-francisco", "511-bay-area:17874"),
                ).fetchone()[0],
                1,
            )
            self.assertEqual(
                connection.execute(
                    "SELECT COUNT(*) FROM city_stops WHERE city_id=? AND stop_id=?",
                    ("san-francisco", "17874"),
                ).fetchone()[0],
                1,
            )
            connection.close()

    def test_scoped_indexes_preserve_unselected_provider_and_city_rows(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            feed_a = root / "a-current.zip"
            feed_b = root / "b-current.zip"
            write_feed(feed_a, "a", "current")
            write_feed(feed_b, "b", "current")
            database_path = root / "departures.sqlite"
            create_database(
                database_path,
                [
                    ("provider-a", "a", feed_a),
                    ("provider-b", "b", feed_b),
                ],
            )

            connection = sqlite3.connect(database_path)
            connection.execute(
                "UPDATE raw_stops SET canonical_stop_id=? WHERE stop_id LIKE 'b:%'",
                ("sentinel-b",),
            )
            connection.execute(
                "UPDATE trips SET terminal_stop_id=? WHERE trip_id LIKE 'b:%'",
                ("sentinel-b",),
            )
            connection.execute(
                "UPDATE active_services SET service_date=? WHERE service_id LIKE 'b:%'",
                ("sentinel-date",),
            )
            connection.execute(
                "INSERT INTO city_stops(city_id, stop_id) VALUES (?, ?)",
                ("untouched-city", "untouched-stop"),
            )
            connection.execute(
                "INSERT INTO city_departure_modes(city_id, mode, timezone) VALUES (?, ?, ?)",
                ("untouched-city", "canonical", "Europe/Berlin"),
            )

            resolve_canonical_stops(connection, provider_ids=["provider-a"])
            populate_active_services(connection, [ACTIVE_DATE], provider_ids=["provider-a"])
            update_terminal_stops(connection, provider_ids=["provider-a"])
            rebuild_city_stops(connection, {"fixture-city"})
            rebuild_city_departure_modes(connection, {"fixture-city"})

            self.assertEqual(
                connection.execute(
                    "SELECT canonical_stop_id FROM raw_stops WHERE stop_id='b:stop-current'"
                ).fetchone(),
                ("sentinel-b",),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT terminal_stop_id FROM trips WHERE trip_id='b:trip-current'"
                ).fetchone(),
                ("sentinel-b",),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT service_date FROM active_services WHERE service_id='b:service-current'"
                ).fetchone(),
                ("sentinel-date",),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT stop_id FROM city_stops WHERE city_id='untouched-city'"
                ).fetchone(),
                ("untouched-stop",),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT mode FROM city_departure_modes WHERE city_id='untouched-city'"
                ).fetchone(),
                ("canonical",),
            )
            connection.close()

    def test_terminal_stop_refresh_updates_only_changed_selected_trips(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            feed_a = root / "a-current.zip"
            feed_b = root / "b-current.zip"
            write_feed(feed_a, "a", "current")
            write_feed(feed_b, "b", "current")
            database_path = root / "departures.sqlite"
            create_database(
                database_path,
                [
                    ("provider-a", "a", feed_a),
                    ("provider-b", "b", feed_b),
                ],
            )

            connection = sqlite3.connect(database_path)
            connection.execute("CREATE TEMP TABLE terminal_update_audit(trip_id TEXT)")
            connection.execute("""CREATE TEMP TRIGGER audit_terminal_update
                AFTER UPDATE OF terminal_stop_id ON main.trips
                WHEN OLD.trip_id LIKE 'a:%'
                BEGIN INSERT INTO terminal_update_audit VALUES (NEW.trip_id); END""")
            connection.execute(
                "UPDATE trips SET terminal_stop_id='stale-terminal' WHERE trip_id='a:trip-current'"
            )
            connection.execute("DELETE FROM terminal_update_audit")
            connection.commit()

            update_terminal_stops(
                connection, provider_ids=["provider-a"], commit=False,
            )
            self.assertEqual(
                connection.execute("SELECT trip_id FROM terminal_update_audit").fetchall(),
                [("a:trip-current",)],
            )
            connection.execute("DELETE FROM terminal_update_audit")
            update_terminal_stops(
                connection, provider_ids=["provider-a"], commit=False,
            )
            self.assertEqual(
                connection.execute("SELECT trip_id FROM terminal_update_audit").fetchall(),
                [],
            )
            self.assertEqual(
                connection.execute(
                    "SELECT terminal_stop_id FROM trips WHERE trip_id='b:trip-current'"
                ).fetchone(),
                ("b:terminal-current",),
            )
            connection.close()

    def test_city_projection_refresh_mutates_only_changed_rows(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            connection = connect(Path(temporary) / "departures.sqlite")
            connection.execute("""CREATE TABLE city_departure_modes (
                city_id TEXT PRIMARY KEY,
                mode TEXT NOT NULL,
                timezone TEXT NOT NULL,
                stop_id_prefix TEXT NOT NULL DEFAULT '',
                identifier_prefix TEXT NOT NULL DEFAULT ''
            ) WITHOUT ROWID""")
            register_city_stops(connection, "provider-a", [
                ("fixture-city", "shared-stop"),
                ("fixture-city", "removed-stop"),
            ])
            register_city_stops(connection, "provider-b", [
                ("fixture-city", "shared-stop"),
                ("fixture-city", "retained-stop"),
            ])
            register_city_mode(connection, "provider-a", "fixture-city", "canonical", "Europe/Berlin")
            register_city_mode(connection, "provider-b", "fixture-city", "canonical", "Europe/Berlin")
            rebuild_city_stops(connection, {"fixture-city"})
            rebuild_city_departure_modes(connection, {"fixture-city"})
            connection.executescript("""
                CREATE TABLE projection_audit (
                    table_name TEXT NOT NULL,
                    action TEXT NOT NULL,
                    row_key TEXT NOT NULL
                );
                CREATE TRIGGER city_stops_insert_audit AFTER INSERT ON city_stops
                BEGIN INSERT INTO projection_audit VALUES ('city_stops', 'insert', NEW.stop_id); END;
                CREATE TRIGGER city_stops_delete_audit AFTER DELETE ON city_stops
                BEGIN INSERT INTO projection_audit VALUES ('city_stops', 'delete', OLD.stop_id); END;
                CREATE TRIGGER city_modes_update_audit AFTER UPDATE ON city_departure_modes
                BEGIN INSERT INTO projection_audit VALUES ('city_departure_modes', 'update', NEW.city_id); END;
            """)

            connection.execute("""DELETE FROM provider_city_stops
                WHERE provider_id='provider-a' AND city_id='fixture-city' AND stop_id='removed-stop'""")
            register_city_stops(connection, "provider-a", [("fixture-city", "added-stop")])
            rebuild_city_stops(connection, {"fixture-city"})
            rebuild_city_departure_modes(connection, {"fixture-city"})

            self.assertEqual(
                connection.execute(
                    "SELECT action, row_key FROM projection_audit ORDER BY table_name, action, row_key"
                ).fetchall(),
                [("delete", "removed-stop"), ("insert", "added-stop")],
            )
            self.assertEqual(
                connection.execute(
                    "SELECT stop_id FROM city_stops WHERE city_id='fixture-city' ORDER BY stop_id"
                ).fetchall(),
                [("added-stop",), ("retained-stop",), ("shared-stop",)],
            )

            register_city_mode(
                connection, "provider-a", "fixture-city", "compact", "Europe/Berlin"
            )
            rebuild_city_departure_modes(connection, {"fixture-city"})
            self.assertEqual(
                connection.execute(
                    "SELECT action, row_key FROM projection_audit WHERE table_name='city_departure_modes'"
                ).fetchall(),
                [("update", "fixture-city")],
            )
            self.assertEqual(
                connection.execute(
                    "SELECT mode FROM city_departure_modes WHERE city_id='fixture-city'"
                ).fetchone(),
                ("compact",),
            )
            connection.close()

    def test_scoped_stage_reports_elapsed_time(self) -> None:
        with mock.patch("builtins.print") as print_mock:
            result = scoped.timed_stage("fixture", lambda: "ok")

        self.assertEqual(result, "ok")
        print_mock.assert_called_once()
        self.assertIn("[ScopedDepartures] stage=fixture duration=", print_mock.call_args.args[0])

    def test_scoped_delete_rebuilds_only_affected_city_memberships(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            feed_a = root / "a-current.zip"
            feed_b = root / "b-current.zip"
            write_feed(feed_a, "a", "current")
            write_feed(feed_b, "b", "current")
            database_path = root / "departures.sqlite"
            create_database(
                database_path,
                [
                    ("provider-a", "a", feed_a),
                    ("provider-b", "b", feed_b),
                ],
            )

            connection = sqlite3.connect(database_path)
            connection.execute(
                "INSERT INTO city_stops(city_id, stop_id) VALUES (?, ?)",
                ("untouched-city", "untouched-stop"),
            )
            connection.execute(
                "INSERT INTO city_departure_modes(city_id, mode, timezone) VALUES (?, ?, ?)",
                ("untouched-city", "canonical", "Europe/Berlin"),
            )
            delete_provider_data(connection, ["provider-a"])

            self.assertEqual(
                connection.execute(
                    "SELECT stop_id FROM city_stops WHERE city_id='untouched-city'"
                ).fetchone(),
                ("untouched-stop",),
            )
            self.assertEqual(
                connection.execute(
                    "SELECT COUNT(*) FROM city_stops WHERE city_id='fixture-city' AND stop_id LIKE 'b:%'"
                ).fetchone()[0],
                2,
            )
            self.assertEqual(
                connection.execute(
                    "SELECT mode FROM city_departure_modes WHERE city_id='untouched-city'"
                ).fetchone(),
                ("canonical",),
            )
            connection.close()

    def test_511_static_assets_replace_only_selected_cities_in_staging(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            repository = root / "repository"
            config = repository / "config"
            config.mkdir(parents=True)
            cities_path = config / "cities.json"
            cities_path.write_text(
                json.dumps([
                    {
                        "id": "san-francisco",
                        "name": "San Francisco",
                        "country": "US",
                        "packageMode": "external",
                        "latitude": 37.7749,
                        "longitude": -122.4194,
                        "radiusMeters": 42_000,
                        "transitRadar": {
                            "adapter": "bayArea511",
                            "features": ["liveVehicles", "tripUpdates"],
                            "staticBaseURL": "https://api.asoftlabs.app",
                            "boardURL": "https://api.asoftlabs.app/static-departures",
                            "realtimeURL": "https://api.asoftlabs.app/511/realtime/vehicle-positions",
                            "tripUpdatesURL": "https://api.asoftlabs.app/511/realtime/trip-updates",
                            "region": {
                                "minimumLatitude": 37.2,
                                "maximumLatitude": 38.2,
                                "minimumLongitude": -122.8,
                                "maximumLongitude": -121.8,
                            },
                        },
                    }
                ]),
                encoding="utf-8",
            )
            (config / "external-gtfs-sources.json").write_text(
                json.dumps([
                    {
                        "id": "511-bay-area",
                        "scopedURL": "https://api.511.org/transit/datafeeds?operator_id=RG",
                        "cities": "config/cities.json",
                        "timezone": "America/Los_Angeles",
                        "identifierPrefix": "",
                        "namespace": "",
                        "preserveNativeIDs": True,
                        "stopIDMode": "exact",
                        "country": "US",
                    }
                ]),
                encoding="utf-8",
            )
            archive_path = root / "511.zip"
            rewritten = {
                "stops.txt": (
                    "stop_id,stop_name,stop_lat,stop_lon\n"
                    "stop-511,Market Street,37.7749,-122.4194\n"
                ),
                "routes.txt": (
                    "route_id,route_short_name,route_long_name,route_type\n"
                    "route-511,F,Market Cable Car,5\n"
                ),
                "trips.txt": (
                    "route_id,service_id,trip_id,trip_headsign,direction_id\n"
                    "route-511,service-511,trip-511,Van Ness,0\n"
                ),
                "calendar.txt": (
                    "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n"
                    "service-511,1,1,1,1,1,1,1,20200101,20301231\n"
                ),
                "stop_times.txt": (
                    "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"
                    "trip-511,08:00:00,08:00:00,stop-511,1\n"
                ),
            }
            with zipfile.ZipFile(archive_path, "w") as target:
                for name, content in rewritten.items():
                    target.writestr(name, content)

            release = root / "release-511"
            stop_data = release / "stop-data"
            stop_data.mkdir(parents=True)
            (stop_data / "manifest.json").write_text(
                json.dumps({
                    "version": "old",
                    "cities": [{"id": "existing", "url": "stops/existing.json"}],
                }),
                encoding="utf-8",
            )
            (stop_data / "transit-radar-cities.json").write_text(
                json.dumps({"cities": [{"appCityID": "existing"}]}),
                encoding="utf-8",
            )
            (stop_data / "attributions.json").write_text("[]", encoding="utf-8")

            provider = scoped.StaticProvider(
                "511-bay-area",
                "US",
                "external",
                json.loads((config / "external-gtfs-sources.json").read_text())[0],
            )
            scoped.build_external_static_assets(
                release,
                [provider],
                repository,
                {"511-bay-area": archive_path},
            )

            manifest = json.loads((stop_data / "manifest.json").read_text())
            self.assertEqual(
                {entry["id"] for entry in manifest["cities"]},
                {"existing", "san-francisco"},
            )
            routes = json.loads((stop_data / "routes" / "san-francisco.json").read_text())
            self.assertEqual(routes["route-511"]["type"], "5")
            radar = json.loads((stop_data / "transit-radar-cities.json").read_text())
            self.assertEqual(
                {city["appCityID"] for city in radar["cities"]},
                {"existing", "san-francisco"},
            )
            attributions = json.loads((stop_data / "attributions.json").read_text())
            self.assertEqual(attributions[0]["url"], "https://511.org/open-data")

    def test_dry_run_does_not_create_or_modify_data_root(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            data_root = Path(temporary) / "data"
            environment_file = Path(temporary) / "empty.env"
            environment_file.write_text("", encoding="utf-8")
            result = subprocess.run(
                ["bash", str(SCOPED_SCRIPT), "--country", "CA", "--dry-run"],
                cwd=REPOSITORY_ROOT,
                env={
                    **os.environ,
                    "REPO": str(REPOSITORY_ROOT),
                    "DATA_ROOT": str(data_root),
                    "STATIC_DEPARTURES_ENV_FILE": str(environment_file),
                },
                text=True,
                capture_output=True,
                check=False,
            )

            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn("Mode: scoped dry-run", result.stdout)
            self.assertIn("Requested scope: country CA", result.stdout)
            self.assertIn("  - translink", result.stdout)
            self.assertIn("Production switch:\n  NO", result.stdout)
            self.assertFalse(data_root.exists())

    def test_provider_replacement_preserves_provider_b_and_replaces_dependencies(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            old_a = root / "a-old.zip"
            new_a = root / "a-new.zip"
            feed_b = root / "b-current.zip"
            write_feed(old_a, "a", "old")
            write_feed(new_a, "a", "new")
            write_feed(feed_b, "b", "current")
            database_path = root / "departures.sqlite"
            create_database(
                database_path,
                [
                    ("provider-a", "a", old_a),
                    ("provider-b", "b", feed_b),
                ],
            )

            connection = sqlite3.connect(database_path)
            delete_provider_data(connection, ["provider-a"])
            with zipfile.ZipFile(new_a) as archive:
                populate_gtfs(
                    connection,
                    archive,
                    identifier_prefix="a:",
                    stop_id_prefix="a:",
                    provider_id="provider-a",
                )
            register_city_stops(
                connection,
                "provider-a",
                (("fixture-city", "a:stop-new"), ("fixture-city", "a:terminal-new")),
            )
            register_city_mode(
                connection,
                "provider-a",
                "fixture-city",
                "canonical",
                "Europe/Berlin",
            )
            populate_active_services(connection, [ACTIVE_DATE])
            resolve_canonical_stops(connection)
            update_terminal_stops(connection)
            rebuild_city_stops(connection)
            rebuild_city_departure_modes(connection)

            self.assertEqual(
                connection.execute(
                    "SELECT COUNT(*) FROM trips WHERE trip_id='a:trip-old'"
                ).fetchone()[0],
                0,
            )
            self.assertEqual(
                connection.execute(
                    "SELECT COUNT(*) FROM stop_times WHERE trip_id='a:trip-old'"
                ).fetchone()[0],
                0,
            )
            self.assertEqual(
                connection.execute(
                    "SELECT COUNT(*) FROM calendar WHERE service_id='a:service-old'"
                ).fetchone()[0],
                0,
            )
            self.assertEqual(
                connection.execute(
                    "SELECT COUNT(*) FROM active_services WHERE service_id='a:service-old'"
                ).fetchone()[0],
                0,
            )
            self.assertEqual(
                connection.execute(
                    "SELECT COUNT(*) FROM calendar_dates WHERE service_id='a:service-old'"
                ).fetchone()[0],
                0,
            )
            self.assertEqual(
                connection.execute(
                    "SELECT COUNT(*) FROM trips WHERE trip_id='b:trip-current'"
                ).fetchone()[0],
                1,
            )
            self.assertEqual(
                connection.execute(
                    "SELECT COUNT(*) FROM trips WHERE trip_id='a:trip-new'"
                ).fetchone()[0],
                1,
            )
            city_stops = {
                row[0]
                for row in connection.execute(
                    "SELECT stop_id FROM city_stops WHERE city_id='fixture-city'"
                )
            }
            self.assertIn("a:stop-new", city_stops)
            self.assertIn("b:stop-current", city_stops)
            self.assertNotIn("a:stop-old", city_stops)
            connection.close()

    def test_full_importer_emits_internal_ownership_metadata(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            feed = root / "germany.zip"
            write_feed(feed, "germany", "old")
            stop_data = root / "stop-data"
            (stop_data / "stops").mkdir(parents=True)
            (stop_data / "manifest.json").write_text(
                json.dumps(
                    {
                        "cities": [
                            {
                                "id": "fixture-city",
                                "url": "stops/fixture-city.json",
                            }
                        ]
                    }
                ),
                encoding="utf-8",
            )
            (stop_data / "stops" / "fixture-city.json").write_text(
                json.dumps(
                    [
                        {"id": "germany:stop-old"},
                        {"id": "germany:terminal-old"},
                    ]
                ),
                encoding="utf-8",
            )
            empty_config = root / "empty.json"
            empty_config.write_text(
                json.dumps(
                    [
                        {
                            "id": "fixture-city",
                            "name": "Fixture City",
                            "aliases": [],
                            "latitude": 50.0,
                            "longitude": 8.0,
                            "radiusMeters": 1000,
                        }
                    ]
                ),
                encoding="utf-8",
            )
            aliases = root / "aliases.json"
            aliases.write_text("{}", encoding="utf-8")
            database_path = root / "departures.sqlite"

            with mock.patch.object(
                sys,
                "argv",
                [
                    "import_static_departures_database.py",
                    "--gtfs-url",
                    str(feed),
                    "--stop-data",
                    str(stop_data),
                    "--next",
                    str(database_path),
                    "--cities",
                    str(empty_config),
                    "--swiss-cities",
                    str(REPOSITORY_ROOT / "config" / "swiss-cities.json"),
                    "--city-id-aliases",
                    str(aliases),
                ],
            ):
                import_static_database()

            connection = sqlite3.connect(database_path)
            try:
                self.assertEqual(
                    connection.execute(
                        "SELECT value FROM ownership_metadata WHERE key='schemaVersion'"
                    ).fetchone()[0],
                    "1",
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT COUNT(*) FROM provider_entities WHERE provider_id='germany'"
                    ).fetchone()[0],
                    6,
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT COUNT(*) FROM metadata WHERE key='ownershipSchemaVersion'"
                    ).fetchone()[0],
                    0,
                )
            finally:
                connection.close()

    def test_failed_scoped_build_keeps_active_release_untouched(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            data_root = root / "data"
            old_release = data_root / "releases" / "old"
            old_release.mkdir(parents=True)
            (old_release / "stop-data").mkdir()
            old_a = root / "a-old.zip"
            feed_b = root / "b-current.zip"
            write_feed(old_a, "a", "old")
            write_feed(feed_b, "b", "current")
            create_database(
                old_release / "departures.sqlite",
                [("provider-a", "a", old_a), ("provider-b", "b", feed_b)],
            )
            (old_release / "release-metadata.json").write_text(
                json.dumps({"releaseID": "old"}),
                encoding="utf-8",
            )
            (data_root / "current-release").symlink_to("releases/old")
            (data_root / "current").symlink_to("releases/old/stop-data")
            (data_root / "departures-current.sqlite").symlink_to(
                "releases/old/departures.sqlite"
            )

            provider = scoped.StaticProvider(
                "provider-a",
                "CA",
                "external",
                {
                    "id": "provider-a",
                    "cities": "unused",
                    "timezone": "Europe/Berlin",
                    "localPath": str(old_a),
                },
            )
            with mock.patch.object(scoped, "build_external_static_assets"), mock.patch.object(
                scoped,
                "import_external",
                side_effect=RuntimeError("fixture import failed"),
            ):
                with self.assertRaisesRegex(RuntimeError, "fixture import failed"):
                    scoped.scoped_rebuild(
                        REPOSITORY_ROOT,
                        data_root,
                        [provider],
                        {"STATIC_DEPARTURES_DAYS": "15"},
                    )

            self.assertEqual(os.readlink(data_root / "current-release"), "releases/old")
            connection = sqlite3.connect(
                data_root / "current-release" / "departures.sqlite"
            )
            try:
                self.assertEqual(
                    connection.execute(
                        "SELECT COUNT(*) FROM trips WHERE trip_id='a:trip-old'"
                    ).fetchone()[0],
                    1,
                )
            finally:
                connection.close()
            self.assertEqual(
                sorted((data_root / "releases").iterdir()),
                [old_release],
            )

    def test_scoped_rebuild_on_sqlite_copy_completes_and_reports_stages(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            data_root = root / "data"
            old_release = data_root / "releases" / "old"
            old_release.mkdir(parents=True)
            (old_release / "stop-data").mkdir()
            old_a = root / "a-old.zip"
            feed_b = root / "b-current.zip"
            write_feed(old_a, "a", "old")
            write_feed(feed_b, "b", "current")
            create_database(
                old_release / "departures.sqlite",
                [("provider-a", "a", old_a), ("provider-b", "b", feed_b)],
            )
            (old_release / "release-metadata.json").write_text(
                json.dumps({"releaseID": "old"}),
                encoding="utf-8",
            )
            (data_root / "current-release").symlink_to("releases/old")
            (data_root / "current").symlink_to("releases/old/stop-data")
            (data_root / "departures-current.sqlite").symlink_to(
                "releases/old/departures.sqlite"
            )

            provider = scoped.StaticProvider(
                "provider-a",
                "CA",
                "external",
                {"id": "provider-a", "localPath": str(old_a)},
            )
            with (
                mock.patch.object(scoped, "import_external"),
                mock.patch.object(scoped, "build_external_static_assets"),
                mock.patch.object(scoped, "run_readiness"),
                mock.patch.object(scoped, "timed_stage", wraps=scoped.timed_stage) as stages,
            ):
                started = time.monotonic()
                release = scoped.scoped_rebuild(
                    REPOSITORY_ROOT,
                    data_root,
                    [provider],
                    {"STATIC_DEPARTURES_DAYS": "15"},
                )
                elapsed = time.monotonic() - started

            self.assertLess(elapsed, 5.0)
            self.assertTrue(release.is_dir())
            self.assertEqual(os.readlink(data_root / "current-release"), f"releases/{release.name}")
            stage_names = [call.args[0] for call in stages.call_args_list]
            self.assertIn("canonical-stops", stage_names)
            self.assertIn("city-stops", stage_names)
            self.assertIn("metadata-validation", stage_names)
            self.assertIn("readiness", stage_names)
            self.assertLess(stage_names.index("readiness"), stage_names.index("activate-release"))

    def test_full_service_and_scoped_script_use_separate_lock_paths(self) -> None:
        service = (
            REPOSITORY_ROOT / "deploy" / "systemd" / "haltewecker-static-departures.service"
        ).read_text(encoding="utf-8")
        script = (
            REPOSITORY_ROOT / "scripts" / "run_static_departures_scoped.sh"
        ).read_text(encoding="utf-8")

        self.assertIn("/run/lock/haltewecker-stop-data.lock", service)
        self.assertIn("/run/lock/haltewecker-static-departures.lock", script)


if __name__ == "__main__":
    unittest.main()
