"""Family-based scoped SQLite capability tests.

Created by Anton on 2026-12-07.
"""

import unittest
import csv
import io
import zipfile
import sqlite3
from collections import Counter
from pathlib import Path
from unittest.mock import patch

from scripts.artifact_reuse_evidence import source_matrix
from scripts.bootstrap_incremental_baseline import source_role
from scripts.gtfs_agency import source_scoped_archive
from scripts.incremental_unified_sqlite import (
    BuildBlocked,
    Operation,
    source_registry,
    validate_group_operation_closure,
)
from scripts.scoped_provider_operations import (
    classify_sql_adapter,
    configured_family,
    configured_group_members,
    group_ownership_evidence,
)
from scripts.static_departures_ownership import ensure_ownership_schema, register_city_mode, register_city_stops, register_entities
from scripts.verified_upstream_manifest import configured_inputs


ROOT = Path(__file__).resolve().parents[1]


class ScopedProviderOperationTests(unittest.TestCase):
    def test_scoped_evidence_reuses_verified_provider_ownership(self):
        from scripts.scoped_provider_operations import scoped_operation_evidence

        connection = sqlite3.connect(":memory:")
        self.addCleanup(connection.close)
        ownership = {
            "verified": True,
            "reasons": [],
            "entityCounts": {"trips": 1},
            "cities": ["sample-city"],
        }
        dependencies = {key: "a" * 64 for key in (
            "config", "namespace", "ownership", "stops", "shapes", "indexes", "calendar",
        )}
        config = {
            "kind": "external",
            "sqlEnabled": True,
            "identifierPrefix": "sample:",
            "stopPrefix": "sample:",
            "timezone": "Europe/Berlin",
            "mode": "canonical",
        }

        with patch(
            "scripts.scoped_provider_operations.ownership_evidence",
            side_effect=AssertionError("ownership evidence should be reused"),
        ):
            evidence = scoped_operation_evidence(
                connection,
                "sample",
                config,
                "external",
                published_window={"validFrom": "2026-01-01", "validThrough": "2026-12-31"},
                generator_input_sha256="b" * 64,
                accepted_input_sha256="b" * 64,
                stop_data_sealed=True,
                dependency_fingerprints=dependencies,
                stop_data_sha256="c" * 64,
                verified_ownership=ownership,
            )

        self.assertTrue(evidence["supported"])
        self.assertEqual(evidence["ownership"], ownership)

    def test_scoped_evidence_rejects_reused_ownership_for_wrong_group_members(self):
        from scripts.scoped_provider_operations import scoped_operation_evidence

        connection = sqlite3.connect(":memory:")
        self.addCleanup(connection.close)
        ownership = {
            "verified": True,
            "reasons": [],
            "entityCounts": {"trips": 1},
            "cities": ["sample-city"],
            "members": ["sample-a"],
        }
        dependencies = {key: "a" * 64 for key in (
            "config", "namespace", "ownership", "stops", "shapes", "indexes", "calendar",
        )}
        evidence = scoped_operation_evidence(
            connection,
            "sample-a",
            {"kind": "external", "sqlEnabled": True, "identifierPrefix": "a:",
             "stopPrefix": "a:", "timezone": "Europe/Berlin", "mode": "canonical",
             "mergeGroup": "sample-group"},
            "external",
            published_window={"validFrom": "2026-01-01", "validThrough": "2026-12-31"},
            generator_input_sha256="b" * 64,
            accepted_input_sha256="b" * 64,
            stop_data_sealed=True,
            dependency_fingerprints=dependencies,
            stop_data_sha256="c" * 64,
            group_members=("sample-a", "sample-b"),
            group_active_members=("sample-a", "sample-b"),
            verified_ownership=ownership,
            active_group_members=("sample-a", "sample-b"),
        )

        self.assertFalse(evidence["supported"])
        self.assertIn("merge-group-ownership-membership-mismatch", evidence["blockers"])

    def test_group_ownership_allows_shared_city_outputs_but_fails_closed_on_unsafe_edges(self):
        connection = sqlite3.connect(":memory:")
        self.addCleanup(connection.close)
        connection.executescript("""
            CREATE TABLE raw_stops(stop_id TEXT PRIMARY KEY, canonical_stop_id TEXT);
            CREATE TABLE routes(route_id TEXT PRIMARY KEY, agency_id TEXT);
            CREATE TABLE trips(trip_id TEXT PRIMARY KEY, route_id TEXT, service_id TEXT, terminal_stop_id TEXT);
            CREATE TABLE stop_times(trip_id TEXT, raw_stop_id TEXT, departure_seconds INTEGER);
            CREATE TABLE calendar(service_id TEXT PRIMARY KEY);
        """)
        ensure_ownership_schema(connection)
        for provider in ("feed-a", "feed-b"):
            stop, route, trip, service = (f"{provider}:{kind}" for kind in ("stop", "route", "trip", "service"))
            connection.execute("INSERT INTO raw_stops VALUES (?, ?)", (stop, stop))
            connection.execute("INSERT INTO routes VALUES (?, '')", (route,))
            connection.execute("INSERT INTO trips VALUES (?, ?, ?, '')", (trip, route, service))
            connection.execute("INSERT INTO stop_times VALUES (?, ?, 3600)", (trip, stop))
            connection.execute("INSERT INTO calendar VALUES (?)", (service,))
            for entity, value in (("raw_stops", stop), ("routes", route), ("trips", trip), ("calendar", service)):
                register_entities(connection, provider, entity, [(value,)])
            register_city_stops(connection, provider, [("shared-city", stop)])
            register_city_mode(connection, provider, "shared-city", "canonical", "Europe/Berlin",
                               f"{provider}:", f"{provider}:")

        members = ("feed-a", "feed-b")
        self.assertTrue(group_ownership_evidence(connection, members)["verified"])

        register_entities(connection, "feed-b", "raw_stops", [("feed-a:stop",)])
        shared = group_ownership_evidence(connection, members)
        self.assertFalse(shared["verified"])
        self.assertIn("merge-group-shared-sql-identity-requires-deduplication:raw_stops", shared["reasons"])

        connection.execute("DELETE FROM provider_entities WHERE provider_id='feed-b' AND key_1='feed-a:stop'")
        register_city_mode(connection, "outside", "shared-city", "canonical", "Europe/Berlin")
        external = group_ownership_evidence(connection, members)
        self.assertFalse(external["verified"])
        self.assertIn("merge-group-city-shared-outside-group:shared-city", external["reasons"])

    def test_all_configured_inputs_have_an_explicit_importer_or_generator_family(self):
        rows = list(source_matrix(ROOT))
        self.assertEqual(len(rows), 115)
        self.assertEqual(len({row["sourceID"] for row in rows}), 115)
        self.assertTrue(all(row["importerFamily"] != "importer:external-unclassified" for row in rows))

        counts = Counter(row["importerFamily"] for row in rows)
        self.assertEqual(counts["importer:external-isolated-v1"], 61)
        self.assertEqual(counts["importer:external-shared-merge-group"], 37)
        self.assertEqual(counts["importer:external-agency-filtered"], 1)
        self.assertEqual(counts["importer:external-composite"], 1)
        self.assertEqual(counts["importer:austrian-source-v1"], 8)
        self.assertEqual(counts["importer:germany-canonical-v1"], 1)
        self.assertEqual(sum(row["scopedImplementation"] == "supported" for row in rows), 108)
        self.assertEqual(sum(
            row["importerFamily"] == "importer:external-isolated-v1"
            and row["scopedImplementation"] == "supported" for row in rows
        ), 60)
        groups = {row["mergeGroup"] for row in rows if row["mergeGroup"]}
        self.assertEqual(len(groups), 7)
        self.assertEqual(sum(bool(row["mergeGroup"]) for row in rows), 40)

    def test_every_configured_merge_group_rejects_each_partial_structural_update(self):
        registry = source_registry(ROOT)
        groups = {}
        for provider in registry:
            members = configured_group_members(registry, provider)
            if len(members) > 1:
                groups[members] = members

        self.assertEqual(len(groups), 7)
        self.assertEqual(sum(len(members) for members in groups.values()), 40)
        for members in groups.values():
            for omitted in members:
                work = {member: Operation.SCOPED_UPDATE for member in members}
                work[omitted] = Operation.REUSE
                with self.subTest(group=members, omitted=omitted):
                    with self.assertRaisesRegex(BuildBlocked, "structural merge-group job is incomplete"):
                        validate_group_operation_closure(work, registry)

    def test_isolated_family_is_config_derived_and_special_families_fail_closed(self):
        registry = source_registry(ROOT)
        inputs = configured_inputs(ROOT)
        observed = {}
        for provider in ("cta-chicago", "stm-montreal", "poland-poznan", "poland-pila", "511-bay-area"):
            role, _ = source_role(provider, inputs[provider])
            observed[provider] = classify_sql_adapter(registry[provider], role)
            self.assertTrue(observed[provider]["implementationSupported"], provider)
            self.assertEqual(observed[provider]["importerFamily"], "external-isolated-v1")
        native_ids_disabled = registry["511-bay-area"] | {"preserveNativeIDs": False}
        self.assertFalse(classify_sql_adapter(native_ids_disabled, "external")["implementationSupported"])

        mbta_role, _ = source_role("mbta-boston", inputs["mbta-boston"])
        mbta = classify_sql_adapter(registry["mbta-boston"], mbta_role)
        self.assertTrue(mbta["implementationSupported"])
        self.assertTrue(mbta["localEquivalenceVerified"])
        self.assertEqual(mbta["importerFamily"], "external-agency-filtered")

        for provider in ("kyiv",):
            role, _ = source_role(provider, inputs[provider])
            result = classify_sql_adapter(registry[provider], role)
            self.assertFalse(result["implementationSupported"], provider)
            self.assertTrue(result["reasons"], provider)

        unsafe_mbta = registry["mbta-boston"] | {"components": ["one", "two"]}
        self.assertFalse(classify_sql_adapter(unsafe_mbta, "external")["implementationSupported"])

        role, _ = source_role("germany", inputs["germany"])
        germany = classify_sql_adapter(registry["germany"], role)
        self.assertTrue(germany["implementationSupported"])
        self.assertTrue(germany["localEquivalenceVerified"])
        self.assertEqual(germany["importerFamily"], "germany-canonical-v1")
        self.assertFalse(classify_sql_adapter(
            registry["germany"] | {"identifierPrefix": "de:"}, role,
        )["implementationSupported"])

        austrian_ids = [provider for provider, config in registry.items() if config["kind"] == "austria"]
        for provider in austrian_ids:
            role, _ = source_role(provider, inputs[provider])
            result = classify_sql_adapter(registry[provider], role)
            self.assertTrue(result["sqliteImporterSupported"], provider)
            self.assertTrue(result["implementationSupported"], provider)
            self.assertTrue(result["localEquivalenceVerified"], provider)
            self.assertEqual(result["importerFamily"], "austrian-source-v1")
        self.assertEqual(configured_group_members(registry, "ooevv"), ("linz-ag", "ooevv"))
        self.assertEqual(configured_group_members(registry, "linz-ag"), ("linz-ag", "ooevv"))
        self.assertEqual(configured_group_members(registry, "vor"), ("vor",))

        for provider in ("wmata-bus", "finland-hsl", "poland-krakow-a", "mta-ny-nyct-bus"):
            role, _ = source_role(provider, inputs[provider])
            result = classify_sql_adapter(registry[provider], role)
            self.assertTrue(result["implementationSupported"], provider)
            self.assertTrue(result["localEquivalenceVerified"], provider)
            self.assertTrue(registry[provider]["mergeGroup"])
            self.assertIn(provider, configured_group_members(registry, provider))

    def test_source_matrix_distinguishes_implementation_local_and_production_evidence(self):
        rows = {row["sourceID"]: row for row in source_matrix(ROOT)}
        chicago = rows["cta-chicago"]
        self.assertEqual(chicago["scopedImplementation"], "supported")
        self.assertEqual(chicago["sqliteImporter"], "implemented")
        self.assertIn("identifierPrefix=cta-chicago:", chicago["namespace"])
        self.assertIn("provider_entities", chicago["ownershipRequirement"])
        self.assertIn("affected city", chicago["sharedDependencies"])
        self.assertEqual(chicago["localEquivalence"], "family-fixture-verified; not provider-specific")
        self.assertEqual(chicago["productionEvidence"], "unverified; published baseline proof required")
        self.assertIn("only when ownership", chicago["scopedUpdate"])

        bay_area = rows["511-bay-area"]
        self.assertEqual(bay_area["scopedImplementation"], "supported")
        self.assertIn("exclusive ownership proof required", bay_area["namespace"])

        poland = rows["poland-pila"]
        self.assertEqual(poland["scopedImplementation"], "supported")
        self.assertEqual(poland["productionEvidence"], "unverified; published baseline proof required")
        self.assertEqual(poland["role"], "external")
        self.assertEqual(poland["availabilityPolicy"], "optional")
        finland = rows["finland-hsl"]
        self.assertIn("mergeGroup=finland", finland["sharedDependencies"])
        self.assertEqual(finland["scopedImplementation"], "supported")
        self.assertEqual(finland["mergeGroupSize"], 26)
        self.assertIn("Atomic complete-group", finland["scopedUpdate"])
        self.assertEqual(rows["mta-ny-nyct-bus"]["scopedImplementation"], "supported")
        germany = rows["germany"]
        self.assertEqual(germany["sqliteImporter"], "implemented")
        self.assertEqual(germany["scopedImplementation"], "supported")
        self.assertIn("family-fixture-verified", germany["localEquivalence"])
        self.assertIn("generator-owned namespace", rows["rnv"]["namespace"])

    def test_pila_and_suwalki_remain_optional_and_removal_is_not_a_family_capability(self):
        registry = source_registry(ROOT)
        inputs = configured_inputs(ROOT)
        for provider in ("poland-pila", "poland-suwalki"):
            role, _ = source_role(provider, inputs[provider])
            self.assertEqual(inputs[provider]["source"]["classification"], "optional")
            self.assertTrue(classify_sql_adapter(registry[provider], role)["implementationSupported"])
            row = next(item for item in source_matrix(ROOT) if item["sourceID"] == provider)
            self.assertNotIn("REMOVE_SOURCE", row["scopedUpdate"])

    def test_every_registered_sql_import_family_has_a_nonempty_classification(self):
        inputs = configured_inputs(ROOT)
        registry = source_registry(ROOT)
        for provider, payload in inputs.items():
            role, sql = source_role(provider, payload)
            config = registry.get(provider, {"kind": "unclassified"})
            family = configured_family(payload, role, config)
            with self.subTest(provider=provider):
                self.assertTrue(family)
                if sql:
                    self.assertNotEqual(family, "importer:external-unclassified")



def route_scope_fixture(duplicate_code=False, extra_table=False):
    data = io.BytesIO()
    with zipfile.ZipFile(data, "w") as archive:
        archive.writestr("agency.txt", "agency_id,agency_name\na,TTC\n")
        archive.writestr("routes.txt", "route_id,route_type,agency_id\nb,3,a\ns,1,a\n")
        archive.writestr("trips.txt", "trip_id,route_id,service_id,trip_headsign\n"
                         "bus,b,day,Not In Service\nrail,s,day,North\n")
        archive.writestr("stops.txt", "stop_id,stop_code,stop_name,parent_station\n"
                         "old-b,100,Bus,parent\nold-s,200,Rail,parent\n"
                         + ("parent,100,Station,\n" if duplicate_code else "parent,300,Station,\n"))
        archive.writestr("stop_times.txt", "trip_id,stop_id,stop_sequence,arrival_time,departure_time\n"
                         "bus,old-b,1,08:00:00,08:00:00\nrail,old-s,1,09:00:00,09:00:00\n")
        archive.writestr("calendar_dates.txt", "service_id,date,exception_type\nday,20261215,1\n")
        if extra_table:
            archive.writestr("unknown.txt", "id\n1\n")
    data.seek(0)
    return zipfile.ZipFile(data)


def rows(archive, name):
    with archive.open(name) as raw:
        return list(csv.DictReader(io.TextIOWrapper(raw, encoding="utf-8")))


class RouteScopeTests(unittest.TestCase):
    def test_selects_disjoint_routes_and_maps_stop_references(self):
        for route_type, trip, stop in (("3", "bus", "100"), ("1", "rail", "200")):
            archive = source_scoped_archive(route_scope_fixture(), {"routeTypes": [route_type], "stopIDFromCode": True})
            try:
                self.assertEqual([r["trip_id"] for r in rows(archive, "trips.txt")], [trip])
                self.assertEqual([r["stop_id"] for r in rows(archive, "stop_times.txt")], [stop])
                stops = {r["stop_id"]: r for r in rows(archive, "stops.txt")}
                self.assertEqual(set(stops), {stop, "300"})
                self.assertEqual(stops[stop]["parent_station"], "300")
            finally:
                archive.close()

    def test_only_explicit_unreferenced_non_revenue_trips_can_be_omitted(self):
        def untimed(headsign):
            source = route_scope_fixture()
            data = io.BytesIO()
            with zipfile.ZipFile(data, "w") as out:
                for name in source.namelist():
                    content = source.read(name)
                    if name == "trips.txt":
                        content = content.replace(b"bus,b,day,Not In Service", b"bus,b,day," + headsign)
                    if name == "stop_times.txt":
                        content = content.replace(b"bus,old-b,1,08:00:00,08:00:00\n", b"")
                    out.writestr(name, content)
            source.close()
            data.seek(0)
            return zipfile.ZipFile(data)

        config = {"routeTypes": ["3"], "stopIDFromCode": True, "omitUntimedNonRevenueTrips": True}
        archive = source_scoped_archive(untimed(b"Not In Service"), config)
        try:
            self.assertEqual(rows(archive, "trips.txt"), [])
        finally:
            archive.close()
        with self.assertRaisesRegex(ValueError, "lack stop times"):
            source_scoped_archive(untimed(b"North"), config)

    def test_empty_route_selection_is_rejected(self):
        archive = route_scope_fixture()
        with self.assertRaisesRegex(ValueError, "Invalid GTFS route type selection"):
            source_scoped_archive(archive, {"routeTypes": []})
        self.assertIsNone(archive.fp)

    def test_rejects_ambiguous_codes_and_unknown_tables(self):
        for archive in (route_scope_fixture(duplicate_code=True), route_scope_fixture(extra_table=True)):
            with self.assertRaises(ValueError):
                source_scoped_archive(archive, {"routeTypes": ["3"], "stopIDFromCode": True})
            self.assertIsNone(archive.fp)

if __name__ == "__main__":
    unittest.main()
