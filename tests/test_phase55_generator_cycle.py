"""Exercise the published provider generators and attached planning evidence."""

import json
import sqlite3
import sys
import unittest
import zipfile
from datetime import date, datetime
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from scripts import artifact_reuse_evidence as reuse
from scripts import build_stop_packages as packages
from scripts import build_swiss_departure_index as swiss
from scripts import kyiv_open_data, release_state
from scripts import verified_upstream_manifest as upstream
from scripts.artifact_provenance import file_artifact_provenance
from scripts.artifact_only_operations import rnv_dependency_evidence
from scripts.incremental_build_planner import Manifest, Operation, build_plan
from tests import test_incremental_unified_sqlite as fixtures
from tests.test_city_line_catalogs import municipality


class DateForVBB(date):
    @classmethod
    def today(cls):
        return cls(2026, 11, 29)


class DateForSwiss(datetime):
    @classmethod
    def now(cls, tz=None):
        return cls(2026, 11, 30, 12, tzinfo=tz)


def city(city_id, **options):
    return {"id": city_id, "name": city_id, "aliases": [], "latitude": 48.2,
            "longitude": 16.3, "radiusMeters": 30000, **options}


def kyiv_payload(kind):
    station = "fn01" if kind.startswith("funicular") else "s"
    if kind.endswith("Stations"):
        return {"features": [{"id": station, "geometry": {"type": "Point", "coordinates": [30.5, 50.4]},
                              "properties": {"code1": station, "name": "Station", "line": "1"}}]}
    if kind.endswith("Topology"):
        return {"features": [{"id": "edge", "geometry": {"type": "LineString",
                                                          "coordinates": [[30.5, 50.4], [30.6, 50.5]]},
                              "properties": {"globalid": "edge", "from_code1": station,
                                             "to_code1": "s2", "num_route": "1"}}]}
    row = {
        "code1": station, "name": "Station", "line": "1", "napryamok": "Прям",
        "first_trn1": "05:00", "last_trn1": "23:00", "timeperiod": "05:00-23:00",
        "st_weekday": "10", "rv_weekday": "10", "st_holiday": "15", "rv_holiday": "15",
        "open_max": "05:00", "close_min": "23:00", "from_code1": station, "to_code1": "s2",
        "num_route": "E1", "train": "train-1", "arrival": "05:00", "departure": "05:01",
        "type": "щоденно", "actual": True,
    }
    return {"features": [{"attributes": row}]}


class Phase55GeneratorCycleTests(unittest.TestCase):
    def make_repository(self, root, cities, swiss_cities):
        repository = root / "repository"
        config = repository / "config"
        config.mkdir(parents=True)
        (repository / "scripts").symlink_to(upstream.REPO / "scripts", target_is_directory=True)
        for key in ("city-id-aliases", "external-gtfs-sources", "austrian-sources",
                    "incremental-artifact-sources"):
            (config / f"{key}.json").symlink_to(upstream.REPO / "config" / f"{key}.json")
        (config / "kyiv-cities.json").symlink_to(upstream.REPO / "config/kyiv-cities.json")
        (config / "cities.json").write_text(json.dumps(cities))
        (config / "swiss-cities.json").write_text(json.dumps(swiss_cities))
        kyiv = json.loads((upstream.REPO / "config/kyiv-systems-resources.json").read_text())
        kyiv["expectedCounts"] = dict(metroStations=1, funicularStations=1, expressPlatforms=1, expressStopTimes=1)
        kyiv["expectedIDs"] = {"funicularStations": ["fn01"]}
        (config / "kyiv-systems-resources.json").write_text(json.dumps(kyiv))
        return repository, {spec["resourceID"]: kind for kind, spec in kyiv["resources"].items()}

    def test_vbb_rnv_swiss_and_kyiv_generators_to_verified_plan(self):
        case = fixtures.UnifiedSQLiteTests("test_noop_and_preserved_stale")
        self.addCleanup(case.doCleanups)
        case.setUp()
        release = case.release
        root = release / "stop-data"
        for directory in release_state.REQUIRED_DIRECTORIES:
            (root / directory).mkdir(parents=True, exist_ok=True)
        (root / "transit-radar-cities.json").write_text("{}")
        region = dict(minimumLatitude=48.1, maximumLatitude=48.3,
                      minimumLongitude=16.2, maximumLongitude=16.4)
        cities = [city("berlin", transitRadar={"adapter": "vbb", "region": region}), city("rnv-12345678")]
        swiss_cities = [city("bern", packageMode="swiss")]
        repository, kyiv_resources = self.make_repository(case.root, cities, swiss_cities)
        feed = release / "package-input.zip"
        fixtures.make_feed(feed, "Fixture", exceptions=True)
        with zipfile.ZipFile(feed) as archive:
            tables = {name: archive.read(name).decode() for name in archive.namelist()}
        lines = tables["stop_times.txt"].splitlines()
        tables["stop_times.txt"] = "\n".join([lines[0] + ",arrival_time", *[
            line + "," + line.rsplit(",", 1)[-1] for line in lines[1:]
        ]]) + "\n"
        with zipfile.ZipFile(feed, "w") as archive:
            for name, contents in tables.items():
                archive.writestr(name, contents)
        with zipfile.ZipFile(feed) as archive, patch.object(packages, "date", DateForVBB):
            packaged = list(packages.swiss_stops(packages.iter_table(archive, "stops.txt")))
            for entry in cities:
                packages.write_stop_package(root / "stops", entry["id"], packaged)
            packages.build_vbb_network_indexes(archive, root, cities)
            packages.record_input_provenance(root, "vbb", str(feed), archive)
            municipalities = [municipality("12345678", "rnv", 16, 48, 17, 49)]
            rnv_cities, actual_cities = packages.build_rnv_assets(
                archive, root, cities, [],
                municipalities, "",
            )
            self.assertEqual(actual_cities, {"rnv-12345678"})
            rnv_evidence = rnv_dependency_evidence(municipalities, "")
            packages.record_input_provenance(
                root, "rnv", str(feed), archive, generated_cities=actual_cities,
                extra_metadata={"rnvDependencyEvidence": rnv_evidence},
            )
            packages.build_swiss_stop_packages(archive, swiss_cities, root)
        with patch.object(sys, "argv", ["swiss", "--gtfs-url", str(feed), "--cities",
                                       str(repository / "config/swiss-cities.json"), "--output",
                                       str(root / "swiss-static")]), patch.object(swiss, "datetime", DateForSwiss):
            swiss.main()
        manifest = [
            {"id": str(entry["id"]), "name": str(entry.get("name", entry["id"])),
             "aliases": list(entry.get("aliases", []))}
            for entry in cities
        ]
        if not any(str(entry.get("id")) == "bern" for entry in manifest):
            manifest.append({"id": "bern", "name": "Bern", "aliases": [], "country": "CH"})
        package_stops = {
            city_id: json.loads((root / "stops" / f"{city_id}.json").read_text())
            for city_id in {str(entry["id"]) for entry in manifest}
            if (root / "stops" / f"{city_id}.json").is_file()
        }
        packages.build_city_line_catalogs(
            output=root, manifest=manifest, package_stops_by_city_id=package_stops,
            lines_by_stop_id={}, cities=cities + swiss_cities,
            additional_city_ids=actual_cities,
        )
        (root / "cities.json").write_text(json.dumps(manifest))
        (root / "attributions.json").write_text("[]")
        (root / "transit-radar-cities.json").write_text(json.dumps(
            packages.transit_radar_manifest(
                cities, additional_cities=rnv_cities,
                package_stops_by_city_id=package_stops, lines_by_stop_id={},
            ),
        ))

        def mock_resource(spec, **_):
            return kyiv_payload(kyiv_resources[spec["resourceID"]])

        artifact = root / "transit/kyiv-systems.json"
        with patch.object(kyiv_open_data, "load_json_resource", side_effect=mock_resource) as upstream_requests:
            kyiv_open_data.build_kyiv_systems_artifact(repository_root=repository, output=artifact, cache_root=None)
            fresh_kyiv = case.root / "verified-kyiv.json"
            kyiv_open_data.build_kyiv_systems_artifact(repository_root=repository, output=fresh_kyiv, cache_root=None)
        self.assertEqual(upstream_requests.call_count, 2 * len(kyiv_resources))
        self.assertNotEqual(file_artifact_provenance(artifact), file_artifact_provenance(fresh_kyiv))
        kyiv_source = json.loads(artifact.read_text())["source"]
        semantic_receipt = {"sha256": kyiv_source["contentDigest"], "size": kyiv_source["contentSize"]}
        checksum, size = file_artifact_provenance(feed)
        accepted = {key: {"path": str(feed), "sha256": checksum, "size": size} for key in ("rnv", "swiss", "vbb")}
        (release / "gtfs-artifacts.json").write_text(json.dumps({
            "sources": {"swiss": accepted["swiss"]}, "supplemental": {"kyiv-systems": semantic_receipt},
        }))
        (release / "custom-gtfs-artifacts.json").write_text(json.dumps({
            "sources": {key: accepted[key] for key in ("rnv", "vbb")},
        }))
        metadata = {"releaseID": release.name, "stopManifestVersion": "fixture",
                    "sourceArtifacts": accepted, "inputProvenance": {"kyiv-systems": semantic_receipt}}
        (release / "release-metadata.json").write_text(json.dumps(metadata))
        (root / "manifest.json").write_text(json.dumps(metadata | {
            "version": "fixture", "cities": [
                {"id": entry["id"], "url": f"stops/{entry['id']}.json"} for entry in cities + swiss_cities
            ],
        }))
        with sqlite3.connect(case.db) as connection:
            connection.executemany("INSERT INTO metadata VALUES(?,?)", [
                ("releaseID", release.name), ("stopDataReleaseID", release.name),
                ("stopDataManifestVersion", "fixture"),
                ("validFrom", "2026-11-29"), ("validThrough", "2026-11-30"),
                ("timezone", "Europe/Berlin"),
            ])
        checkpoint = dict(release_id=release.name, build_fingerprint="fixture")
        release_state.write_state(release, completed_stage="candidate-validation", **checkpoint)
        release_state.write_state(release, completed_stage="static-departures", bootstrap_repository=repository,
                                  **checkpoint)
        release_state.write_state(release, completed_stage="commit", **checkpoint)
        _, inventory, baseline = upstream.load_baseline(release)
        records = accepted | {"rnv": accepted["rnv"] | {
            "rnvDependencyEvidence": rnv_evidence, "rnvDependencyStatus": "verified",
        }, "kyiv-systems": semantic_receipt | {
            "path": str(fresh_kyiv), "artifactSha256": file_artifact_provenance(fresh_kyiv)[0],
        }}
        args = SimpleNamespace(offline_inputs=None, baseline=release, valid_from="2026-11-29",
                               valid_through="2026-11-30")
        configured = upstream.configured_inputs(repository)
        with patch.object(upstream, "REPO", repository), patch.object(
            upstream, "collect_online", return_value=records,
        ), patch.object(upstream, "require_online_configuration"), patch.object(
            upstream, "configured_inputs", return_value={key: configured[key] for key in records},
        ), patch.dict("os.environ", {"HALTEWECKER_GTFS_VALIDATION_WORKSPACE": str(case.root)}):
            payload = upstream.build_manifest(args, case.root)
        current = Manifest.parse(payload, baseline=False)
        verified = reuse.verified_baseline(release, baseline, current, repository)
        plan = build_plan(current, verified, inventory, set())
        self.assertEqual(plan["sqliteOperation"], Operation.NOOP)
        self.assertEqual(plan["artifactSources"]["vbb"]["operation"], "REUSE")
        self.assertEqual(plan["artifactSources"]["swiss"]["operation"], "REUSE",
                         {"decision": plan["artifactSources"]["swiss"],
                          "evidence": verified.sources["swiss"].published_output_evidence})
        self.assertEqual(plan["artifactSources"]["kyiv-systems"]["operation"], "REUSE")
        self.assertEqual(plan["artifactSources"]["rnv"]["operation"], "REUSE")
        self.assertNotIn("rnv:rnv-bkg-municipality-or-gateway-dependency-unproven", plan["artifactBlockers"])
        self.assertEqual(plan["candidateReadiness"], "NOT_EVALUATED")

        original_kyiv = fresh_kyiv.read_bytes()
        changed = json.loads(original_kyiv)
        changed["systems"]["metro"]["periods"][0]["weekdayForward"] = "11"
        fresh_kyiv.write_text(json.dumps(changed))
        config = upstream.read_object(repository / "config/kyiv-systems-resources.json")
        self.assertNotEqual(kyiv_open_data.recurring_schedule_fingerprint(fresh_kyiv, config),
                            payload["sources"]["kyiv-systems"]["scheduleFingerprint"])
        changed["systems"]["cityExpress"]["stopTimes"][0]["service"] = "unrecognized"
        fresh_kyiv.write_text(json.dumps(changed))
        self.assertIsNone(kyiv_open_data.recurring_schedule_fingerprint(fresh_kyiv, config))
        fresh_kyiv.write_bytes(original_kyiv)

        for stale in (False, True):
            entry = dict(payload["sources"]["kyiv-systems"])
            if stale:
                entry["status"] = "preserved-stale"
            else:
                entry["provenance"] = {"mode": "offline-replay"}
            modified = Manifest.parse(payload | {"sources": payload["sources"] | {"kyiv-systems": entry}},
                                      baseline=False)
            verified = reuse.verified_baseline(release, baseline, modified, repository)
            plan = build_plan(modified, verified, inventory, set())
            self.assertEqual(plan["sqliteOperation"], Operation.NOOP)
            self.assertEqual(
                plan["artifactSources"]["kyiv-systems"]["operation"],
                "PRESERVED_STALE" if stale else "UNSUPPORTED",
            )

        changed_municipalities = [municipalities[0] | {
            "geometry": {"type": "Polygon", "coordinates": [[[16.0, 48.0], [17.1, 48.0],
                                                                          [17.1, 49.0], [16.0, 48.0]]]}
        }]
        changed_rnv_evidence = rnv_dependency_evidence(changed_municipalities, "")
        changed_rnv = dict(payload["sources"]["rnv"])
        changed_rnv_semantics = dict(changed_rnv["semanticFingerprints"])
        changed_rnv_semantics["rnvDependencyFingerprint"] = changed_rnv_evidence["fingerprint"]
        changed_rnv_semantics["rnvDependencyEvidence"] = changed_rnv_evidence
        changed_rnv_semantics["providerSpecificFingerprint"] = upstream.digest({
            "base": changed_rnv_semantics.get("providerSpecificFingerprint"),
            "rnvDependencyFingerprint": changed_rnv_evidence["fingerprint"],
        }, "rnv-provider-dependencies")
        changed_rnv["semanticFingerprints"] = changed_rnv_semantics
        changed_rnv["rnvDependencyEvidence"] = changed_rnv_evidence
        changed_manifest = Manifest.parse(
            payload | {"sources": payload["sources"] | {"rnv": changed_rnv}}, baseline=False,
        )
        verified = reuse.verified_baseline(release, baseline, changed_manifest, repository)
        changed_plan = build_plan(changed_manifest, verified, inventory, set())
        self.assertEqual(changed_plan["sqliteOperation"], Operation.NOOP)
        self.assertEqual(changed_plan["artifactSources"]["rnv"]["operation"], "ARTIFACT_REBUILD")
        self.assertFalse(changed_plan["artifactBlockers"])
