import hashlib
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import textwrap
import unittest
import zipfile
from unittest.mock import Mock
from datetime import date
from pathlib import Path
from types import SimpleNamespace

REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPOSITORY_ROOT))
sys.path.insert(0, str(REPOSITORY_ROOT / "scripts"))
sys.path.insert(0, str(REPOSITORY_ROOT / "tests"))

import scripts.run_incremental_provider_pipeline as incremental  # noqa: E402
from test_static_provider_artifact import StaticProviderArtifactTests  # noqa: E402


class IncrementalProviderPipelineTests(unittest.TestCase):
    def test_package_entrypoint_imports_without_pythonpath(self):
        environment = os.environ.copy()
        environment.pop("PYTHONPATH", None)
        result = subprocess.run(
            [
                sys.executable,
                "-c",
                "import scripts.run_incremental_provider_pipeline; "
                "import scripts.provider_release_assembler; "
                "import scripts.normalized_provider_artifact; "
                "import scripts.static_provider_artifact; "
                "import services.static_departures_runtime; "
                "import services.validation_receipt",
            ],
            cwd=REPOSITORY_ROOT,
            env=environment,
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_module_entrypoint_help_works_without_pythonpath(self):
        environment = os.environ.copy()
        environment.pop("PYTHONPATH", None)
        result = subprocess.run(
            [sys.executable, "-m", "scripts.run_incremental_provider_pipeline", "--help"],
            cwd=REPOSITORY_ROOT,
            env=environment,
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("--release-id", result.stdout)

    def test_standalone_entrypoint_works_outside_repository_without_pythonpath(self):
        environment = os.environ.copy()
        environment.pop("PYTHONPATH", None)
        with tempfile.TemporaryDirectory() as outside_repository:
            result = subprocess.run(
                [
                    sys.executable,
                    str(REPOSITORY_ROOT / "scripts" / "run_incremental_provider_pipeline.py"),
                    "--help",
                ],
                cwd=outside_repository,
                env=environment,
                capture_output=True,
                text=True,
                check=False,
            )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("--release-id", result.stdout)

    def test_package_mode_structural_builder_resolves_nested_local_import(self):
        environment = os.environ.copy()
        environment.pop("PYTHONPATH", None)
        script = textwrap.dedent(
            """
            from pathlib import Path
            from scripts import import_static_departures_database as importer
            from scripts import static_provider_artifact as artifact

            class Connection:
                def execute(self, *args, **kwargs):
                    return self

                def commit(self):
                    pass

                def close(self):
                    pass

            connection = Connection()
            artifact.connect = lambda path: connection
            artifact.populate_gtfs = lambda *args, **kwargs: None
            artifact.resolve_canonical_stops = lambda *args, **kwargs: None
            artifact.update_terminal_stops = lambda *args, **kwargs: None
            artifact.register_city_mode = lambda *args, **kwargs: None
            artifact._provider_city_prefixes = lambda *args, **kwargs: ({}, {})
            importer.populate_provider_city_memberships = lambda *args, **kwargs: None

            artifact._build_structural_database(
                Path("unused.sqlite"),
                repository_root=Path.cwd(),
                normalized_context=None,
                source={"identifierPrefix": "", "timezone": "UTC"},
                cities=[],
                stop_data=Path.cwd(),
                provider_id="import-smoke",
                city_ids=set(),
            )
            """
        )
        result = subprocess.run(
            [sys.executable, "-c", script],
            cwd=REPOSITORY_ROOT,
            env=environment,
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(result.returncode, 0, result.stderr)

    INCREMENTAL_PROVIDER_IDS = (
        "israel-mot",
        "ttc-surface",
        "ttc-subway",
        "norway",
        "sweden",
        "poland-warsaw",
        "poland-wkd",
        "511-bay-area",
        "australia-translink-seq",
        "australia-transport-nsw",
        "cta-chicago",
        "mbta-boston",
        "stm-montreal",
    )
    @classmethod
    def _selection_environment(cls, *, selected=None, capabilities=None):
        selected = cls.INCREMENTAL_PROVIDER_IDS if selected is None else tuple(selected)
        capabilities = cls.INCREMENTAL_PROVIDER_IDS if capabilities is None else tuple(capabilities)
        configured = ",".join(capabilities)
        return {
            incremental.INCREMENTAL_PROVIDER_IDS_ENV: ",".join(selected),
            incremental.BUILD_CACHE_PROVIDER_IDS_ENV: configured,
            incremental.DEPARTURES_V3_PROVIDER_IDS_ENV: configured,
            incremental.DEPARTURE_CACHE_PROVIDER_IDS_ENV: configured,
        }

    def test_production_selection_contains_exact_thirteen_cache_providers(self):
        plan = incremental.provider_selection_plan(
            REPOSITORY_ROOT,
            environ=self._selection_environment(),
        )
        self.assertEqual(plan["selectedProviders"], list(self.INCREMENTAL_PROVIDER_IDS))
        self.assertNotIn("germany", plan["selectedProviders"])
        self.assertEqual(
            plan["representativeReadinessProviders"],
            list(incremental.REPRESENTATIVE_READINESS_PROVIDER_IDS),
        )
        self.assertEqual(
            plan["mergeGroups"]["poland-warsaw"]["selected"],
            ["poland-warsaw", "poland-wkd"],
        )

    def test_old_three_provider_pilot_does_not_cap_selection(self):
        plan = incremental.provider_selection_plan(
            REPOSITORY_ROOT,
            environ=self._selection_environment(),
        )
        self.assertNotEqual(plan["selectedProviders"], ["israel-mot", "ttc-surface", "ttc-subway"])
        self.assertEqual(len(plan["selectedProviders"]), 13)

    def test_germany_provider_uses_prepared_source_artifact_and_de_city_scope(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / "manifest.json").write_text(
                json.dumps({
                    "cities": [
                        {"id": "wuppertal", "country": "DE", "url": "stops/wuppertal.json", "aliases": ["Wuppertal", "Shared"]},
                        {"id": "tuebingen", "country": "DE", "url": "stops/tuebingen.json", "aliases": ["Tübingen", "Shared"]},
                        {"id": "utrecht", "country": "NL", "url": "stops/utrecht.json"},
                    ]
                }),
                encoding="utf-8",
            )
            cities = incremental._provider_cities(
                {"id": "germany", "cityCountry": "DE"},
                REPOSITORY_ROOT,
                root,
            )
            self.assertEqual([city["id"] for city in cities], ["wuppertal", "tuebingen"])
            self.assertTrue(all(city["packageMode"] == "external" for city in cities))
            self.assertTrue(all(city["externalGTFSProvider"] == "germany" for city in cities))
            self.assertEqual(cities[0]["aliases"], ["Wuppertal", "Shared"])
            self.assertEqual(cities[1]["aliases"], ["Tübingen", "Shared"])

            archive_path = root / "germany.zip"
            archive_path.write_bytes(b"prepared germany gtfs")
            digest = hashlib.sha256(archive_path.read_bytes()).hexdigest()
            path, actual_digest = incremental._raw_entry(
                {
                    "sources": {
                        "germany": {
                            "path": str(archive_path),
                            "sha256": digest,
                            "size": archive_path.stat().st_size,
                        }
                    }
                },
                "germany",
                raw_snapshot={},
                artifact_group="sources",
            )
            self.assertEqual(path, archive_path.resolve())
            self.assertEqual(actual_digest, digest)

    def test_common_catalog_omits_only_ambiguous_germany_aliases(self):
        aliases = [
            ("Aach", "aach-bw"),
            ("Aach", "aach-rp"),
            ("Wuppertal", "wuppertal"),
            ("External collision", "germany-city"),
            ("External collision", "external-city"),
            ("Other collision", "external-a"),
            ("Other collision", "external-b"),
        ]

        result = incremental._exclude_ambiguous_germany_aliases(
            aliases,
            {"aach-bw", "aach-rp", "wuppertal", "germany-city"},
        )

        self.assertEqual(
            result,
            [
                ("Wuppertal", "wuppertal"),
                ("Other collision", "external-a"),
                ("Other collision", "external-b"),
            ],
        )

    def test_unknown_provider_fails_closed(self):
        environment = self._selection_environment(selected=("unknown-provider",))
        with self.assertRaisesRegex(ValueError, "unknown incremental providers"):
            incremental.provider_selection_plan(REPOSITORY_ROOT, environ=environment)

    def test_provider_without_required_capability_fails_closed(self):
        environment = self._selection_environment(
            selected=("ireland",),
            capabilities=self.INCREMENTAL_PROVIDER_IDS,
        )
        with self.assertRaisesRegex(ValueError, "required incremental capabilities"):
            incremental.provider_selection_plan(REPOSITORY_ROOT, environ=environment)

    def test_empty_allowlist_fails_closed(self):
        environment = self._selection_environment(selected=())
        with self.assertRaisesRegex(ValueError, "must not be empty"):
            incremental.provider_selection_plan(REPOSITORY_ROOT, environ=environment)

    def test_duplicate_ids_are_normalized_deterministically(self):
        selected = ("norway", "israel-mot", "norway", "israel-mot")
        environment = self._selection_environment(selected=selected)
        plan = incremental.provider_selection_plan(
            REPOSITORY_ROOT,
            environ=environment,
        )
        self.assertEqual(plan["selectedProviders"], ["norway", "israel-mot"])

    def test_partial_poland_merge_group_fails_closed(self):
        environment = self._selection_environment(selected=("poland-warsaw",))
        with self.assertRaisesRegex(ValueError, "partial incremental merge-group"):
            incremental.provider_selection_plan(REPOSITORY_ROOT, environ=environment)

    def test_wkd_only_partial_poland_merge_group_fails_closed(self):
        environment = self._selection_environment(selected=("poland-wkd",))
        with self.assertRaisesRegex(ValueError, "partial incremental merge-group"):
            incremental.provider_selection_plan(REPOSITORY_ROOT, environ=environment)

    def test_complete_poland_merge_group_passes(self):
        selected = ("poland-warsaw", "poland-wkd")
        plan = incremental.provider_selection_plan(
            REPOSITORY_ROOT,
            environ=self._selection_environment(selected=selected),
        )
        self.assertEqual(plan["selectedProviders"], list(selected))
        self.assertTrue(plan["mergeGroups"]["poland-warsaw"]["complete"])

    def test_deferred_providers_are_excluded_from_mixed_plan(self):
        plan = incremental.provider_selection_plan(
            REPOSITORY_ROOT,
            environ=self._selection_environment(),
        )
        excluded = {item["providerID"] for item in plan["excludedProviders"]}
        self.assertTrue({"finland-hsl", "ireland", "wmata-bus"}.issubset(excluded))

    def test_capability_status_is_reported_for_every_selected_provider(self):
        plan = incremental.provider_selection_plan(
            REPOSITORY_ROOT,
            environ=self._selection_environment(),
        )
        self.assertEqual(set(plan["capabilityStatus"]), set(self.INCREMENTAL_PROVIDER_IDS))
        for status in plan["capabilityStatus"].values():
            self.assertEqual(
                status,
                {
                    "normalized": True,
                    "structural": True,
                    "departuresV3": True,
                    "stopSetDigest": True,
                },
            )

    def test_full_sqlite_selection_does_not_require_departure_shard_capabilities(self):
        environment = self._selection_environment()
        environment.pop(incremental.DEPARTURES_V3_PROVIDER_IDS_ENV)
        environment.pop(incremental.DEPARTURE_CACHE_PROVIDER_IDS_ENV)

        plan = incremental.provider_selection_plan(
            REPOSITORY_ROOT,
            environ=environment,
            require_departure_cache_capabilities=False,
        )

        self.assertEqual(plan["selectedProviders"], list(self.INCREMENTAL_PROVIDER_IDS))
        self.assertFalse(plan["capabilityStatus"]["norway"]["departuresV3"])
        self.assertFalse(plan["capabilityStatus"]["norway"]["stopSetDigest"])

    def test_artifact_strategy_reports_only_validated_normalized_providers(self):
        plan = incremental.provider_selection_plan(
            REPOSITORY_ROOT,
            environ=self._selection_environment(),
        )
        self.assertEqual(
            plan["artifactStrategies"]["israel-mot"],
            "normalized-required",
        )
        self.assertEqual(
            plan["artifactStrategies"]["ttc-surface"],
            "normalized-required",
        )
        self.assertEqual(
            plan["artifactStrategies"]["sweden"],
            "structural-sufficient",
        )
        self.assertEqual(plan["artifactStrategies"]["norway"], "structural-sufficient")

    def test_sweden_structural_preflight_does_not_require_normalized_artifacts(self):
        plan = incremental.provider_selection_plan(
            REPOSITORY_ROOT,
            environ=self._selection_environment(selected=("sweden",)),
        )
        self.assertEqual(plan["artifactStrategies"], {"sweden": "structural-sufficient"})
        self.assertEqual(
            incremental.validate_incremental_artifact_strategies(
                REPOSITORY_ROOT,
                ("sweden",),
            ),
            {"sweden": "structural-sufficient"},
        )

    def test_boston_structural_preflight_preserves_trip_index_without_legacy_fallback(self):
        plan = incremental.provider_selection_plan(
            REPOSITORY_ROOT,
            environ=self._selection_environment(selected=("mbta-boston",)),
        )
        self.assertEqual(
            plan["artifactStrategies"],
            {"mbta-boston": "structural-sufficient"},
        )
        self.assertEqual(
            incremental.validate_incremental_artifact_strategies(
                REPOSITORY_ROOT,
                ("mbta-boston",),
            ),
            {"mbta-boston": "structural-sufficient"},
        )

        source = incremental._source_map(REPOSITORY_ROOT)["mbta-boston"]
        self.assertIs(source.get("buildTripIndex"), True)
        cache_key = SimpleNamespace(
            value="b" * 64,
            builder_fingerprint="builder-fingerprint",
            city_ids=("boston",),
            projection_fingerprint="projection-fingerprint",
        )
        lookup = SimpleNamespace(status="HIT", reason="validated manifest and artifacts")
        cache = Mock()
        cache.probe.return_value = lookup
        environment = {
            "HALTEWECKER_EXTERNAL_BUILD_CACHE": "1",
            "HALTEWECKER_EXTERNAL_TRANSFORMED_BUILD_CACHE": "1",
            incremental.BUILD_CACHE_PROVIDER_IDS_ENV: "mbta-boston",
        }
        with (
            unittest.mock.patch.object(incremental, "cache_key", return_value=cache_key),
            unittest.mock.patch.object(
                incremental, "ExternalBuildCache", return_value=cache
            ) as cache_factory,
            unittest.mock.patch.object(
                incremental, "_stop_data_stop_set_digest", return_value="c" * 64
            ),
            unittest.mock.patch.object(
                incremental, "_archive_member_fingerprints", return_value={"trips.txt": "d" * 64}
            ),
        ):
            structural_context = incremental._load_structural_provider_context(
                archive=Mock(),
                repository_root=REPOSITORY_ROOT,
                provider_id="mbta-boston",
                raw_sha="a" * 64,
                source=source,
                cities=[{"id": "boston"}],
                sources=incremental._source_map(REPOSITORY_ROOT),
                stop_data_root=Path("/unused/stop-data"),
                normalized_cache_root=Path("/unused/cache"),
                environ=environment,
            )

        self.assertIsInstance(structural_context, incremental.StructuralProviderContext)
        self.assertEqual(structural_context.provider_id, "mbta-boston")
        self.assertTrue(cache_factory.call_args.kwargs["include_trip_index"])
        cache.probe.assert_called_once_with(cache_key)
        cache.lookup.assert_not_called()

    def test_unsupported_artifact_strategy_fails_before_provider_work(self):
        with self.assertRaisesRegex(
            ValueError,
            r"artifact strategy preflight failed before provider work: ireland=unsupported",
        ):
            incremental.validate_incremental_artifact_strategies(
                REPOSITORY_ROOT,
                ("ireland",),
            )

    def test_structural_cache_miss_fails_closed_without_builder_fallback(self):
        with tempfile.TemporaryDirectory() as temporary:
            cache_key = SimpleNamespace(
                value="structural-cache-key",
                builder_fingerprint="builder-fingerprint",
                city_ids=("fixture-city",),
                projection_fingerprint="projection-fingerprint",
            )
            cache = Mock()
            cache.probe.return_value = SimpleNamespace(
                status="MISS",
                reason="cache key not found",
                manifest=None,
            )
            environment = {
                "HALTEWECKER_EXTERNAL_BUILD_CACHE": "1",
                "HALTEWECKER_EXTERNAL_TRANSFORMED_BUILD_CACHE": "1",
                incremental.BUILD_CACHE_PROVIDER_IDS_ENV: "norway",
            }
            with (
                unittest.mock.patch.object(
                    incremental, "cache_key", return_value=cache_key
                ),
                unittest.mock.patch.object(
                    incremental, "ExternalBuildCache", return_value=cache
                ),
            ):
                with self.assertRaisesRegex(
                    ValueError,
                    "structural-sufficient cache is not reusable for norway: MISS",
                ):
                    incremental._load_structural_provider_context(
                        archive=Mock(),
                        repository_root=REPOSITORY_ROOT,
                        provider_id="norway",
                        raw_sha="a" * 64,
                        source={"buildTripIndex": True},
                        cities=[{"id": "fixture-city"}],
                        sources={"norway": {"mergeGroup": ""}},
                        stop_data_root=Path(temporary),
                        normalized_cache_root=Path(temporary) / "normalized",
                        environ=environment,
                    )
            cache.probe.assert_called_once_with(cache_key)

    def test_failed_initialization_preserves_original_exception(self):
        for archive in (None, Mock()):
            with self.subTest(archive_created=archive is not None):
                original = ValueError("normalized or archive initialization failed")
                with self.assertRaises(ValueError) as caught:
                    try:
                        raise original
                    finally:
                        incremental._close_provider_resources(None, archive)
                self.assertIs(caught.exception, original)
                if archive is not None:
                    archive.close.assert_called_once_with()

    def test_cleanup_failure_does_not_mask_primary_and_closes_archive(self):
        context, archive = Mock(), Mock()
        context.close.side_effect = RuntimeError("context cleanup failed")
        archive.close.side_effect = RuntimeError("archive cleanup failed")
        original = ValueError("original failure")
        with self.assertRaises(ValueError) as caught:
            try:
                raise original
            finally:
                incremental._close_provider_resources(context, archive)
        self.assertIs(caught.exception, original)
        archive.close.assert_called_once_with()

    def test_cleanup_failure_without_primary_fails_closed(self):
        context, archive = Mock(), Mock()
        context.close.side_effect = RuntimeError("cleanup failed")
        with self.assertRaisesRegex(RuntimeError, "cleanup failed"):
            incremental._close_provider_resources(context, archive)
        archive.close.assert_called_once_with()

    @staticmethod
    def _write_active_services(path: Path, service_dates: list[str]) -> None:
        with sqlite3.connect(path) as connection:
            connection.execute(
                "CREATE TABLE active_services(service_id TEXT, service_date TEXT)"
            )
            connection.executemany(
                "INSERT INTO active_services VALUES (?, ?)",
                [
                    (f"service-{index}", date.fromisoformat(value).strftime("%Y%m%d"))
                    for index, value in enumerate(service_dates)
                ],
            )

    @staticmethod
    def _write_trip_databases(
        structural: Path,
        temporal: Path,
        *,
        active_service_ids: list[str],
        trips: list[tuple[str, str]],
        service_date: str = "2026-09-12",
    ) -> None:
        with sqlite3.connect(temporal) as connection:
            connection.execute(
                "CREATE TABLE active_services(service_id TEXT, service_date TEXT)"
            )
            connection.executemany(
                "INSERT INTO active_services VALUES (?, ?)",
                [
                    (service_id, date.fromisoformat(service_date).strftime("%Y%m%d"))
                    for service_id in active_service_ids
                ],
            )
        with sqlite3.connect(structural) as connection:
            connection.execute("CREATE TABLE trips(service_id TEXT, trip_id TEXT)")
            connection.executemany("INSERT INTO trips VALUES (?, ?)", trips)


    def test_readiness_provider_rows_use_explicit_provider_scope(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            structural_database = Path(temporary) / "structural.sqlite"
            with sqlite3.connect(structural_database) as connection:
                connection.executescript(
                    """
                    CREATE TABLE provider_city_stops(
                        provider_id TEXT NOT NULL,
                        city_id TEXT NOT NULL,
                        stop_id TEXT NOT NULL
                    );
                    CREATE TABLE provider_city_modes(
                        provider_id TEXT NOT NULL,
                        city_id TEXT NOT NULL,
                        mode TEXT NOT NULL,
                        timezone TEXT NOT NULL,
                        stop_id_prefix TEXT NOT NULL,
                        identifier_prefix TEXT NOT NULL
                    );
                    INSERT INTO provider_city_stops VALUES
                        ('israel-mot', 'israel', '100');
                    INSERT INTO provider_city_modes VALUES
                        ('israel-mot', 'israel', 'bus', 'Asia/Jerusalem', '', '');
                    """
                )

            stop_rows, mode_rows = incremental._provider_rows(
                "israel-mot",
                structural_database,
            )
            self.assertEqual(incremental._first_stop(stop_rows, "israel"), "100")
            self.assertEqual(mode_rows[0][0], "israel-mot")

            with self.assertRaisesRegex(ValueError, "provider=unknown-provider"):
                incremental._provider_rows("unknown-provider", structural_database)

    def test_common_catalog_restores_provider_stop_prefix_from_source_config(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            provider_builds = []
            for provider_id in ("ttc-surface", "ttc-subway"):
                structural_database = root / f"{provider_id}-structural.sqlite"
                with sqlite3.connect(structural_database) as connection:
                    connection.executescript(
                        """
                        CREATE TABLE provider_city_stops(
                            provider_id TEXT NOT NULL,
                            city_id TEXT NOT NULL,
                            stop_id TEXT NOT NULL
                        );
                        CREATE TABLE provider_city_modes(
                            provider_id TEXT NOT NULL,
                            city_id TEXT NOT NULL,
                            mode TEXT NOT NULL,
                            timezone TEXT NOT NULL,
                            stop_id_prefix TEXT NOT NULL,
                            identifier_prefix TEXT NOT NULL
                        );
                        """
                    )
                    connection.execute(
                        "INSERT INTO provider_city_stops VALUES (?, 'toronto', ?)",
                        (provider_id, f"{provider_id}:100"),
                    )
                    connection.execute(
                        "INSERT INTO provider_city_modes VALUES (?, 'toronto', 'canonical', 'America/Toronto', '', '')",
                        (provider_id,),
                    )

                temporal_database = root / f"{provider_id}-temporal.sqlite"
                temporal_database.touch()

                def artifact_use(
                    database: Path,
                    key: str,
                    schema_key: str,
                    schema_version: int,
                    dependencies=None,
                ):
                    return SimpleNamespace(
                        database_path=database,
                        artifact_directory=database.parent,
                        artifact_key=key,
                        manifest={
                            "sqlite": {
                                "sha256": hashlib.sha256(database.read_bytes()).hexdigest(),
                                "size": database.stat().st_size,
                            },
                            schema_key: schema_version,
                            "dependencies": dependencies or {},
                        },
                    )

                provider_builds.append(
                    incremental.ProviderBuild(
                        provider_id=provider_id,
                        source={
                            "namespace": f"{provider_id}:",
                            "identifierPrefix": f"{provider_id}:",
                            "timezone": "America/Toronto",
                            "mergeGroup": "toronto",
                        },
                        cities=[{"id": "toronto"}],
                        normalized=object(),
                        structural=artifact_use(
                            structural_database,
                            f"{provider_id}-structural",
                            "structuralSchemaVersion",
                            2,
                        ),
                        temporal=artifact_use(
                            temporal_database,
                            f"{provider_id}-temporal",
                            "temporalSchemaVersion",
                            1,
                            {"validFrom": "2026-09-13", "validThrough": "2026-09-27"},
                        ),
                        provider_release_entry={},
                    )
                )

            output = root / "common.sqlite"
            incremental._build_common_catalog(
                output=output,
                release_id="release-x",
                provider_builds=provider_builds,
            )
            with sqlite3.connect(output) as connection:
                rows = connection.execute(
                    """
                    SELECT provider_id, city_id, stop_id_prefix, identifier_prefix
                    FROM provider_city_modes
                    ORDER BY provider_id
                    """
                ).fetchall()

            self.assertEqual(
                rows,
                [
                    ("ttc-subway", "toronto", "ttc-subway:", ""),
                    ("ttc-surface", "toronto", "ttc-surface:", ""),
                ],
            )
            self.assertFalse(any(row[0] == "" or row[1] == "" for row in rows))

    def test_configured_prefix_does_not_infer_ambiguous_global_prefix(self) -> None:
        self.assertEqual(
            incremental._configured_stop_id_prefix(
                {"namespace": "", "identifierPrefix": ""}
            ),
            "",
        )

    def test_probe_date_skips_window_start_without_active_service(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            database = Path(temporary) / "temporal.sqlite"
            self._write_active_services(database, ["2026-09-13"])
            self.assertEqual(
                incremental._select_probe_date(
                    provider_id="israel-mot",
                    temporal_database=database,
                    dates=[date(2026, 9, 12), date(2026, 9, 13)],
                ),
                date(2026, 9, 13),
            )

    def test_probe_date_prefers_window_start_and_is_deterministic(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            database = Path(temporary) / "temporal.sqlite"
            self._write_active_services(database, ["2026-09-12", "2026-09-14"])
            kwargs = {
                "provider_id": "israel-mot",
                "temporal_database": database,
                "dates": [date(2026, 9, 12), date(2026, 9, 14)],
            }
            self.assertEqual(incremental._select_probe_date(**kwargs), date(2026, 9, 12))
            self.assertEqual(incremental._select_probe_date(**kwargs), date(2026, 9, 12))

    def test_probe_date_fails_closed_when_window_has_no_active_service(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            database = Path(temporary) / "temporal.sqlite"
            self._write_active_services(database, ["2026-09-11", "2026-09-16"])
            with self.assertRaisesRegex(
                ValueError,
                "provider=israel-mot has no active service within 2026-09-12..2026-09-15",
            ):
                incremental._select_probe_date(
                    provider_id="israel-mot",
                    temporal_database=database,
                    dates=[date(2026, 9, 12), date(2026, 9, 15)],
                )

    def test_first_trip_uses_intersection_after_first_twenty_active_services(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            structural = Path(temporary) / "structural.sqlite"
            temporal = Path(temporary) / "temporal.sqlite"
            active_ids = [f"israel:{index:03d}" for index in range(25)]
            self._write_trip_databases(
                structural,
                temporal,
                active_service_ids=active_ids,
                trips=[(active_ids[20], "trip-21")],
            )
            case = incremental._first_trip_case(
                provider_id="israel-mot",
                structural_database=structural,
                temporal_database=temporal,
                city_id="israel",
                service_date=date(2026, 9, 12),
                static_root=Path(temporary) / "stop-data",
            )
            self.assertEqual(case["tripID"], "trip-21")

    def test_first_trip_selection_is_deterministic_with_many_matches(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            structural = Path(temporary) / "structural.sqlite"
            temporal = Path(temporary) / "temporal.sqlite"
            active_ids = [f"israel:{index:04d}" for index in range(300)]
            self._write_trip_databases(
                structural,
                temporal,
                active_service_ids=active_ids,
                trips=[
                    (active_ids[250], "trip-z"),
                    (active_ids[20], "trip-b"),
                    (active_ids[20], "trip-a"),
                ],
            )
            case = incremental._first_trip_case(
                provider_id="israel-mot",
                structural_database=structural,
                temporal_database=temporal,
                city_id="israel",
                service_date=date(2026, 9, 12),
                static_root=Path(temporary) / "stop-data",
            )
            self.assertEqual(case["tripID"], "trip-a")

    def test_first_trip_fails_closed_without_structural_intersection(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            structural = Path(temporary) / "structural.sqlite"
            temporal = Path(temporary) / "temporal.sqlite"
            self._write_trip_databases(
                structural,
                temporal,
                active_service_ids=["israel:001", "israel:002"],
                trips=[("israel:foreign", "trip-foreign")],
            )
            with self.assertRaisesRegex(
                ValueError,
                "provider=israel-mot date=2026-09-12 active_service_count=2 "
                "matching_structural_service_count=0",
            ):
                incremental._first_trip_case(
                    provider_id="israel-mot",
                    structural_database=structural,
                    temporal_database=temporal,
                    city_id="israel",
                    service_date=date(2026, 9, 12),
                    static_root=Path(temporary) / "stop-data",
                )

    def test_first_trip_is_scoped_to_the_supplied_provider_artifact(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            structural = Path(temporary) / "structural.sqlite"
            foreign_structural = Path(temporary) / "foreign-structural.sqlite"
            temporal = Path(temporary) / "temporal.sqlite"
            self._write_trip_databases(
                structural,
                temporal,
                active_service_ids=["israel:001", "ttc-subway:001"],
                trips=[],
            )
            self._write_trip_databases(
                foreign_structural,
                Path(temporary) / "foreign-temporal.sqlite",
                active_service_ids=["ttc-subway:001"],
                trips=[("ttc-subway:001", "foreign-trip")],
            )
            with self.assertRaisesRegex(ValueError, "matching_structural_service_count=0"):
                incremental._first_trip_case(
                    provider_id="israel-mot",
                    structural_database=structural,
                    temporal_database=temporal,
                    city_id="israel",
                    service_date=date(2026, 9, 12),
                    static_root=Path(temporary) / "stop-data",
                )

    def test_probe_date_rejects_active_service_outside_window(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            database = Path(temporary) / "temporal.sqlite"
            self._write_active_services(database, ["2026-09-16"])
            with self.assertRaises(ValueError):
                incremental._select_probe_date(
                    provider_id="israel-mot",
                    temporal_database=database,
                    dates=[date(2026, 9, 12), date(2026, 9, 15)],
                )

    def test_merged_probe_date_uses_earliest_common_active_service(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            surface = Path(temporary) / "surface.sqlite"
            subway = Path(temporary) / "subway.sqlite"
            self._write_active_services(surface, ["2026-09-12", "2026-09-14"])
            self._write_active_services(subway, ["2026-09-13", "2026-09-14"])
            self.assertEqual(
                incremental._select_common_probe_date(
                    provider_temporal_databases={
                        "ttc-surface": surface,
                        "ttc-subway": subway,
                    },
                    dates=[date(2026, 9, 12), date(2026, 9, 15)],
                ),
                date(2026, 9, 14),
            )

    def test_merged_probe_date_fails_closed_without_intersection(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            surface = Path(temporary) / "surface.sqlite"
            subway = Path(temporary) / "subway.sqlite"
            self._write_active_services(surface, ["2026-09-12"])
            self._write_active_services(subway, ["2026-09-13"])
            with self.assertRaisesRegex(ValueError, "no common active service"):
                incremental._select_common_probe_date(
                    provider_temporal_databases={
                        "ttc-surface": surface,
                        "ttc-subway": subway,
                    },
                    dates=[date(2026, 9, 12), date(2026, 9, 13)],
                )

    def test_temporal_window_requires_next_day(self) -> None:
        with self.assertRaises(ValueError):
            incremental.service_dates(
                valid_from=date(2026, 9, 10),
                valid_through=date(2026, 9, 10),
            )

    def test_temporal_window_is_anchored_to_iso_week(self) -> None:
        monday = incremental.service_dates(valid_from=date(2026, 9, 7))
        tuesday = incremental.service_dates(valid_from=date(2026, 9, 8))
        sunday = incremental.service_dates(valid_from=date(2026, 9, 13))
        next_monday = incremental.service_dates(valid_from=date(2026, 9, 14))

        self.assertEqual(monday, tuesday)
        self.assertEqual(tuesday, sunday)
        self.assertEqual(monday[0], date(2026, 9, 7))
        self.assertEqual(monday[-1], date(2026, 9, 27))
        self.assertEqual(len(monday), 21)
        self.assertNotEqual(monday, next_monday)
        self.assertEqual(next_monday[0], date(2026, 9, 14))
        self.assertEqual(next_monday[-1], date(2026, 10, 4))

    def test_temporal_window_handles_iso_year_boundary(self) -> None:
        end_of_year = incremental.service_dates(valid_from=date(2026, 12, 31))
        new_year = incremental.service_dates(valid_from=date(2027, 1, 1))
        next_week = incremental.service_dates(valid_from=date(2027, 1, 4))

        self.assertEqual(end_of_year, new_year)
        self.assertEqual(end_of_year[0], date(2026, 12, 28))
        self.assertEqual(end_of_year[-1], date(2027, 1, 17))
        self.assertNotEqual(end_of_year, next_week)

    def test_temporal_window_rejects_non_anchored_endpoint(self) -> None:
        with self.assertRaisesRegex(ValueError, "validThrough"):
            incremental.service_dates(
                valid_from=date(2026, 9, 10),
                valid_through=date(2026, 9, 25),
            )

    def test_structural_manifest_does_not_require_temporal_window(self) -> None:
        structural_manifest = {
            "artifactType": "structural",
            "dependencies": {
                "stopDataFingerprint": "stop-data-key",
                "structuralSchemaFingerprint": "schema-key",
            },
        }
        temporal_manifest = {
            "artifactType": "temporal",
            "dependencies": {
                "validFrom": "2026-09-11",
                "validThrough": "2026-09-25",
            },
        }

        self.assertNotIn("validFrom", structural_manifest["dependencies"])
        self.assertNotIn("validThrough", structural_manifest["dependencies"])
        incremental._validate_temporal_window(
            provider_id="israel-mot",
            temporal_manifest=temporal_manifest,
            dates=[date(2026, 9, 11), date(2026, 9, 25)],
        )

    def test_temporal_window_mismatch_fails_closed(self) -> None:
        temporal_manifest = {
            "dependencies": {
                "validFrom": "2026-09-12",
                "validThrough": "2026-09-25",
            }
        }
        with self.assertRaisesRegex(ValueError, "temporal validFrom mismatch"):
            incremental._validate_temporal_window(
                provider_id="israel-mot",
                temporal_manifest=temporal_manifest,
                dates=[date(2026, 9, 11), date(2026, 9, 25)],
            )

    def test_temporal_window_missing_fields_fails_closed(self) -> None:
        temporal_manifest = {"dependencies": {"validFrom": "2026-09-11"}}
        with self.assertRaisesRegex(ValueError, "temporal validThrough mismatch"):
            incremental._validate_temporal_window(
                provider_id="israel-mot",
                temporal_manifest=temporal_manifest,
                dates=[date(2026, 9, 11), date(2026, 9, 25)],
            )

    def test_raw_artifact_provenance_mismatch_fails_closed(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            raw = root / "feed.zip"
            raw.write_bytes(b"fixture")
            payload = {"external": {"israel-mot": {"path": str(raw), "sha256": "wrong", "size": 7}}}
            with self.assertRaises(ValueError):
                incremental._raw_entry(payload, "israel-mot")

    def test_raw_snapshot_manifest_pins_input_when_mutable_current_changes(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            pinned = root / "raw" / "israel-mot" / "snapshot.zip"
            pinned.parent.mkdir(parents=True)
            with zipfile.ZipFile(pinned, "w") as archive:
                for name in (
                    "agency.txt",
                    "routes.txt",
                    "stops.txt",
                    "stop_times.txt",
                    "trips.txt",
                ):
                    archive.writestr(name, "id\nvalue\n")
            digest, size = incremental.artifact_provenance(pinned)
            manifest = root / "raw-manifest.json"
            manifest.write_text(
                json.dumps(
                    {
                        "schemaVersion": 1,
                        "providers": [
                            {
                                "providerID": "israel-mot",
                                "pinnedPath": str(pinned),
                                "sha256": digest,
                                "size": size,
                            }
                        ],
                    }
                ),
                encoding="utf-8",
            )
            entries = incremental.load_raw_snapshot_manifest(
                manifest,
                required_provider_ids=("israel-mot",),
            )
            mutable_current = root / "current.zip"
            mutable_current.write_bytes(b"new mutable input")
            path, selected_digest = incremental._raw_entry(
                {
                    "external": {
                        "israel-mot": {
                            "path": str(mutable_current),
                            "sha256": "0" * 64,
                            "size": mutable_current.stat().st_size,
                        }
                    }
                },
                "israel-mot",
                raw_snapshot=entries,
            )
            self.assertEqual(path, pinned.resolve())
            self.assertEqual(selected_digest, digest)

    def test_raw_snapshot_missing_provider_fails_closed(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            manifest = Path(temporary) / "raw-manifest.json"
            manifest.write_text(
                json.dumps({"schemaVersion": 1, "providers": []}),
                encoding="utf-8",
            )
            with self.assertRaisesRegex(ValueError, "missing providers"):
                incremental.load_raw_snapshot_manifest(
                    manifest,
                    required_provider_ids=("israel-mot",),
                )

    def test_raw_snapshot_sha_mismatch_fails_closed(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            pinned = root / "snapshot.zip"
            with zipfile.ZipFile(pinned, "w") as archive:
                for name in (
                    "agency.txt",
                    "routes.txt",
                    "stops.txt",
                    "stop_times.txt",
                    "trips.txt",
                ):
                    archive.writestr(name, "id\nvalue\n")
            _digest, size = incremental.artifact_provenance(pinned)
            manifest = root / "raw-manifest.json"
            manifest.write_text(
                json.dumps(
                    {
                        "schemaVersion": 1,
                        "providers": [
                            {
                                "providerID": "israel-mot",
                                "pinnedPath": str(pinned),
                                "sha256": "0" * 64,
                                "size": size,
                            }
                        ],
                    }
                ),
                encoding="utf-8",
            )
            with self.assertRaisesRegex(ValueError, "pinned raw SHA mismatch"):
                incremental.load_raw_snapshot_manifest(manifest)

    def test_provider_scope_is_fixed_to_phase_six_pilot(self) -> None:
        with self.assertRaises(ValueError):
            incremental.build_incremental_candidate(
                repository_root=REPOSITORY_ROOT,
                release_id="release-a",
                releases_root=Path(tempfile.mkdtemp()),
                stop_data_root=Path(tempfile.mkdtemp()),
                gtfs_artifacts_path=Path(tempfile.mktemp()),
                normalized_cache_root=Path(tempfile.mkdtemp()),
                static_artifact_root=Path(tempfile.mkdtemp()),
                dates=[date(2026, 9, 10), date(2026, 9, 11)],
                provider_ids=("israel-mot",),
            )

    def test_runtime_provider_scope_can_be_narrower_than_cache_scope(self) -> None:
        selected = incremental.resolve_runtime_provider_ids(
            REPOSITORY_ROOT,
            ("germany", "norway", "sweden"),
            runtime_provider_ids="germany",
        )

        self.assertEqual(selected, ("germany",))

    def test_explicitly_empty_runtime_scope_does_not_fall_back_to_cache_scope(self) -> None:
        selected = incremental.resolve_runtime_provider_ids(
            REPOSITORY_ROOT,
            self.INCREMENTAL_PROVIDER_IDS,
            runtime_provider_ids="",
        )

        self.assertEqual(selected, ())

    def test_germany_runtime_shard_is_independent_of_thirteen_cache_providers(self) -> None:
        selected = incremental.resolve_runtime_provider_ids(
            REPOSITORY_ROOT,
            self.INCREMENTAL_PROVIDER_IDS,
            runtime_provider_ids="germany",
        )

        self.assertEqual(selected, ("germany",))

    def test_runtime_provider_scope_rejects_unknown_providers(self) -> None:
        with self.assertRaisesRegex(ValueError, "unknown runtime providers"):
            incremental.resolve_runtime_provider_ids(
                REPOSITORY_ROOT,
                ("germany", "unknown-runtime-provider"),
                runtime_provider_ids="unknown-runtime-provider",
            )

    def test_full_chain_preflight_only_probes_runtime_shard_providers(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            raw_path = root / "provider.zip"
            raw_path.write_bytes(b"fixture")
            visited = []
            sources = {
                provider_id: {"artifactGroup": "sources"}
                for provider_id in ("germany", "norway")
            }
            with (
                unittest.mock.patch.object(
                    incremental,
                    "provider_selection_plan",
                    return_value={"selectedProviders": ["germany", "norway"]},
                ),
                unittest.mock.patch.object(
                    incremental,
                    "validate_incremental_artifact_strategies",
                    return_value={"germany": incremental.STRUCTURAL_SUFFICIENT},
                ) as validate_strategies,
                unittest.mock.patch.object(incremental, "_source_map", return_value=sources),
                unittest.mock.patch.object(
                    incremental,
                    "_raw_entry",
                    side_effect=lambda _artifacts, provider_id, **_kwargs: (
                        visited.append(provider_id) or (raw_path, "a" * 64)
                    ),
                ),
                unittest.mock.patch.object(
                    incremental,
                    "_provider_cities",
                    return_value=[{"id": "wuppertal"}],
                ),
            ):
                report = incremental.full_chain_preflight(
                    repository_root=REPOSITORY_ROOT,
                    stop_data_root=root / "stop-data",
                    normalized_cache_root=root / "normalized",
                    static_artifact_root=root / "static",
                    dates=[date(2026, 10, 11)],
                    provider_ids=("germany", "norway"),
                    runtime_provider_ids=("germany",),
                    raw_snapshot={},
                )

            self.assertEqual(report["status"], "PASS")
            self.assertEqual(report["runtimeProviderIDs"], ["germany"])
            self.assertEqual([item["providerID"] for item in report["providers"]], ["germany"])
            self.assertEqual(visited, ["germany"])
            validate_strategies.assert_called_once_with(
                REPOSITORY_ROOT,
                ("germany",),
            )

    def test_candidate_only_materializes_runtime_provider_shards(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            stop_data = root / "stop-data"
            stop_data.mkdir()
            (stop_data / "manifest.json").write_text(
                json.dumps({"releaseID": "release-a", "cities": []}),
                encoding="utf-8",
            )
            artifacts_path = root / "gtfs-artifacts.json"
            artifacts_path.write_text("{}", encoding="utf-8")
            raw_path = root / "germany.zip"
            raw_path.write_bytes(b"fixture")
            raw_providers = []
            catalog_provider_ids = []
            cache_use = SimpleNamespace(
                status="HIT",
                resolution_status="HIT",
                semantic_key="normalized-key",
                manifest={"normalizedSQLite": {"size": 0}},
            )
            structural = SimpleNamespace(
                status="HIT",
                duration_seconds=0.0,
                bytes_written=0,
                artifact_key="structural-key",
                database_path=root / "structural.sqlite",
                manifest={},
            )
            temporal = SimpleNamespace(
                status="HIT",
                duration_seconds=0.0,
                bytes_written=0,
                artifact_key="temporal-key",
                database_path=root / "temporal.sqlite",
                manifest={
                    "dependencies": {
                        "validFrom": "2026-10-11",
                        "validThrough": "2026-10-11",
                    }
                },
            )
            static_use = SimpleNamespace(structural=structural, temporal=temporal)

            def raw_entry(_artifacts, provider_id, **_kwargs):
                raw_providers.append(provider_id)
                return raw_path, "a" * 64

            def build_catalog(**kwargs):
                catalog_provider_ids.extend(item.provider_id for item in kwargs["provider_builds"])
                raise RuntimeError("intentional stop after provider materialization")

            with (
                unittest.mock.patch.object(
                    incremental,
                    "provider_selection_plan",
                    return_value={
                        "selectedProviders": ["germany", "norway"],
                        "artifactStrategies": {
                            "germany": incremental.NORMALIZED_REQUIRED,
                            "norway": incremental.NORMALIZED_REQUIRED,
                        },
                    },
                ),
                unittest.mock.patch.object(
                    incremental,
                    "validate_incremental_artifact_strategies",
                    return_value={"germany": incremental.NORMALIZED_REQUIRED},
                ),
                unittest.mock.patch.object(
                    incremental,
                    "_source_map",
                    return_value={
                        "germany": {"artifactGroup": "sources"},
                        "norway": {"artifactGroup": "sources"},
                    },
                ),
                unittest.mock.patch.object(incremental, "_raw_entry", side_effect=raw_entry),
                unittest.mock.patch.object(
                    incremental,
                    "_provider_cities",
                    return_value=[{"id": "wuppertal"}],
                ),
                unittest.mock.patch.object(
                    incremental,
                    "load_gtfs_archive",
                    return_value=Mock(),
                ),
                unittest.mock.patch.object(
                    incremental,
                    "load_or_build_normalized",
                    return_value=(Mock(), cache_use),
                ),
                unittest.mock.patch.object(
                    incremental,
                    "load_or_build_static_provider_artifacts",
                    return_value=static_use,
                ),
                unittest.mock.patch.object(incremental, "_close_provider_resources"),
                unittest.mock.patch.object(incremental, "_disk_telemetry"),
                unittest.mock.patch.object(incremental, "_validate_temporal_window"),
                unittest.mock.patch.object(
                    incremental,
                    "_build_common_catalog",
                    side_effect=build_catalog,
                ),
            ):
                with self.assertRaisesRegex(
                    RuntimeError,
                    "intentional stop after provider materialization",
                ):
                    incremental.build_incremental_candidate(
                        repository_root=REPOSITORY_ROOT,
                        release_id="release-a",
                        releases_root=root / "releases" / "incremental",
                        stop_data_root=stop_data,
                        gtfs_artifacts_path=artifacts_path,
                        normalized_cache_root=root / "normalized",
                        static_artifact_root=root / "static",
                        dates=[date(2026, 10, 11)],
                        provider_ids=("germany", "norway"),
                        runtime_provider_ids=("germany",),
                    )

            self.assertEqual(raw_providers, ["germany"])
            self.assertEqual(catalog_provider_ids, ["germany"])
            self.assertEqual(
                list((root / "releases" / "incremental").glob(".release-a.incremental-*")),
                [],
            )

    def test_candidate_release_directory_is_distinct_from_source_generation(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            source_generation = root / "releases" / "release-a"
            candidate_root = root / "releases" / "incremental"
            source_generation.mkdir(parents=True)
            candidate_root.mkdir(parents=True)
            self.assertNotEqual(source_generation, candidate_root / "release-a")
            self.assertFalse((candidate_root / "release-a").exists())

    def test_published_directory_is_used_after_staging_transition(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            staging = root / ".release-a.incremental-test"
            published = root / "candidate" / "release-a"
            staging.mkdir(parents=True)
            published.mkdir(parents=True)
            assembly = SimpleNamespace(release_directory=published)

            resolved = incremental._published_release_directory(
                assembly,
                staging_directory=staging,
            )
            shutil.rmtree(staging)

            self.assertEqual(resolved, published.resolve())
            self.assertTrue(resolved.is_dir())
            self.assertNotIn(".release-a.incremental", str(resolved))

    def test_staging_path_is_rejected_if_atomic_publish_did_not_happen(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            staging = Path(temporary) / ".release-a.incremental-test"
            staging.mkdir()

            with self.assertRaisesRegex(FileNotFoundError, "published incremental candidate"):
                incremental._published_release_directory(
                    SimpleNamespace(release_directory=staging),
                    staging_directory=staging,
                )

    def test_staging_parent_is_created_before_incremental_build(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            releases_root = Path(temporary) / "releases" / "incremental" / "run-1"

            staging = incremental._create_incremental_staging_directory(
                releases_root,
                "release-a",
            )

            self.assertTrue(staging.is_dir())
            self.assertEqual(staging.parent, releases_root.parent)
            self.assertTrue(releases_root.parent.is_dir())

    def test_provider_layers_reuse_immutable_artifacts_and_roll_temporal_only(self) -> None:
        helper = StaticProviderArtifactTests()
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            feed, source, cities, stop_data = helper._prepare_inputs(root)
            first = helper._build_artifacts(
                root,
                feed,
                source,
                cities,
                stop_data,
                [date(2026, 9, 10), date(2026, 9, 11)],
            )
            second = helper._build_artifacts(
                root,
                feed,
                source,
                cities,
                stop_data,
                [date(2026, 9, 10), date(2026, 9, 11)],
            )
            rolling = helper._build_artifacts(
                root,
                feed,
                source,
                cities,
                stop_data,
                [date(2026, 9, 11), date(2026, 9, 12)],
            )
            self.assertEqual(first.structural.status, "MISS")
            self.assertEqual(first.temporal.status, "MISS")
            self.assertEqual(second.structural.status, "HIT")
            self.assertEqual(second.temporal.status, "HIT")
            self.assertEqual(rolling.structural.status, "HIT")
            self.assertEqual(rolling.temporal.status, "MISS")
            self.assertEqual(second.structural.bytes_written, 0)
            self.assertEqual(second.temporal.bytes_written, 0)

    def test_native_germany_probes_normalized_and_shards_without_external_city_cache(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            archive = Mock()
            normalized = SimpleNamespace(status="MISS", resolution_status="MISS",
                                         reason="normalized artifact absent", semantic_key="key",
                                         artifact_directory=root / "normalized")
            def layer(status):
                return SimpleNamespace(status=status, reason="validated", artifact_key="key",
                                       artifact_directory=root / status)
            for status in ("HIT", "MISS"):
                with (
                    self.subTest(structural=status),
                    unittest.mock.patch.object(incremental, "provider_selection_plan", return_value={}),
                    unittest.mock.patch.object(incremental, "validate_incremental_artifact_strategies",
                                               return_value={"germany": incremental.NORMALIZED_REQUIRED}),
                    unittest.mock.patch.object(incremental, "_source_map",
                                               return_value={"germany": {"artifactGroup": "sources"}}),
                    unittest.mock.patch.object(incremental, "_raw_entry", return_value=(root / "gtfs.zip", "a" * 64)),
                    unittest.mock.patch.object(incremental, "_provider_cities", return_value=[{"id": "wuppertal"}]),
                    unittest.mock.patch.object(incremental, "_probe_external_build_cache") as external,
                    unittest.mock.patch.object(incremental, "load_gtfs_archive", return_value=archive),
                    unittest.mock.patch.object(incremental, "probe_existing_for_raw_sha", return_value=normalized) as native,
                    unittest.mock.patch.object(incremental, "probe_static_provider_artifacts",
                        return_value=SimpleNamespace(structural=layer(status), temporal=layer("HIT"))) as shards,
                ):
                    report = incremental.full_chain_preflight(
                        repository_root=REPOSITORY_ROOT, stop_data_root=root,
                        normalized_cache_root=root, static_artifact_root=root,
                        dates=[date(2026, 10, 11)], provider_ids=("germany",), raw_snapshot=None,
                    )
                    self.assertEqual(report["status"], "PASS")
                    expected_planned_builds = 1 + (status == "MISS")
                    self.assertEqual(report["plannedBuildCount"], expected_planned_builds)
                    self.assertIn("normalized", [item["stage"] for item in report["plannedBuilds"]])
                    self.assertEqual(report["providers"][0]["transformed"]["status"], "NOT_APPLICABLE")
                    external.assert_not_called()
                    native.assert_called_once()
                    shards.assert_called_once()

    def test_full_chain_preflight_treats_structural_miss_as_planned_build(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            raw_path = root / "sweden.zip"
            raw_path.write_bytes(b"fixture raw")
            source = {
                "timezone": "Europe/Stockholm",
                "departurePackageDays": 3,
            }
            build_key = SimpleNamespace(
                value="b" * 64,
                builder_fingerprint="builder-fingerprint",
                city_ids=("sweden-city",),
                projection_fingerprint="projection-fingerprint",
            )
            build_lookup = SimpleNamespace(
                status="HIT",
                reason="validated manifest and artifacts",
                directory=None,
            )
            static_probe = SimpleNamespace(
                structural=SimpleNamespace(
                    status="MISS",
                    reason="artifact directory absent",
                    artifact_key="structural-key",
                    artifact_directory=root / "structural",
                ),
                temporal=SimpleNamespace(
                    status="MISS",
                    reason="artifact directory absent",
                    artifact_key="temporal-key",
                    artifact_directory=root / "temporal",
                ),
            )
            archive = Mock()
            context = SimpleNamespace(close=Mock())
            with (
                unittest.mock.patch.object(
                    incremental,
                    "provider_selection_plan",
                    return_value={"selectedProviders": ["sweden"]},
                ),
                unittest.mock.patch.object(
                    incremental,
                    "validate_incremental_artifact_strategies",
                    return_value={"sweden": incremental.STRUCTURAL_SUFFICIENT},
                ),
                unittest.mock.patch.object(
                    incremental,
                    "_source_map",
                    return_value={"sweden": source},
                ),
                unittest.mock.patch.object(
                    incremental,
                    "_raw_entry",
                    return_value=(raw_path, "a" * 64),
                ),
                unittest.mock.patch.object(
                    incremental,
                    "load_external_cities",
                    return_value=[{"id": "sweden-city"}],
                ),
                unittest.mock.patch.object(
                    incremental,
                    "_probe_external_build_cache",
                    return_value=(build_key, build_lookup, ("sweden-city",)),
                ),
                unittest.mock.patch.object(
                    incremental,
                    "load_gtfs_archive",
                    return_value=archive,
                ),
                unittest.mock.patch.object(
                    incremental,
                    "_archive_member_fingerprints",
                    return_value={},
                ),
                unittest.mock.patch.object(
                    incremental,
                    "_stop_data_stop_set_digest",
                    return_value="c" * 64,
                ),
                unittest.mock.patch.object(
                    incremental,
                    "StructuralProviderContext",
                    return_value=context,
                ),
                unittest.mock.patch.object(
                    incremental,
                    "probe_static_provider_artifacts",
                    return_value=static_probe,
                ),
            ):
                report = incremental.full_chain_preflight(
                    repository_root=REPOSITORY_ROOT,
                    stop_data_root=root / "stop-data",
                    normalized_cache_root=root / "provider-artifacts" / "normalized",
                    static_artifact_root=root / "provider-artifacts" / "static",
                    dates=[date(2026, 9, 21)],
                    provider_ids=("sweden",),
                    raw_snapshot={},
                )

            self.assertEqual(report["status"], "PASS")
            self.assertEqual(report["mandatoryMissCount"], 0)
            self.assertEqual(report["plannedBuildCount"], 2)
            self.assertEqual(
                {
                    (item["providerID"], item["stage"])
                    for item in report["plannedBuilds"]
                },
                {("sweden", "structural"), ("sweden", "temporal")},
            )
            archive.close.assert_called_once_with()
            context.close.assert_not_called()

    def test_full_chain_preflight_treats_transformed_miss_as_planned_build(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            raw_path = root / "feed.zip"
            raw_path.write_bytes(b"raw")
            build_key = SimpleNamespace(
                value="build-key", builder_fingerprint="builder", city_ids=("city",),
                projection_fingerprint="projection",
            )
            lookup = SimpleNamespace(status="MISS", reason="cache key not found", directory=None)
            fingerprints = {
                "schemaVersion": incremental.SEMANTIC_FINGERPRINT_SCHEMA_VERSION,
                "status": "verified",
                "rawZipSHA256": "a" * 64,
                "unsupportedDependencies": [],
            }
            source_evidence = {
                "status": "verified",
                "validation": "passed",
                "sha256": "a" * 64,
                "semanticFingerprints": fingerprints,
            }
            with (
                unittest.mock.patch.object(incremental, "provider_selection_plan", return_value={"selectedProviders": ["provider"]}),
                unittest.mock.patch.object(incremental, "validate_incremental_artifact_strategies", return_value={"provider": incremental.STRUCTURAL_SUFFICIENT}),
                unittest.mock.patch.object(incremental, "_source_map", return_value={"provider": {"timezone": "UTC", "departurePackageDays": 1}}),
                unittest.mock.patch.object(incremental, "_raw_entry", return_value=(raw_path, "a" * 64)),
                unittest.mock.patch.object(incremental, "_provider_cities", return_value=[{"id": "city"}]),
                unittest.mock.patch.object(incremental, "_probe_external_build_cache", return_value=(build_key, lookup, ("city",))) as cache_probe,
            ):
                report = incremental.full_chain_preflight(
                    repository_root=REPOSITORY_ROOT, stop_data_root=root / "stops",
                    normalized_cache_root=root / "normalized", static_artifact_root=root / "static",
                    dates=[date(2026, 10, 11)], provider_ids=("provider",), raw_snapshot={},
                    verified_sources={"provider": source_evidence},
                )
            self.assertEqual(report["status"], "PASS")
            self.assertEqual(report["plannedBuildCount"], 1)
            self.assertEqual(report["plannedBuilds"][0]["stage"], "transformed")
            self.assertEqual(
                cache_probe.call_args.kwargs["semantic_fingerprints"],
                fingerprints,
            )

    def test_verified_cache_semantics_rejects_stale_or_unverified_evidence(self):
        raw_sha = "a" * 64
        fingerprints = {
            "schemaVersion": incremental.SEMANTIC_FINGERPRINT_SCHEMA_VERSION,
            "status": "verified",
            "rawZipSHA256": raw_sha,
            "unsupportedDependencies": [],
        }
        base = {
            "status": "verified",
            "validation": "passed",
            "sha256": raw_sha,
            "semanticFingerprints": fingerprints,
        }
        self.assertEqual(incremental._verified_cache_semantics(base, raw_sha), fingerprints)
        self.assertIsNone(incremental._verified_cache_semantics(base, "b" * 64))
        self.assertIsNone(incremental._verified_cache_semantics(
            base | {"status": "preserved-stale"}, raw_sha,
        ))
        self.assertIsNone(incremental._verified_cache_semantics(
            base | {"semanticFingerprints": fingerprints | {"unsupportedDependencies": ["unknown"]}},
            raw_sha,
        ))

    def test_missing_raw_input_remains_a_preflight_blocker(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            with (
                unittest.mock.patch.object(incremental, "provider_selection_plan", return_value={"selectedProviders": ["provider"]}),
                unittest.mock.patch.object(incremental, "validate_incremental_artifact_strategies", return_value={"provider": incremental.STRUCTURAL_SUFFICIENT}),
                unittest.mock.patch.object(incremental, "_source_map", return_value={"provider": {}}),
                unittest.mock.patch.object(incremental, "_raw_entry", side_effect=FileNotFoundError("raw source unavailable")),
            ):
                report = incremental.full_chain_preflight(
                    repository_root=REPOSITORY_ROOT, stop_data_root=root / "stops",
                    normalized_cache_root=root / "normalized", static_artifact_root=root / "static",
                    dates=[date(2026, 10, 11)], provider_ids=("provider",), raw_snapshot={},
                )
            self.assertEqual(report["status"], "NO-GO")
            self.assertEqual(report["mandatoryMisses"][0]["stage"], "preflight")

if __name__ == "__main__":
    unittest.main()
