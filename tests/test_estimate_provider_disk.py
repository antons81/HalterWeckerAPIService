"""Provider allocation forecasts, including reuse and isolated changes.

Created by Anton on 2026-10-11.
"""
import copy
import json
import tempfile
import unittest
import zipfile
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

from scripts.estimate_provider_disk import (
    forecast_full_sqlite_build_cache_misses,
    forecast_provider_allocations,
    MIB,
)


class ProviderDiskForecastTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary.name)
        self.addCleanup(self.temporary.cleanup)
        raw = self.root / "feed.zip"
        with zipfile.ZipFile(raw, "w") as archive:
            archive.writestr("stop_times.txt", b"x" * MIB)
            archive.writestr("calendar.txt", b"x" * 100)
        provider = {"providerID": "a", "raw": {"status": "HIT", "path": str(raw)},
                    **{layer: {"status": "HIT"} for layer in ("normalized", "structural", "temporal")}}
        second = copy.deepcopy(provider)
        second["providerID"] = "b"
        self.plan = {"providers": [provider, second],
                     "dates": {"validFrom": "2026-10-05", "validThrough": "2026-10-25"}}

    def test_no_change_has_no_additional_provider_allocations(self):
        self.assertEqual(forecast_provider_allocations(self.plan, None)["additionalBytes"], 0)

    def test_changed_provider_does_not_charge_other_provider(self):
        self.plan["providers"][0]["structural"]["status"] = "MISS"
        result = forecast_provider_allocations(self.plan, None)
        self.assertGreaterEqual(result["additionalBytes"], 2 * MIB)
        self.assertEqual(result["providers"][1]["additionalBytes"], 0)

    def test_calendar_rollover_does_not_charge_structural_rebuild(self):
        self.plan["providers"][0]["temporal"]["status"] = "MISS"
        result = forecast_provider_allocations(self.plan, None)
        self.assertEqual(result["additionalBytes"], MIB)
        self.assertEqual(result["providers"][0]["layers"]["structural"], 0)

    def test_previous_database_is_lower_bound_not_new_allocation_on_hit(self):
        database = self.root / "provider.sqlite"
        with database.open("wb") as stream:
            stream.truncate(10 * MIB)
        (self.root / "release.json").write_text(json.dumps({"providers": {
            "a": {"structural": {"path": "provider.sqlite"}}, "b": {}}}))
        self.assertEqual(forecast_provider_allocations(self.plan, self.root)["additionalBytes"], 0)
        self.plan["providers"][0]["structural"]["status"] = "MISS"
        self.assertEqual(forecast_provider_allocations(self.plan, self.root)["additionalBytes"], 125 * MIB // 10)

    def test_invalid_cache_or_unavailable_provider_cannot_be_zero_cost_pass(self):
        for layer in ("raw", "normalized", "structural", "temporal"):
            with self.subTest(layer=layer):
                plan = copy.deepcopy(self.plan)
                plan["providers"][0][layer]["status"] = "INVALID"
                with self.assertRaises(ValueError):
                    forecast_provider_allocations(plan, None)

    def test_full_sqlite_forecast_charges_only_transformed_cache_misses(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            repository = root / "repo"
            stop_data = root / "stop-data"
            normalized = root / "provider-artifacts" / "normalized"
            cache_root = root / "cache" / "external-build"
            raw = root / "feed.zip"
            with zipfile.ZipFile(raw, "w") as archive:
                archive.writestr("stops.txt", b"stop")

            cached_generation = cache_root / "cta-chicago" / "old-generation"
            output = cached_generation / "stops" / "city.json"
            output.parent.mkdir(parents=True)
            output.write_bytes(b"s" * (2 * MIB))
            manifest = {
                "providerID": "cta-chicago",
                "complete": True,
                "status": "complete",
                "cachedOutputs": [
                    {"path": "stops/city.json", "size": output.stat().st_size}
                ],
            }
            (cached_generation / "manifest.json").write_text(json.dumps(manifest))

            source = {
                "id": "cta-chicago",
                "artifactGroup": "external",
                "buildTripIndex": False,
            }
            environment = {
                "HALTEWECKER_INCREMENTAL_PROVIDER_IDS": "cta-chicago",
                "HALTEWECKER_EXTERNAL_BUILD_CACHE_PROVIDERS": "cta-chicago",
                "HALTEWECKER_EXTERNAL_BUILD_CACHE": "1",
                "HALTEWECKER_EXTERNAL_TRANSFORMED_BUILD_CACHE": "1",
                "HALTEWECKER_EXTERNAL_BUILD_CACHE_ROOT": str(cache_root),
            }
            lookup = SimpleNamespace(status="MISS", reason="new raw SHA")
            key = SimpleNamespace(value="new-cache-key")
            artifacts = {
                "external": {
                    "cta-chicago": {
                        "path": str(raw),
                        "sha256": "f" * 64,
                    }
                }
            }

            with (
                mock.patch(
                    "scripts.run_incremental_provider_pipeline.provider_selection_plan",
                    return_value={"selectedProviders": ["cta-chicago"]},
                ),
                mock.patch(
                    "scripts.run_incremental_provider_pipeline._source_map",
                    return_value={"cta-chicago": source},
                ),
                mock.patch(
                    "scripts.run_incremental_provider_pipeline._raw_entry",
                    return_value=(raw, "f" * 64),
                ),
                mock.patch(
                    "scripts.run_incremental_provider_pipeline._provider_cities",
                    return_value=[{"id": "city"}],
                ),
                mock.patch(
                    "scripts.run_incremental_provider_pipeline._probe_external_build_cache",
                    return_value=(key, lookup, ("city",)),
                ),
            ):
                result = forecast_full_sqlite_build_cache_misses(
                    repository_root=repository,
                    stop_data_root=stop_data,
                    gtfs_artifacts=artifacts,
                    normalized_cache_root=normalized,
                    runtime_provider_ids="",
                    environ=environment,
                )

            baseline = (
                (output.stat().st_size + 4095) // 4096 * 4096
                + ((cached_generation / "manifest.json").stat().st_size + 4095)
                // 4096
                * 4096
            )
            expected = ((baseline * 5 + 3) // 4 + 4095) // 4096 * 4096
            self.assertEqual(result["mode"], "full-sqlite-build-cache-only")
            self.assertEqual(result["runtimeProviders"], [])
            self.assertEqual(result["additionalBytes"], expected)
            self.assertEqual(result["providers"][0]["status"], "MISS")

    def test_full_sqlite_forecast_skips_only_explicitly_unavailable_optional_sources(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            raw = root / "feed.zip"
            with zipfile.ZipFile(raw, "w") as archive:
                archive.writestr("stops.txt", b"stop")
            providers = ("cta-chicago", "ttc-surface", "ttc-subway")
            sources = {
                "cta-chicago": {"id": "cta-chicago", "classification": "required",
                                "artifactGroup": "external", "buildTripIndex": False},
                "ttc-surface": {"id": "ttc-surface", "classification": "optional",
                                "artifactGroup": "external", "buildTripIndex": True},
                "ttc-subway": {"id": "ttc-subway", "classification": "optional",
                               "artifactGroup": "external", "buildTripIndex": True},
            }
            artifacts = {"external": {
                "cta-chicago": {"path": str(raw), "sha256": "f" * 64},
                "ttc-surface": {"status": "skipped-unavailable", "classification": "optional",
                                "reason": "incomplete static window"},
                "ttc-subway": {"status": "skipped-unavailable", "classification": "optional",
                               "reason": "incomplete static window"},
            }}
            environment = {
                "HALTEWECKER_INCREMENTAL_PROVIDER_IDS": ",".join(providers),
                "HALTEWECKER_EXTERNAL_BUILD_CACHE_PROVIDERS": ",".join(providers),
                "HALTEWECKER_EXTERNAL_BUILD_CACHE": "1",
                "HALTEWECKER_EXTERNAL_TRANSFORMED_BUILD_CACHE": "1",
                "HALTEWECKER_EXTERNAL_BUILD_CACHE_ROOT": str(root / "cache"),
            }
            with (
                mock.patch("scripts.run_incremental_provider_pipeline.provider_selection_plan",
                           return_value={"selectedProviders": list(providers)}),
                mock.patch("scripts.run_incremental_provider_pipeline._source_map",
                           return_value=sources),
                mock.patch("scripts.run_incremental_provider_pipeline._raw_entry",
                           return_value=(raw, "f" * 64)) as raw_entry,
                mock.patch("scripts.run_incremental_provider_pipeline._provider_cities",
                           return_value=[{"id": "city"}]),
                mock.patch("scripts.run_incremental_provider_pipeline._probe_external_build_cache",
                           return_value=(SimpleNamespace(value="hit"),
                                         SimpleNamespace(status="HIT", reason="reused"), ("city",))),
            ):
                result = forecast_full_sqlite_build_cache_misses(
                    repository_root=root / "repo", stop_data_root=root / "stop-data",
                    gtfs_artifacts=artifacts, normalized_cache_root=root / "provider-artifacts" / "normalized",
                    runtime_provider_ids="", environ=environment,
                )

            self.assertEqual(result["additionalBytes"], 0)
            self.assertEqual([item["providerID"] for item in result["providers"]], list(providers))
            self.assertEqual(result["providers"][1]["status"], "SKIPPED_UNAVAILABLE")
            self.assertEqual(result["providers"][2]["status"], "SKIPPED_UNAVAILABLE")
            raw_entry.assert_called_once()

            artifacts["external"]["ttc-subway"] = {
                "status": "skipped-unavailable", "classification": "required",
                "reason": "invalid optional evidence",
            }
            with mock.patch("scripts.run_incremental_provider_pipeline.provider_selection_plan",
                            return_value={"selectedProviders": list(providers)}), \
                 mock.patch("scripts.run_incremental_provider_pipeline._source_map", return_value=sources):
                with self.assertRaisesRegex(ValueError, "Invalid unavailable-source evidence: ttc-subway"):
                    forecast_full_sqlite_build_cache_misses(
                        repository_root=root / "repo", stop_data_root=root / "stop-data",
                        gtfs_artifacts=artifacts, normalized_cache_root=root / "provider-artifacts" / "normalized",
                        runtime_provider_ids="", environ=environment,
                    )

    def test_full_sqlite_forecast_uses_only_bound_semantics_and_separate_cache_allowlist(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            raw = root / "feed.zip"
            with zipfile.ZipFile(raw, "w") as archive:
                archive.writestr("stops.txt", b"stop")
            selected = "cta-chicago"
            cache_ids = ("cta-chicago", "finland-hsl")
            selected_sha = "f" * 64
            extra_sha = "a" * 64
            fingerprints = {
                "schemaVersion": 1,
                "status": "verified",
                "rawZipSHA256": selected_sha,
                "unsupportedDependencies": [],
                "structureFingerprint": "1" * 64,
            }
            artifacts = {
                "external": {
                    selected: {
                        "path": str(raw),
                        "sha256": selected_sha,
                        "semanticEvidenceStatus": "state-hit",
                        "semanticFingerprints": fingerprints,
                    },
                    "finland-hsl": {
                        "path": str(raw),
                        "sha256": extra_sha,
                        "semanticEvidenceStatus": "computed-and-stored",
                        "semanticFingerprints": fingerprints | {"rawZipSHA256": selected_sha},
                    },
                }
            }
            environment = {
                "HALTEWECKER_INCREMENTAL_PROVIDER_IDS": selected,
                "HALTEWECKER_EXTERNAL_BUILD_CACHE_PROVIDERS": ",".join(cache_ids),
                "HALTEWECKER_EXTERNAL_BUILD_CACHE": "1",
                "HALTEWECKER_EXTERNAL_TRANSFORMED_BUILD_CACHE": "1",
                "HALTEWECKER_EXTERNAL_BUILD_CACHE_ROOT": str(root / "cache"),
            }
            sources = {
                provider_id: {"id": provider_id, "artifactGroup": "external", "buildTripIndex": False}
                for provider_id in cache_ids
            }
            probes = []

            def probe(**kwargs):
                probes.append(kwargs)
                return (
                    SimpleNamespace(value=f"key-{kwargs['provider_id']}"),
                    SimpleNamespace(status="HIT", reason="validated cache"),
                    ("city",),
                )

            with (
                mock.patch(
                    "scripts.run_incremental_provider_pipeline.provider_selection_plan",
                    return_value={"selectedProviders": [selected]},
                ),
                mock.patch(
                    "scripts.run_incremental_provider_pipeline._source_map",
                    return_value=sources,
                ),
                mock.patch(
                    "scripts.run_incremental_provider_pipeline._raw_entry",
                    side_effect=[(raw, selected_sha), (raw, extra_sha)],
                ),
                mock.patch(
                    "scripts.run_incremental_provider_pipeline._provider_cities",
                    return_value=[{"id": "city"}],
                ),
                mock.patch(
                    "scripts.run_incremental_provider_pipeline._probe_external_build_cache",
                    side_effect=probe,
                ),
            ):
                result = forecast_full_sqlite_build_cache_misses(
                    repository_root=root / "repo",
                    stop_data_root=root / "stop-data",
                    gtfs_artifacts=artifacts,
                    normalized_cache_root=root / "provider-artifacts" / "normalized",
                    runtime_provider_ids="",
                    environ=environment,
                )

            self.assertEqual(result["incrementalProviders"], [selected])
            self.assertEqual(result["cacheProviders"], list(cache_ids))
            self.assertEqual([item["provider_id"] for item in probes], list(cache_ids))
            self.assertEqual(probes[0]["semantic_fingerprints"], fingerprints)
            self.assertIsNone(probes[1]["semantic_fingerprints"])

    def test_full_sqlite_forecast_does_not_charge_a_valid_cache_hit(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            raw = root / "feed.zip"
            with zipfile.ZipFile(raw, "w") as archive:
                archive.writestr("stops.txt", b"stop")
            source = {
                "id": "cta-chicago",
                "artifactGroup": "external",
                "buildTripIndex": False,
            }
            environment = {
                "HALTEWECKER_INCREMENTAL_PROVIDER_IDS": "cta-chicago",
                "HALTEWECKER_EXTERNAL_BUILD_CACHE_PROVIDERS": "cta-chicago",
                "HALTEWECKER_EXTERNAL_BUILD_CACHE": "1",
                "HALTEWECKER_EXTERNAL_TRANSFORMED_BUILD_CACHE": "1",
                "HALTEWECKER_EXTERNAL_BUILD_CACHE_ROOT": str(root / "cache"),
            }
            artifacts = {"external": {"cta-chicago": {"path": str(raw)}}}

            with (
                mock.patch(
                    "scripts.run_incremental_provider_pipeline.provider_selection_plan",
                    return_value={"selectedProviders": ["cta-chicago"]},
                ),
                mock.patch(
                    "scripts.run_incremental_provider_pipeline._source_map",
                    return_value={"cta-chicago": source},
                ),
                mock.patch(
                    "scripts.run_incremental_provider_pipeline._raw_entry",
                    return_value=(raw, "f" * 64),
                ),
                mock.patch(
                    "scripts.run_incremental_provider_pipeline._provider_cities",
                    return_value=[{"id": "city"}],
                ),
                mock.patch(
                    "scripts.run_incremental_provider_pipeline._probe_external_build_cache",
                    return_value=(
                        SimpleNamespace(value="hit-key"),
                        SimpleNamespace(status="HIT", reason="validated cache"),
                        ("city",),
                    ),
                ),
            ):
                result = forecast_full_sqlite_build_cache_misses(
                    repository_root=root / "repo",
                    stop_data_root=root / "stop-data",
                    gtfs_artifacts=artifacts,
                    normalized_cache_root=root / "provider-artifacts" / "normalized",
                    runtime_provider_ids="",
                    environ=environment,
                )

            self.assertEqual(result["additionalBytes"], 0)
            self.assertEqual(result["providers"][0]["status"], "HIT")
