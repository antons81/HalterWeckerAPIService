import json
import hashlib
import shutil
import sys
import tempfile
import unittest
import zipfile
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

import normalized_provider_artifact as artifact  # noqa: E402
from external_staging import NormalizedProviderContext  # noqa: E402
from build_stop_packages import load_gtfs_archive  # noqa: E402
from external_gtfs import process_external_gtfs_sources  # noqa: E402
from gtfs_source_cache import GTFSArtifactCache  # noqa: E402


REPOSITORY_ROOT = Path(__file__).resolve().parents[1]


def _write_feed(
    path: Path,
    *,
    order: tuple[str, ...],
    compression: int,
    calendar_marker: str = "",
    calendar_dates_value: str = "20260101",
    stop_times_value: str | None = None,
) -> None:
    files = {
        "agency.txt": "agency_id,agency_name\nA1,Agency\n",
        "stops.txt": (
            "stop_id,stop_code,stop_name,stop_lat,stop_lon,parent_station,location_type\n"
            "S1,CODE1,Station,0,0,,1\n"
            "S2,CODE2,Platform,0,0,S1,0\n"
        ),
        "routes.txt": "route_id,route_short_name,route_long_name,route_type,agency_id\nR1,1,Route,3,A1\n",
        "trips.txt": "route_id,service_id,trip_id,trip_headsign,direction_id\nR1,S1,T1,Terminal,0\n",
        "stop_times.txt": stop_times_value or (
            "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"
            "T1,08:00:00,08:00:00,S1,1\n"
            "T1,08:00:01,08:00:01,S1,1\n"
            "T1,08:10:00,08:10:00,S2,2\n"
        ),
        "calendar.txt": (
            "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n"
            f"S1,1,1,1,1,1,1,1,20200101,20301231{calendar_marker}\n"
        ),
        "calendar_dates.txt": f"service_id,date,exception_type\nS1,{calendar_dates_value},1\n",
        "transfers.txt": "from_stop_id,to_stop_id,transfer_type\nS1,S2,2\n",
        "pathways.txt": "pathway_id,from_stop_id,to_stop_id\nP1,S1,S2\n",
    }
    with zipfile.ZipFile(path, "w", compression=compression) as archive:
        for index, filename in enumerate(order):
            info = zipfile.ZipInfo(filename)
            info.date_time = (2020, 1, 1, 0, index, 0)
            info.compress_type = compression
            archive.writestr(info, files[filename])


def _write_timepoint_feed(
    path: Path,
    *,
    timepoint_stop_id: str = "S1",
    timepoint_departure: str = "08:00:00",
    extra_timepoint_column: bool = False,
) -> None:
    base = path.with_name(path.stem + ".base.zip")
    _write_feed(
        base,
        order=(
            "agency.txt", "stops.txt", "routes.txt", "trips.txt", "stop_times.txt",
            "calendar.txt", "calendar_dates.txt", "transfers.txt", "pathways.txt",
        ),
        compression=zipfile.ZIP_DEFLATED,
    )
    with zipfile.ZipFile(base) as source, zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as target:
        for info in source.infolist():
            target.writestr(info, source.read(info.filename))
        if extra_timepoint_column:
            target.writestr(
                "timepoints.txt",
                "stop_id,stop_code,stop_name,stop_desc,stop_lat,stop_lon,zone_id,stop_url,wmata_new_field\n"
                f"{timepoint_stop_id},S1,Station,,0,0,,https://example.test/stop,unknown\n",
            )
        else:
            target.writestr(
                "timepoints.txt",
                "stop_id,stop_code,stop_name,stop_desc,stop_lat,stop_lon,zone_id,stop_url\n"
                f"{timepoint_stop_id},S1,Station,,0,0,,https://example.test/stop\n",
            )
        target.writestr(
            "timepoint_times.txt",
            "trip_id,arrival_time,departure_time,stop_id,stop_sequence,stop_headsign,pickup_type,"
            "drop_off_type,shape_dist_traveled,timepoint\n"
            f"T1,{timepoint_departure},{timepoint_departure},{timepoint_stop_id},1,,,,,1\n",
        )


def _fingerprint_archive(path: Path) -> dict:
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    with zipfile.ZipFile(path) as archive:
        return artifact.fingerprint_gtfs_archive(archive, raw_zip_sha256=digest)


class NormalizedProviderArtifactTests(unittest.TestCase):
    def test_wmata_timepoint_extensions_are_reviewed_provider_dependencies(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            base = root / "base.zip"
            changed_timepoints = root / "changed-timepoints.zip"
            changed_times = root / "changed-times.zip"
            _write_timepoint_feed(base)
            _write_timepoint_feed(changed_timepoints, timepoint_stop_id="S2")
            _write_timepoint_feed(changed_times, timepoint_departure="08:01:00")

            baseline = _fingerprint_archive(base)
            self.assertEqual(baseline["status"], "verified")
            records = {record["name"]: record for record in baseline["files"]}
            for name in ("timepoints.txt", "timepoint_times.txt"):
                with self.subTest(table=name):
                    self.assertEqual(records[name]["kind"], "gtfs-table")
                    self.assertIn("providerSpecific", records[name]["domainFingerprints"])
                    self.assertNotIn("unsupportedReason", records[name])

            for candidate_path, changed_table in (
                (changed_timepoints, "timepoints.txt"),
                (changed_times, "timepoint_times.txt"),
            ):
                with self.subTest(table=changed_table):
                    candidate = _fingerprint_archive(candidate_path)
                    result = artifact.classify_semantic_change(
                        baseline, candidate, dependencies_unchanged=True,
                    )
                    self.assertEqual(result["classification"], "UNVERIFIED")
                    self.assertIn("providerSpecific", result["changedGroups"])

    def test_wmata_timepoint_extension_schema_changes_fail_closed(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            feed = root / "feed.zip"
            _write_timepoint_feed(feed, extra_timepoint_column=True)
            semantic = _fingerprint_archive(feed)
            self.assertEqual(semantic["status"], "unverified")
            self.assertIn(
                {"name": "timepoints.txt", "reason": "unreviewed-columns"},
                semantic["unsupportedDependencies"],
            )

    def test_deleted_artifact_rebuilds_and_then_hits(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            feed = root / "feed.zip"
            _write_feed(feed, order=("stops.txt", "routes.txt", "trips.txt", "stop_times.txt", "calendar.txt"), compression=zipfile.ZIP_STORED)
            context, first = self._build(root, feed, "a" * 64)
            context.close()
            shutil.rmtree(first.artifact_directory)
            context, rebuilt = self._build(root, feed, "a" * 64)
            context.close()
            self.assertEqual(rebuilt.status, "MISS")
            self.assertEqual(first.semantic_key, rebuilt.semantic_key)
            context, warm = self._build(root, feed, "a" * 64)
            context.close()
            self.assertEqual(warm.status, "HIT")
            (warm.artifact_directory / "manifest.json").unlink()
            with self.assertRaises(artifact.NormalizedArtifactError):
                self._build(root, feed, "a" * 64)

    def _build(self, root: Path, feed: Path, raw_sha: str):
        archive = zipfile.ZipFile(feed)
        context, usage = artifact.load_or_build(
            archive=archive,
            repository_root=REPOSITORY_ROOT,
            provider_id="ttc-surface",
            raw_artifact_sha256=raw_sha,
            gtfs_cache_root=root / "gtfs-cache",
            environ={artifact.FEATURE_GATE: "1"},
        )
        archive.close()
        return context, usage

    def test_zip_metadata_and_order_changes_use_raw_sha_miss(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            first = root / "first.zip"
            second = root / "second.zip"
            order = (
                "agency.txt",
                "stops.txt",
                "routes.txt",
                "trips.txt",
                "stop_times.txt",
                "calendar.txt",
                "calendar_dates.txt",
                "transfers.txt",
                "pathways.txt",
            )
            _write_feed(first, order=order, compression=zipfile.ZIP_STORED)
            _write_feed(second, order=tuple(reversed(order)), compression=zipfile.ZIP_DEFLATED)

            context, first_usage = self._build(root, first, "a" * 64)
            context.close()
            context, second_usage = self._build(root, second, "b" * 64)
            context.close()

            self.assertEqual(first_usage.status, "MISS")
            self.assertEqual(second_usage.status, "MISS")
            self.assertNotEqual(first_usage.semantic_key, second_usage.semantic_key)
            self.assertEqual(second_usage.manifest["rawArtifactSHA256"], "b" * 64)

    def test_calendar_dates_and_stop_times_change_semantic_key(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            first = root / "first.zip"
            second = root / "second.zip"
            _write_feed(
                first,
                order=("stops.txt", "routes.txt", "trips.txt", "stop_times.txt", "calendar.txt", "calendar_dates.txt"),
                compression=zipfile.ZIP_STORED,
            )
            _write_feed(
                second,
                order=("stops.txt", "routes.txt", "trips.txt", "stop_times.txt", "calendar.txt", "calendar_dates.txt"),
                compression=zipfile.ZIP_STORED,
                calendar_dates_value="20260102",
            )
            context, first_usage = self._build(root, first, "1" * 64)
            context.close()
            context, second_usage = self._build(root, second, "2" * 64)
            context.close()
            self.assertNotEqual(first_usage.semantic_key, second_usage.semantic_key)

            third = root / "third.zip"
            _write_feed(
                third,
                order=("stops.txt", "routes.txt", "trips.txt", "stop_times.txt", "calendar.txt", "calendar_dates.txt"),
                compression=zipfile.ZIP_STORED,
                stop_times_value=(
                    "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"
                    "T1,08:00:00,08:00:00,S1,1\n"
                    "T1,08:00:02,08:00:02,S1,1\n"
                    "T1,08:10:00,08:10:00,S2,2\n"
                ),
            )
            context, third_usage = self._build(root, third, "3" * 64)
            context.close()
            self.assertNotEqual(first_usage.semantic_key, third_usage.semantic_key)

    def test_duplicate_stop_times_are_preserved(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            feed = root / "duplicates.zip"
            _write_feed(
                feed,
                order=("stops.txt", "routes.txt", "trips.txt", "stop_times.txt", "calendar.txt"),
                compression=zipfile.ZIP_STORED,
            )
            context, usage = self._build(root, feed, "4" * 64)
            try:
                count = context.connection.execute("SELECT count(*) FROM stop_times").fetchone()[0]
                self.assertEqual(count, 3)
            finally:
                context.close()

    def test_invalid_manifest_and_database_fail_closed(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            feed = root / "feed.zip"
            _write_feed(
                feed,
                order=("stops.txt", "routes.txt", "trips.txt", "stop_times.txt", "calendar.txt"),
                compression=zipfile.ZIP_STORED,
            )
            context, usage = self._build(root, feed, "5" * 64)
            context.close()
            manifest_path = usage.artifact_directory / "manifest.json"
            manifest_path.chmod(0o600)
            manifest_path.write_text("{}", encoding="utf-8")
            with self.assertRaises(artifact.NormalizedArtifactError):
                self._build(root, feed, "5" * 64)

            manifest_path.chmod(0o600)
            manifest_path.write_text(json.dumps(usage.manifest), encoding="utf-8")
            database_path = usage.artifact_directory / "normalized.sqlite"
            database_path.chmod(0o600)
            database_path.write_bytes(b"corrupt")
            with self.assertRaises(artifact.NormalizedArtifactError):
                self._build(root, feed, "5" * 64)

    def test_builder_and_schema_changes_invalidate_key(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            feed = root / "feed.zip"
            _write_feed(
                feed,
                order=("stops.txt", "routes.txt", "trips.txt", "stop_times.txt", "calendar.txt"),
                compression=zipfile.ZIP_STORED,
            )
            archive = zipfile.ZipFile(feed)
            semantic = artifact._semantic_manifest(archive)
            archive.close()
            builder = artifact.builder_fingerprint(REPOSITORY_ROOT)
            first = artifact._semantic_key(
                provider_id="ttc-surface",
                builder=builder,
                semantic=semantic,
            )
            with mock.patch.object(artifact, "ARTIFACT_SCHEMA_VERSION", 3):
                second = artifact._semantic_key(
                    provider_id="ttc-surface",
                    builder=builder,
                    semantic=semantic,
                )
            self.assertNotEqual(first, second)

    def test_preflight_and_runtime_share_exact_normalized_resolver(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            feed = root / "feed.zip"
            _write_feed(
                feed,
                order=(
                    "agency.txt",
                    "stops.txt",
                    "routes.txt",
                    "trips.txt",
                    "stop_times.txt",
                    "calendar.txt",
                    "calendar_dates.txt",
                ),
                compression=zipfile.ZIP_STORED,
            )
            context, built = self._build(root, feed, "6" * 64)
            context.close()

            probe = artifact.resolve_normalized_artifact(
                repository_root=REPOSITORY_ROOT,
                provider_id="ttc-surface",
                raw_artifact_sha256="6" * 64,
                gtfs_cache_root=root / "gtfs-cache",
                environ={artifact.FEATURE_GATE: "1"},
            )
            self.assertEqual(probe.resolution_status, "HIT_EXACT")
            self.assertEqual(probe.semantic_key, built.semantic_key)

            with mock.patch.object(
                NormalizedProviderContext,
                "from_archive",
                side_effect=AssertionError("runtime attempted rebuild"),
            ):
                archive = zipfile.ZipFile(feed)
                try:
                    context, runtime = artifact.load_or_build(
                        archive=archive,
                        repository_root=REPOSITORY_ROOT,
                        provider_id="ttc-surface",
                        raw_artifact_sha256="6" * 64,
                        gtfs_cache_root=root / "gtfs-cache",
                        environ={artifact.FEATURE_GATE: "1"},
                    )
                finally:
                    archive.close()
            context.close()
            self.assertEqual(runtime.resolution_status, "HIT_EXACT")
            self.assertEqual(runtime.status, "HIT")

    def test_raw_sha_cache_ignores_cache_provenance_only_changes(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            feed = root / "feed.zip"
            _write_feed(
                feed,
                order=(
                    "agency.txt",
                    "stops.txt",
                    "routes.txt",
                    "trips.txt",
                    "stop_times.txt",
                    "calendar.txt",
                    "calendar_dates.txt",
                ),
                compression=zipfile.ZIP_STORED,
            )
            context, built = self._build(root, feed, "7" * 64)
            context.close()
            manifest_path = built.artifact_directory / "manifest.json"
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
            current_builder = artifact.builder_fingerprint(REPOSITORY_ROOT)
            manifest["builderFingerprint"] = "legacy-normalized-builder"
            manifest["compatibleBuilderFingerprints"] = [current_builder]
            manifest_path.chmod(0o600)
            manifest_path.write_text(json.dumps(manifest), encoding="utf-8")

            resolved = artifact.resolve_normalized_artifact(
                repository_root=REPOSITORY_ROOT,
                provider_id="ttc-surface",
                raw_artifact_sha256="7" * 64,
                gtfs_cache_root=root / "gtfs-cache",
                environ={artifact.FEATURE_GATE: "1"},
            )
            self.assertEqual(resolved.resolution_status, "HIT_EXACT")


            with mock.patch.object(
                NormalizedProviderContext,
                "from_archive",
                side_effect=AssertionError("runtime attempted rebuild"),
            ):
                archive = zipfile.ZipFile(feed)
                try:
                    context, runtime = artifact.load_or_build(
                        archive=archive,
                        repository_root=REPOSITORY_ROOT,
                        provider_id="ttc-surface",
                        raw_artifact_sha256="7" * 64,
                        gtfs_cache_root=root / "gtfs-cache",
                        environ={artifact.FEATURE_GATE: "1"},
                    )
                finally:
                    archive.close()
            context.close()
            self.assertEqual(runtime.resolution_status, "HIT_EXACT")
            self.assertEqual(runtime.status, "HIT")

    def test_incompatible_normalized_artifact_is_a_resolver_miss(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            feed = root / "feed.zip"
            _write_feed(
                feed,
                order=(
                    "agency.txt",
                    "stops.txt",
                    "routes.txt",
                    "trips.txt",
                    "stop_times.txt",
                    "calendar.txt",
                    "calendar_dates.txt",
                ),
                compression=zipfile.ZIP_STORED,
            )
            context, built = self._build(root, feed, "8" * 64)
            context.close()
            manifest_path = built.artifact_directory / "manifest.json"
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
            manifest["normalizationFingerprint"] = "incompatible-normalization"
            manifest_path.chmod(0o600)
            manifest_path.write_text(json.dumps(manifest), encoding="utf-8")

            resolved = artifact.resolve_normalized_artifact(
                repository_root=REPOSITORY_ROOT,
                provider_id="ttc-surface",
                raw_artifact_sha256="8" * 64,
                gtfs_cache_root=root / "gtfs-cache",
                environ={artifact.FEATURE_GATE: "1"},
            )
            self.assertEqual(resolved.resolution_status, "MISS")
            self.assertIn("incompatible", resolved.reason)

    def test_missing_normalized_artifact_is_a_non_mutating_resolver_miss(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            resolved = artifact.resolve_normalized_artifact(
                repository_root=REPOSITORY_ROOT,
                provider_id="ttc-surface",
                raw_artifact_sha256="9" * 64,
                gtfs_cache_root=root / "gtfs-cache",
                environ={artifact.FEATURE_GATE: "1"},
            )
            self.assertEqual(resolved.resolution_status, "MISS")
            self.assertFalse((root / "gtfs-cache").exists())

    def test_raw_sha_miss_does_not_scan_archive_for_semantic_fingerprints(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            feed = root / "feed.zip"
            _write_feed(
                feed,
                order=("agency.txt", "stops.txt", "routes.txt", "trips.txt", "stop_times.txt", "calendar.txt"),
                compression=zipfile.ZIP_STORED,
            )
            with mock.patch.object(
                artifact, "_semantic_manifest",
                side_effect=AssertionError("semantic archive scan must not run"),
            ):
                context, usage = self._build(root, feed, "a" * 64)
            context.close()
            self.assertEqual(usage.status, "MISS")
            self.assertEqual(usage.manifest["cacheKeyKind"], artifact.RAW_SHA_CACHE_KIND)

    def test_warm_raw_sha_hit_skips_sqlite_rehash(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            feed = root / "feed.zip"
            _write_feed(
                feed,
                order=("agency.txt", "stops.txt", "routes.txt", "trips.txt", "stop_times.txt", "calendar.txt"),
                compression=zipfile.ZIP_STORED,
            )
            context, first = self._build(root, feed, "b" * 64)
            context.close()
            self.assertIn("fileIdentity", first.manifest["normalizedSQLite"])
            with mock.patch.object(
                artifact, "_artifact_provenance",
                side_effect=AssertionError("warm cache hit must not hash normalized SQLite"),
            ):
                context, warm = self._build(root, feed, "b" * 64)
            context.close()
            self.assertEqual(warm.status, "HIT")

    def test_external_old_and_persistent_normalized_paths_are_equivalent(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            feed = root / "external.zip"
            _write_feed(
                feed,
                order=(
                    "agency.txt",
                    "stops.txt",
                    "routes.txt",
                    "trips.txt",
                    "stop_times.txt",
                    "calendar.txt",
                    "calendar_dates.txt",
                ),
                compression=zipfile.ZIP_STORED,
            )
            cities_path = root / "germany-cities.json"
            cities_path.write_text(
                json.dumps(
                    [
                        {
                            "id": "fixture-germany",
                            "name": "Fixture Germany",
                            "aliases": [],
                            "latitude": 0.0,
                            "longitude": 0.0,
                            "radiusMeters": 100_000,
                            "timezone": "UTC",
                            "packageMode": "external",
                            "externalGTFSProvider": "germany",
                            "externalGTFSProviders": ["germany"],
                        }
                    ]
                ),
                encoding="utf-8",
            )
            source = next(
                item
                for item in json.loads(
                    (REPOSITORY_ROOT / "config" / "incremental-provider-sources.json").read_text(
                        encoding="utf-8"
                    )
                )
                if item["id"] == "germany"
            )
            source["url"] = str(feed)
            source["cities"] = str(cities_path)
            sources_path = root / "sources.json"
            sources_path.write_text(json.dumps([source]), encoding="utf-8")

            def build(output_name: str, persistent: bool) -> tuple[object, str]:
                output = root / output_name
                environment = {
                    "HALTEWECKER_EXTERNAL_BUILD_CACHE": "0",
                    "HALTEWECKER_EXTERNAL_TRANSFORMED_BUILD_CACHE": "0",
                    artifact.FEATURE_GATE: "1" if persistent else "0",
                }
                from contextlib import redirect_stdout
                from io import StringIO

                stream = StringIO()
                with redirect_stdout(stream):
                    result = process_external_gtfs_sources(
                        repository_root=REPOSITORY_ROOT,
                        sources_path=sources_path,
                        url_by_provider={},
                        output=output,
                        load_gtfs_archive=load_gtfs_archive,
                        environ=environment,
                        gtfs_cache=GTFSArtifactCache(
                            root / ("gtfs-cache-persistent" if persistent else "gtfs-cache-legacy")
                        ),
                    )
                return result, stream.getvalue()

            legacy_result, legacy_log = build("legacy", False)
            persistent_result, persistent_log = build("persistent", True)

            self.assertEqual(legacy_result, persistent_result)
            self.assertIn("stage=normalized-provider-artifact status=MISS", persistent_log)
            self.assertNotIn("stage=normalized-provider-artifact", legacy_log)

            persistent_result, warm_log = build("persistent-warm", True)
            self.assertEqual(legacy_result, persistent_result)
            self.assertIn("stage=normalized-provider-artifact status=HIT", warm_log)
            self.assertIn("exact raw SHA and normalization fingerprint matched", warm_log)


class UniversalSemanticFingerprintTests(unittest.TestCase):
    def setUp(self):
        self.files = {
            "agency.txt": "agency_id,agency_name,agency_timezone\nA1,Agency,Europe/Berlin\n",
            "stops.txt": "stop_id,stop_name,stop_lat,stop_lon\nS1,Station,52.5,13.4\n",
            "routes.txt": "route_id,agency_id,route_type,route_short_name\nR1,A1,3,1\n",
            "trips.txt": "route_id,service_id,trip_id,shape_id\nR1,WK,T1,SH1\n",
            "stop_times.txt": "trip_id,arrival_time,departure_time,stop_id,stop_sequence\nT1,08:00:00,08:00:00,S1,1\n",
            "calendar.txt": "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\nWK,1,1,1,1,1,0,0,20261201,20261231\n",
            "calendar_dates.txt": "service_id,date,exception_type\nWK,20261225,2\n",
            "shapes.txt": "shape_id,shape_pt_lat,shape_pt_lon,shape_pt_sequence\nSH1,52.5,13.4,1\n",
            "frequencies.txt": "trip_id,start_time,end_time,headway_secs,exact_times\nT1,08:00:00,10:00:00,600,0\n",
            "transfers.txt": "from_stop_id,to_stop_id,transfer_type\nS1,S1,2\n",
            "pathways.txt": "pathway_id,from_stop_id,to_stop_id,pathway_mode\nP1,S1,S1,1\n",
            "feed_info.txt": "feed_publisher_name,feed_publisher_url,feed_lang,feed_version\nAgency,https://example.test,en,1\n",
        }

    def _write(self, path, *, overrides=None, order=None, compression=zipfile.ZIP_STORED, stamp=(2020, 1, 1, 0, 0, 0)):
        files = self.files | (overrides or {})
        names = order or tuple(files)
        with zipfile.ZipFile(path, "w", compression=compression) as archive:
            for name in names:
                info = zipfile.ZipInfo(name, date_time=stamp)
                info.compress_type = compression
                archive.writestr(info, files[name])

    def _fingerprint(self, path):
        checksum = hashlib.sha256(path.read_bytes()).hexdigest()
        with zipfile.ZipFile(path) as archive:
            return artifact.fingerprint_gtfs_archive(archive, raw_zip_sha256=checksum)

    def _classify(self, previous, current):
        return artifact.classify_semantic_change(
            previous, current, dependencies_unchanged=True,
        )["classification"]

    def test_zip_order_compression_and_timestamps_are_provenance_only(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            first, second = root / "first.zip", root / "second.zip"
            order = tuple(self.files)
            self._write(first, order=order)
            self._write(second, order=tuple(reversed(order)), compression=zipfile.ZIP_DEFLATED,
                         stamp=(2026, 12, 1, 1, 2, 0))
            before, after = self._fingerprint(first), self._fingerprint(second)
            self.assertNotEqual(before["rawZipSHA256"], after["rawZipSHA256"])
            self.assertEqual(before["contentFingerprint"], after["contentFingerprint"])
            self.assertEqual(self._classify(before, after), "ZIP_REPACK_ONLY")

    def test_csv_row_order_is_ignored_but_duplicate_rows_are_preserved(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            first, reordered, duplicate = (root / name for name in ("first.zip", "reordered.zip", "duplicate.zip"))
            times = (
                "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"
                "T1,08:00:00,08:00:00,S1,1\nT1,08:10:00,08:10:00,S2,2\n"
            )
            header, rows = times.split("\n", 1)
            first_row, second_row = rows.splitlines()
            self._write(first, overrides={"stop_times.txt": times})
            self._write(reordered, overrides={"stop_times.txt": header + "\n" + second_row + "\n" + first_row + "\n"})
            before, same = self._fingerprint(first), self._fingerprint(reordered)
            self.assertEqual(before["scheduleFingerprint"], same["scheduleFingerprint"])
            self.assertEqual(self._classify(before, same), "SEMANTICALLY_UNCHANGED")
            duplicate_row = first_row + "\n" + second_row + "\n" + first_row + "\n"
            self._write(duplicate, overrides={"stop_times.txt": header + "\n" + duplicate_row})
            changed = self._fingerprint(duplicate)
            self.assertNotEqual(before["scheduleFingerprint"], changed["scheduleFingerprint"])
            self.assertEqual(self._classify(before, changed), "SCHEDULE_CHANGED")

    def test_calendar_schedule_geometry_metadata_and_frequency_domains(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            base_path = root / "base.zip"
            self._write(base_path)
            base = self._fingerprint(base_path)
            cases = (
                ("calendar", "calendar_dates.txt", self.files["calendar_dates.txt"].replace("20261225,2", "20261226,1"), "CALENDAR_ONLY"),
                ("schedule", "frequencies.txt", self.files["frequencies.txt"].replace(",600,", ",300,"), "SCHEDULE_CHANGED"),
                ("geometry", "shapes.txt", self.files["shapes.txt"].replace("52.5", "52.6"), "STRUCTURE_CHANGED"),
                ("metadata", "feed_info.txt", self.files["feed_info.txt"].replace(",1\n", ",2\n"), "METADATA_ONLY"),
            )
            for name, filename, content, classification in cases:
                with self.subTest(name=name):
                    path = root / f"{name}.zip"
                    self._write(path, overrides={filename: content})
                    self.assertEqual(self._classify(base, self._fingerprint(path)), classification)

    def test_stop_zone_change_is_metadata_not_geometry_or_structure(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            base_path = root / "zone-old.zip"
            changed_path = root / "zone-new.zip"
            self._write(base_path, overrides={
                "stops.txt": "stop_id,stop_name,stop_lat,stop_lon,zone_id\nS1,Station,52.5,13.4,A\n",
            })
            self._write(changed_path, overrides={
                "stops.txt": "stop_id,stop_name,stop_lat,stop_lon,zone_id\nS1,Station,52.5,13.4,B\n",
            })
            before, after = self._fingerprint(base_path), self._fingerprint(changed_path)

            self.assertEqual(self._classify(before, after), "METADATA_ONLY")
            self.assertEqual(before["structureFingerprint"], after["structureFingerprint"])
            self.assertEqual(before["geometryFingerprint"], after["geometryFingerprint"])
            self.assertNotEqual(before["metadataFingerprint"], after["metadataFingerprint"])

    def test_unknown_tables_columns_and_corrupt_archives_fail_closed(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            base = root / "base.zip"
            unknown_table = root / "unknown-table.zip"
            unknown_column = root / "unknown-column.zip"
            corrupt = root / "corrupt.zip"
            self._write(base)
            self._write(unknown_table, overrides={"agency_extensions.txt": "agency_id,x\nA1,1\n"})
            self._write(unknown_column, overrides={
                "stop_times.txt": self.files["stop_times.txt"].replace(
                    "stop_sequence\n", "stop_sequence,provider_flag\n"
                ).replace(",1\n", ",1,yes\n")
            })
            corrupt.write_bytes(b"not a zip")
            self.assertEqual(self._fingerprint(unknown_table)["status"], "unverified")
            self.assertEqual(self._fingerprint(unknown_column)["status"], "unverified")
            with self.assertRaises(zipfile.BadZipFile):
                from scripts.gtfs_source_cache import validate_gtfs_archive
                validate_gtfs_archive(corrupt, include_semantic_fingerprints=True)
            with mock.patch.object(artifact, "SEMANTIC_FINGERPRINT_CHUNK_ROWS", 1):
                with zipfile.ZipFile(base) as archive:
                    with self.assertRaises(artifact.SemanticFingerprintError):
                        artifact.fingerprint_gtfs_archive(
                            archive, raw_zip_sha256="0" * 64, maximum_temporary_bytes=0,
                        )
            old_baseline = {"rawZipSHA256": self._fingerprint(base)["rawZipSHA256"]}
            self.assertEqual(self._classify(old_baseline, self._fingerprint(base)), "UNVERIFIED")

    def test_composite_inputs_and_source_presence_are_explicit(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            first, second = root / "first.zip", root / "second.zip"
            self._write(first)
            self._write(second, overrides={"stop_times.txt": self.files["stop_times.txt"].replace("08:00:00", "08:01:00")})
            a, b = self._fingerprint(first), self._fingerprint(second)
            composed_a = artifact.combine_semantic_fingerprints(
                a, {"north": a}, provider_dependencies_fingerprint="d" * 64,
            )
            composed_b = artifact.combine_semantic_fingerprints(
                a, {"north": b}, provider_dependencies_fingerprint="d" * 64,
            )
            self.assertEqual(self._classify(composed_a, composed_b), "SCHEDULE_CHANGED")
            self.assertEqual(artifact.classify_source_presence(False, True)["classification"],
                             "SOURCE_ADDED_OR_REMOVED")
            self.assertEqual(artifact.classify_source_presence(True, False)["classification"],
                             "SOURCE_ADDED_OR_REMOVED")

    def test_directory_backed_snapshot_and_unknown_sidecar_are_fingerprinted_safely(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            feed = root / "feed.zip"
            directory = root / "snapshot"
            directory.mkdir()
            self._write(feed)
            with zipfile.ZipFile(feed) as archive:
                for name in archive.namelist():
                    (directory / name).write_bytes(archive.read(name))
            sha = hashlib.sha256(b"snapshot").hexdigest()
            snapshot = artifact.fingerprint_gtfs_directory(
                directory, raw_artifact_sha256=sha,
            )
            self.assertEqual(snapshot["status"], "verified")
            self.assertIn("rawArtifactSHA256", snapshot)
            (directory / "generator-input.json").write_text('{"mode":"unknown"}')
            with_sidecar = artifact.fingerprint_gtfs_directory(
                directory, raw_artifact_sha256=sha,
            )
            self.assertEqual(with_sidecar["status"], "unverified")
            self.assertIn("generator-input.json", {
                item["name"] for item in with_sidecar["unsupportedDependencies"]
            })

if __name__ == "__main__":
    unittest.main()
