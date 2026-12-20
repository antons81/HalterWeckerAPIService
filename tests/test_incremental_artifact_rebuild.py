import hashlib
import tempfile
import unittest
import zipfile
from pathlib import Path
from unittest import mock

from scripts.incremental_artifact_rebuild import (
    ArtifactRebuildError,
    _artifact_files,
    _source_path,
    _verify_source_identity,
    prepare_artifact_rebuilds,
)


class IncrementalArtifactRebuildTests(unittest.TestCase):
    def test_artifact_collection_uses_source_and_shared_staging_outputs(self):
        with tempfile.TemporaryDirectory(prefix="haltewecker-artifact-outputs-") as temporary:
            root = Path(temporary)
            source_output = root / "prepared/provider"
            shared_output = root / "prepared/stop-data"
            source_file = source_output / "transit/provider/index.json"
            shared_file = shared_output / "manifest.json"
            source_file.parent.mkdir(parents=True)
            shared_file.parent.mkdir(parents=True)
            source_file.write_text("provider", encoding="utf-8")
            shared_file.write_text("shared", encoding="utf-8")

            with mock.patch(
                "scripts.incremental_artifact_rebuild.output_paths_for_source",
                return_value=["stop-data/transit/provider/index.json", "stop-data/manifest.json"],
            ):
                result = _artifact_files(
                    source_output,
                    shared_output,
                    "provider",
                    "fixture-adapter",
                    root,
                    root / "release",
                    {},
                )

            self.assertEqual(
                {target: path.read_text(encoding="utf-8") for path, target in result},
                {
                    "stop-data/transit/provider/index.json": "provider",
                    "stop-data/manifest.json": "shared",
                },
            )

    def test_vbb_rebuild_returns_generated_tree_files_for_atomic_replacement(self):
        repository = Path(__file__).resolve().parents[1]
        with tempfile.TemporaryDirectory(prefix="haltewecker-vbb-rebuild-") as temporary:
            root = Path(temporary)
            work_root = root / "work"
            inputs = work_root / "inputs"
            inputs.mkdir(parents=True)
            archive_path = inputs / "vbb.zip"
            with zipfile.ZipFile(archive_path, "w", compression=zipfile.ZIP_DEFLATED) as archive:
                archive.writestr(
                    "stops.txt",
                    "stop_id,stop_name,stop_lat,stop_lon\n"
                    "S1,Start,52.50,13.40\nS2,End,52.51,13.41\n",
                )
                archive.writestr(
                    "routes.txt",
                    "route_id,route_short_name,route_type\nR1,1,3\n",
                )
                archive.writestr(
                    "trips.txt",
                    "route_id,service_id,trip_id,trip_headsign\nR1,WK,TR1,End\n",
                )
                archive.writestr(
                    "stop_times.txt",
                    "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"
                    "TR1,09:00:00,09:00:00,S1,1\nTR1,09:20:00,09:20:00,S2,2\n",
                )
                archive.writestr(
                    "calendar.txt",
                    "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n"
                    "WK,1,1,1,1,1,1,1,20200101,20301231\n",
                )
                archive.writestr("calendar_dates.txt", "service_id,date,exception_type\n")

            digest = hashlib.sha256(archive_path.read_bytes()).hexdigest()
            source = {
                "path": str(archive_path),
                "status": "verified",
                "validation": "passed",
                "sha256": digest,
                "size": archive_path.stat().st_size,
                "artifactDependencies": "a" * 64,
            }
            release = root / "release"
            (release / "stop-data/provenance").mkdir(parents=True)
            berlin = {
                "id": "berlin",
                "transitRadar": {
                    "adapter": "vbb",
                    "region": {
                        "minimumLatitude": 52.0,
                        "maximumLatitude": 53.0,
                        "minimumLongitude": 13.0,
                        "maximumLongitude": 14.0,
                    },
                },
            }
            plan = {"artifactSources": {"vbb": {"operation": "ARTIFACT_REBUILD"}}}

            with mock.patch("scripts.build_stop_packages.load_cities", return_value=[berlin]):
                replacements, updates = prepare_artifact_rebuilds(
                    repository,
                    release,
                    work_root,
                    {"sources": {"vbb": source}},
                    plan,
                )

            targets = {replacement.target_relative_path for replacement in replacements}
            self.assertTrue(any(
                target.startswith("stop-data/transit/vbb/berlin/")
                for target in targets
            ))
            self.assertIn("stop-data/provenance/vbb-calendar/berlin.json", targets)
            self.assertIn("stop-data/provenance/input-artifacts.json", targets)
            self.assertNotIn("stop-data/transit/vbb/berlin", targets)
            self.assertEqual(updates["vbb"]["adapter"], "vbb-network-index")
            self.assertTrue(all(replacement.source.is_file() for replacement in replacements))

    def test_kyiv_catalog_uses_canonical_and_raw_identity_evidence(self):
        with tempfile.TemporaryDirectory(prefix="haltewecker-artifact-input-") as temporary:
            work_root = Path(temporary)
            path = work_root / "kyiv-systems.json"
            content = b'{"fixture":"kyiv"}\n'
            path.write_bytes(content)
            raw_sha = hashlib.sha256(content).hexdigest()
            source = {
                "path": str(path),
                "status": "verified",
                "validation": "passed",
                "artifactAdapter": "kyiv-systems",
                "sha256": "a" * 64,
                "size": 321,
                "rawArtifactSHA256": raw_sha,
                "rawArtifactSize": len(content),
            }

            with mock.patch(
                "scripts.kyiv_open_data.validate_kyiv_systems_artifact",
                return_value={"source": {"contentDigest": "a" * 64, "contentSize": 321}},
            ):
                self.assertEqual(_source_path(source, work_root), path.resolve())
                self.assertEqual(_verify_source_identity(source, path), "a" * 64)

            source["rawArtifactSHA256"] = "b" * 64
            with mock.patch(
                "scripts.kyiv_open_data.validate_kyiv_systems_artifact",
                return_value={"source": {"contentDigest": "a" * 64, "contentSize": 321}},
            ), self.assertRaises(ArtifactRebuildError):
                _verify_source_identity(source, path)


if __name__ == "__main__":
    unittest.main()
