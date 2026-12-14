import json
import sys
import tempfile
import unittest
import zipfile
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

from dynamic_resource_resolver import (  # noqa: E402
    resolve_ckan_gtfs_zip,
    resolve_mobility_database_gtfs_zip,
    resolve_realtime_manifest,
    resolve_wroclaw_gtfs_zip,
)
from gtfs_early_validation import UnusableGTFS
from gtfs_source_cache import ArtifactResult
from prepare_gtfs_artifacts import resolve_ckan_calendar_source


class DynamicResourceResolverTests(unittest.TestCase):
    def test_calendar_selection_rejects_latest_future_and_incomplete_archives(self) -> None:
        catalog = "https://example.test/package_show"
        source = {
            "id": "poland-gzm", "allowStale": False,
            "dynamicResource": {
                "kind": "ckanGTFS", "metadataURL": catalog, "packageID": "gzm",
                "calendarWindowSelection": True,
            },
        }
        versions = [
            ("future", 3, "20270102", "20270103"),
            ("partial", 2, "20261214", "20261214"),
            ("covering", 1, "20261214", "20261215"),
        ]
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            resources = []
            paths = {}
            for name, version, start, end in versions:
                url = f"https://example.test/{name}.zip"
                resources.append({"id": name, "format": "ZIP", "url": url, "created": str(version)})
                path = root / (name + ".zip")
                with zipfile.ZipFile(path, "w") as archive:
                    archive.writestr(
                        "calendar.txt",
                        "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n"
                        f"1,1,1,1,1,1,1,1,{start},{end}\n",
                    )
                paths[url] = path

            def resolve(source_id, url, *, validator, **kwargs):
                path = paths[url]
                validator(path)
                return ArtifactResult(source_id, path, "updated", "verified", {})

            cache = mock.Mock()
            cache.resolve.side_effect = resolve
            metadata = {"success": True, "result": {"id": "gzm", "resources": resources}}
            with mock.patch("dynamic_resource_resolver._read_metadata", return_value=json.dumps(metadata).encode()), \
                    mock.patch.dict("os.environ", {"HALTEWECKER_UPSTREAM_VERIFICATION": "1",
                                                   "HALTEWECKER_UPSTREAM_VALID_FROM": "2026-12-14",
                                                   "HALTEWECKER_UPSTREAM_VALID_THROUGH": "2026-12-15"}):
                result = resolve_ckan_calendar_source(cache, source, catalog, "Europe/Warsaw", None)
                self.assertEqual(result.path, root / "covering.zip")
                self.assertEqual(cache.resolve.call_count, 3)
                resources.pop()
                with self.assertRaisesRegex(UnusableGTFS, "calendar window"):
                    with mock.patch("dynamic_resource_resolver._read_metadata", return_value=json.dumps(metadata).encode()):
                        resolve_ckan_calendar_source(cache, source, catalog, "Europe/Warsaw", None)
            cache.last_known_good.assert_not_called()

    def test_ckan_selects_newest_active_zip(self) -> None:
        payload = {
            "success": True,
            "result": {
                "id": "package-1",
                "license_title": "CC BY",
                "resources": [
                    {"id": "old", "state": "active", "format": "ZIP", "url": "https://example.test/old.zip", "last_modified": "2026-08-27T10:00:00"},
                    {"id": "new", "state": "active", "format": "ZIP", "url": "https://example.test/new.zip", "last_modified": "2026-08-28T10:00:00"},
                    {"id": "inactive", "state": "inactive", "format": "ZIP", "url": "https://example.test/inactive.zip", "last_modified": "2026-09-01T10:00:00"},
                ],
            },
        }
        with mock.patch(
            "dynamic_resource_resolver._read_metadata",
            return_value=json.dumps(payload).encode(),
        ):
            resolved = resolve_ckan_gtfs_zip(
                "https://example.test/package_show",
                package_id="package-1",
            )

        self.assertEqual(resolved.url, "https://example.test/new.zip")
        self.assertEqual(resolved.metadata["resourceID"], "new")

    def test_wroclaw_selects_newest_catalog_row(self) -> None:
        html = """
        <table>
          <tr><td>GTFS 2026-08-27 10:00:00</td><td><a href='/hdb/download/12/'>ZIP</a></td></tr>
          <tr><td>GTFS 2026-08-28 10:00:00</td><td><a href='/hdb/download/13/'>ZIP</a></td></tr>
        </table>
        """
        with mock.patch(
            "dynamic_resource_resolver._read_metadata",
            return_value=html.encode(),
        ):
            resolved = resolve_wroclaw_gtfs_zip("https://example.test/hdb/ft/6/")

        self.assertEqual(resolved.url, "https://example.test/hdb/download/13/")
        self.assertEqual(resolved.version, "2026-08-28 10:00:00")

    def test_mobility_database_selects_newest_matching_feed_archive(self) -> None:
        html = """
        <a href="https://files.mobilitydatabase.org/mdb-2093/mdb-2093-202610070056/mdb-2093-202610070056.zip">old</a>
        <a href="https://files.mobilitydatabase.org/mdb-2093/mdb-2093-202610100001/mdb-2093-202610100001.zip">new</a>
        <a href="https://files.mobilitydatabase.org/mdb-9999/mdb-9999-202610110001/mdb-9999-202610110001.zip">other feed</a>
        """
        with mock.patch(
            "dynamic_resource_resolver._read_metadata",
            return_value=html.encode(),
        ):
            resolved = resolve_mobility_database_gtfs_zip(
                "https://mobilitydatabase.org/feeds/gtfs/mdb-2093",
                feed_id="mdb-2093",
            )

        self.assertEqual(
            resolved.url,
            "https://files.mobilitydatabase.org/mdb-2093/mdb-2093-202610100001/mdb-2093-202610100001.zip",
        )
        self.assertEqual(resolved.version, "202610100001")

    def test_mobility_database_rejects_a_page_without_matching_feed_archive(self) -> None:
        html = (
            "https://files.mobilitydatabase.org/mdb-9999/"
            "mdb-9999-202610110001/mdb-9999-202610110001.zip"
        )
        with mock.patch(
            "dynamic_resource_resolver._read_metadata",
            return_value=html.encode(),
        ):
            with self.assertRaisesRegex(ValueError, "no archive for feed mdb-2093"):
                resolve_mobility_database_gtfs_zip(
                    "https://mobilitydatabase.org/feeds/gtfs/mdb-2093",
                    feed_id="mdb-2093",
                )

    def test_manifest_normalizes_combined_and_component_keys(self) -> None:
        payload = {
            "GTFS-RT": {
                "All": "http://upstream.test/all",
                "Trip updates": "http://upstream.test/trips",
                "Vehicle positions": "http://upstream.test/vehicles",
            }
        }
        with mock.patch(
            "dynamic_resource_resolver._read_metadata",
            return_value=json.dumps(payload).encode(),
        ):
            resolved = resolve_realtime_manifest("https://example.test/manifest.json")

        self.assertEqual(
            resolved,
            {
                "combined": "http://upstream.test/all",
                "tripUpdates": "http://upstream.test/trips",
                "vehiclePositions": "http://upstream.test/vehicles",
            },
        )


if __name__ == "__main__":
    unittest.main()
