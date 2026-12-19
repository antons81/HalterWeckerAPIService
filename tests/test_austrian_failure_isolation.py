from __future__ import annotations

import contextlib
import io
import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

import download_austrian_gtfs as downloader
from gtfs_early_validation import UnusableGTFS


class AustrianFailureIsolationTests(unittest.TestCase):
    def test_incremental_refresh_skips_one_unavailable_source_and_continues(self) -> None:
        sources = [
            {"id": "provider-a", "datasetId": 1},
            {"id": "provider-b", "datasetId": 2},
        ]
        successful = {
            "source": "provider-b",
            "datasetId": 2,
            "status": "updated",
            "reason": "",
        }
        cache_failure = RuntimeError("no usable provider cache")
        with tempfile.TemporaryDirectory(prefix="austrian-isolation-test-") as temporary:
            with mock.patch.dict(os.environ, {"HALTEWECKER_INCREMENTAL_INPUT_ISOLATION": "1"}), \
                    mock.patch.object(downloader, "request_json", return_value={"dataSets": []}), \
                    mock.patch.object(downloader, "token", return_value="mock-token"), \
                    mock.patch.object(
                        downloader,
                        "download_source",
                        side_effect=[UnusableGTFS("fixture unavailable"), successful],
                    ) as download, \
                    mock.patch.object(
                        downloader,
                        "preserve_cached_sources",
                        side_effect=cache_failure,
                    ) as preserve, \
                    contextlib.redirect_stdout(io.StringIO()):
                result = downloader.refresh_sources(
                    sources,
                    {"MVO_API_BASE": "https://mvo.example.test/api"},
                    Path(temporary),
                    object(),
                )

        self.assertEqual([entry["source"] for entry in result], ["provider-a", "provider-b"])
        self.assertEqual(result[0]["status"], "skipped-unavailable")
        self.assertEqual(result[0]["classification"], "preserved")
        self.assertEqual(result[1], successful)
        self.assertEqual(download.call_count, 2)
        self.assertTrue(preserve.call_args.kwargs["isolate_unavailable"])

    def test_full_refresh_still_fails_when_required_cached_source_is_unusable(self) -> None:
        sources = [{"id": "provider-a", "datasetId": 1}]
        with tempfile.TemporaryDirectory(prefix="austrian-full-isolation-test-") as temporary:
            with mock.patch.dict(os.environ, {}, clear=True), \
                    mock.patch.object(downloader, "request_json", return_value={"dataSets": []}), \
                    mock.patch.object(downloader, "token", return_value="mock-token"), \
                    mock.patch.object(
                        downloader,
                        "download_source",
                        side_effect=UnusableGTFS("fixture unavailable"),
                    ), \
                    mock.patch.object(
                        downloader,
                        "preserve_cached_sources",
                        side_effect=RuntimeError("no usable provider cache"),
                    ), \
                    contextlib.redirect_stdout(io.StringIO()), \
                    self.assertRaisesRegex(RuntimeError, "no usable provider cache"):
                downloader.refresh_sources(
                    sources,
                    {"MVO_API_BASE": "https://mvo.example.test/api"},
                    Path(temporary),
                    object(),
                )

    def test_unexpected_error_is_not_misclassified_as_provider_outage(self) -> None:
        sources = [{"id": "provider-a", "datasetId": 1}]
        with tempfile.TemporaryDirectory(prefix="austrian-isolation-unexpected-") as temporary:
            with mock.patch.dict(os.environ, {"HALTEWECKER_INCREMENTAL_INPUT_ISOLATION": "1"}), \
                    mock.patch.object(downloader, "request_json", return_value={"dataSets": []}), \
                    mock.patch.object(downloader, "token", return_value="mock-token"), \
                    mock.patch.object(
                        downloader,
                        "download_source",
                        side_effect=AssertionError("unexpected programming failure"),
                    ), \
                    contextlib.redirect_stdout(io.StringIO()), \
                    self.assertRaisesRegex(AssertionError, "unexpected programming failure"):
                downloader.refresh_sources(
                    sources,
                    {"MVO_API_BASE": "https://mvo.example.test/api"},
                    Path(temporary),
                    object(),
                )


if __name__ == "__main__":
    unittest.main()
