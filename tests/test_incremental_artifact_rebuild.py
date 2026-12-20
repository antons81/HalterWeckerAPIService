import hashlib
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from scripts.incremental_artifact_rebuild import (
    ArtifactRebuildError,
    _source_path,
    _verify_source_identity,
)


class IncrementalArtifactRebuildTests(unittest.TestCase):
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
