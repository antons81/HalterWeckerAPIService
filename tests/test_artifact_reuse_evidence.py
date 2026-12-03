"""Check read-only recovery of published REUSE proofs."""

import json
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from scripts import artifact_reuse_evidence as reuse
from scripts.incremental_build_planner import Manifest, Operation, build_plan
from tests.test_incremental_build_planner import evidence, source, window


class ArtifactReuseEvidenceTests(unittest.TestCase):
    def setUp(self):
        workspace = TemporaryDirectory()
        self.addCleanup(workspace.cleanup)
        self.release = Path(workspace.name)
        self.catalog = "kyiv:supplemental-stop-catalog"
        self.payload = self.release / "release-metadata.json"
        self.payload.write_text("{}")
        directory = self.release / "stop-data/stops"
        directory.mkdir(parents=True)
        (directory / "kyiv.json").write_text(json.dumps([{"id": "stop"}]))
        provenance = self.release / "stop-data/provenance"
        provenance.mkdir()
        (provenance / "input-artifacts.json").write_text(json.dumps({
            "sources": {self.catalog: {"sha256": source()["sha256"]}},
        }))

    def plan(self, *, change=None, proves_window=True):
        old = Manifest.parse(evidence({
            self.catalog: source(baseline=True, publishedWindow=None, operations=[]),
            "netherlands": source(baseline=True, publishedWindow=None, operations=[]),
        }), baseline=True)
        new = Manifest.parse(evidence({
            self.catalog: source(requiredWindow=None),
            "netherlands": source(change or "first", requiredWindow=window()),
        }), baseline=False)
        required = new.sources["netherlands"].window
        with patch.object(reuse, "verify_output_seals"), patch.object(
            reuse, "dutch_window", return_value=required if proves_window else None,
        ):
            verified = reuse.verified_baseline(self.release, old, new, self.release)
        return build_plan(new, verified, set(old.sources), set())

    def test_published_static_catalog_and_dutch_departures_allow_noop(self):
        plan = self.plan()
        self.assertEqual(plan["operation"], Operation.NOOP)
        self.assertEqual(plan["sources"][self.catalog]["work"], Operation.REUSE)
        self.assertEqual(self.payload.read_text(), "{}")

    def test_changed_source_and_missing_window_still_block(self):
        for plan in (self.plan(change="new ZIP"), self.plan(proves_window=False)):
            self.assertEqual(plan["operation"], Operation.FULL_REBUILD)

    def test_corrupted_database_cannot_supply_output_proof(self):
        database = self.release / "departures.sqlite"
        database.write_bytes(b"fixture database")
        metadata = {"incrementalBuild": {"artifactDigests": {"departures.sqlite": reuse.file_record(database)}}}
        database.write_bytes(b"wrong contents")
        with self.assertRaisesRegex(ValueError, "checksum or size mismatch"):
            reuse.verify_output_seals(self.release, metadata)

    def test_legacy_checkpoint_must_bind_metadata_and_stop_tree(self):
        database = self.release / "departures.sqlite"
        database.write_bytes(b"fixture database")
        metadata = {"incrementalBuild": {"artifactDigests": {"departures.sqlite": reuse.file_record(database)}}}
        state = {"completedStage": "commit", "candidateIntegrity": {
            "files": {"release-metadata.json": reuse.file_record(self.payload)},
        }}
        with patch.object(reuse, "read_state", return_value=state), patch.object(
            reuse, "verify_candidate_stop_data", side_effect=ValueError("tree corrupted"),
        ):
            with self.assertRaisesRegex(ValueError, "tree corrupted"):
                reuse.verify_output_seals(self.release, metadata)
            self.payload.write_text('{"tampered": true}')
            with self.assertRaisesRegex(ValueError, "not bound"):
                reuse.verify_output_seals(self.release, metadata)

    def test_planner_with_all_115_configured_positions(self):
        matrix = {row["sourceID"]: row for row in reuse.source_matrix(Path(__file__).resolve().parents[1])}
        self.assertEqual(len(matrix), 115)
        skipped = {key: {"status": "skipped-unavailable", "classification": "optional", "reason": "fixture outage"}
                   for key in ("poland-pila", "poland-suwalki")}
        old_entries, new_entries = {}, {}
        for key in matrix.keys() - skipped.keys():
            old_entries[key] = source(baseline=True, operations=["REUSE", "CALENDAR_ONLY"])
            new_entries[key] = source()
        old = Manifest.parse(evidence(old_entries, skippedSources=skipped), baseline=True)
        for last, expected in (("2026-12-14", Operation.NOOP), ("2026-12-15", Operation.CALENDAR_ONLY)):
            new_entries["cta-chicago"] = source(requiredWindow=window(last=last))
            new = Manifest.parse(evidence(new_entries, skippedSources=skipped), baseline=False)
            result = build_plan(new, old, set(old_entries), set())
            self.assertEqual(result["operation"], expected)
            self.assertEqual(set(result["skippedSources"]), set(skipped))

    def test_dutch_window_uses_only_departures_at_published_stops(self):
        from datetime import date

        from scripts.incremental_build_planner import Window

        (self.release / "config").mkdir()
        (self.release / "config/cities.json").write_text("[]")
        stop_data = self.release / "stop-data"
        (stop_data / "routes").mkdir()
        (stop_data / "departures").mkdir()
        (stop_data / "routes/amsterdam.json").write_text("{}")
        (stop_data / "stops/amsterdam.json").write_text('[{"id": "known"}]')
        (stop_data / "provenance/input-artifacts.json").write_text(
            '{"sources":{"netherlands":{"sha256":"input"}}}'
        )
        departures = stop_data / "departures/amsterdam.json"
        required = Window(date(2026, 12, 3), date(2026, 12, 3))
        with patch("scripts.build_stop_packages.nl_city_ids", return_value={"amsterdam"}):
            departures.write_text('{"stops":{"unknown":[{"p":"08:00:00","serviceDate":"2026-12-03"}]}}')
            self.assertIsNone(reuse.dutch_window(self.release, self.release, required, "input"))
            departures.write_text('{"stops":{"known":[{"p":"08:00:00","serviceDate":"2026-12-03"}]}}')
            self.assertEqual(reuse.dutch_window(self.release, self.release, required, "input"), required)
            self.assertIsNone(reuse.dutch_window(self.release, self.release, required, "different"))
