"""Exercise the unified SQLite planner without launching a build.

Created by Anton on 2026-11-30.
"""

import hashlib
import json
import os
import subprocess
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from scripts.incremental_build_planner import (
    DEPENDENCIES,
    GIB,
    Manifest,
    Operation,
    build_plan,
    disk_plan,
)


def sha(value):
    return hashlib.sha256(value.encode()).hexdigest()


def window(first="2026-11-30", last="2026-12-14"):
    return {"validFrom": first, "validThrough": last}


def source(raw="first", *, baseline=False, **options):
    return {
        "sha256": sha(raw),
        "status": "verified",
        "etag": '"test-etag"',
        "lastModified": "Mon, 30 Nov 2026 00:00:00 GMT",
        "dependencies": {key: sha(key) for key in DEPENDENCIES},
        "publishedWindow" if baseline else "requiredWindow": window(),
        "coverage": window(last="2026-12-31"),
        **options,
    }


def evidence(sources, **options):
    return {
        "schemaVersion": 1,
        "importerFingerprint": sha("importer"),
        "databaseSchemaFingerprint": sha("sqlite-schema"),
        "sharedInputsFingerprint": sha("shared assets"),
        "ownershipVerified": True,
        "sources": sources,
        **options,
    }


class IncrementalBuildPlannerTests(unittest.TestCase):
    def plan(self, current, previous=None, *, removed=(), old_evidence=None, **evidence_options):
        if previous is None:
            previous = {"vienna": source(baseline=True)}
        baseline = Manifest.parse(evidence(previous, **(old_evidence or {})), baseline=True)
        candidate = Manifest.parse(evidence(current, **evidence_options), baseline=False)
        return build_plan(candidate, baseline, set(previous), set(removed))

    def test_304_and_200_same_sha_reuse_even_with_new_validators(self):
        for status in (304, 200):
            with self.subTest(status=status):
                result = self.plan({"vienna": source(httpStatus=status, etag='"changed"', lastModified=None)})
                self.assertEqual(result["operation"], Operation.NOOP)
                decision = result["sources"]["vienna"]
                self.assertEqual(decision["operation"], Operation.REUSE)
                self.assertTrue(decision["evidence"]["archive"]["etagChanged"])
                self.assertTrue(decision["evidence"]["archive"]["lastModifiedChanged"])
                self.assertNotIn("changed", json.dumps(decision["evidence"]))

    def test_304_without_verified_archive_blocks(self):
        result = self.plan({"vienna": source(httpStatus=304, status="unavailable", sha256=None)})
        self.assertEqual(result["operation"], Operation.FULL_REBUILD)
        self.assertEqual(result["blockers"], ["vienna:verified-archive-unavailable"])

    def test_checksum_change_with_same_validators_updates(self):
        result = self.plan({"vienna": source("changed", httpStatus=200)})
        self.assertEqual(result["sources"]["vienna"]["operation"], Operation.SCOPED_UPDATE)
        self.assertEqual(result["operation"], Operation.SCOPED_UPDATE)

    def test_bundle_without_materialized_zip_uses_verified_component_hashes(self):
        components = {
            "bus": source("bus"),
            "rail": source("rail"),
        }
        previous = {"vienna": source(baseline=True, components=components)}
        current = source(sha256=None, components=dict(reversed(list(components.items()))))
        self.assertEqual(self.plan({"vienna": current}, previous)["operation"], Operation.NOOP)
        current["components"]["bus"] = source("updated-bus")
        self.assertEqual(self.plan({"vienna": current}, previous)["operation"], Operation.SCOPED_UPDATE)

    def test_stale_component_explains_reuse_and_missing_coverage_blocks(self):
        previous = {"vienna": source(baseline=True, components={"bus": source("bus"), "rail": source("rail")})}
        current = source(sha256=None, components={
            "bus": source("bus", status="preserved-stale", httpStatus=503),
            "rail": source("rail", httpStatus=304),
        })
        result = self.plan({"vienna": current}, previous)
        self.assertEqual(result["operation"], Operation.NOOP)
        self.assertEqual(result["sources"]["vienna"]["operation"], Operation.PRESERVED_STALE)
        self.assertEqual(result["sources"]["vienna"]["work"], Operation.REUSE)
        current["coverage"] = None
        result = self.plan({"vienna": current}, previous)
        self.assertEqual(result["blockers"], ["vienna:required-calendar-coverage-unproven"])

    def test_preserved_archive_new_to_release_requires_scoped_import(self):
        result = self.plan({"vienna": source("newer-than-active", status="preserved-stale", httpStatus=503)})
        decision = result["sources"]["vienna"]
        self.assertEqual(decision["operation"], Operation.PRESERVED_STALE)
        self.assertEqual(decision["work"], Operation.SCOPED_UPDATE)

    def test_calendar_rollover_checks_both_coverage_and_published_window(self):
        result = self.plan({"vienna": source(requiredWindow=window("2026-12-01", "2026-12-15"))})
        self.assertEqual(result["operation"], Operation.CALENDAR_ONLY)
        result = self.plan({"vienna": source(requiredWindow=window("2026-12-01", "2026-12-10"))})
        self.assertEqual(result["operation"], Operation.NOOP)
        result = self.plan({"vienna": source(coverage=window("2026-12-13", "2026-12-31"))})
        self.assertEqual(result["blockers"], ["vienna:required-calendar-coverage-unproven"])

    def test_dependencies_distinguish_temporal_scoped_and_global_work(self):
        expected = dict.fromkeys(DEPENDENCIES, Operation.SCOPED_UPDATE)
        expected.update(calendar=Operation.CALENDAR_ONLY, ownership=Operation.FULL_REBUILD, namespace=Operation.FULL_REBUILD)
        for key, operation in expected.items():
            with self.subTest(key=key):
                current = source()
                current["dependencies"][key] = sha("new")
                result = self.plan({"vienna": current})
                self.assertEqual(result["operation"], operation)
                self.assertEqual(result["sources"]["vienna"]["changedDependencies"], [key])

    def test_incompatible_build_inputs_and_unverified_ownership_force_full(self):
        for field, value in (
            ("importerFingerprint", sha("updated importer")),
            ("databaseSchemaFingerprint", sha("updated schema")),
            ("sharedInputsFingerprint", sha("updated common feed policy")),
            ("ownershipVerified", False),
        ):
            with self.subTest(field=field):
                result = self.plan({"vienna": source()}, **{field: value})
                self.assertEqual(result["operation"], Operation.FULL_REBUILD)
                self.assertTrue(result["fullRebuildReasons"])
                decision = result["sources"]["vienna"]
                self.assertEqual(decision["operation"], Operation.REUSE)
                self.assertEqual(decision["effectiveWork"], Operation.FULL_REBUILD)
        result = self.plan({"vienna": source()}, old_evidence={"ownershipVerified": False})
        self.assertEqual(result["operation"], Operation.FULL_REBUILD)

    def test_removal_must_be_explicit_and_addition_requires_verified_input(self):
        result = self.plan({"helsinki": source("new")}, removed={"vienna"})
        self.assertEqual(result["operation"], Operation.SCOPED_UPDATE)
        self.assertEqual(result["sources"]["helsinki"]["operation"], Operation.ADD_SOURCE)
        self.assertEqual(result["sources"]["vienna"]["operation"], Operation.REMOVE_SOURCE)
        unexpected = self.plan({"helsinki": source("new")})
        self.assertEqual(unexpected["blockers"], ["source-missing-without-explicit-removal:vienna"])
        with self.assertRaisesRegex(ValueError, "explicit removals"):
            self.plan({"vienna": source()}, removed={"vienna"})

    def test_optional_outage_is_distinct_from_removal_and_can_recover(self):
        skipped = {
            "optional-source": {"status": "skipped-unavailable", "classification": "optional",
                                "reason": "upstream unavailable"},
        }
        baseline = Manifest.parse(evidence({
            "core": source(baseline=True), "optional-source": source(baseline=True),
        }), baseline=True)
        unavailable = Manifest.parse(evidence({"core": source()}, skippedSources=skipped), baseline=False)
        plan = build_plan(unavailable, baseline, set(baseline.sources), set())
        self.assertEqual(plan["operation"], Operation.FULL_REBUILD)
        self.assertFalse(plan["blockers"])
        self.assertEqual(plan["skippedSources"]["optional-source"]["operation"], Operation.SKIPPED_UNAVAILABLE)

        baseline = Manifest.parse(evidence({"core": source(baseline=True)}, skippedSources=skipped), baseline=True)
        self.assertEqual(build_plan(unavailable, baseline, set(baseline.sources), set())["operation"], Operation.NOOP)
        recovered = Manifest.parse(evidence({"core": source(), "optional-source": source()}), baseline=False)
        plan = build_plan(recovered, baseline, set(baseline.sources), set())
        self.assertEqual(plan["sources"]["optional-source"]["operation"], Operation.ADD_SOURCE)
        self.assertEqual(plan["sources"]["optional-source"]["reason"], "previously-unavailable-source-recovered")

    def test_multiple_sources_preserve_independent_decisions(self):
        result = self.plan({
            "vienna": source("changed"),
            "helsinki": source("hsl"),
        }, {
            "vienna": source(baseline=True),
            "helsinki": source("hsl", baseline=True),
        })
        self.assertEqual(result["sources"]["vienna"]["work"], Operation.SCOPED_UPDATE)
        self.assertEqual(result["sources"]["helsinki"]["work"], Operation.REUSE)

    def test_disposable_clone_fits_with_same_guard_without_disk_journal(self):
        plan = {"operation": Operation.SCOPED_UPDATE}
        estimates = {
            "candidateDatabaseBytes": 55 * GIB,
            "artifactsBytes": 5 * GIB,
            "workspaceBytes": 10 * GIB,
            "beforeCloneWorkspaceBytes": 14 * GIB,
        }
        budget = disk_plan(plan, estimates, 42 * GIB, 100 * GIB, 20)
        self.assertEqual(budget["status"], "PASS")
        self.assertEqual(budget["activeDatabaseBytes"], 42 * GIB)
        self.assertEqual(budget["rollbackAdditionalBytes"], 0)
        self.assertEqual(budget["stagingPolicy"], "disposable-journal-off")
        self.assertEqual(budget["stagingDatabaseBytes"], 55 * GIB)
        self.assertEqual(budget["sqliteJournalBytes"], 0)
        self.assertEqual(budget["additionalBytes"], 70 * GIB)
        self.assertEqual(budget["guardThresholdBytes"], 25 * GIB)
        self.assertEqual(budget["requiredFreeBytes"], 95 * GIB)
        self.assertEqual(disk_plan(plan, estimates, 42 * GIB, 95 * GIB - 1, 20)["status"],
                         "INSUFFICIENT")
        with self.assertRaisesRegex(ValueError, "disk reserve"):
            disk_plan(plan, estimates, 42 * GIB, 100 * GIB, 19)

    def test_budget_accounts_for_larger_preclone_peak_and_active_file_size(self):
        estimates = {
            "candidateDatabaseBytes": 40 * GIB,
            "artifactsBytes": 5 * GIB,
            "workspaceBytes": 2 * GIB,
            "beforeCloneWorkspaceBytes": 68 * GIB,
        }
        budget = disk_plan({"operation": Operation.CALENDAR_ONLY}, estimates, 42 * GIB, 100 * GIB, 20)
        self.assertEqual(budget["status"], "PASS")
        self.assertEqual(budget["stagingDatabaseBytes"], 42 * GIB)
        self.assertEqual(budget["additionalBytes"], 73 * GIB)
        self.assertEqual(budget["beforeCloneWorkspaceBytes"], 68 * GIB)
        full = disk_plan({"operation": Operation.FULL_REBUILD}, estimates, 42 * GIB, 100 * GIB, 20)
        self.assertEqual(full["stagingDatabaseBytes"], 40 * GIB)

    def test_missing_stage_estimates_block_writes_but_noop_has_no_disk_cost(self):
        writing = disk_plan({"operation": Operation.SCOPED_UPDATE}, {}, 42 * GIB, 100 * GIB, 20)
        self.assertEqual(writing["status"], "UNKNOWN")
        self.assertIn("beforeCloneWorkspaceBytes", writing["missingEstimates"])
        noop = disk_plan({"operation": Operation.NOOP}, {}, 42 * GIB, 0, 20)
        self.assertEqual(noop["status"], "PASS")
        self.assertEqual(noop["additionalBytes"], 0)
        self.assertIsNone(noop["stagingPolicy"])

    def test_dry_run_exits_before_build_even_on_legacy_baseline_or_low_disk(self):
        script = Path(__file__).resolve().parents[1] / "scripts" / "run_stop_data_pipeline.sh"
        with TemporaryDirectory(prefix="haltewecker-planner-test-") as temporary:
            root = Path(temporary)
            release = root / "releases" / "baseline"
            release.mkdir(parents=True)
            (root / "current-release").symlink_to("releases/baseline")
            (release / "departures.sqlite").write_bytes(b"fixture")
            metadata = {
                "releaseID": "baseline",
                "sourceArtifacts": {"vienna": {"sha256": sha("first")}},
            }
            metadata_path = release / "release-metadata.json"
            input_path = root / "inputs.json"
            input_path.write_text(json.dumps(evidence({"vienna": source()})), encoding="utf-8")
            command = ["bash", str(script), "--plan-incremental", "--data-root", str(root), "--inputs", str(input_path)]
            environment = os.environ | {"REPO": "/unusable-production-checkout", "HALTEWECKER_BUILD_MIN_FREE_GIB": "999999"}
            for enhanced, status, operation in ((False, 75, Operation.FULL_REBUILD), (True, 0, Operation.NOOP)):
                with self.subTest(enhanced=enhanced):
                    if enhanced:
                        metadata["incrementalBuild"] = evidence({"vienna": source(baseline=True)})
                    expected = json.dumps(metadata)
                    metadata_path.write_text(expected, encoding="utf-8")
                    before = sorted(path.relative_to(root) for path in root.rglob("*"))
                    result = subprocess.run(command, env=environment, capture_output=True, text=True, check=False)
                    self.assertEqual(result.returncode, status, result.stderr)
                    plan = json.loads(result.stdout)
                    self.assertEqual(plan["baselineReleaseID"], "baseline")
                    self.assertEqual(plan["operation"], operation)
                    self.assertEqual(sorted(path.relative_to(root) for path in root.rglob("*")), before)
                    self.assertEqual(metadata_path.read_text(), expected)
                    self.assertEqual((release / "departures.sqlite").read_bytes(), b"fixture")
                    self.assertEqual((root / "current-release").readlink(), Path("releases/baseline"))

    def test_rejects_malformed_validators_and_unverified_baseline(self):
        with self.assertRaisesRegex(ValueError, "validators"):
            self.plan({"vienna": source(etag="None")})
        with self.assertRaisesRegex(ValueError, "baseline"):
            self.plan({"vienna": source()}, {"vienna": source(baseline=True, status="unavailable")})
