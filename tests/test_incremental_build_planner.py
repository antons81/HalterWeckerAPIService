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
    apply_geometry_evidence,
    build_plan,
    disk_plan,
    source_decision,
    _verify_scoped_provenance,
)
from scripts.artifact_provenance import canonical_content_provenance


def sha(value):
    return hashlib.sha256(value.encode()).hexdigest()


def window(first="2026-11-30", last="2026-12-14"):
    return {"validFrom": first, "validThrough": last}


def source(raw="first", *, baseline=False, **options):
    payload = {
        "sha256": sha(raw),
        "status": "verified",
        "etag": '"test-etag"',
        "lastModified": "Mon, 30 Nov 2026 00:00:00 GMT",
        "dependencies": {key: sha(key) for key in DEPENDENCIES},
        "publishedWindow" if baseline else "requiredWindow": window(),
        "coverage": window(last="2026-12-31"),
    }
    if baseline:
        payload["operations"] = ["REUSE", "CALENDAR_ONLY"]
    payload.update(options)
    return payload


def semantic_payload(source_payload, *, content="member-bytes", changes=None, status="verified",
                     unsupported=None, schema=1):
    def fingerprint(value):
        return hashlib.sha256(json.dumps(
            value, ensure_ascii=False, sort_keys=True, separators=(",", ":"),
        ).encode("utf-8")).hexdigest()

    provider_dependencies, _ = canonical_content_provenance(
        source_payload["dependencies"], identity="semantic-provider-dependencies",
    )
    domains = {name: sha(f"{name}-same") for name in (
        "structure", "schedule", "calendar", "geometry", "metadata", "providerSpecific",
    )}
    domains.update(changes or {})
    member_raw = sha(content)
    member_size = len(content.encode("utf-8"))
    groups = {
        name: fingerprint([{"name": "feed.txt", "sha256": value}])
        for name, value in domains.items()
    }
    return {
        "schemaVersion": schema,
        "status": status,
        "rawZipSHA256": source_payload.get("sha256"),
        "contentFingerprint": fingerprint([{
            "name": "feed.txt", "size": member_size, "rawSHA256": member_raw,
        }]),
        "memberSetFingerprint": fingerprint(["feed.txt"]),
        "rawArchiveFingerprint": source_payload.get("sha256"),
        "providerDependenciesFingerprint": provider_dependencies,
        "components": {},
        "unsupportedDependencies": unsupported if unsupported is not None else [],
        "files": [{
            "name": "feed.txt", "rawSHA256": member_raw, "size": member_size,
            "domainFingerprints": domains,
        }],
        **{f"{name}Fingerprint": value for name, value in groups.items()},
    }


def with_semantics(value, *, content="member-bytes", changes=None, status="verified",
                   unsupported=None, schema=1):
    value["semanticFingerprints"] = semantic_payload(
        value, content=content, changes=changes, status=status,
        unsupported=unsupported, schema=schema,
    )
    return value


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
    def test_artifact_only_namespace_change_does_not_require_sqlite_rebuild(self):
        previous = source(baseline=True, expectsSqlTripOwnership=False)
        current = source(expectsSqlTripOwnership=False)
        current["dependencies"]["namespace"] = sha("new namespace")
        old = Manifest.parse(evidence({"artifact": previous}), baseline=True).sources["artifact"]
        new = Manifest.parse(evidence({"artifact": current}), baseline=False).sources["artifact"]
        decision = source_decision(new, old, already_present=True)
        self.assertEqual(decision["work"], Operation.REUSE)
        self.assertEqual(decision["fullRebuildReasons"], [])

    def test_scoped_provenance_requires_sealed_freshness_and_original_output(self):
        with TemporaryDirectory() as temporary:
            root = Path(temporary)
            old, new, stop = sha("old"), sha("new"), sha("stop")
            semantic = {"status": "verified"}
            freshness = root / "gtfs-artifacts.json"
            freshness.write_text(json.dumps({"verifiedSources": {"provider": {
                "sha256": new, "validation": "passed", "semanticFingerprints": semantic,
            }}}))
            digest = hashlib.sha256(freshness.read_bytes()).hexdigest()
            evidence = {
                "artifactDigests": {
                    "gtfs-artifacts.json": {"sha256": digest, "size": freshness.stat().st_size},
                    "stop-data": {"sha256": stop},
                },
                "sources": {"provider": {
                    "semanticFingerprints": semantic,
                    "scopedInputEvidence": {"artifactInputSHA256": old, "acceptedInputSHA256": new,
                                            "freshnessSHA256": digest},
                    "scopedOperationEvidence": {"acceptedInputSHA256": new, "stopDataSHA256": stop,
                                                "stopDataSealed": True, "ownership": {"verified": True}},
                }},
            }
            _verify_scoped_provenance(root, evidence, {"provider": new}, {"provider": old})
            with self.assertRaises(ValueError):
                _verify_scoped_provenance(root, evidence, {"provider": new}, {"provider": sha("other")})
            freshness.write_text("{}")
            with self.assertRaises(ValueError):
                _verify_scoped_provenance(root, evidence, {"provider": new}, {"provider": old})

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
        previous = {"vienna": source(baseline=True, operations=["REUSE", "SCOPED_UPDATE"])}
        result = self.plan({"vienna": source("changed", httpStatus=200)}, previous)
        self.assertEqual(result["sources"]["vienna"]["operation"], Operation.SCOPED_UPDATE)
        self.assertEqual(result["operation"], Operation.SCOPED_UPDATE)

    def test_semantic_delta_drives_proposed_operation_without_expanding_capabilities(self):
        cases = (
            ("ZIP_REPACK_ONLY", {"content": "same-members"}, Operation.REUSE, True),
            ("SEMANTICALLY_UNCHANGED", {"content": "reordered-rows"}, Operation.REUSE, True),
            ("METADATA_ONLY", {"changes": {"metadata": sha("metadata-new")}}, Operation.SCOPED_UPDATE, True),
            ("CALENDAR_ONLY", {"changes": {"calendar": sha("calendar-new")}}, Operation.CALENDAR_ONLY, True),
            ("SCHEDULE_CHANGED", {"changes": {"schedule": sha("schedule-new")}}, Operation.SCOPED_UPDATE, True),
            ("STRUCTURE_CHANGED", {"changes": {"structure": sha("structure-new")}}, Operation.SCOPED_UPDATE, True),
            ("UNVERIFIED", {"changes": {"providerSpecific": sha("provider-specific-new")}},
             Operation.SCOPED_UPDATE, False),
        )
        for classification, changes, proposed, scoped_allowed in cases:
            with self.subTest(classification=classification):
                capabilities = ["REUSE", "CALENDAR_ONLY"]
                if scoped_allowed:
                    capabilities.append("SCOPED_UPDATE")
                previous_source = with_semantics(
                    source("published", baseline=True, operations=capabilities), content="same-members",
                )
                current_source = with_semantics(
                    source("candidate", httpStatus=200), **changes,
                )
                plan = self.plan({"vienna": current_source}, {"vienna": previous_source})
                decision = plan["sources"]["vienna"]
                self.assertEqual(decision["semanticClassification"], classification)
                self.assertEqual(decision["proposedOperation"], proposed)
                self.assertEqual(decision["permittedOperation"], proposed if scoped_allowed else Operation.FULL_REBUILD)
                self.assertIn("rawSHAChanged", decision)
                self.assertIn("calendarCoverage", decision)
                self.assertIn("ownershipEvidence", decision)
                self.assertIn("artifactDependencyEvidence", decision)
                self.assertIn("geometryCompatibility", decision)

    def test_semantic_geometry_is_independent_of_departures_but_blocks_readiness_without_proof(self):
        capabilities = ["REUSE", "CALENDAR_ONLY"]
        previous_source = with_semantics(source("published", baseline=True, operations=capabilities))
        current_source = with_semantics(
            source("candidate"), changes={"geometry": sha("geometry-new")},
        )
        plan = self.plan({"vienna": current_source}, {"vienna": previous_source})
        decision = plan["sources"]["vienna"]
        self.assertEqual(decision["proposedOperation"], Operation.REUSE)
        self.assertEqual(decision["permittedOperation"], Operation.REUSE)
        self.assertEqual(plan["operation"], Operation.NOOP)
        apply_geometry_evidence(plan, None)
        self.assertEqual(plan["blockers"], [])
        self.assertIn("vienna:geometry-compatibility-not-bound-to-external-index", plan["geometryBlockers"])
        self.assertEqual(plan["sqliteOperation"], Operation.NOOP)
        self.assertEqual(plan["candidateReadiness"], "BLOCKED_GEOMETRY_UNVERIFIED")

        previous_vbb = with_semantics(source("vbb-old", baseline=True, operations=["REUSE", "CALENDAR_ONLY"]))
        current_vbb = with_semantics(
            source("vbb-new"), changes={"geometry": sha("vbb-shape-change")},
        )
        vbb_plan = self.plan({"vbb": current_vbb}, {"vbb": previous_vbb})
        compatible = {"externalGeometry": {
            "mountReuseAllowed": True,
            "geometryOperation": "NOOP", "candidateReadiness": "REQUIRES_CONSUMER_PREFLIGHT",
            "providers": {"fixture-index": {
                "status": "GEOMETRY_UNCHANGED", "indexCompatibility": "COMPATIBLE",
                "indexReuseAllowed": True, "geometryOperation": "REUSE_CURRENT",
                "candidateReadiness": "REQUIRES_CONSUMER_PREFLIGHT",
                "upstreamBinding": {"sourceID": "vbb"},
            }},
        }}
        apply_geometry_evidence(vbb_plan, compatible)
        self.assertEqual(vbb_plan["sources"]["vbb"]["geometryCompatibility"], "COMPATIBLE")
        self.assertEqual(vbb_plan["sources"]["vbb"]["proposedOperation"], Operation.REUSE)
        self.assertEqual(vbb_plan["sqliteOperation"], Operation.NOOP)
        self.assertEqual(vbb_plan["geometryOperation"], "NOOP")
        self.assertEqual(vbb_plan["candidateReadiness"], "REQUIRES_CONSUMER_PREFLIGHT")
        self.assertFalse(vbb_plan["blockers"])

        incompatible = {"externalGeometry": {
            "mountReuseAllowed": False,
            "geometryOperation": "REBUILD_DETACHED", "candidateReadiness": "BLOCKED",
            "providers": {"fixture-index": {
                "status": "GEOMETRY_CHANGED", "indexCompatibility": "INCOMPATIBLE",
                "indexReuseAllowed": False, "geometryOperation": "REBUILD_DETACHED",
                "candidateReadiness": "BLOCKED", "upstreamBinding": {"sourceID": "vbb"},
            }},
        }}
        vbb_plan = self.plan({"vbb": current_vbb}, {"vbb": previous_vbb})
        apply_geometry_evidence(vbb_plan, incompatible)
        self.assertEqual(vbb_plan["blockers"], [])
        self.assertTrue(any("current-index-not-proven-reusable" in item
                            for item in vbb_plan["geometryBlockers"]))

    def test_legacy_baseline_requires_exact_raw_match_or_proven_scoped_capability(self):
        previous = source("published", baseline=True, semanticFingerprints=None,
                          operations=["REUSE"])
        exact = self.plan({"vienna": source("published")}, {"vienna": previous})
        self.assertEqual(exact["operation"], Operation.NOOP)
        self.assertEqual(exact["sources"]["vienna"]["semanticClassification"], "SEMANTICALLY_UNCHANGED")

        changed = self.plan({"vienna": source("repacked")}, {"vienna": previous})
        decision = changed["sources"]["vienna"]
        self.assertEqual(decision["semanticClassification"], "UNVERIFIED")
        self.assertEqual(decision["proposedOperation"], Operation.SCOPED_UPDATE)
        self.assertEqual(decision["permittedOperation"], Operation.FULL_REBUILD)

    def test_bad_semantic_evidence_and_schema_mismatch_never_allow_reuse(self):
        previous = with_semantics(source("published", baseline=True, operations=["REUSE"]))
        for current in (
            with_semantics(source("candidate"), status="unverified", unsupported=[{"name": "x"}]),
            with_semantics(source("candidate"), schema=999),
        ):
            plan = self.plan({"vienna": current}, {"vienna": previous})
            decision = plan["sources"]["vienna"]
            self.assertEqual(decision["semanticClassification"], "UNVERIFIED")
            self.assertNotEqual(decision["permittedOperation"], Operation.REUSE)

        tampered = with_semantics(source("tampered-current"))
        tampered["semanticFingerprints"]["files"][0]["domainFingerprints"]["schedule"] = sha("forged")
        old = with_semantics(source("old", baseline=True, operations=["REUSE", "SCOPED_UPDATE"]))
        decision = self.plan({"vienna": tampered}, {"vienna": old})["sources"]["vienna"]
        self.assertEqual(decision["semanticClassification"], "UNVERIFIED")
        self.assertIn("semantic-domain-aggregate-mismatch", decision["semanticEvidence"]["currentEvidence"])

    def test_global_calendar_window_change_updates_owned_sources(self):
        old_window = window()
        new_window = window(last="2026-12-15")
        previous_source = source(
            "published", baseline=True, operations=["REUSE", "CALENDAR_ONLY"],
            sourceRole="external", expectsSqlTripOwnership=True, sqlOwnershipWitness=True,
        )
        current_source = source(
            "published", sourceRole="external", expectsSqlTripOwnership=True,
        )
        baseline = Manifest.parse(evidence(
            {"vienna": previous_source}, databaseWindow=old_window,
        ), baseline=True)
        candidate = Manifest.parse(evidence(
            {"vienna": current_source}, requiredCalendarWindow=new_window,
        ), baseline=False)
        plan = build_plan(candidate, baseline, {"vienna"}, set())
        self.assertEqual(plan["calendarWindow"]["status"], "changed")
        self.assertEqual(plan["operation"], Operation.CALENDAR_ONLY)
        self.assertEqual(plan["sources"]["vienna"]["proposedOperation"], Operation.CALENDAR_ONLY)
        self.assertTrue(plan["sources"]["vienna"]["calendarCoverage"]["proven"])

    def test_synthetic_54_changed_archive_matrix_keeps_proposals_separate_from_permissions(self):
        categories = (
            ("ZIP_REPACK_ONLY", 8, Operation.REUSE, True, {"content": "member-bytes"}),
            ("SEMANTICALLY_UNCHANGED", 8, Operation.REUSE, True, {"content": "row-order-only"}),
            ("METADATA_ONLY", 6, Operation.SCOPED_UPDATE, True,
             {"changes": {"metadata": sha("new-metadata")}}),
            ("CALENDAR_ONLY", 6, Operation.CALENDAR_ONLY, True,
             {"changes": {"calendar": sha("new-calendar")}}),
            ("SCHEDULE_CHANGED", 10, Operation.SCOPED_UPDATE, True,
             {"changes": {"schedule": sha("new-schedule")}}),
            ("STRUCTURE_CHANGED", 10, Operation.SCOPED_UPDATE, True,
             {"changes": {"structure": sha("new-structure")}}),
            ("UNVERIFIED", 6, Operation.SCOPED_UPDATE, False,
             {"status": "unverified", "unsupported": [{"name": "unknown.txt"}]}),
        )
        baseline_sources, candidate_sources = {}, {}
        expected = {}
        index = 0
        for classification, count, proposed, scoped_allowed, semantics in categories:
            for _ in range(count):
                provider_id = f"synthetic-{index:02d}"
                index += 1
                capabilities = ["REUSE", "CALENDAR_ONLY"]
                if scoped_allowed:
                    capabilities.append("SCOPED_UPDATE")
                old = with_semantics(
                    source(f"old-{provider_id}", baseline=True, operations=capabilities),
                    content="member-bytes",
                )
                current = with_semantics(source(f"new-{provider_id}"), **semantics)
                baseline_sources[provider_id] = old
                candidate_sources[provider_id] = current
                expected[provider_id] = (classification, proposed,
                                         proposed if scoped_allowed else Operation.FULL_REBUILD)
        self.assertEqual(index, 54)
        baseline = Manifest.parse(evidence(baseline_sources), baseline=True)
        candidate = Manifest.parse(evidence(candidate_sources), baseline=False)
        plan = build_plan(candidate, baseline, set(baseline_sources), set())
        self.assertEqual(len(plan["sources"]), 54)
        for provider_id, (classification, proposed, permitted) in expected.items():
            with self.subTest(provider=provider_id, classification=classification):
                decision = plan["sources"][provider_id]
                self.assertEqual(decision["semanticClassification"], classification)
                self.assertEqual(decision["proposedOperation"], proposed)
                self.assertEqual(decision["permittedOperation"], permitted)

    def test_bundle_without_materialized_zip_uses_verified_component_hashes(self):
        components = {
            "bus": source("bus"),
            "rail": source("rail"),
        }
        previous = {"vienna": source(baseline=True, components=components,
                                      operations=["REUSE", "SCOPED_UPDATE"])}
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
        previous = {"vienna": source(baseline=True, operations=["REUSE", "SCOPED_UPDATE"])}
        result = self.plan({"vienna": source("newer-than-active", status="preserved-stale", httpStatus=503)},
                           previous)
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
        expected.update(calendar=Operation.CALENDAR_ONLY, shapes=Operation.REUSE,
                        ownership=Operation.FULL_REBUILD, namespace=Operation.FULL_REBUILD)
        for key, operation in expected.items():
            with self.subTest(key=key):
                current = source()
                current["dependencies"][key] = sha("new")
                previous_source = source(baseline=True, operations=["REUSE", "SCOPED_UPDATE", "CALENDAR_ONLY"])
                if key == "calendar":
                    current = with_semantics(current)
                    previous_source = with_semantics(previous_source)
                previous = {"vienna": previous_source}
                result = self.plan({"vienna": current}, previous)
                self.assertEqual(result["operation"], Operation.NOOP if key == "shapes" else operation)
                self.assertEqual(result["sources"]["vienna"]["work"], operation)
                self.assertEqual(result["sources"]["vienna"]["changedDependencies"], [key])
                if key == "shapes":
                    apply_geometry_evidence(result, None)
                    self.assertEqual(result["blockers"], [])
                    self.assertIn("vienna:geometry-compatibility-not-bound-to-external-index",
                                  result["geometryBlockers"])
                    self.assertEqual(result["candidateReadiness"], "BLOCKED_GEOMETRY_UNVERIFIED")

    def test_calendar_dependency_without_semantic_proof_cannot_use_calendar_only(self):
        previous = source(baseline=True, operations=["REUSE", "CALENDAR_ONLY"])
        current = source()
        current["dependencies"]["calendar"] = sha("changed calendar dependency")
        plan = self.plan({"vienna": current}, {"vienna": previous})
        decision = plan["sources"]["vienna"]
        self.assertEqual(decision["semanticClassification"], "UNVERIFIED")
        self.assertEqual(decision["proposedOperation"], Operation.SCOPED_UPDATE)
        self.assertEqual(decision["permittedOperation"], Operation.FULL_REBUILD)
        self.assertEqual(plan["operation"], Operation.FULL_REBUILD)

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
        previous = {"vienna": source(baseline=True, operations=["REUSE", "REMOVE_SOURCE"])}
        result = self.plan({"helsinki": source("new")}, previous, removed={"vienna"})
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
            "vienna": source(baseline=True, operations=["REUSE", "SCOPED_UPDATE"]),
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
        budget = disk_plan(plan, estimates, 42 * GIB, 100 * GIB, 25)
        self.assertEqual(budget["status"], "PASS")
        self.assertEqual(budget["activeDatabaseBytes"], 42 * GIB)
        self.assertEqual(budget["rollbackAdditionalBytes"], 0)
        self.assertEqual(budget["stagingPolicy"], "disposable-journal-off")
        self.assertEqual(budget["stagingDatabaseBytes"], 55 * GIB)
        self.assertEqual(budget["sqliteJournalBytes"], 0)
        self.assertEqual(budget["additionalBytes"], 70 * GIB)
        self.assertEqual(budget["guardThresholdBytes"], 30 * GIB)
        self.assertEqual(budget["effectiveAdditionalBudgetBytes"], 70 * GIB)
        self.assertEqual(budget["runtimeGuardAdditionalBudgetBytes"], 70 * GIB)
        self.assertEqual(budget["requiredFreeBytes"], 100 * GIB)
        self.assertEqual(disk_plan(plan, estimates, 42 * GIB, 95 * GIB - 1, 25)["status"],
                         "INSUFFICIENT")
        with self.assertRaisesRegex(ValueError, "disk reserve"):
            disk_plan(plan, estimates, 42 * GIB, 100 * GIB, 24)

    def test_effective_budget_boundaries_and_incomplete_estimates_fail_closed(self):
        plan = {"operation": Operation.SCOPED_UPDATE}

        def estimates_for(peak):
            return {
                "candidateDatabaseBytes": GIB,
                "artifactsBytes": peak - GIB,
                "workspaceBytes": 0,
                "beforeCloneWorkspaceBytes": 0,
            }

        for peak, available, expected in (
            (69 * GIB, 100 * GIB, "PASS"),
            (70 * GIB, 100 * GIB, "PASS"),
            (71 * GIB, 100 * GIB, "INSUFFICIENT"),
            (70 * GIB, 95 * GIB, "INSUFFICIENT"),
            (65 * GIB, 95 * GIB, "PASS"),
            (60 * GIB, 90 * GIB, "PASS"),
            (GIB, 24 * GIB, "INSUFFICIENT"),
        ):
            with self.subTest(peak=peak // GIB, available=available // GIB):
                self.assertEqual(
                    disk_plan(plan, estimates_for(peak), GIB, available, 25)["status"],
                    expected,
                )

        incomplete = estimates_for(5 * GIB)
        incomplete.pop("workspaceBytes")
        self.assertEqual(disk_plan(plan, incomplete, GIB, 100 * GIB, 25)["status"], "UNKNOWN")

    def test_budget_accounts_for_larger_preclone_peak_and_active_file_size(self):
        estimates = {
            "candidateDatabaseBytes": 40 * GIB,
            "artifactsBytes": 5 * GIB,
            "workspaceBytes": 2 * GIB,
            "beforeCloneWorkspaceBytes": 68 * GIB,
        }
        budget = disk_plan({"operation": Operation.CALENDAR_ONLY}, estimates, 42 * GIB, 100 * GIB, 25)
        self.assertEqual(budget["status"], "INSUFFICIENT")
        self.assertEqual(budget["stagingDatabaseBytes"], 42 * GIB)
        self.assertEqual(budget["additionalBytes"], 73 * GIB)
        self.assertEqual(budget["beforeCloneWorkspaceBytes"], 68 * GIB)
        full = disk_plan({"operation": Operation.FULL_REBUILD}, estimates, 42 * GIB, 100 * GIB, 25)
        self.assertEqual(full["stagingDatabaseBytes"], 40 * GIB)

    def test_missing_stage_estimates_block_writes_but_noop_has_no_disk_cost(self):
        writing = disk_plan({"operation": Operation.SCOPED_UPDATE}, {}, 42 * GIB, 100 * GIB, 25)
        self.assertEqual(writing["status"], "UNKNOWN")
        self.assertIn("beforeCloneWorkspaceBytes", writing["missingEstimates"])
        noop = disk_plan({"operation": Operation.NOOP}, {}, 42 * GIB, 0, 25)
        self.assertEqual(noop["status"], "PASS")
        self.assertEqual(noop["additionalBytes"], 0)
        self.assertIsNone(noop["stagingPolicy"])

    def test_artifact_only_plan_budgets_one_independent_sqlite_copy(self):
        plan = {
            "operation": Operation.NOOP, "artifactOnly": True,
            "artifactOperation": "ARTIFACT_REBUILD",
        }
        estimates = {
            "candidateDatabaseBytes": 40 * GIB, "artifactsBytes": 3 * GIB,
            "workspaceBytes": 2 * GIB, "beforeCloneWorkspaceBytes": 0,
        }
        budget = disk_plan(plan, estimates, 42 * GIB, 100 * GIB, 25)
        self.assertEqual(budget["status"], "PASS")
        self.assertEqual(budget["stagingDatabaseBytes"], 42 * GIB)
        self.assertEqual(budget["additionalBytes"], 47 * GIB)
        self.assertEqual(budget["guardThresholdBytes"], 30 * GIB)
        self.assertEqual(budget["requiredFreeBytes"], 77 * GIB)
        self.assertEqual(budget["rollbackAdditionalBytes"], 0)

    def test_native_writer_budget_accounts_for_journal_without_staging_sqlite(self):
        estimates = {
            "sqliteJournalBytes": 3 * GIB,
            "artifactsBytes": GIB,
            "workspaceBytes": 2 * GIB,
            "beforeCloneWorkspaceBytes": 0,
        }
        budget = disk_plan(
            {"operation": Operation.SCOPED_UPDATE},
            estimates,
            42 * GIB,
            100 * GIB,
            25,
            native_writer=True,
        )
        self.assertEqual(budget["status"], "PASS")
        self.assertEqual(budget["stagingPolicy"], "journaled-in-place")
        self.assertEqual(budget["stagingDatabaseBytes"], 0)
        self.assertEqual(budget["sqliteJournalBytes"], 3 * GIB)
        self.assertEqual(budget["additionalBytes"], 6 * GIB)
        self.assertEqual(budget["requiredFreeBytes"], 36 * GIB)
        self.assertEqual(budget["activeDatabaseBytes"], 42 * GIB)

        estimates.pop("sqliteJournalBytes")
        self.assertEqual(
            disk_plan(
                {"operation": Operation.SCOPED_UPDATE},
                estimates,
                42 * GIB,
                100 * GIB,
                25,
                native_writer=True,
            )["status"],
            "UNKNOWN",
        )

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
            operation_locks = os.pathsep.join(
                str(root.parent / f"planner-lock-{index}") for index in range(3)
            )
            environment = os.environ | {
                "REPO": "/unusable-production-checkout",
                "HALTEWECKER_BUILD_MIN_FREE_GIB": "999999",
                "HALTEWECKER_INCREMENTAL_LOCK_PATHS": operation_locks,
            }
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

    def test_atomic_group_promotes_unchanged_members_for_one_member_update(self):
        members = ["feed-a", "feed-b"]

        def grouped(name, raw, *, baseline=False, **options):
            value = source(raw, baseline=baseline, sourceRole="external",
                           expectsSqlTripOwnership=True, mergeGroup="fixture-city",
                           mergeGroupMembers=members, **options)
            if baseline:
                value["operations"] = ["REUSE", "CALENDAR_ONLY", "SCOPED_UPDATE"]
                value["sqlOwnershipWitness"] = True
                value["publishedOutputEvidence"] = {
                    "scopedCapability": True,
                    "mergeGroupMembers": members,
                    "mergeGroupActiveMembers": members,
                    "mergeGroupOwnershipMembers": members,
                    "mergeGroupOwnershipVerified": True,
                }
            return value

        previous = {
            "feed-a": grouped("feed-a", "a-old", baseline=True),
            "feed-b": grouped("feed-b", "b-old", baseline=True),
        }
        current = {
            "feed-a": grouped("feed-a", "a-new"),
            "feed-b": grouped("feed-b", "b-old"),
        }
        plan = self.plan(current, previous)
        self.assertEqual(plan["operation"], Operation.SCOPED_UPDATE)
        for member in members:
            decision = plan["sources"][member]
            self.assertEqual(decision["effectiveWork"], Operation.SCOPED_UPDATE)
            self.assertEqual(decision["atomicMergeGroup"], "fixture-city")
            self.assertEqual(decision["atomicMergeGroupMembers"], members)

    def test_group_zip_repack_is_noop_and_calendar_change_closes_group(self):
        members = ["feed-a", "feed-b"]

        def grouped(raw, *, baseline=False, **options):
            value = source(raw, baseline=baseline, sourceRole="external",
                           expectsSqlTripOwnership=True, mergeGroup="fixture-city",
                           mergeGroupMembers=members, **options)
            if baseline:
                value["operations"] = ["REUSE", "CALENDAR_ONLY", "SCOPED_UPDATE"]
                value["sqlOwnershipWitness"] = True
                value["publishedOutputEvidence"] = {
                    "scopedCapability": True,
                    "mergeGroupMembers": members,
                    "mergeGroupActiveMembers": members,
                    "mergeGroupOwnershipMembers": members,
                    "mergeGroupOwnershipVerified": True,
                }
            return value

        old_a = with_semantics(grouped("old-a", baseline=True), content="same-feed-members")
        old_b = with_semantics(grouped("old-b", baseline=True), content="same-feed-members")
        repacked_a = with_semantics(grouped("repacked-a"), content="same-feed-members")
        repacked_b = with_semantics(grouped("old-b"), content="same-feed-members")
        noop = self.plan({"feed-a": repacked_a, "feed-b": repacked_b},
                         {"feed-a": old_a, "feed-b": old_b})
        self.assertEqual(noop["operation"], Operation.NOOP)
        self.assertNotIn("atomicMergeGroup", noop["sources"]["feed-a"])

        current_a = grouped("old-a")
        current_b = grouped("old-b")
        current_a["dependencies"]["calendar"] = sha("calendar dependency changed")
        old_a = with_semantics(grouped("old-a", baseline=True), content="same-feed-members")
        old_b = with_semantics(grouped("old-b", baseline=True), content="same-feed-members")
        current_a = with_semantics(current_a, content="same-feed-members")
        current_b = with_semantics(current_b, content="same-feed-members")
        calendar = self.plan({"feed-a": current_a, "feed-b": current_b},
                             {"feed-a": old_a, "feed-b": old_b})
        self.assertEqual(calendar["operation"], Operation.CALENDAR_ONLY)
        self.assertEqual({row["effectiveWork"] for row in calendar["sources"].values()},
                         {Operation.CALENDAR_ONLY})

    def test_group_change_blocks_when_member_is_unavailable_or_baseline_capability_is_missing(self):
        members = ["feed-a", "feed-b"]

        def grouped(raw, *, baseline=False, **options):
            value = source(raw, baseline=baseline, sourceRole="external",
                           expectsSqlTripOwnership=True, mergeGroup="fixture-city",
                           mergeGroupMembers=members, **options)
            if baseline:
                value["operations"] = ["REUSE", "CALENDAR_ONLY", "SCOPED_UPDATE"]
                value["sqlOwnershipWitness"] = True
                value["publishedOutputEvidence"] = {
                    "scopedCapability": True,
                    "mergeGroupMembers": members,
                    "mergeGroupActiveMembers": members,
                    "mergeGroupOwnershipMembers": members,
                    "mergeGroupOwnershipVerified": True,
                }
            return value

        previous = {member: grouped(f"{member}-old", baseline=True) for member in members}
        candidate = {
            "feed-a": grouped("feed-a-new"),
        }
        unavailable = self.plan(candidate, previous, skippedSources={
            "feed-b": {"status": "skipped-unavailable", "classification": "optional", "reason": "offline"},
        })
        self.assertEqual(unavailable["operation"], Operation.FULL_REBUILD)
        self.assertTrue(any("atomic-merge-group-input-unavailable" in item for item in unavailable["blockers"]))

        previous["feed-b"]["operations"] = ["REUSE"]
        previous["feed-b"]["publishedOutputEvidence"]["scopedCapability"] = False
        blocked = self.plan({"feed-a": grouped("feed-a-new"), "feed-b": grouped("feed-b-old")}, previous)
        self.assertEqual(blocked["operation"], Operation.FULL_REBUILD)
        self.assertTrue(any("published-atomic-group-capability-missing:feed-b" in item
                            for item in blocked["blockers"]))

    def test_optional_group_member_recovery_is_a_group_scoped_add(self):
        members = ["feed-a", "feed-b"]

        def grouped(raw, *, baseline=False, **options):
            value = source(raw, baseline=baseline, sourceRole="external",
                           expectsSqlTripOwnership=True, mergeGroup="fixture-city",
                           mergeGroupMembers=members, **options)
            if baseline:
                value["operations"] = ["REUSE", "CALENDAR_ONLY", "SCOPED_UPDATE"]
                value["sqlOwnershipWitness"] = True
                value["publishedOutputEvidence"] = {
                    "scopedCapability": True,
                    "mergeGroupMembers": members,
                    "mergeGroupActiveMembers": ["feed-a"],
                    "mergeGroupOwnershipMembers": ["feed-a"],
                    "mergeGroupOwnershipVerified": True,
                }
            return value

        baseline = Manifest.parse(evidence({"feed-a": grouped("feed-a-old", baseline=True)},
                                            skippedSources={"feed-b": {
                                                "status": "skipped-unavailable", "classification": "optional",
                                                "reason": "no-cache",
                                            }}), baseline=True)
        candidate = Manifest.parse(evidence({
            "feed-a": grouped("feed-a-new"), "feed-b": grouped("feed-b-recovered"),
        }), baseline=False)
        plan = build_plan(candidate, baseline, {"feed-a"}, set())
        self.assertEqual(plan["operation"], Operation.SCOPED_UPDATE)
        self.assertEqual(plan["sources"]["feed-a"]["effectiveWork"], Operation.SCOPED_UPDATE)
        self.assertEqual(plan["sources"]["feed-b"]["effectiveWork"], Operation.ADD_SOURCE)

    def test_group_source_removal_is_never_a_scoped_capability(self):
        members = ["feed-a", "feed-b"]

        def grouped(raw, *, baseline=False, **options):
            value = source(raw, baseline=baseline, sourceRole="external",
                           expectsSqlTripOwnership=True, mergeGroup="fixture-city",
                           mergeGroupMembers=members, **options)
            if baseline:
                value["operations"] = ["REUSE", "CALENDAR_ONLY", "SCOPED_UPDATE", "REMOVE_SOURCE"]
                value["sqlOwnershipWitness"] = True
                value["publishedOutputEvidence"] = {
                    "scopedCapability": True,
                    "mergeGroupMembers": members,
                    "mergeGroupActiveMembers": members,
                    "mergeGroupOwnershipMembers": members,
                    "mergeGroupOwnershipVerified": True,
                }
            return value

        previous = {member: grouped(f"{member}-old", baseline=True) for member in members}
        plan = self.plan({"feed-a": grouped("feed-a-old")}, previous, removed={"feed-b"})
        self.assertEqual(plan["operation"], Operation.FULL_REBUILD)
        self.assertIn("feed-b:shared-merge-group-removal-not-supported", plan["fullRebuildReasons"])
