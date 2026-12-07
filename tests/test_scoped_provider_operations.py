"""Family-based scoped SQLite capability tests.

Created by Anton on 2026-12-07.
"""

import unittest
from collections import Counter
from pathlib import Path

from scripts.artifact_reuse_evidence import source_matrix
from scripts.bootstrap_incremental_baseline import source_role
from scripts.incremental_unified_sqlite import source_registry
from scripts.scoped_provider_operations import classify_sql_adapter, configured_family
from scripts.verified_upstream_manifest import configured_inputs


ROOT = Path(__file__).resolve().parents[1]


class ScopedProviderOperationTests(unittest.TestCase):
    def test_all_configured_inputs_have_an_explicit_importer_or_generator_family(self):
        rows = list(source_matrix(ROOT))
        self.assertEqual(len(rows), 115)
        self.assertEqual(len({row["sourceID"] for row in rows}), 115)
        self.assertTrue(all(row["importerFamily"] != "importer:external-unclassified" for row in rows))

        counts = Counter(row["importerFamily"] for row in rows)
        self.assertEqual(counts["importer:external-isolated-v1"], 61)
        self.assertEqual(counts["importer:external-shared-merge-group"], 37)
        self.assertEqual(counts["importer:external-agency-filtered"], 1)
        self.assertEqual(counts["importer:external-composite"], 1)
        self.assertEqual(counts["importer:austrian-source-v1"], 8)
        self.assertEqual(counts["importer:germany-canonical-v1"], 1)
        self.assertEqual(sum(row["scopedImplementation"] == "supported" for row in rows), 59)

    def test_isolated_family_is_config_derived_and_special_families_fail_closed(self):
        registry = source_registry(ROOT)
        inputs = configured_inputs(ROOT)
        observed = {}
        for provider in ("cta-chicago", "stm-montreal", "poland-poznan", "poland-pila"):
            role, _ = source_role(provider, inputs[provider])
            observed[provider] = classify_sql_adapter(registry[provider], role)
            self.assertTrue(observed[provider]["implementationSupported"], provider)
            self.assertEqual(observed[provider]["importerFamily"], "external-isolated-v1")

        for provider in ("wmata-bus", "mbta-boston", "mta-ny-nyct-bus", "511-bay-area", "kyiv"):
            role, _ = source_role(provider, inputs[provider])
            result = classify_sql_adapter(registry[provider], role)
            self.assertFalse(result["implementationSupported"], provider)
            self.assertTrue(result["reasons"], provider)

        for provider in ("germany", "vor", "ooevv"):
            role, _ = source_role(provider, inputs[provider])
            result = classify_sql_adapter(registry[provider], role)
            self.assertTrue(result["sqliteImporterSupported"], provider)
            self.assertFalse(result["implementationSupported"], provider)
            self.assertIn("incremental-provider-artifact-family-not-integrated", result["reasons"])

    def test_source_matrix_distinguishes_implementation_local_and_production_evidence(self):
        rows = {row["sourceID"]: row for row in source_matrix(ROOT)}
        chicago = rows["cta-chicago"]
        self.assertEqual(chicago["scopedImplementation"], "supported")
        self.assertEqual(chicago["sqliteImporter"], "implemented")
        self.assertIn("identifierPrefix=cta-chicago:", chicago["namespace"])
        self.assertIn("provider_entities", chicago["ownershipRequirement"])
        self.assertIn("affected city", chicago["sharedDependencies"])
        self.assertEqual(chicago["localEquivalence"], "family-fixture-verified; not provider-specific")
        self.assertEqual(chicago["productionEvidence"], "unverified; published baseline proof required")
        self.assertIn("only when ownership", chicago["scopedUpdate"])

        poland = rows["poland-pila"]
        self.assertEqual(poland["scopedImplementation"], "supported")
        self.assertEqual(poland["productionEvidence"], "unverified; published baseline proof required")
        self.assertEqual(poland["role"], "external")
        self.assertEqual(poland["availabilityPolicy"], "optional")
        finland = rows["finland-hsl"]
        self.assertIn("mergeGroup=finland", finland["sharedDependencies"])
        self.assertEqual(finland["scopedImplementation"], "unsupported")
        germany = rows["germany"]
        self.assertEqual(germany["sqliteImporter"], "implemented")
        self.assertEqual(germany["scopedImplementation"], "unsupported")
        self.assertIn("generator-owned namespace", rows["rnv"]["namespace"])

    def test_pila_and_suwalki_remain_optional_and_removal_is_not_a_family_capability(self):
        registry = source_registry(ROOT)
        inputs = configured_inputs(ROOT)
        for provider in ("poland-pila", "poland-suwalki"):
            role, _ = source_role(provider, inputs[provider])
            self.assertEqual(inputs[provider]["source"]["classification"], "optional")
            self.assertTrue(classify_sql_adapter(registry[provider], role)["implementationSupported"])
            row = next(item for item in source_matrix(ROOT) if item["sourceID"] == provider)
            self.assertNotIn("REMOVE_SOURCE", row["scopedUpdate"])

    def test_every_registered_sql_import_family_has_a_nonempty_classification(self):
        inputs = configured_inputs(ROOT)
        registry = source_registry(ROOT)
        for provider, payload in inputs.items():
            role, sql = source_role(provider, payload)
            config = registry.get(provider, {"kind": "unclassified"})
            family = configured_family(payload, role, config)
            with self.subTest(provider=provider):
                self.assertTrue(family)
                if sql:
                    self.assertNotEqual(family, "importer:external-unclassified")


if __name__ == "__main__":
    unittest.main()
