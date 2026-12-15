"""Verify selection only includes declared and suitable scenarios."""

import unittest

from plan import CATALOG_PATH, ContractError, read_json, select


class ScenarioSelectionTest(unittest.TestCase):
    def test_catalog_preserves_the_expected_edition_matrix(self):
        catalog = read_json(CATALOG_PATH)
        self.assertEqual(3, len(select(catalog, ("op",), [])))
        self.assertEqual(2, len(select(catalog, ("cloud",), [])))

    def test_incompatible_or_duplicate_selections_are_rejected(self):
        catalog = read_json(CATALOG_PATH)
        with self.assertRaisesRegex(ContractError, "scenario_profile_mismatch"):
            select(catalog, ("cloud",), ["pipeline.target-protection"])
        with self.assertRaisesRegex(ContractError, "duplicate_scenario_selector"):
            select(catalog, ("op",), ["pipeline.full-cdc", "pipeline.full-cdc"])


if __name__ == "__main__":
    unittest.main()
