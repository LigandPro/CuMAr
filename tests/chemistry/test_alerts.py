import unittest

from rdkit import Chem

from cumar.chemistry.alerts import (
    alert_summary_descriptor_extras,
    detect_alert_summary,
    detect_alert_flags,
    detect_pains,
    detect_reactive_alerts,
    detect_toxicophore_alerts,
    detect_unstable_groups,
    match_alerts,
    prewarm_alert_rules,
    validate_alert_rule_categories,
)
from cumar.config import FilterConfig


class AlertTests(unittest.TestCase):
    def test_pains_detection_uses_configured_table_selectors(self) -> None:
        molecule = Chem.MolFromSmiles("CC(=O)Nc1ccc(N=Nc2ccccc2)cc1")

        self.assertTrue(detect_pains(molecule))
        self.assertFalse(
            detect_pains(
                molecule,
                FilterConfig(alert_rule_categories={"reactive": ("Glaxo:R*",)}),
            )
        )

    def test_reactive_detection_uses_configured_table_selectors(self) -> None:
        molecule = Chem.MolFromSmiles("CC(=O)Cl")

        self.assertTrue(detect_reactive_alerts(molecule))
        self.assertFalse(
            detect_reactive_alerts(
                molecule,
                FilterConfig(alert_rule_categories={"pains": ("PAINS",)}),
            )
        )

    def test_reactive_detection_uses_selected_glaxo_r_alerts(self) -> None:
        molecule = Chem.MolFromSmiles("CC(=O)Cl")

        self.assertTrue(
            detect_reactive_alerts(
                molecule,
                FilterConfig(
                    alert_rule_categories={"reactive": ("Glaxo:R*",)},
                ),
            )
        )

    def test_unstable_detection_uses_selected_glaxo_i_alerts(self) -> None:
        molecule = Chem.MolFromSmiles("CCS")

        self.assertTrue(
            detect_unstable_groups(
                molecule,
                FilterConfig(
                    alert_rule_categories={"unstable": ("Glaxo:I*",)},
                ),
            )
        )

    def test_toxicophore_detection_uses_selected_toxicophore_alerts(self) -> None:
        molecule = Chem.MolFromSmiles("CCN(C)N=O")

        self.assertTrue(
            detect_toxicophore_alerts(
                molecule,
                FilterConfig(
                    alert_rule_categories={"toxicophore": ("Toxicophore",)},
                ),
            )
        )

    def test_table_rule_categories_can_set_multiple_buckets(self) -> None:
        molecule = Chem.MolFromSmiles("CC(=O)Cl")
        config = FilterConfig(
            alert_rule_categories={
                "reactive": ("Glaxo:R*",),
                "unstable": ("Glaxo:R*",),
            },
        )

        flags = detect_alert_flags(molecule, config)

        self.assertTrue(flags.has_reactive_alert)
        self.assertTrue(flags.has_unstable_group)
        self.assertFalse(flags.has_pains)
        self.assertFalse(flags.has_toxicophore_alert)

    def test_boolean_helpers_match_detect_alert_flags(self) -> None:
        molecule = Chem.MolFromSmiles("CC(=O)Cl")
        config = FilterConfig(
            alert_rule_categories={"reactive": ("Glaxo:R*",)},
        )

        flags = detect_alert_flags(molecule, config)

        self.assertEqual(detect_pains(molecule, config), flags.has_pains)
        self.assertEqual(
            detect_reactive_alerts(molecule, config),
            flags.has_reactive_alert,
        )
        self.assertEqual(
            detect_toxicophore_alerts(molecule, config),
            flags.has_toxicophore_alert,
        )
        self.assertEqual(
            detect_unstable_groups(molecule, config),
            flags.has_unstable_group,
        )

    def test_match_alerts_returns_catalog_and_description(self) -> None:
        molecule = Chem.MolFromSmiles("CC(=O)Nc1ccc(N=Nc2ccccc2)cc1")

        matches = match_alerts(molecule, ("PAINS",))

        self.assertTrue(matches)
        self.assertEqual(matches[0].catalog, "PAINS")
        self.assertTrue(matches[0].description)

    def test_match_alerts_returns_table_rule_set_and_description(self) -> None:
        molecule = Chem.MolFromSmiles("CC(=O)Cl")

        matches = match_alerts(molecule, ("Glaxo:R*",))

        self.assertTrue(matches)
        self.assertEqual(matches[0].catalog, "Glaxo")
        self.assertTrue(matches[0].description.startswith("R"))

    def test_validate_alert_rule_categories_rejects_unknown_rule_set(self) -> None:
        with self.assertRaisesRegex(ValueError, "Unknown SMARTS alert selector"):
            validate_alert_rule_categories({"reactive": ("NOT_A_RULE_SET",)})

    def test_validate_alert_rule_categories_rejects_unknown_code_selector(self) -> None:
        with self.assertRaisesRegex(ValueError, "Unknown SMARTS alert selector"):
            validate_alert_rule_categories({"reactive": ("Glaxo:NOPE",)})

    def test_prewarm_alert_rules_compiles_configured_table_rules(self) -> None:
        prewarm_alert_rules(
            FilterConfig(alert_rule_categories={"reactive": ("Glaxo:R*",)})
        )

    def test_detect_alert_summary_returns_compact_metadata(self) -> None:
        molecule = Chem.MolFromSmiles("CC(=O)Cl")
        config = FilterConfig(
            alert_rule_categories={"reactive": ("Glaxo:R*", "Electrophilic")},
            alert_metadata_max_reasons=1,
        )

        summary = detect_alert_summary(molecule, config)
        extras = alert_summary_descriptor_extras(summary)

        self.assertTrue(summary.flags.has_reactive_alert)
        self.assertEqual(extras["alert_match_count"], len(summary.matches))
        self.assertGreater(extras["alert_category_hit_counts"]["reactive"], 0)
        self.assertGreater(extras["alert_rule_set_hit_counts"]["Glaxo"], 0)
        self.assertEqual(len(extras["alert_category_reasons"]["reactive"]), 1)


class PackagedAlertRulesTests(unittest.TestCase):
    def test_packaged_alert_rules_path_exists(self) -> None:
        from cumar.chemistry.alerts_table import DEFAULT_ALERT_RULES_PATH, _resolved_rules_path

        self.assertTrue(DEFAULT_ALERT_RULES_PATH.is_file())
        self.assertEqual(_resolved_rules_path("all_smarts.csv"), DEFAULT_ALERT_RULES_PATH)
