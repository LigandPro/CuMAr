import unittest
from unittest.mock import patch

from cumar.chemistry.alerts import AlertFlags, AlertSummary, AlertMatch
from cumar.config import DescriptorConfig, DescriptorRuleConfig, FilterConfig
from cumar.curation.filters import apply_filters
from cumar.pipelines.annotate import _annotate_record
from cumar.schemas import CuratedMoleculeRecord, RecordStatus


class AnnotationParallelismTests(unittest.TestCase):
    def test_annotate_record_keeps_record_when_rdkit_raises(self) -> None:
        record = CuratedMoleculeRecord(
            molecule_id="mol:bad",
            source_membership=("pubchem",),
            primary_source="pubchem",
            canonical_smiles="bad",
            inchikey="AAAAAAAAAAAAAA-BBBBBBBBBB-C",
            bemis_murcko_scaffold="",
            generic_scaffold="",
        )

        with patch(
            "cumar.pipelines.annotate.Chem.MolFromSmiles",
            side_effect=RuntimeError("bad molecule"),
        ):
            annotated = _annotate_record(record, FilterConfig(), DescriptorConfig())

        self.assertEqual(annotated.descriptors, {"annotation_status": "parse_failure"})

    def test_annotation_failure_is_rejected_by_filtering(self) -> None:
        record = CuratedMoleculeRecord(
            molecule_id="mol:ethanol",
            source_membership=("pubchem",),
            primary_source="pubchem",
            canonical_smiles="CCO",
            inchikey="LFQSCWFLJHTTHZ-UHFFFAOYSA-N",
            bemis_murcko_scaffold="",
            generic_scaffold="",
        )

        with patch(
            "cumar.pipelines.annotate.Chem.MolFromSmiles",
            side_effect=RuntimeError("annotation failed"),
        ):
            annotated = _annotate_record(record, FilterConfig(), DescriptorConfig())
        filtered = apply_filters(annotated, FilterConfig())

        self.assertEqual(filtered.filter_status, RecordStatus.REJECTED)
        self.assertEqual(filtered.filter_reason, "invalid_canonical_smiles")

    def test_annotate_record_detects_alert_summary_once(self) -> None:
        record = CuratedMoleculeRecord(
            molecule_id="mol:ethanol",
            source_membership=("pubchem",),
            primary_source="pubchem",
            canonical_smiles="CCO",
            inchikey="LFQSCWFLJHTTHZ-UHFFFAOYSA-N",
            bemis_murcko_scaffold="",
            generic_scaffold="",
        )

        with patch(
            "cumar.pipelines.annotate.detect_alert_summary",
            return_value=AlertSummary(
                flags=AlertFlags(
                    has_pains=True,
                    has_reactive_alert=False,
                    has_toxicophore_alert=True,
                    has_unstable_group=False,
                ),
                matches=(AlertMatch(catalog="PAINS", description="test"),),
                category_hit_counts={"pains": 1, "toxicophore": 1},
                rule_set_hit_counts={"PAINS": 1},
                category_reasons={"pains": ("test",)},
            ),
        ) as detect_summary:
            annotated = _annotate_record(record, FilterConfig(), DescriptorConfig())

        self.assertEqual(detect_summary.call_count, 1)
        self.assertTrue(annotated.descriptors["has_pains"])
        self.assertFalse(annotated.descriptors["has_reactive_alert"])
        self.assertTrue(annotated.descriptors["has_toxicophore_alert"])
        self.assertFalse(annotated.descriptors["has_unstable_group"])
        self.assertNotIn("alert_category_hit_counts", annotated.descriptors)
        self.assertNotIn("alert_match_count", annotated.descriptors)

    def test_annotate_record_emits_alert_metadata_when_configured(self) -> None:
        record = CuratedMoleculeRecord(
            molecule_id="mol:ethanol",
            source_membership=("pubchem",),
            primary_source="pubchem",
            canonical_smiles="CCO",
            inchikey="LFQSCWFLJHTTHZ-UHFFFAOYSA-N",
            bemis_murcko_scaffold="",
            generic_scaffold="",
        )

        with patch(
            "cumar.pipelines.annotate.detect_alert_summary",
            return_value=AlertSummary(
                flags=AlertFlags(
                    has_pains=True,
                    has_reactive_alert=False,
                    has_toxicophore_alert=True,
                    has_unstable_group=False,
                ),
                matches=(AlertMatch(catalog="PAINS", description="test"),),
                category_hit_counts={"pains": 1, "toxicophore": 1},
                rule_set_hit_counts={"PAINS": 1},
                category_reasons={"pains": ("test",)},
            ),
        ):
            annotated = _annotate_record(
                record,
                FilterConfig(emit_alert_metadata=True),
                DescriptorConfig(),
            )

        self.assertEqual(
            annotated.descriptors["alert_category_hit_counts"],
            {"pains": 1, "toxicophore": 1},
        )
        self.assertEqual(annotated.descriptors["alert_match_count"], 1)

    def test_annotate_record_skips_disabled_descriptors(self) -> None:
        record = CuratedMoleculeRecord(
            molecule_id="mol:ethanol",
            source_membership=("pubchem",),
            primary_source="pubchem",
            canonical_smiles="CCO",
            inchikey="LFQSCWFLJHTTHZ-UHFFFAOYSA-N",
            bemis_murcko_scaffold="",
            generic_scaffold="",
        )
        descriptor_config = DescriptorConfig(
            rules={
                **DescriptorConfig().rules,
                "mce18": DescriptorRuleConfig(
                    enabled=False,
                    lower=None,
                    upper=None,
                ),
            }
        )

        annotated = _annotate_record(record, FilterConfig(), descriptor_config)

        self.assertIn("molecular_weight", annotated.descriptors)
        self.assertNotIn("mce18", annotated.descriptors)


if __name__ == "__main__":
    unittest.main()
