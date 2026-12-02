import unittest

from cumar.config import DescriptorConfig, DescriptorRuleConfig, FilterConfig
from cumar.curation.filters import FILTER_REGISTRY, apply_filters
from cumar.schemas import CuratedMoleculeRecord, RecordStatus


def _curated(
    canonical_smiles: str = "CCO",
    descriptors: dict[str, float | int | bool | str | None] | None = None,
) -> CuratedMoleculeRecord:
    return CuratedMoleculeRecord(
        molecule_id=f"mol:{canonical_smiles}",
        source_membership=("PubChem",),
        primary_source="PubChem",
        canonical_smiles=canonical_smiles,
        inchikey="AAAAAAAAAAAAAA-BBBBBBBBBB-C",
        bemis_murcko_scaffold="",
        generic_scaffold="",
        descriptors={
            "molecular_weight": 150.0,
            "heavy_atom_count": 10,
            "logp": 1.0,
            "tpsa": 40.0,
            "hbd": 1,
            "hba": 1,
            "rotatable_bonds": 1,
            "ring_count": 1,
            "aromatic_ring_count": 1,
            "fraction_csp3": 0.5,
            "formal_charge": 0,
            "sa_score": 3.0,
            "qed": 0.7,
            "has_reactive_alert": False,
            "has_unstable_group": False,
            "annotation_status": "ok",
            "disallowed_elements": "",
            **(descriptors or {}),
        },
    )


class FilterTests(unittest.TestCase):
    def test_accepted_record_stays_accepted(self) -> None:
        result = apply_filters(_curated(), FilterConfig())

        self.assertEqual(result.filter_status, RecordStatus.ACCEPTED)
        self.assertIsNone(result.filter_reason)

    def test_filter_registry_order_preserves_first_failure(self) -> None:
        rule_names = tuple(rule.__name__ for rule in FILTER_REGISTRY)

        self.assertEqual(
            rule_names,
            (
                "_annotation_status_reason",
                "_validate_elements",
                "_missing_annotation_reason",
                "_descriptor_reason",
                "_alert_reason",
            ),
        )

    def test_descriptor_range_failure_rejects_with_reason(self) -> None:
        result = apply_filters(
            _curated(descriptors={"molecular_weight": 900.0}),
            FilterConfig(),
        )

        self.assertEqual(result.filter_status, RecordStatus.REJECTED)
        self.assertEqual(result.filter_reason, "molecular_weight_out_of_range")

    def test_new_descriptor_range_failure_rejects_with_reason(self) -> None:
        result = apply_filters(
            _curated(descriptors={"rotatable_bonds": 21}),
            FilterConfig(),
        )

        self.assertEqual(result.filter_status, RecordStatus.REJECTED)
        self.assertEqual(result.filter_reason, "rotatable_bonds_out_of_range")

    def test_one_sided_descriptor_bound_rejects_with_reason(self) -> None:
        descriptor_config = DescriptorConfig(
            rules={
                **DescriptorConfig().rules,
                "macrocycle_count": DescriptorRuleConfig(
                    enabled=True,
                    lower=None,
                    upper=0,
                ),
            }
        )

        result = apply_filters(
            _curated(descriptors={"macrocycle_count": 1}),
            FilterConfig(),
            descriptor_config,
        )

        self.assertEqual(result.filter_status, RecordStatus.REJECTED)
        self.assertEqual(result.filter_reason, "macrocycle_count_out_of_range")

    def test_unbounded_descriptor_is_not_required(self) -> None:
        record = _curated(descriptors={"mce18": None})

        result = apply_filters(record, FilterConfig())

        self.assertEqual(result.filter_status, RecordStatus.ACCEPTED)

    def test_disabled_descriptor_is_not_required(self) -> None:
        descriptor_config = DescriptorConfig(
            rules={
                **DescriptorConfig().rules,
                "molecular_weight": DescriptorRuleConfig(
                    enabled=False,
                    lower=100,
                    upper=800,
                ),
            }
        )

        result = apply_filters(
            _curated(descriptors={"molecular_weight": None}),
            FilterConfig(),
            descriptor_config,
        )

        self.assertEqual(result.filter_status, RecordStatus.ACCEPTED)

    def test_missing_descriptors_reject_with_reason(self) -> None:
        record = _curated(descriptors={})
        record = CuratedMoleculeRecord(
            molecule_id=record.molecule_id,
            source_membership=record.source_membership,
            primary_source=record.primary_source,
            canonical_smiles=record.canonical_smiles,
            inchikey=record.inchikey,
            bemis_murcko_scaffold=record.bemis_murcko_scaffold,
            generic_scaffold=record.generic_scaffold,
            descriptors={},
        )

        result = apply_filters(record, FilterConfig())

        self.assertEqual(result.filter_status, RecordStatus.REJECTED)
        self.assertEqual(result.filter_reason, "missing_annotation:annotation_status")

    def test_missing_single_descriptor_rejects_with_matching_key(self) -> None:
        record = _curated(descriptors={"hbd": None})

        result = apply_filters(record, FilterConfig())

        self.assertEqual(result.filter_status, RecordStatus.REJECTED)
        self.assertEqual(result.filter_reason, "missing_annotation:hbd")

    def test_missing_reactive_alert_rejects_only_when_filter_enabled(self) -> None:
        record = _curated(descriptors={"has_reactive_alert": None})

        rejected = apply_filters(record, FilterConfig(remove_reactive_alerts=True))
        accepted = apply_filters(record, FilterConfig(remove_reactive_alerts=False))

        self.assertEqual(rejected.filter_status, RecordStatus.REJECTED)
        self.assertEqual(rejected.filter_reason, "missing_annotation:has_reactive_alert")
        self.assertEqual(accepted.filter_status, RecordStatus.ACCEPTED)

    def test_missing_unstable_alert_rejects_only_when_filter_enabled(self) -> None:
        record = _curated(descriptors={"has_unstable_group": None})

        rejected = apply_filters(record, FilterConfig(remove_unstable_groups=True))
        accepted = apply_filters(record, FilterConfig(remove_unstable_groups=False))

        self.assertEqual(rejected.filter_status, RecordStatus.REJECTED)
        self.assertEqual(rejected.filter_reason, "missing_annotation:has_unstable_group")
        self.assertEqual(accepted.filter_status, RecordStatus.ACCEPTED)

    def test_disallowed_element_rejects(self) -> None:
        result = apply_filters(
            _curated("[Na+].CCO", descriptors={"disallowed_elements": "Na"}),
            FilterConfig(),
        )

        self.assertEqual(result.filter_status, RecordStatus.REJECTED)
        self.assertEqual(result.filter_reason, "disallowed_elements:Na")

    def test_rdkit_parse_exception_rejects_as_invalid_canonical_smiles(self) -> None:
        result = apply_filters(
            _curated("bad", descriptors={"annotation_status": "parse_failure"}),
            FilterConfig(),
        )

        self.assertEqual(result.filter_status, RecordStatus.REJECTED)
        self.assertEqual(result.filter_reason, "invalid_canonical_smiles")

    def test_reactive_alert_rejects_only_when_configured(self) -> None:
        record = _curated(descriptors={"has_reactive_alert": True})

        rejected = apply_filters(record, FilterConfig(remove_reactive_alerts=True))
        accepted = apply_filters(record, FilterConfig(remove_reactive_alerts=False))

        self.assertEqual(rejected.filter_reason, "reactive_alert")
        self.assertEqual(accepted.filter_status, RecordStatus.ACCEPTED)

    def test_unstable_group_rejects_only_when_configured(self) -> None:
        record = _curated(descriptors={"has_unstable_group": True})

        rejected = apply_filters(record, FilterConfig(remove_unstable_groups=True))
        accepted = apply_filters(record, FilterConfig(remove_unstable_groups=False))

        self.assertEqual(rejected.filter_reason, "unstable_group")
        self.assertEqual(accepted.filter_status, RecordStatus.ACCEPTED)

    def test_pains_is_not_rejected_by_default(self) -> None:
        result = apply_filters(
            _curated(descriptors={"has_pains": True}),
            FilterConfig(),
        )

        self.assertEqual(result.filter_status, RecordStatus.ACCEPTED)
