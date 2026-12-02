"""Hard filters and soft tagging policies."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import replace

from cumar.config import DescriptorConfig, FilterConfig
from cumar.schemas import CuratedMoleculeRecord, RecordStatus


REACTIVE_ALERT_KEY = "has_reactive_alert"
UNSTABLE_ALERT_KEY = "has_unstable_group"
ANNOTATION_STATUS_KEY = "annotation_status"
DISALLOWED_ELEMENTS_KEY = "disallowed_elements"
FilterRule = Callable[
    [CuratedMoleculeRecord, FilterConfig, DescriptorConfig],
    str | None,
]


def _accepted(record: CuratedMoleculeRecord) -> CuratedMoleculeRecord:
    return replace(
        record,
        filter_status=RecordStatus.ACCEPTED,
        filter_reason=None,
    )


def _rejected(record: CuratedMoleculeRecord, reason: str) -> CuratedMoleculeRecord:
    return replace(
        record,
        filter_status=RecordStatus.REJECTED,
        filter_reason=reason,
    )


def _annotation_status_reason(
    record: CuratedMoleculeRecord,
    config: FilterConfig,
    descriptor_config: DescriptorConfig,
) -> str | None:
    del config
    del descriptor_config
    status = record.descriptors.get(ANNOTATION_STATUS_KEY)
    if status is None:
        return f"missing_annotation:{ANNOTATION_STATUS_KEY}"
    if status == "parse_failure":
        return "invalid_canonical_smiles"
    return None


def _validate_elements(
    record: CuratedMoleculeRecord,
    config: FilterConfig,
    descriptor_config: DescriptorConfig,
) -> str | None:
    del config
    del descriptor_config
    disallowed = record.descriptors.get(DISALLOWED_ELEMENTS_KEY)
    if disallowed is None:
        return f"missing_annotation:{DISALLOWED_ELEMENTS_KEY}"
    if str(disallowed):
        return f"disallowed_elements:{disallowed}"
    return None


def _descriptor_reason(
    record: CuratedMoleculeRecord,
    config: FilterConfig,
    descriptor_config: DescriptorConfig,
) -> str | None:
    del config
    for descriptor_key, rule in descriptor_config.bounded_rules.items():
        value = record.descriptors.get(descriptor_key)
        if value is None:
            continue

        if _outside_bounds(value, lower=rule.lower, upper=rule.upper):
            return f"{descriptor_key}_out_of_range"
    return None


def _missing_annotation_reason(
    record: CuratedMoleculeRecord,
    config: FilterConfig,
    descriptor_config: DescriptorConfig,
) -> str | None:
    for descriptor_key in descriptor_config.bounded_rules:
        if record.descriptors.get(descriptor_key) is None:
            return f"missing_annotation:{descriptor_key}"

    if config.remove_reactive_alerts and record.descriptors.get(REACTIVE_ALERT_KEY) is None:
        return f"missing_annotation:{REACTIVE_ALERT_KEY}"
    if config.remove_unstable_groups and record.descriptors.get(UNSTABLE_ALERT_KEY) is None:
        return f"missing_annotation:{UNSTABLE_ALERT_KEY}"
    return None


def _alert_reason(
    record: CuratedMoleculeRecord,
    config: FilterConfig,
    descriptor_config: DescriptorConfig,
) -> str | None:
    del descriptor_config
    if config.remove_reactive_alerts and record.descriptors.get(REACTIVE_ALERT_KEY):
        return "reactive_alert"
    if config.remove_unstable_groups and record.descriptors.get(UNSTABLE_ALERT_KEY):
        return "unstable_group"
    return None


FILTER_REGISTRY: tuple[FilterRule, ...] = (
    _annotation_status_reason,
    _validate_elements,
    _missing_annotation_reason,
    _descriptor_reason,
    _alert_reason,
)


def apply_filters(
    record: CuratedMoleculeRecord,
    config: FilterConfig,
    descriptor_config: DescriptorConfig | None = None,
) -> CuratedMoleculeRecord:
    """Apply configured hard and soft filters to one curated record."""

    active_descriptor_config = descriptor_config or DescriptorConfig()
    for filter_rule in FILTER_REGISTRY:
        reason = filter_rule(record, config, active_descriptor_config)
        if reason is not None:
            return _rejected(record, reason)
    return _accepted(record)


def _outside_bounds(
    value: float | int,
    *,
    lower: float | None,
    upper: float | None,
) -> bool:
    if lower is not None and value < lower:
        return True
    if upper is not None and value > upper:
        return True
    return False
