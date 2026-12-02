"""Count reports for pipeline stages."""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterable
from collections.abc import Mapping


def count_by_source(records: Iterable[object]) -> dict[str, int]:
    """Count records by source."""

    return _count_by_attribute(records, "source")


def count_by_status(records: Iterable[object]) -> dict[str, int]:
    """Count records by processing status."""

    counter: Counter[str] = Counter()
    for record in records:
        for attribute in ("standardization_status", "filter_status"):
            if hasattr(record, attribute):
                value = getattr(record, attribute)
                if hasattr(value, "value"):
                    value = value.value
                counter[str(value)] += 1
                break
    return dict(sorted(counter.items()))


def count_by_primary_source(records: Iterable[object]) -> dict[str, int]:
    """Count curated records by primary source."""

    return _count_by_attribute(records, "primary_source")


def count_by_split(records: Iterable[object]) -> dict[str, int]:
    """Count curated records by split label."""

    return _count_by_attribute(records, "split")


def count_by_reason(records: Iterable[object]) -> dict[str, int]:
    """Count records by rejection or failure reason."""

    counter: Counter[str] = Counter()
    for record in records:
        reason = getattr(record, "standardization_reason", None)
        if reason is None:
            reason = getattr(record, "filter_reason", None)
        if reason:
            counter[str(reason)] += 1
    return dict(sorted(counter.items()))


def summarize_rejections(records: Iterable[object]) -> dict[str, object]:
    """Summarize rejected or failed records by reason and filter category."""

    return _summarize_rejection_reasons(
        reason
        for record in records
        if (reason := _record_reason(record))
    )


def summarize_rejection_reason_counts(
    reason_counts: Mapping[str, int],
) -> dict[str, object]:
    """Summarize pre-counted rejection or failure reasons."""

    category_counts: Counter[str] = Counter()
    disallowed_element_counts: Counter[str] = Counter()
    descriptor_filter_counts: Counter[str] = Counter()
    alert_filter_counts: Counter[str] = Counter()
    standardization_failure_counts: Counter[str] = Counter()
    normalized_reason_counts: Counter[str] = Counter()

    total = 0
    for reason, count in reason_counts.items():
        if count <= 0:
            continue
        total += count
        _update_rejection_counters(
            reason,
            normalized_reason_counts,
            category_counts,
            disallowed_element_counts,
            descriptor_filter_counts,
            alert_filter_counts,
            standardization_failure_counts,
            count=count,
        )

    return _rejection_summary(
        total,
        normalized_reason_counts,
        category_counts,
        disallowed_element_counts,
        descriptor_filter_counts,
        alert_filter_counts,
        standardization_failure_counts,
    )


def summarize_record_counts(records: Iterable[object]) -> dict[str, object]:
    """Summarize common record counts in one streaming pass."""

    source_counts: Counter[str] = Counter()
    status_counts: Counter[str] = Counter()
    primary_source_counts: Counter[str] = Counter()
    split_counts: Counter[str] = Counter()
    reason_counts: Counter[str] = Counter()
    category_counts: Counter[str] = Counter()
    disallowed_element_counts: Counter[str] = Counter()
    descriptor_filter_counts: Counter[str] = Counter()
    alert_filter_counts: Counter[str] = Counter()
    standardization_failure_counts: Counter[str] = Counter()
    total = 0
    rejected_total = 0

    for record in records:
        total += 1
        _increment_attribute(source_counts, record, "source")
        _increment_status(status_counts, record)
        _increment_attribute(primary_source_counts, record, "primary_source")
        _increment_attribute(split_counts, record, "split")
        reason = _record_reason(record)
        if reason:
            rejected_total += 1
            _update_rejection_counters(
                reason,
                reason_counts,
                category_counts,
                disallowed_element_counts,
                descriptor_filter_counts,
                alert_filter_counts,
                standardization_failure_counts,
            )

    return {
        "total": total,
        "by_source": dict(sorted(source_counts.items())),
        "by_status": dict(sorted(status_counts.items())),
        "by_primary_source": dict(sorted(primary_source_counts.items())),
        "by_split": dict(sorted(split_counts.items())),
        "by_reason": dict(sorted(reason_counts.items())),
        "rejection_summary": _rejection_summary(
            rejected_total,
            reason_counts,
            category_counts,
            disallowed_element_counts,
            descriptor_filter_counts,
            alert_filter_counts,
            standardization_failure_counts,
        ),
    }


def _summarize_rejection_reasons(reasons: Iterable[str]) -> dict[str, object]:
    reason_counts: Counter[str] = Counter()
    category_counts: Counter[str] = Counter()
    disallowed_element_counts: Counter[str] = Counter()
    descriptor_filter_counts: Counter[str] = Counter()
    alert_filter_counts: Counter[str] = Counter()
    standardization_failure_counts: Counter[str] = Counter()

    total = 0
    for reason in reasons:
        total += 1
        _update_rejection_counters(
            reason,
            reason_counts,
            category_counts,
            disallowed_element_counts,
            descriptor_filter_counts,
            alert_filter_counts,
            standardization_failure_counts,
        )

    return _rejection_summary(
        total,
        reason_counts,
        category_counts,
        disallowed_element_counts,
        descriptor_filter_counts,
        alert_filter_counts,
        standardization_failure_counts,
    )


def _update_rejection_counters(
    reason: str,
    reason_counts: Counter[str],
    category_counts: Counter[str],
    disallowed_element_counts: Counter[str],
    descriptor_filter_counts: Counter[str],
    alert_filter_counts: Counter[str],
    standardization_failure_counts: Counter[str],
    *,
    count: int = 1,
) -> None:
    reason_counts[reason] += count
    category = _reason_category(reason)
    category_counts[category] += count

    if reason.startswith("disallowed_elements:"):
        elements = reason.split(":", maxsplit=1)[1]
        for element in elements.split(","):
            if element:
                disallowed_element_counts[element] += count
    elif category == "descriptor_filter":
        descriptor_filter_counts[reason.removesuffix("_out_of_range")] += count
    elif category == "structural_alert_filter":
        alert_filter_counts[reason] += count
    elif category == "standardization_failure":
        standardization_failure_counts[reason] += count


def _rejection_summary(
    total: int,
    reason_counts: Counter[str],
    category_counts: Counter[str],
    disallowed_element_counts: Counter[str],
    descriptor_filter_counts: Counter[str],
    alert_filter_counts: Counter[str],
    standardization_failure_counts: Counter[str],
) -> dict[str, object]:
    return {
        "total_rejected": total,
        "by_reason": dict(sorted(reason_counts.items())),
        "by_category": dict(sorted(category_counts.items())),
        "descriptor_filters": dict(sorted(descriptor_filter_counts.items())),
        "structural_alert_filters": dict(sorted(alert_filter_counts.items())),
        "allowed_element_filter": {
            "total": category_counts.get("allowed_element_filter", 0),
            "disallowed_elements": dict(sorted(disallowed_element_counts.items())),
        },
        "standardization_failures": dict(sorted(standardization_failure_counts.items())),
    }


def _increment_attribute(counter: Counter[str], record: object, attribute: str) -> None:
    if not hasattr(record, attribute):
        return
    value = getattr(record, attribute)
    if value is None:
        return
    if hasattr(value, "value"):
        value = value.value
    counter[str(value)] += 1


def _increment_status(counter: Counter[str], record: object) -> None:
    for attribute in ("standardization_status", "filter_status"):
        if hasattr(record, attribute):
            value = getattr(record, attribute)
            if hasattr(value, "value"):
                value = value.value
            counter[str(value)] += 1
            return


def _count_by_attribute(records: Iterable[object], attribute: str) -> dict[str, int]:
    counter: Counter[str] = Counter()
    for record in records:
        if not hasattr(record, attribute):
            continue
        value = getattr(record, attribute)
        if value is None:
            continue
        if hasattr(value, "value"):
            value = value.value
        counter[str(value)] += 1
    return dict(sorted(counter.items()))


def _record_reason(record: object) -> str | None:
    reason = getattr(record, "standardization_reason", None)
    if reason is None:
        reason = getattr(record, "filter_reason", None)
    return str(reason) if reason else None


def _reason_category(reason: str) -> str:
    if reason.startswith("disallowed_elements:"):
        return "allowed_element_filter"
    if reason.endswith("_out_of_range"):
        return "descriptor_filter"
    if reason in {"reactive_alert", "unstable_group"}:
        return "structural_alert_filter"
    if reason in {
        "invalid_canonical_smiles",
        "empty_smiles",
        "reaction_smiles",
        "parse_failure",
        "empty_molecule",
        "radical",
        "empty_standardized_molecule",
        "non_organic",
    } or reason.startswith(("standardization_failure:", "inchi_failure:")):
        return "standardization_failure"
    return "other"
