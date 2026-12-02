"""Structural alert detection."""

from __future__ import annotations

from rdkit import Chem

from cumar.chemistry import alerts_table as _alerts_table
from cumar.config import FilterConfig

AlertFlags = _alerts_table.AlertFlags
AlertMatch = _alerts_table.AlertMatch
AlertSummary = _alerts_table.AlertSummary
SmartsAlertPattern = _alerts_table.SmartsAlertPattern
DEFAULT_FILTER_CONFIG = FilterConfig()


def validate_alert_rule_categories(
    rule_categories: dict[str, tuple[str, ...]],
    config: FilterConfig | None = None,
) -> None:
    """Validate table-driven alert category selectors."""

    active_config = config or DEFAULT_FILTER_CONFIG
    _alerts_table.validate_alert_rule_categories(
        rule_categories,
        active_config.alert_rules_path,
    )

def detect_alert_flags(
    molecule: Chem.Mol,
    config: FilterConfig | None = None,
) -> AlertFlags:
    """Detect all configured alert categories with one catalog pass."""

    return _alerts_table.detect_alert_flags(molecule, config)


def detect_alert_summary(
    molecule: Chem.Mol,
    config: FilterConfig | None = None,
) -> AlertSummary:
    """Detect configured alert categories and compact metadata."""

    return _alerts_table.detect_alert_summary(molecule, config)


def alert_summary_descriptor_extras(
    summary: AlertSummary,
) -> dict[str, int | dict[str, int] | dict[str, tuple[str, ...]]]:
    """Return descriptor extras for alert summary metadata."""

    return _alerts_table.alert_summary_descriptor_extras(summary)


def match_alerts(
    molecule: Chem.Mol,
    catalog_names: tuple[str, ...] | None = None,
    config: FilterConfig | None = None,
) -> tuple[AlertMatch, ...]:
    """Return SMARTS table matches for configured catalogs."""

    return _alerts_table.match_alerts(molecule, catalog_names, config)


def has_alert(
    molecule: Chem.Mol,
    catalog_names: tuple[str, ...],
    config: FilterConfig | None = None,
) -> bool:
    """Return whether a molecule matches any configured alert catalog."""

    return _alerts_table.has_alert(molecule, catalog_names, config)


def prewarm_alert_rules(config: FilterConfig | None = None) -> None:
    """Compile configured SMARTS alert rules in the current process."""

    _alerts_table.prewarm_alert_rules(config)


def detect_pains(molecule: Chem.Mol, config: FilterConfig | None = None) -> bool:
    """Detect PAINS alerts."""

    return _alerts_table.detect_pains(molecule, config)


def detect_reactive_alerts(
    molecule: Chem.Mol,
    config: FilterConfig | None = None,
) -> bool:
    """Detect highly reactive structural alerts."""

    return _alerts_table.detect_reactive_alerts(molecule, config)


def detect_toxicophore_alerts(
    molecule: Chem.Mol,
    config: FilterConfig | None = None,
) -> bool:
    """Detect toxicophore alerts."""

    return _alerts_table.detect_toxicophore_alerts(molecule, config)


def detect_unstable_groups(
    molecule: Chem.Mol,
    config: FilterConfig | None = None,
) -> bool:
    """Detect unstable functional groups."""

    return _alerts_table.detect_unstable_groups(molecule, config)
