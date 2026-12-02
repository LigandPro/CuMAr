"""Table-driven structural alert detection."""

from __future__ import annotations

from collections import defaultdict
import csv
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path

from rdkit import Chem

from cumar.config import FilterConfig


@dataclass(frozen=True)
class AlertMatch:
    """One matched SMARTS alert rule."""

    catalog: str
    description: str


@dataclass(frozen=True)
class SmartsAlertPattern:
    """One compiled SMARTS alert pattern."""

    rule_id: str
    rule_set: str
    description: str
    smarts: str
    pattern: Chem.Mol


@dataclass(frozen=True)
class AlertFlags:
    """Structural alert category flags for one molecule."""

    has_pains: bool
    has_reactive_alert: bool
    has_toxicophore_alert: bool
    has_unstable_group: bool


@dataclass(frozen=True)
class AlertSummary:
    """Alert flags plus compact audit metadata."""

    flags: AlertFlags
    matches: tuple[AlertMatch, ...]
    category_hit_counts: dict[str, int]
    rule_set_hit_counts: dict[str, int]
    category_reasons: dict[str, tuple[str, ...]]


DEFAULT_FILTER_CONFIG = FilterConfig()
DEFAULT_ALERT_RULES_PATH = Path(__file__).resolve().parents[1] / "data" / "all_smarts.csv"
def validate_alert_rule_categories(
    categories: dict[str, tuple[str, ...]],
    rules_path: Path | str = DEFAULT_ALERT_RULES_PATH,
) -> None:
    """Validate table-driven alert category selectors."""

    patterns = _patterns_for_path(_resolved_rules_path(rules_path))
    for category, selectors in categories.items():
        if not category:
            raise ValueError("Alert rule category names must not be empty")
        for selector in selectors:
            _rules_for_selector(patterns, selector)


def detect_alert_flags(
    molecule: Chem.Mol,
    config: FilterConfig | None = None,
) -> AlertFlags:
    """Detect configured alert category flags."""

    return detect_alert_summary(molecule, config).flags


def detect_alert_summary(
    molecule: Chem.Mol,
    config: FilterConfig | None = None,
) -> AlertSummary:
    """Detect alert flags and compact per-molecule audit metadata."""

    active_config = config or DEFAULT_FILTER_CONFIG
    categories = _effective_alert_rule_categories(active_config)
    patterns_by_category = _patterns_by_category(active_config, categories)
    category_counts: dict[str, int] = {}
    rule_set_counts: dict[str, int] = defaultdict(int)
    category_reasons: dict[str, list[str]] = defaultdict(list)
    matches: list[AlertMatch] = []
    seen_matches: set[tuple[str, str]] = set()

    for category, patterns in patterns_by_category.items():
        category_counts[category] = 0
        for pattern in patterns:
            if not molecule.HasSubstructMatch(pattern.pattern):
                continue
            category_counts[category] += 1
            rule_set_counts[pattern.rule_set] += 1
            if len(category_reasons[category]) < active_config.alert_metadata_max_reasons:
                category_reasons[category].append(pattern.description)
            match_key = (pattern.rule_set, pattern.description)
            if match_key in seen_matches:
                continue
            matches.append(
                AlertMatch(
                    catalog=pattern.rule_set,
                    description=pattern.description,
                )
            )
            seen_matches.add(match_key)

    return AlertSummary(
        flags=AlertFlags(
            has_pains=category_counts.get("pains", 0) > 0,
            has_reactive_alert=category_counts.get("reactive", 0) > 0,
            has_toxicophore_alert=category_counts.get("toxicophore", 0) > 0,
            has_unstable_group=category_counts.get("unstable", 0) > 0,
        ),
        matches=tuple(matches),
        category_hit_counts=dict(category_counts),
        rule_set_hit_counts=dict(rule_set_counts),
        category_reasons={
            category: tuple(reasons)
            for category, reasons in category_reasons.items()
        },
    )


def alert_summary_descriptor_extras(summary: AlertSummary) -> dict[str, object]:
    """Return compact alert audit metadata for descriptor extras."""

    return {
        "alert_match_count": len(summary.matches),
        "alert_category_hit_counts": summary.category_hit_counts,
        "alert_rule_set_hit_counts": summary.rule_set_hit_counts,
        "alert_category_reasons": {
            category: list(reasons)
            for category, reasons in summary.category_reasons.items()
        },
    }


def match_alerts(
    molecule: Chem.Mol,
    selectors: tuple[str, ...] | None = None,
    config: FilterConfig | None = None,
) -> tuple[AlertMatch, ...]:
    """Return matched table alert rules for configured selectors."""

    active_config = config or DEFAULT_FILTER_CONFIG
    if selectors is None:
        return detect_alert_summary(molecule, active_config).matches

    patterns = _patterns_for_selectors(active_config, selectors)
    return tuple(
        AlertMatch(catalog=pattern.rule_set, description=pattern.description)
        for pattern in patterns
        if molecule.HasSubstructMatch(pattern.pattern)
    )


def has_alert(
    molecule: Chem.Mol,
    selectors: tuple[str, ...],
    config: FilterConfig | None = None,
) -> bool:
    """Return whether a molecule matches any configured alert selector."""

    return bool(match_alerts(molecule, selectors, config))


def prewarm_alert_rules(config: FilterConfig | None = None) -> None:
    """Compile configured SMARTS alert rules in the current process."""

    active_config = config or DEFAULT_FILTER_CONFIG
    validate_alert_rule_categories(
        active_config.alert_rule_categories,
        active_config.alert_rules_path,
    )
    _patterns_by_category(active_config, active_config.alert_rule_categories)


def detect_pains(molecule: Chem.Mol, config: FilterConfig | None = None) -> bool:
    """Detect PAINS alerts."""

    return detect_alert_flags(molecule, config).has_pains


def detect_reactive_alerts(
    molecule: Chem.Mol,
    config: FilterConfig | None = None,
) -> bool:
    """Detect highly reactive structural alerts."""

    return detect_alert_flags(molecule, config).has_reactive_alert


def detect_toxicophore_alerts(
    molecule: Chem.Mol,
    config: FilterConfig | None = None,
) -> bool:
    """Detect toxicophore alerts."""

    return detect_alert_flags(molecule, config).has_toxicophore_alert


def detect_unstable_groups(
    molecule: Chem.Mol,
    config: FilterConfig | None = None,
) -> bool:
    """Detect unstable functional groups."""

    return detect_alert_flags(molecule, config).has_unstable_group


def _effective_alert_rule_categories(
    config: FilterConfig,
) -> dict[str, tuple[str, ...]]:
    return {
        str(category): tuple(str(selector) for selector in selectors)
        for category, selectors in config.alert_rule_categories.items()
    }


@lru_cache(maxsize=16)
def _patterns_for_path(rules_path: Path) -> tuple[SmartsAlertPattern, ...]:
    if not rules_path.exists():
        raise FileNotFoundError(f"SMARTS alert table is missing: {rules_path}")

    patterns: list[SmartsAlertPattern] = []
    with rules_path.open(newline="", encoding="utf-8") as file:
        for row_number, row in enumerate(csv.DictReader(file), start=2):
            rule_set = (row.get("rule_set_name") or "").strip()
            rule_id = (row.get("") or str(row_number)).strip()
            description = (row.get("description") or "").strip()
            smarts = (row.get("smarts") or "").strip()
            if not rule_set or not smarts:
                raise ValueError(f"Incomplete SMARTS alert row {row_number}")
            if not description:
                description = f"{rule_set}:{rule_id}"
            pattern = Chem.MolFromSmarts(smarts)
            if pattern is None:
                raise ValueError(
                    f"Invalid SMARTS alert row {row_number} "
                    f"{rule_set!r} {description!r}: {smarts}"
                )
            patterns.append(
                SmartsAlertPattern(
                    rule_id=rule_id,
                    rule_set=rule_set,
                    description=description,
                    smarts=smarts,
                    pattern=pattern,
                )
            )
    return tuple(patterns)


def _patterns_by_category(
    config: FilterConfig,
    categories: dict[str, tuple[str, ...]],
) -> dict[str, tuple[SmartsAlertPattern, ...]]:
    return {
        category: _patterns_for_selectors(config, selectors)
        for category, selectors in categories.items()
    }


def _patterns_for_selectors(
    config: FilterConfig,
    selectors: tuple[str, ...],
) -> tuple[SmartsAlertPattern, ...]:
    patterns = _patterns_for_path(_resolved_rules_path(config.alert_rules_path))
    selected: list[SmartsAlertPattern] = []
    seen_rule_ids: set[str] = set()
    for selector in selectors:
        for pattern in _rules_for_selector(patterns, selector):
            if pattern.rule_id in seen_rule_ids:
                continue
            selected.append(pattern)
            seen_rule_ids.add(pattern.rule_id)
    return tuple(selected)


def _rules_for_selector(
    patterns: tuple[SmartsAlertPattern, ...],
    selector: str,
) -> tuple[SmartsAlertPattern, ...]:
    rule_set, code_selector = _split_selector(selector)
    matches = tuple(
        pattern
        for pattern in patterns
        if pattern.rule_set == rule_set
        and _description_matches_code(pattern.description, code_selector)
    )
    if not matches:
        raise ValueError(f"Unknown SMARTS alert selector: {selector}")
    return matches


def _split_selector(selector: str) -> tuple[str, str | None]:
    selector = str(selector).strip()
    if not selector:
        raise ValueError("SMARTS alert selectors must not be empty")
    if ":" not in selector:
        return selector, None
    rule_set, code_selector = selector.split(":", maxsplit=1)
    rule_set = rule_set.strip()
    code_selector = code_selector.strip()
    if not rule_set or not code_selector:
        raise ValueError(f"Invalid SMARTS alert selector: {selector}")
    return rule_set, code_selector


def _description_matches_code(description: str, code_selector: str | None) -> bool:
    if code_selector is None:
        return True
    code = description.split(maxsplit=1)[0]
    if code_selector.endswith("*"):
        return code.startswith(code_selector[:-1])
    return code == code_selector


def _resolved_rules_path(path: Path | str) -> Path:
    rules_path = Path(path)
    if rules_path.is_absolute():
        return rules_path
    if rules_path.exists():
        return rules_path.resolve()
    packaged = Path(__file__).resolve().parents[1] / "data" / rules_path
    if packaged.exists():
        return packaged
    repo_relative = Path(__file__).resolve().parents[3] / rules_path
    if repo_relative.exists():
        return repo_relative
    return packaged
