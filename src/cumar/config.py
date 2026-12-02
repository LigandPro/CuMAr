"""Configuration contracts and loading helpers."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml
from cumar.chemistry.descriptors import DESCRIPTOR_NAMES

DEFAULT_OUTPUT_DIR = Path("outputs")
GLAXO_UNSTABLE_SELECTORS = (
    "Glaxo:I4",
    "Glaxo:I5",
    "Glaxo:I6",
    "Glaxo:I9",
    "Glaxo:I10",
    "Glaxo:I11",
    "Glaxo:I12",
    "Glaxo:I13",
    "Glaxo:I14",
    "Glaxo:I15",
    "Glaxo:I16",
)
DEFAULT_ALERT_RULE_CATEGORIES = {
    "pains": ("PAINS",),
    "reactive": ("Glaxo:R*",),
    "toxicophore": ("Toxicophore", "Genotoxic-Carcinogenicity"),
    "unstable": GLAXO_UNSTABLE_SELECTORS,
}
DEFAULT_DESCRIPTOR_RULES_PATH = Path("configs/descriptors_all.yaml")


@dataclass(frozen=True)
class DescriptorRuleConfig:
    """Calculation and filtering settings for one descriptor."""

    enabled: bool
    lower: float | None
    upper: float | None


def default_descriptor_rules() -> dict[str, DescriptorRuleConfig]:
    """Return default descriptor calculation and hard-filter settings."""

    no_bounds = DescriptorRuleConfig(enabled=True, lower=None, upper=None)
    rules = {
        name: no_bounds
        for name in DESCRIPTOR_NAMES
    }
    rules.update(
        {
            "molecular_weight": DescriptorRuleConfig(True, 100.0, 800.0),
            "heavy_atom_count": DescriptorRuleConfig(True, 5.0, 80.0),
            "logp": DescriptorRuleConfig(True, -3.0, 7.0),
            "tpsa": DescriptorRuleConfig(True, 0.0, 200.0),
            "hbd": DescriptorRuleConfig(True, 0.0, 8.0),
            "hba": DescriptorRuleConfig(True, 0.0, 15.0),
            "rotatable_bonds": DescriptorRuleConfig(True, 0.0, 20.0),
            "ring_count": DescriptorRuleConfig(True, 0.0, 20.0),
            "aromatic_ring_count": DescriptorRuleConfig(True, 0.0, 12.0),
            "fraction_csp3": DescriptorRuleConfig(True, 0.0, 1.0),
            "formal_charge": DescriptorRuleConfig(True, -2.0, 2.0),
            "sa_score": DescriptorRuleConfig(True, 0.0, 10.0),
            "qed": DescriptorRuleConfig(True, 0.0, 1.0),
        }
    )
    return dict(rules)


@dataclass(frozen=True)
class RunConfig:
    """Run-level pipeline settings."""

    name: str
    output_dir: Path
    seed: int = 42


@dataclass(frozen=True)
class ExecutionConfig:
    """Operational settings for large pipeline runs."""

    resume: bool = True
    force: bool = False
    chunk_size: int = 100_000
    batch_size: int = 1_000
    workers: int | None = None
    mp_start_method: str = "spawn"
    progress: bool = True
    scratch_dir: Path | None = None
    preflight_enabled: bool = True
    preflight_min_free_bytes: int = 0
    preflight_artifact_multiplier: float = 3.0
    duckdb_temp_dir: Path | None = None
    duckdb_memory_limit: str | None = None
    duckdb_threads: int | None = None


@dataclass(frozen=True)
class SourceConfig:
    """Input source configuration."""

    name: str
    path: Path
    format: str
    enabled: bool = True
    metadata: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class StandardizationConfig:
    """Chemistry standardization policy."""

    tautomer_canonicalization: bool = False
    keep_largest_fragment: bool = True
    neutralization: bool = True


@dataclass(frozen=True)
class FilterConfig:
    """Global chemistry filter thresholds."""

    allowed_elements: tuple[str, ...] = (
        "C",
        "H",
        "B",
        "N",
        "O",
        "F",
        "Si",
        "P",
        "S",
        "Cl",
        "Br",
        "I",
    )
    remove_reactive_alerts: bool = True
    remove_unstable_groups: bool = True
    tag_pains: bool = True
    alert_rules_path: Path = Path("all_smarts.csv")
    alert_rule_categories: dict[str, tuple[str, ...]] = field(
        default_factory=lambda: dict(DEFAULT_ALERT_RULE_CATEGORIES)
    )
    alert_metadata_max_reasons: int = 5
    emit_alert_metadata: bool = False


@dataclass(frozen=True)
class DescriptorConfig:
    """Descriptor calculation and hard-filter settings."""

    rules_path: Path = DEFAULT_DESCRIPTOR_RULES_PATH
    rules: dict[str, DescriptorRuleConfig] = field(default_factory=default_descriptor_rules)

    @property
    def active_names(self) -> tuple[str, ...]:
        return tuple(
            name
            for name in DESCRIPTOR_NAMES
            if self.rules[name].enabled
        )

    @property
    def bounded_rules(self) -> dict[str, DescriptorRuleConfig]:
        return {
            name: rule
            for name, rule in self.rules.items()
            if rule.enabled and (rule.lower is not None or rule.upper is not None)
        }


@dataclass(frozen=True)
class DeduplicationConfig:
    """Global molecule identity policy."""

    identity_key: str = "inchikey"
    partitions: int = 64
    target_records_per_partition: int | None = None
    max_records_per_partition: int | None = None
    max_writer_buffered_rows: int = 100_000
    partition_write_chunk_size: int = 10_000
    workers: int | None = None
    primary_source_priority: tuple[str, ...] = (
        "chembl",
        "zinc",
        "pubchem",
        "guacamol",
        "moses",
        "chemdiv",
        "molexp",
    )


@dataclass(frozen=True)
class SamplingConfig:
    """Dataset sampling and scaffold-capping policy."""

    target_size: int | None = None
    take_all_sources: tuple[str, ...] = ()
    source_shares: dict[str, float] = field(default_factory=dict)
    scaffold_caps: dict[str, int] = field(default_factory=dict)
    seed: int = 42
    strict_source_shares: bool = False


@dataclass(frozen=True)
class SplitConfig:
    """Train/validation/test split policy."""

    train: float = 0.95
    valid_random: float = 0.025
    valid_scaffold: float = 0.025
    test: float = 0.0
    counts: dict[str, int] | None = None


@dataclass(frozen=True)
class CurationConfig:
    """Curation-stage output settings."""

    rejected_record_columns: tuple[str, ...] = (
        "molecule_id",
        "primary_source",
        "canonical_smiles",
        "filter_status",
        "filter_reason",
    )


@dataclass(frozen=True)
class ReportingConfig:
    """Report generation settings."""

    mode: str = "standard"
    descriptor_sample_limit: int = 10_000
    quick_descriptor_records: int = 10_000
    scaffold_top_k: int = 100


@dataclass(frozen=True)
class PipelineConfig:
    """Complete CuMAr pipeline configuration."""

    run: RunConfig
    execution: ExecutionConfig = field(default_factory=ExecutionConfig)
    sources: tuple[SourceConfig, ...] = ()
    standardization: StandardizationConfig = field(default_factory=StandardizationConfig)
    filters: FilterConfig = field(default_factory=FilterConfig)
    descriptors: DescriptorConfig = field(default_factory=DescriptorConfig)
    deduplication: DeduplicationConfig = field(default_factory=DeduplicationConfig)
    sampling: SamplingConfig = field(default_factory=SamplingConfig)
    splitting: SplitConfig = field(default_factory=SplitConfig)
    curation: CurationConfig = field(default_factory=CurationConfig)
    reporting: ReportingConfig = field(default_factory=ReportingConfig)


def load_config(path: str | Path) -> PipelineConfig:
    """Load a pipeline config from YAML."""

    config_path = Path(path)
    data = yaml.safe_load(config_path.read_text(encoding="utf-8")) or {}
    if not isinstance(data, dict):
        raise ValueError("Pipeline config must be a YAML mapping")

    run_data = _mapping(data.get("run", {}), "run")
    run = RunConfig(
        name=str(run_data.get("name", config_path.stem)),
        output_dir=Path(run_data.get("output_dir", DEFAULT_OUTPUT_DIR)),
        seed=int(run_data.get("seed", 42)),
    )

    sources_data = data.get("sources", ())
    if isinstance(sources_data, dict):
        sources_iterable = [
            {"name": name, "path": source_path, "format": "auto"}
            for name, source_path in sources_data.items()
        ]
    elif isinstance(sources_data, list):
        sources_iterable = sources_data
    else:
        raise ValueError("sources must be a list of mappings or a mapping of name to path")

    sources = tuple(_source_config(item) for item in sources_iterable)

    sampling_data = _coerce_sampling_config(data.get("sampling", {}))
    if "seed" not in sampling_data:
        sampling_data["seed"] = run.seed

    descriptor_config = _descriptor_config(
        data.get("descriptors", {}),
        config_path=config_path,
    )

    config = PipelineConfig(
        run=run,
        execution=ExecutionConfig(**_coerce_execution_config(data.get("execution", {}))),
        sources=sources,
        standardization=StandardizationConfig(
            **_mapping(data.get("standardization", {}), "standardization")
        ),
        filters=FilterConfig(**_coerce_filter_config(data.get("filters", {}))),
        descriptors=descriptor_config,
        deduplication=DeduplicationConfig(
            **_coerce_deduplication_config(data.get("deduplication", {}))
        ),
        sampling=SamplingConfig(**sampling_data),
        splitting=_load_split_config(data.get("splitting", {})),
        curation=CurationConfig(
            **_coerce_tuple_fields(
                _mapping(data.get("curation", {}), "curation"),
                ("rejected_record_columns",),
            )
        ),
        reporting=ReportingConfig(**_coerce_reporting_config(data.get("reporting", {}))),
    )
    validate_config(config)
    return config



def validate_config(config: PipelineConfig) -> None:
    """Validate a loaded pipeline config."""

    if not config.run.name:
        raise ValueError("run.name must not be empty")
    if config.run.seed < 0:
        raise ValueError("run.seed must be nonnegative")
    if config.sampling.seed < 0:
        raise ValueError("sampling.seed must be nonnegative")
    if config.execution.chunk_size <= 0:
        raise ValueError("execution.chunk_size must be a positive integer")
    if config.execution.batch_size <= 0:
        raise ValueError("execution.batch_size must be a positive integer")
    if config.execution.workers is not None and config.execution.workers <= 0:
        raise ValueError("execution.workers must be a positive integer")
    if config.execution.mp_start_method not in {"spawn", "forkserver", "fork"}:
        raise ValueError(
            "execution.mp_start_method must be one of: spawn, forkserver, fork"
        )
    if config.execution.preflight_min_free_bytes < 0:
        raise ValueError("execution.preflight_min_free_bytes must be nonnegative")
    if config.execution.preflight_artifact_multiplier <= 0:
        raise ValueError("execution.preflight_artifact_multiplier must be positive")
    if config.execution.duckdb_threads is not None and config.execution.duckdb_threads <= 0:
        raise ValueError("execution.duckdb_threads must be a positive integer")
    if (
        config.execution.duckdb_memory_limit is not None
        and not config.execution.duckdb_memory_limit.strip()
    ):
        raise ValueError("execution.duckdb_memory_limit must not be empty")

    source_names: set[str] = set()
    for source in config.sources:
        if not source.name:
            raise ValueError("source.name must not be empty")
        key = source.name.lower()
        if key in source_names:
            raise ValueError(f"Duplicate source name: {source.name}")
        source_names.add(key)
        if not source.path:
            raise ValueError(f"source.path must not be empty for {source.name}")

    supported_identity_keys = {"canonical_smiles", "inchikey", "inchikey_first_block"}
    if config.deduplication.identity_key not in supported_identity_keys:
        supported = ", ".join(sorted(supported_identity_keys))
        raise ValueError(
            f"Unsupported deduplication identity_key "
            f"'{config.deduplication.identity_key}'. Supported: {supported}"
        )
    if config.deduplication.partitions <= 0:
        raise ValueError("deduplication.partitions must be a positive integer")
    if (
        config.deduplication.target_records_per_partition is not None
        and config.deduplication.target_records_per_partition <= 0
    ):
        raise ValueError(
            "deduplication.target_records_per_partition must be a positive integer"
        )
    if (
        config.deduplication.max_records_per_partition is not None
        and config.deduplication.max_records_per_partition <= 0
    ):
        raise ValueError(
            "deduplication.max_records_per_partition must be a positive integer"
        )
    if config.deduplication.max_writer_buffered_rows <= 0:
        raise ValueError("deduplication.max_writer_buffered_rows must be a positive integer")
    if config.deduplication.partition_write_chunk_size <= 0:
        raise ValueError(
            "deduplication.partition_write_chunk_size must be a positive integer"
        )
    if (
        config.deduplication.workers is not None
        and config.deduplication.workers <= 0
    ):
        raise ValueError("deduplication.workers must be a positive integer")
    effective_partition_write_chunk_size = min(
        config.execution.chunk_size,
        config.deduplication.partition_write_chunk_size,
    )
    if config.deduplication.max_writer_buffered_rows < effective_partition_write_chunk_size:
        raise ValueError(
            "deduplication.max_writer_buffered_rows must be >= the effective "
            "deduplication partition write chunk size"
        )

    validate_split_config(config.splitting)

    _validate_descriptor_config(config.descriptors)
    if config.filters.alert_metadata_max_reasons < 0:
        raise ValueError("filters.alert_metadata_max_reasons must be nonnegative")
    if not isinstance(config.filters.emit_alert_metadata, bool):
        raise ValueError("filters.emit_alert_metadata must be a boolean")
    for category, selectors in config.filters.alert_rule_categories.items():
        if not category:
            raise ValueError("filters.alert_rule_categories names must not be empty")
        if not selectors:
            raise ValueError(
                f"filters.alert_rule_categories.{category} must not be empty"
            )
    _validate_alert_rule_categories(config.filters)

    if config.sampling.target_size is not None and config.sampling.target_size < 0:
        raise ValueError("sampling.target_size must be nonnegative")
    normalized_take_all_sources = {
        source.lower()
        for source in config.sampling.take_all_sources
    }
    if any(not source.strip() for source in config.sampling.take_all_sources):
        raise ValueError("sampling.take_all_sources must not contain empty source names")
    if len(normalized_take_all_sources) != len(config.sampling.take_all_sources):
        raise ValueError("sampling.take_all_sources must not contain duplicates")
    shared_take_all_sources = normalized_take_all_sources & {
        source.lower()
        for source in config.sampling.source_shares
    }
    if shared_take_all_sources:
        source_text = ", ".join(sorted(shared_take_all_sources))
        raise ValueError(
            "sampling.take_all_sources must not overlap sampling.source_shares: "
            f"{source_text}"
        )
    if any(share < 0 for share in config.sampling.source_shares.values()):
        raise ValueError("sampling.source_shares must be nonnegative")
    if any(cap <= 0 for cap in config.sampling.scaffold_caps.values()):
        raise ValueError("sampling.scaffold_caps must be positive integers")
    if config.reporting.mode not in {"quick", "standard", "full"}:
        raise ValueError("reporting.mode must be one of: quick, standard, full")
    if config.reporting.descriptor_sample_limit <= 0:
        raise ValueError("reporting.descriptor_sample_limit must be a positive integer")
    if config.reporting.quick_descriptor_records <= 0:
        raise ValueError("reporting.quick_descriptor_records must be a positive integer")
    if config.reporting.scaffold_top_k <= 0:
        raise ValueError("reporting.scaffold_top_k must be a positive integer")
    _validate_rejected_record_columns(config.curation.rejected_record_columns)


def _mapping(value: object, name: str) -> dict[str, Any]:
    if value is None:
        return {}
    if not isinstance(value, dict):
        raise ValueError(f"{name} must be a mapping")
    return dict(value)


def _source_config(value: object) -> SourceConfig:
    data = _mapping(value, "source")
    try:
        name = str(data["name"])
        path = Path(data["path"])
    except KeyError as error:
        raise ValueError(f"source is missing required field: {error.args[0]}") from error
    return SourceConfig(
        name=name,
        path=path,
        format=str(data.get("format", "auto")),
        enabled=bool(data.get("enabled", True)),
        metadata=_mapping(data.get("metadata", {}), "source.metadata"),
    )


def _coerce_tuple_fields(
    data: dict[str, Any],
    tuple_fields: tuple[str, ...],
) -> dict[str, Any]:
    coerced = dict(data)
    for field_name in tuple_fields:
        if field_name in coerced:
            coerced[field_name] = tuple(coerced[field_name])
    return coerced


def _coerce_execution_config(value: object) -> dict[str, Any]:
    data = _mapping(value, "execution")
    if data.get("mp_start_method") is not None:
        data["mp_start_method"] = str(data["mp_start_method"]).strip().lower()
    if data.get("scratch_dir") is not None:
        data["scratch_dir"] = Path(data["scratch_dir"])
    if data.get("preflight_min_free_bytes") is not None:
        data["preflight_min_free_bytes"] = int(data["preflight_min_free_bytes"])
    if data.get("preflight_artifact_multiplier") is not None:
        data["preflight_artifact_multiplier"] = float(
            data["preflight_artifact_multiplier"]
        )
    if data.get("duckdb_temp_dir") is not None:
        data["duckdb_temp_dir"] = Path(data["duckdb_temp_dir"])
    if data.get("duckdb_memory_limit") is not None:
        data["duckdb_memory_limit"] = str(data["duckdb_memory_limit"])
    if data.get("duckdb_threads") is not None:
        data["duckdb_threads"] = int(data["duckdb_threads"])
    return data


def _coerce_deduplication_config(value: object) -> dict[str, Any]:
    data = _coerce_tuple_fields(
        _mapping(value, "deduplication"),
        ("primary_source_priority",),
    )
    for field_name in (
        "partitions",
        "target_records_per_partition",
        "max_records_per_partition",
        "max_writer_buffered_rows",
        "partition_write_chunk_size",
        "workers",
    ):
        if data.get(field_name) is not None:
            data[field_name] = int(data[field_name])
    return data


def _coerce_reporting_config(value: object) -> dict[str, Any]:
    data = _mapping(value, "reporting")
    if data.get("mode") is not None:
        data["mode"] = str(data["mode"])
    if data.get("descriptor_sample_limit") is not None:
        data["descriptor_sample_limit"] = int(data["descriptor_sample_limit"])
    if data.get("quick_descriptor_records") is not None:
        data["quick_descriptor_records"] = int(data["quick_descriptor_records"])
    if data.get("scaffold_top_k") is not None:
        data["scaffold_top_k"] = int(data["scaffold_top_k"])
    return data


def _coerce_filter_config(value: object) -> dict[str, Any]:
    data = _mapping(value, "filters")
    if data.get("alert_rules_path") is not None:
        data["alert_rules_path"] = Path(data["alert_rules_path"])
    if data.get("alert_metadata_max_reasons") is not None:
        data["alert_metadata_max_reasons"] = int(data["alert_metadata_max_reasons"])
    if data.get("emit_alert_metadata") is not None and not isinstance(
        data["emit_alert_metadata"],
        bool,
    ):
        raise ValueError("filters.emit_alert_metadata must be a boolean")
    categories = _mapping(
        data.get("alert_rule_categories", DEFAULT_ALERT_RULE_CATEGORIES),
        "filters.alert_rule_categories",
    )
    data["alert_rule_categories"] = {
        str(category): _coerce_string_tuple(selectors)
        for category, selectors in categories.items()
    }
    return _coerce_tuple_fields(data, ("allowed_elements",))


def _descriptor_config(value: object, *, config_path: Path) -> DescriptorConfig:
    data = _mapping(value, "descriptors")
    rules_path = Path(data.get("rules_path", DEFAULT_DESCRIPTOR_RULES_PATH))
    resolved_rules_path = _resolve_config_path(rules_path, config_path=config_path)
    rules = _load_descriptor_rules(resolved_rules_path)
    overrides = _mapping(data.get("overrides", {}), "descriptors.overrides")
    for name, override in overrides.items():
        descriptor_name = str(name)
        if descriptor_name not in rules:
            raise ValueError(f"Unknown descriptor override: {descriptor_name}")
        rules[descriptor_name] = _descriptor_rule_config(
            override,
            name=f"descriptors.overrides.{descriptor_name}",
        )
    return DescriptorConfig(rules_path=resolved_rules_path, rules=rules)


def _resolve_config_path(path: Path, *, config_path: Path) -> Path:
    if path.is_absolute():
        return path
    if path.exists():
        return path
    return config_path.parent / path


def _load_descriptor_rules(path: Path) -> dict[str, DescriptorRuleConfig]:
    if not path.exists():
        raise FileNotFoundError(f"Descriptor rules file does not exist: {path}")
    data = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    root = _mapping(data, "descriptor rules")
    raw_rules = _mapping(root.get("descriptors", root), "descriptor rules")
    rules = {
        str(name): _descriptor_rule_config(
            value,
            name=f"descriptor rule {name}",
        )
        for name, value in raw_rules.items()
    }
    _validate_descriptor_rule_names(rules)
    return rules


def _descriptor_rule_config(value: object, *, name: str) -> DescriptorRuleConfig:
    data = _mapping(value, name)
    missing = {"enabled", "lower", "upper"} - set(data)
    if missing:
        missing_text = ", ".join(sorted(missing))
        raise ValueError(f"{name} is missing required field(s): {missing_text}")
    enabled = data["enabled"]
    if not isinstance(enabled, bool):
        raise ValueError(f"{name}.enabled must be a boolean")
    return DescriptorRuleConfig(
        enabled=enabled,
        lower=_optional_float(data["lower"], f"{name}.lower"),
        upper=_optional_float(data["upper"], f"{name}.upper"),
    )


def _optional_float(value: object, name: str) -> float | None:
    if value is None:
        return None
    if isinstance(value, bool):
        raise ValueError(f"{name} must be numeric or null")
    try:
        return float(value)
    except (TypeError, ValueError) as error:
        raise ValueError(f"{name} must be numeric or null") from error


def _validate_descriptor_config(config: DescriptorConfig) -> None:
    _validate_descriptor_rule_names(config.rules)
    for name, rule in config.rules.items():
        if rule.lower is not None and rule.upper is not None and rule.lower > rule.upper:
            raise ValueError(f"descriptors.{name} lower bound must be <= upper bound")
    if not config.active_names:
        raise ValueError("At least one descriptor must be enabled")


def _validate_descriptor_rule_names(rules: dict[str, DescriptorRuleConfig]) -> None:
    expected = set(DESCRIPTOR_NAMES)
    actual = set(rules)
    unknown = sorted(actual - expected)
    if unknown:
        unknown_text = ", ".join(unknown)
        raise ValueError(f"Unknown descriptor rule(s): {unknown_text}")
    missing = sorted(expected - actual)
    if missing:
        missing_text = ", ".join(missing)
        raise ValueError(f"Missing descriptor rule(s): {missing_text}")


def _validate_alert_rule_categories(config: FilterConfig) -> None:
    from cumar.chemistry.alerts_table import validate_alert_rule_categories

    validate_alert_rule_categories(
        config.alert_rule_categories,
        config.alert_rules_path,
    )


def _coerce_string_tuple(value: object) -> tuple[str, ...]:
    if isinstance(value, str):
        return (value,)
    if not isinstance(value, Iterable):
        raise ValueError("Expected a string or iterable of strings")
    return tuple(str(item) for item in value)


def _coerce_sampling_config(value: object) -> dict[str, Any]:
    data = _mapping(value, "sampling")
    if "take_all_sources" in data:
        data["take_all_sources"] = _coerce_string_tuple(data["take_all_sources"])
    if "source_shares" in data:
        data["source_shares"] = {
            str(source): float(share)
            for source, share in _mapping(data["source_shares"], "sampling.source_shares").items()
        }
    if "scaffold_caps" in data:
        data["scaffold_caps"] = {
            str(source): int(cap)
            for source, cap in _mapping(data["scaffold_caps"], "sampling.scaffold_caps").items()
        }
    return data


def _validate_rejected_record_columns(columns: tuple[str, ...]) -> None:
    if not columns:
        raise ValueError("curation.rejected_record_columns must not be empty")
    allowed = {
        "molecule_id",
        "source_membership",
        "primary_source",
        "canonical_smiles",
        "inchikey",
        "bemis_murcko_scaffold",
        "generic_scaffold",
        "source",
        "source_original_id",
        "raw_smiles",
        "standardized_smiles",
        "inchi",
        "inchikey_first_block",
        "filter_status",
        "filter_reason",
        "split",
        "descriptor_extras",
        "sampling_rank",
        "source_key",
        "scaffold_key",
        *DESCRIPTOR_NAMES,
        "has_pains",
        "has_reactive_alert",
        "has_toxicophore_alert",
        "has_unstable_group",
        "annotation_status",
        "disallowed_elements",
    }
    unknown = sorted(set(columns) - allowed)
    if unknown:
        unknown_text = ", ".join(unknown)
        raise ValueError(f"Unknown curation.rejected_record_columns: {unknown_text}")


def _load_split_config(value: object) -> SplitConfig:
    data = _mapping(value, "splitting")
    if "counts" in data and set(data) != {"counts"}:
        raise ValueError("splitting.counts cannot be combined with split ratios")
    return SplitConfig(**data)


def validate_split_config(config: SplitConfig) -> None:
    """Validate legacy ratios or absolute holdout counts."""
    if config.counts is not None:
        allowed = {"valid_random", "valid_scaffold", "test", "test_random", "test_scaffold"}
        if not isinstance(config.counts, dict) or set(config.counts) - allowed:
            raise ValueError("Unknown absolute holdout split")
        if any(type(value) is not int or value < 0 for value in config.counts.values()):
            raise ValueError("Split counts must be nonnegative integers")
        if (config.train, config.valid_random, config.valid_scaffold, config.test) != (0.95, 0.025, 0.025, 0.0):
            raise ValueError("Absolute counts cannot be combined with split ratios")
        return
    ratios = (config.train, config.valid_random, config.valid_scaffold, config.test)
    if any(ratio < 0 for ratio in ratios):
        raise ValueError("Split ratios must be nonnegative")
    if abs(sum(ratios) - 1.0) > 1e-6:
        raise ValueError("Split ratios must sum to 1.0")
