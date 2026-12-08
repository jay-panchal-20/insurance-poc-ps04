
import json
from insurance_lakehouse.common.logger import get_logger
import re
from pathlib import Path
from typing import Any

from insurance_lakehouse.common.config_loader import load_config as load_env_config
from insurance_lakehouse.common.exceptions import (
    ConfigurationError as BaseConfigurationError,
)

logger = get_logger(__name__)

_TEMPLATE_TOKEN_PATTERN = re.compile(r"\$\{([A-Za-z0-9_]+)\}")

# Supported transformation functions
SUPPORTED_TRANSFORMS = {
    "TRIM",
    "CAST_DATE",
    "CAST_STRING",
    "CAST_INT",
    "CAST_DECIMAL_18_2",
    "NULL_IF_NA"
}

# Supported target types
SUPPORTED_TARGET_TYPES = {
    "DIMENSION",
    "FACT"
}

# Supported SCD strategies
SUPPORTED_SCD_TYPES = {1, 2}


class ConfigurationError(BaseConfigurationError):
    """Raised when a Silver configuration is invalid."""


def build_silver_template_variables(env_config: dict[str, Any]) -> dict[str, str]:
    """Build template substitution mapping from an environment configuration."""

    schemas = env_config.get("schemas", {})
    storage = env_config.get("storage", {})
    silver_cfg = env_config.get("silver", {})

    checkpoint_root = str(storage.get("checkpoint_root", "")).rstrip("/")
    if checkpoint_root:
        checkpoint_root = f"{checkpoint_root}/"

    silver_telematics_checkpoint = (
        silver_cfg.get("telematics_checkpoint_path")
        or (f"{checkpoint_root}silver_telematics/" if checkpoint_root else "")
    )

    variables = {
        "catalog": env_config.get("catalog", ""),
        "raw_schema": schemas.get("raw", "raw"),
        "bronze_schema": schemas.get("bronze", "bronze"),
        "silver_schema": schemas.get("silver", "silver"),
        "gold_schema": schemas.get("gold", "gold"),
        "quarantine_schema": schemas.get("quarantine", "quarantine"),
        "dq_audit_schema": schemas.get("dq_audit", "dq_audit"),
        "checkpoint_root": checkpoint_root,
        "silver_telematics_checkpoint_path": silver_telematics_checkpoint,
        "streaming_trigger_interval": silver_cfg.get(
            "streaming_trigger_interval", "30 seconds"
        ),
    }

    return {key: str(value) for key, value in variables.items()}


def resolve_silver_placeholders(
    obj: Any,
    env_config: dict[str, Any],
) -> Any:
    """Recursively resolve ${var} placeholders in Silver config objects."""

    variables = build_silver_template_variables(env_config)

    def _substitute(value: Any, path: str = "") -> Any:
        if isinstance(value, dict):
            return {
                k: _substitute(v, f"{path}.{k}" if path else k)
                for k, v in value.items()
            }
        if isinstance(value, list):
            return [
                _substitute(item, f"{path}[{idx}]")
                for idx, item in enumerate(value)
            ]
        if isinstance(value, str):
            def _replacer(match: re.Match[str]) -> str:
                token = match.group(1)
                resolved = variables.get(token)
                if not resolved:
                    raise ConfigurationError(
                        f"Missing value for Silver config placeholder '${{{token}}}' "
                        f"at '{path}'."
                    )
                return resolved

            rendered = _TEMPLATE_TOKEN_PATTERN.sub(_replacer, value)
            if _TEMPLATE_TOKEN_PATTERN.search(rendered):
                raise ConfigurationError(
                    f"Unresolved placeholder remains at '{path}': {rendered}"
                )
            return rendered
        return value

    return _substitute(obj)


def resolve_silver_target_table(
    source_config: dict[str, Any],
    target_config: dict[str, Any],
    env_config: dict[str, Any] | None = None,
) -> str:
    """Resolve fully qualified Silver target table from config or environment."""

    configured_table = target_config.get("table") or target_config.get("target_table")
    if configured_table:
        return configured_table

    if env_config:
        catalog = env_config["catalog"]
        silver_schema = env_config["schemas"]["silver"]
    else:
        source_table = source_config.get("source", {}).get("table", "")
        catalog = source_table.split(".")[0] if "." in source_table else "insurance_catalog"
        silver_schema = (
            source_config.get("_resolved_schemas", {}).get("silver")
            or "silver"
        )

    return f"{catalog}.{silver_schema}.{target_config['name']}"


def validate_configuration(config: dict[str, Any]) -> None:
    """
    Validate the structure and supported values
    of a Silver source configuration.
    """

    required_sections = [
        "config_version",
        "source",
        "processing",
        "data_quality",
        "quarantine",
        "audit",
        "targets"
    ]

    for section in required_sections:
        if section not in config:
            raise ConfigurationError(
                f"Missing required configuration section: {section}"
            )

    source = config["source"]

    for field in ["name", "table", "source_type"]:
        if not source.get(field):
            raise ConfigurationError(
                f"Missing required source property: {field}"
            )

    targets = config["targets"]

    if not isinstance(targets, list):
        raise ConfigurationError("'targets' must be a list")

    target_names = set()

    for target in targets:

        name = target.get("name")

        if not name:
            raise ConfigurationError("Target name is missing")

        if name in target_names:
            raise ConfigurationError(
                f"Duplicate target configuration: {name}"
            )

        target_names.add(name)

        target_type = target.get("type")

        if target_type not in SUPPORTED_TARGET_TYPES:
            raise ConfigurationError(
                f"Unsupported target type '{target_type}' in {name}"
            )

        if not target.get("business_key"):
            raise ConfigurationError(
                f"Business key is missing in {name}"
            )

        if target_type == "DIMENSION":

            scd_type = target.get("scd_type")

            if scd_type not in SUPPORTED_SCD_TYPES:
                raise ConfigurationError(
                    f"Unsupported SCD type in {name}: {scd_type}"
                )

            if not target.get("surrogate_key"):
                raise ConfigurationError(
                    f"Surrogate key is missing in {name}"
                )

        attributes = target.get("attributes", {})

        for attribute_name, attribute_config in attributes.items():

            transform = attribute_config.get("transform")

            if transform not in SUPPORTED_TRANSFORMS:
                raise ConfigurationError(
                    f"Unsupported transformation '{transform}' "
                    f"for {name}.{attribute_name}"
                )

            if not attribute_config.get("source_column"):
                raise ConfigurationError(
                    f"Source column missing for "
                    f"{name}.{attribute_name}"
                )

    logger.info(
        "Configuration validation successful for source: %s",
        source["name"]
    )


def load_configuration(
    config_name: str,
    config_directory: str | Path | None = None,
    env_config: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """
    Load, resolve environment placeholders, and validate a Silver JSON configuration.

    Example:
        load_configuration("policy_admin", env_config=config)
    """

    if not config_name.endswith(".json"):
        config_name = f"{config_name}.json"

    if config_directory is None:
        project_root = Path(__file__).resolve().parents[1]

        config_directory = (
            project_root / "config" / "silver" / "sources"
        )

    config_path = Path(config_directory) / config_name

    if not config_path.exists():
        raise ConfigurationError(
            f"Configuration file not found: {config_path}"
        )

    try:
        with config_path.open("r", encoding="utf-8") as file:
            config = json.load(file)

    except json.JSONDecodeError as exc:
        raise ConfigurationError(
            f"Invalid JSON in {config_name}: {exc}"
        ) from exc

    resolved_env = env_config if env_config is not None else load_env_config("dev")
    config = resolve_silver_placeholders(config, resolved_env)
    config["_resolved_schemas"] = dict(resolved_env.get("schemas", {}))

    validate_configuration(config)

    return config
