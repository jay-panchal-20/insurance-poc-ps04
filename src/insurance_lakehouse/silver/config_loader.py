
import json
import logging
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)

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


class ConfigurationError(Exception):
    """Raised when a Silver configuration is invalid."""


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
    config_directory: str | Path | None = None
) -> dict[str, Any]:
    """
    Load and validate a Silver JSON configuration.

    Example:
        load_configuration("policy_admin")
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

    validate_configuration(config)

    return config
