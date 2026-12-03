
import json
import os
from pathlib import Path
from importlib.resources import files
from typing import Any

from insurance_lakehouse.common.exceptions import ConfigurationError


def load_config(environment: str = "dev") -> dict[str, Any]:

    config_path = os.getenv("INSURANCE_CONFIG_PATH")

    if config_path:
        file_path = Path(config_path)
    else:
        file_path = (
            files("insurance_lakehouse")
            .joinpath("config")
            .joinpath("batch_ingestion_config.json")
        )

    if not file_path.is_file():
        raise ConfigurationError(
            f"Configuration file not found: {file_path}"
        )

    try:
        with file_path.open("r", encoding="utf-8") as file:
            config = json.load(file)

    except json.JSONDecodeError as exc:
        raise ConfigurationError(
            f"Invalid JSON configuration: {file_path}"
        ) from exc

    required_keys = [
        "environment",
        "catalog",
        "storage",
        "sources"
    ]

    missing_keys = [
        key for key in required_keys
        if key not in config
    ]

    if missing_keys:
        raise ConfigurationError(
            f"Missing configuration keys: {missing_keys}"
        )

    if config["environment"] != environment:
        raise ConfigurationError(
            f"Environment mismatch. Expected {environment}, "
            f"found {config['environment']}"
        )

    return config
