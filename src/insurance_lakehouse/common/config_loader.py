import json
import os
import re
from importlib.resources import files
from pathlib import Path
from typing import Any

from insurance_lakehouse.common.exceptions import ConfigurationError


SUPPORTED_ENVIRONMENTS = ("dev", "uat", "prod")
_PLACEHOLDER_PATTERN = re.compile(r"^<[^<>]+>$")


def _is_placeholder(value: Any) -> bool:
    return isinstance(value, str) and bool(_PLACEHOLDER_PATTERN.match(value.strip()))


def _find_placeholders(obj: Any, prefix: str = "") -> list[str]:
    """Return dotted config paths that still contain unreplaced <PLACEHOLDER> strings."""

    found: list[str] = []

    if isinstance(obj, dict):
        for key, value in obj.items():
            path = f"{prefix}.{key}" if prefix else key
            found.extend(_find_placeholders(value, path))
    elif isinstance(obj, list):
        for idx, item in enumerate(obj):
            found.extend(_find_placeholders(item, f"{prefix}[{idx}]"))
    elif isinstance(obj, str) and "<" in obj and ">" in obj:
        if re.search(r"<[A-Z0-9_]+>", obj):
            found.append(prefix)

    return found


def _require_keys(data: dict[str, Any], keys: list[str], section: str) -> None:
    missing = [key for key in keys if key not in data or data[key] in (None, "")]
    if missing:
        raise ConfigurationError(
            f"Missing required configuration keys in '{section}': {missing}"
        )


def _apply_env_overrides(config: dict[str, Any]) -> None:
    """Allow environment-variable overrides for CI/CD and Databricks job parameters."""

    if os.getenv("INSURANCE_CATALOG"):
        config["catalog"] = os.environ["INSURANCE_CATALOG"].strip()

    schemas = config.setdefault("schemas", {})
    schema_overrides = {
        "raw": "INSURANCE_RAW_SCHEMA",
        "bronze": "INSURANCE_BRONZE_SCHEMA",
        "silver": "INSURANCE_SILVER_SCHEMA",
        "gold": "INSURANCE_GOLD_SCHEMA",
        "quarantine": "INSURANCE_QUARANTINE_SCHEMA",
        "dq_audit": "INSURANCE_DQ_AUDIT_SCHEMA",
    }
    for schema_key, env_var in schema_overrides.items():
        if os.getenv(env_var):
            schemas[schema_key] = os.environ[env_var].strip()

    storage = config.setdefault("storage", {})
    if os.getenv("INSURANCE_STORAGE_ACCOUNT"):
        account = os.environ["INSURANCE_STORAGE_ACCOUNT"].strip()
        storage["account_name"] = account
        container = os.getenv("INSURANCE_RAW_CONTAINER") or storage.get("raw_container", "raw")
        storage["raw_container"] = container
        env_name = config["environment"]
        base = f"abfss://{container}@{account}.dfs.core.windows.net"
        # Landing files (/vehicle, /policy) stay shared. Stream state is per environment.
        storage["raw_root"] = f"{base}/"
        storage["checkpoint_root"] = f"{base}/checkpoint/{env_name}/"
        storage["schema_root"] = f"{base}/checkpoint/{env_name}/schemas/"

    eventhub = config.setdefault("eventhub", {})
    if os.getenv("INSURANCE_EVENTHUB_NAMESPACE"):
        eventhub["namespace"] = os.environ["INSURANCE_EVENTHUB_NAMESPACE"].strip()
    if os.getenv("INSURANCE_EVENTHUB_SECRET_SCOPE"):
        eventhub["secret_scope"] = os.environ["INSURANCE_EVENTHUB_SECRET_SCOPE"].strip()


def _build_sources(config: dict[str, Any]) -> dict[str, Any]:
    """
    Build normalized Raw/Bronze source definitions from environment settings
    without duplicating storage/catalog/schema values across config files.
    """

    catalog = config["catalog"]
    schemas = config["schemas"]
    storage = config["storage"]
    eventhub = config["eventhub"]

    raw_schema = schemas["raw"]
    bronze_schema = schemas["bronze"]

    raw_root = storage["raw_root"].rstrip("/") + "/"
    checkpoint_root = storage["checkpoint_root"].rstrip("/") + "/"
    schema_root = storage["schema_root"].rstrip("/") + "/"

    cdc_eh = eventhub["cdc"]
    telematics_eh = eventhub["telematics"]

    return {
        "vehicle": {
            "source_type": "autoloader",
            "format": "json",
            "source_path": f"{raw_root}vehicle/",
            "schema_path": f"{schema_root}vehicle/",
            "checkpoint_path": f"{checkpoint_root}vehicle/",
            "target_table": f"{catalog}.{bronze_schema}.bronze_vehicle",
            "infer_column_types": True,
            "schema_evolution_mode": "addNewColumns",
            "multiline": True,
        },
        "policy": {
            "source_type": "autoloader",
            "header": True,
            "format": "csv",
            "source_path": f"{raw_root}policy/",
            "schema_path": f"{schema_root}policy/",
            "checkpoint_path": f"{checkpoint_root}policy/",
            "target_table": f"{catalog}.{bronze_schema}.bronze_policy_admin",
            "infer_column_types": True,
            "schema_evolution_mode": "addNewColumns",
            "multiline": True,
        },
        "cdc": {
            "source_type": "eventhub_kafka",
            "eventhub_namespace": eventhub["namespace"],
            "eventhub_name": cdc_eh["eventhub_name"],
            "consumer_group": cdc_eh.get("consumer_group"),
            "secret_scope": cdc_eh.get("secret_scope") or eventhub["secret_scope"],
            "secret_key": cdc_eh["secret_key"],
            "env_var": cdc_eh.get("env_var"),
            "starting_offsets": cdc_eh.get("starting_offsets", "earliest"),
            "raw_table": f"{catalog}.{raw_schema}.raw_cdc",
            "raw_checkpoint_path": cdc_eh.get(
                "raw_checkpoint_path", f"{checkpoint_root}raw_cdc/"
            ),
            "bronze_checkpoint_root": cdc_eh.get(
                "bronze_checkpoint_root", f"{checkpoint_root}bronze_cdc/"
            ),
            "operation_codes": {
                "delete": 1,
                "insert": 2,
                "update_before": 3,
                "update_after": 4,
            },
            "preserve_all_operations": True,
            "tables": {
                "dbo_claim": f"{catalog}.{bronze_schema}.bronze_claim_cdc",
                "dbo_premiumpayment": f"{catalog}.{bronze_schema}.bronze_premium_payment_cdc",
            },
        },
        "telematics": {
            "source_type": "eventhub_kafka",
            "eventhub_namespace": eventhub["namespace"],
            "eventhub_name": telematics_eh["eventhub_name"],
            "consumer_group": telematics_eh.get("consumer_group"),
            "secret_scope": telematics_eh.get("secret_scope") or eventhub["secret_scope"],
            "secret_key": telematics_eh["secret_key"],
            "env_var": telematics_eh.get("env_var"),
            "starting_offsets": telematics_eh.get("starting_offsets", "earliest"),
            "raw_table": f"{catalog}.{raw_schema}.raw_telematics",
            "raw_checkpoint_path": telematics_eh.get(
                "raw_checkpoint_path", f"{checkpoint_root}raw_telematics/"
            ),
            "bronze_table": f"{catalog}.{bronze_schema}.bronze_telematics",
            "bronze_checkpoint_path": telematics_eh.get(
                "bronze_checkpoint_path", f"{checkpoint_root}bronze_telematics/"
            ),
            "schema_config": "schemas/telematics_schema.json",
        },
    }


def validate_config(
    config: dict[str, Any],
    expected_environment: str | None = None,
    allow_placeholders: bool = False,
) -> None:
    """Validate structure, required keys, and placeholder substitution."""

    _require_keys(
        config,
        ["environment", "catalog", "schemas", "storage", "eventhub", "silver"],
        "root",
    )

    env = config["environment"]
    if env not in SUPPORTED_ENVIRONMENTS:
        raise ConfigurationError(
            f"Unsupported environment '{env}'. Expected one of {SUPPORTED_ENVIRONMENTS}."
        )

    if expected_environment and env != expected_environment:
        raise ConfigurationError(
            f"Environment mismatch. Expected '{expected_environment}', found '{env}'."
        )

    _require_keys(
        config["schemas"],
        ["raw", "bronze", "silver", "gold", "quarantine", "dq_audit"],
        "schemas",
    )
    _require_keys(
        config["storage"],
        ["account_name", "raw_container", "raw_root", "checkpoint_root", "schema_root"],
        "storage",
    )
    _require_keys(
        config["eventhub"],
        ["namespace", "secret_scope", "cdc", "telematics"],
        "eventhub",
    )
    _require_keys(
        config["eventhub"]["cdc"],
        ["eventhub_name", "secret_key"],
        "eventhub.cdc",
    )
    _require_keys(
        config["eventhub"]["telematics"],
        ["eventhub_name", "secret_key"],
        "eventhub.telematics",
    )
    _require_keys(
        config["silver"],
        ["date_dimension_start", "date_dimension_end"],
        "silver",
    )

    if not allow_placeholders:
        placeholders = _find_placeholders(config)
        if placeholders:
            raise ConfigurationError(
                "Unreplaced placeholder values found in configuration at: "
                f"{placeholders}. Configure environment JSON or environment variables."
            )


def load_config(
    environment: str = "dev",
    allow_placeholders: bool = False,
) -> dict[str, Any]:
    """Load, override, validate, and normalize configuration for the requested environment."""

    env_normalized = environment.lower().strip()
    if env_normalized not in SUPPORTED_ENVIRONMENTS:
        raise ConfigurationError(
            f"Unsupported environment '{environment}'. "
            f"Supported environments: {SUPPORTED_ENVIRONMENTS}"
        )

    config_path = os.getenv("INSURANCE_CONFIG_PATH")

    if config_path:
        file_path = Path(config_path)
    else:
        file_path = (
            files("insurance_lakehouse")
            .joinpath("config")
            .joinpath("environments")
            .joinpath(f"{env_normalized}.json")
        )

    if not file_path.is_file():
        raise ConfigurationError(f"Configuration file not found: {file_path}")

    try:
        with file_path.open("r", encoding="utf-8") as file:
            config: dict[str, Any] = json.load(file)
    except json.JSONDecodeError as exc:
        raise ConfigurationError(f"Invalid JSON configuration: {file_path}") from exc

    # Support legacy custom INSURANCE_CONFIG_PATH files that already provide 'sources'.
    if "sources" in config and "eventhub" not in config:
        _require_keys(config, ["environment", "catalog", "storage", "sources"], "root")
        if config["environment"] != env_normalized:
            raise ConfigurationError(
                f"Environment mismatch. Expected {env_normalized}, "
                f"found {config['environment']}"
            )
        return config

    _apply_env_overrides(config)
    validate_config(
        config,
        expected_environment=env_normalized,
        allow_placeholders=allow_placeholders,
    )

    if "sources" not in config:
        config["sources"] = _build_sources(config)

    return config
