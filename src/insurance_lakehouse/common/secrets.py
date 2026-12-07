import os
from typing import Any

from insurance_lakehouse.common.exceptions import ConfigurationError
from insurance_lakehouse.common.logger import get_logger


logger = get_logger(__name__)


def _get_dbutils(spark: Any = None) -> Any | None:
    """Resolve Databricks dbutils across Serverless, classic clusters, and notebooks."""

    try:
        from databricks.sdk.runtime import dbutils as sdk_dbutils  # type: ignore

        if sdk_dbutils is not None:
            return sdk_dbutils
    except Exception:
        pass

    if spark is not None:
        try:
            from pyspark.dbutils import DBUtils  # type: ignore

            return DBUtils(spark)
        except Exception:
            pass

    try:
        import builtins

        return getattr(builtins, "dbutils", None)
    except Exception:
        return None


def resolve_secret(
    secret_scope: str | None,
    secret_key: str | None,
    env_var: str | None = None,
    spark: Any = None,
) -> str:
    """
    Resolve a secret value securely without storing credentials in code or config.

    Resolution order:
        1. Explicit environment variable (useful for local/CI execution).
        2. Databricks secret scope (backed by Databricks secrets or Azure Key Vault).
    """

    if env_var:
        env_value = os.getenv(env_var)
        if env_value:
            logger.info(
                "Resolved secret from environment variable '%s'.",
                env_var,
            )
            return env_value

    if not secret_scope or not secret_key:
        raise ConfigurationError(
            "Missing secret reference: both 'secret_scope' and 'secret_key' "
            "are required when the environment variable override is not set."
        )

    dbutils = _get_dbutils(spark)

    if dbutils is None:
        raise ConfigurationError(
            f"Unable to resolve secret '{secret_key}' from scope '{secret_scope}': "
            "Databricks dbutils is unavailable and environment variable "
            f"'{env_var or 'N/A'}' is not set."
        )

    try:
        secret_value = dbutils.secrets.get(scope=secret_scope, key=secret_key)
    except Exception as exc:
        raise ConfigurationError(
            f"Failed to retrieve secret '{secret_key}' from Databricks scope "
            f"'{secret_scope}'."
        ) from exc

    if not secret_value:
        raise ConfigurationError(
            f"Retrieved empty secret for key '{secret_key}' in scope '{secret_scope}'."
        )

    logger.info(
        "Resolved secret key '%s' from Databricks scope '%s'.",
        secret_key,
        secret_scope,
    )
    return secret_value
