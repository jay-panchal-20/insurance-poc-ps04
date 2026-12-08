from __future__ import annotations

import re
import time
from pathlib import Path
from typing import TYPE_CHECKING, Any

from insurance_lakehouse.common.config_loader import load_config
from insurance_lakehouse.common.exceptions import ConfigurationError
from insurance_lakehouse.common.logger import get_logger, log_context

if TYPE_CHECKING:
    from pyspark.sql import SparkSession


logger = get_logger(__name__)

_SQL_TOKEN_PATTERN = re.compile(r"\$\{([A-Za-z0-9_]+)\}")


def render_gold_sql(
    sql_path: Path,
    config: dict[str, Any] | None = None,
) -> str:
    """Read a Gold SQL template and substitute catalog/schema variables."""

    if not sql_path.is_file():
        raise FileNotFoundError(
            f"Gold SQL file not found: {sql_path}"
        )

    sql_template = sql_path.read_text(encoding="utf-8").strip()

    if not sql_template:
        raise ValueError(
            f"Gold SQL file is empty: {sql_path.name}"
        )

    resolved_config = config if config is not None else load_config("dev")
    schemas = resolved_config.get("schemas", {})

    variables = {
        "catalog": resolved_config["catalog"],
        "silver_schema": schemas.get("silver", "silver"),
        "gold_schema": schemas.get("gold", "gold"),
    }

    def _replacer(match: re.Match[str]) -> str:
        token = match.group(1)
        if token not in variables or not variables[token]:
            raise ConfigurationError(
                f"Missing Gold SQL template variable '${{{token}}}' in {sql_path.name}."
            )
        return str(variables[token])

    rendered_sql = _SQL_TOKEN_PATTERN.sub(_replacer, sql_template)

    if _SQL_TOKEN_PATTERN.search(rendered_sql):
        raise ConfigurationError(
            f"Unresolved placeholder remains in Gold SQL file {sql_path.name}."
        )

    return rendered_sql


def execute_gold_sql(
    spark: SparkSession,
    sql_path: Path,
    config: dict[str, Any] | None = None,
) -> float:

    start_time = time.perf_counter()

    sql_query = render_gold_sql(sql_path=sql_path, config=config)

    view_match = re.search(
        r"CREATE\s+OR\s+REPLACE\s+VIEW\s+([^\s(]+)",
        sql_query,
        flags=re.IGNORECASE,
    )
    view_name = view_match.group(1) if view_match else sql_path.stem
    source_name = sql_path.stem.upper()

    with log_context(layer="GOLD", source=source_name):
        logger.info("SQL execution started")
        logger.info("SQL file: %s", sql_path.name)
        logger.info("Target: %s", view_name)
        try:
            spark.sql(sql_query)
        except Exception:
            duration = round(time.perf_counter() - start_time, 2)
            logger.exception("SQL execution failed after %.2f seconds", duration)
            raise

        duration = round(
            time.perf_counter() - start_time,
            2
        )

        logger.info("View created successfully")
        logger.info("Execution completed in %.2f seconds", duration)

    return duration
