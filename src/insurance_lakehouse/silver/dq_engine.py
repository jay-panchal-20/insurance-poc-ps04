
from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from insurance_lakehouse.common.logger import (
    bind_log_context,
    get_logger,
    reset_log_context,
)
from insurance_lakehouse.silver.rule_evaluator import (
    evaluate_data_quality,
)

logger = get_logger(__name__)


@dataclass
class DQResult:
    valid_records: DataFrame
    quarantined_records: DataFrame
    evaluated_records: DataFrame


# ---------------------------------------------------------------------
# Referential integrity helpers
# ---------------------------------------------------------------------

def _apply_parent_filter(
    parent_df: DataFrame,
    parent_filter: dict[str, Any] | None,
    parent_table: str,
) -> DataFrame:

    if not parent_filter:
        return parent_df

    column = parent_filter.get("column")
    operator = str(
        parent_filter.get("operator", "EQUALS")
    ).upper()

    value = parent_filter.get("value")

    if not column or column not in parent_df.columns:
        raise ValueError(
            f"Invalid parent_filter column for {parent_table}: "
            f"{column}"
        )

    if operator == "EQUALS":
        return parent_df.filter(
            F.col(column) == F.lit(value)
        )

    if operator == "NOT_EQUALS":
        return parent_df.filter(
            F.col(column) != F.lit(value)
        )

    if operator == "IS_NOT_NULL":
        return parent_df.filter(
            F.col(column).isNotNull()
        )

    if operator == "IS_NULL":
        return parent_df.filter(
            F.col(column).isNull()
        )

    raise ValueError(
        f"Unsupported parent_filter operator: {operator}"
    )


def _apply_referential_integrity(
    evaluated_df: DataFrame,
    config: dict[str, Any],
) -> DataFrame:
    """
    Validate configured foreign-key references against parent tables.

    Invalid records are marked as DQ failures. They are not removed
    here; process_source_data separates valid and quarantined records.

    Configuration:

    data_quality:
      referential_integrity:
        enabled: true
        failure_action: QUARANTINE
        rules:
          - rule_id:
            child_column:
            parent_table:
            parent_column:
            parent_filter:
            comparison: EXACT | TRIM_STRING
            check_operations:
            operation_column:
            severity: CRITICAL
            enabled: true
    """

    dq_config = config.get("data_quality", {})

    ri_config = dq_config.get(
        "referential_integrity",
        {},
    )

    if not isinstance(ri_config, dict):
        raise ValueError(
            "data_quality.referential_integrity must be an object."
        )

    if not ri_config.get("enabled", False):
        return evaluated_df

    failure_action = str(
        ri_config.get("failure_action", "QUARANTINE")
    ).upper()

    if failure_action != "QUARANTINE":
        raise ValueError(
            "Referential-integrity failure_action must be QUARANTINE."
        )

    rules = ri_config.get("rules", [])

    if not isinstance(rules, list):
        raise ValueError(
            "referential_integrity.rules must be a list."
        )

    result = evaluated_df

    for index, rule in enumerate(rules):

        if not rule.get("enabled", True):
            continue

        rule_id = rule.get("rule_id")
        child_column = rule.get("child_column")
        parent_table = rule.get("parent_table")
        parent_column = rule.get("parent_column")

        if not all([
            rule_id,
            child_column,
            parent_table,
            parent_column,
        ]):
            raise ValueError(
                f"Incomplete referential-integrity rule: {rule}"
            )

        severity = str(
            rule.get("severity", "CRITICAL")
        ).upper()

        if severity != "CRITICAL":
            raise ValueError(
                f"Referential-integrity rule {rule_id} "
                "must use CRITICAL severity."
            )

        if child_column not in result.columns:
            raise ValueError(
                f"Child column '{child_column}' does not exist "
                f"for rule {rule_id}."
            )

        spark = result.sparkSession

        if not spark.catalog.tableExists(parent_table):
            raise ValueError(
                f"Parent table does not exist: {parent_table}"
            )

        parent_df = spark.table(parent_table)

        if parent_column not in parent_df.columns:
            raise ValueError(
                f"Parent column '{parent_column}' does not exist "
                f"in {parent_table}."
            )

        # ---------------------------------------------------------
        # 1. Apply parent filters
        # ---------------------------------------------------------

        parent_df = _apply_parent_filter(
            parent_df,
            rule.get("parent_filter"),
            parent_table,
        )

        # ---------------------------------------------------------
        # 2. Prepare comparison keys
        # ---------------------------------------------------------

        comparison = str(
            rule.get("comparison", "EXACT")
        ).upper()

        if comparison not in ("EXACT", "TRIM_STRING"):
            raise ValueError(
                f"Unsupported RI comparison '{comparison}' "
                f"for rule {rule_id}."
            )

        source_alias = f"__ri_source_{index}"
        parent_alias = f"__ri_parent_{index}"

        source_key = F.col(child_column).cast("string")
        parent_key = F.col(parent_column).cast("string")

        if comparison == "TRIM_STRING":
            source_key = F.trim(source_key)
            parent_key = F.trim(parent_key)

        # ---------------------------------------------------------
        # 3. Prepare distinct parent keys
        # ---------------------------------------------------------

        parent_keys = (
            parent_df
            .select(
                parent_key.alias(parent_alias)
            )
            .filter(
                F.col(parent_alias).isNotNull()
                & (F.trim(F.col(parent_alias)) != "")
            )
            .dropDuplicates([parent_alias])
        )

        # ---------------------------------------------------------
        # 4. Join source records with parent keys
        # ---------------------------------------------------------

        result = result.withColumn(
            source_alias,
            source_key,
        )

        result = result.join(
            parent_keys,
            F.col(source_alias) == F.col(parent_alias),
            "left",
        )

        # ---------------------------------------------------------
        # 5. Determine which operations require FK validation
        # ---------------------------------------------------------

        check_operations = rule.get("check_operations")

        if check_operations is not None:

            operation_column = rule.get(
                "operation_column",
                "_cdc_operation",
            )

            if operation_column not in result.columns:
                raise ValueError(
                    f"Operation column '{operation_column}' "
                    f"is missing for rule {rule_id}."
                )

            applies_condition = F.col(
                operation_column
            ).isin(
                [int(value) for value in check_operations]
            )

        else:
            applies_condition = F.lit(True)

        # ---------------------------------------------------------
        # 6. Identify missing, null, and blank references
        # ---------------------------------------------------------

        source_value = F.trim(
            F.col(child_column).cast("string")
        )

        missing_parent = (
            source_value.isNull()
            | (source_value == "")
            | F.col(parent_alias).isNull()
        )

        failure_condition = (
            applies_condition & missing_parent
        )

        # ---------------------------------------------------------
        # 7. Mark RI failures without removing source records
        # ---------------------------------------------------------

        result = (
            result
            .withColumn(
                "_dq_failed_rules",
                F.when(
                    failure_condition,
                    F.array_union(
                        F.coalesce(
                            F.col("_dq_failed_rules"),
                            F.array().cast("array<string>"),
                        ),
                        F.array(F.lit(rule_id)),
                    ),
                ).otherwise(
                    F.coalesce(
                        F.col("_dq_failed_rules"),
                        F.array().cast("array<string>"),
                    )
                ),
            )
            .withColumn(
                "_dq_is_valid",
                F.when(
                    failure_condition,
                    F.lit(False),
                ).otherwise(
                    F.coalesce(
                        F.col("_dq_is_valid"),
                        F.lit(False),
                    )
                ),
            )
            .drop(
                source_alias,
                parent_alias,
            )
        )

        logger.info(
            "Referential integrity applied: "
            "source=%s, rule=%s, parent=%s, comparison=%s",
            config["source"]["name"],
            rule_id,
            parent_table,
            comparison,
        )

    return result


# ---------------------------------------------------------------------
# Main DQ processing
# ---------------------------------------------------------------------

def process_source_data(
    source_df: DataFrame,
    config: dict[str, Any],
) -> DQResult:

    if source_df is None:
        raise ValueError(
            "Source DataFrame cannot be None."
        )

    source_name = config["source"]["name"]
    tokens = bind_log_context(layer="DQ", source=source_name.upper())
    try:
        return _process_source_data_body(source_df, config, source_name)
    finally:
        reset_log_context(tokens)


def _process_source_data_body(
    source_df: DataFrame,
    config: dict[str, Any],
    source_name: str,
) -> DQResult:

    logger.info("DQ evaluation started")

    dq_config = config.get(
        "data_quality",
        {},
    )

    # -------------------------------------------------------------
    # 1. Existing row-level DQ rules
    # -------------------------------------------------------------

    if not dq_config.get("enabled", True):

        evaluated_df = (
            source_df
            .withColumn(
                "_dq_failed_rules",
                F.array().cast("array<string>"),
            )
            .withColumn(
                "_dq_warnings",
                F.array().cast("array<string>"),
            )
            .withColumn(
                "_dq_warning_count",
                F.lit(0),
            )
            .withColumn(
                "_dq_is_valid",
                F.lit(True),
            )
        )

    else:

        evaluated_df = evaluate_data_quality(
            source_df,
            dq_config.get("rules", []),
        )

    # -------------------------------------------------------------
    # 2. Referential-integrity checks
    # -------------------------------------------------------------

    evaluated_df = _apply_referential_integrity(
        evaluated_df,
        config,
    )

    # -------------------------------------------------------------
    # 3. Separate valid and quarantined records
    # -------------------------------------------------------------

    valid_df = evaluated_df.filter(
        F.col("_dq_is_valid") == F.lit(True)
    )

    quarantine_df = evaluated_df.filter(
        F.col("_dq_is_valid") == F.lit(False)
    )

    # -------------------------------------------------------------
    # 4. Log DQ counts and verify record conservation
    # -------------------------------------------------------------

    source_count = source_df.count()
    valid_count = valid_df.count()
    quarantine_count = quarantine_df.count()

    if source_count != valid_count + quarantine_count:
        raise RuntimeError(
            "DQ record-count mismatch: "
            f"source={source_count}, "
            f"valid={valid_count}, "
            f"quarantined={quarantine_count}. "
            "Check the DQ evaluator and RI joins."
        )

    rules = dq_config.get("rules", []) if isinstance(dq_config, dict) else []
    enabled_rules = [rule for rule in rules if rule.get("enabled", True)]
    critical_rules = sum(
        1 for rule in enabled_rules if str(rule.get("severity", "")).upper() == "CRITICAL"
    )
    warning_rules = sum(
        1 for rule in enabled_rules if str(rule.get("severity", "")).upper() == "WARNING"
    )

    logger.info("Total input records: %s", source_count)
    logger.info("Valid records: %s", valid_count)
    logger.info("Quarantined records: %s", quarantine_count)
    logger.info(
        "Rules configured: %s (critical definitions: %s, warning definitions: %s)",
        len(enabled_rules),
        critical_rules,
        warning_rules,
    )
    logger.info("DQ evaluation completed")

    return DQResult(
        valid_records=valid_df,
        quarantined_records=quarantine_df,
        evaluated_records=evaluated_df,
    )
