
from insurance_lakehouse.common.logger import get_logger

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

logger = get_logger(__name__)


def _merge_delta_table(
    df: DataFrame,
    table_name: str,
    merge_condition: str
) -> None:
    """
    Create a Delta table if missing, otherwise merge
    incoming records using the supplied condition.
    """

    spark = df.sparkSession

    if not spark.catalog.tableExists(table_name):
        (
            df.write
            .format("delta")
            .mode("overwrite")
            .saveAsTable(table_name)
        )

        logger.info("Created audit table: %s", table_name)
        return

    try:
        from delta.tables import DeltaTable
    except ImportError as exc:
        raise RuntimeError(
            "Delta Lake is required for audit MERGE operations. "
            "Run this operation in Databricks."
        ) from exc

    target = DeltaTable.forName(spark, table_name)

    (
        target.alias("target")
        .merge(
            df.alias("source"),
            merge_condition
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

    logger.info("Audit MERGE completed: %s", table_name)


def write_audit_records(
    evaluated_df: DataFrame,
    config: dict,
    batch_id: str,
    processing_status: str = "SUCCESS"
) -> None:
    """
    Write rule-level DQ metrics and batch history.

    The input DataFrame must contain:
      _dq_failed_rules
      _dq_warnings
      _dq_warning_count
      _dq_is_valid
    """

    audit_config = config.get("audit", {})

    if not audit_config.get("enabled", True):
        logger.info("Audit is disabled for this source")
        return

    source_name = config["source"]["name"]

    metrics_table = audit_config["metrics_table"]
    history_table = audit_config["batch_history_table"]

    rules = [
        rule
        for rule in config.get("data_quality", {}).get("rules", [])
        if rule.get("enabled", False)
    ]

    # --------------------------------------------------
    # 1. Validate required DQ columns
    # --------------------------------------------------

    required_columns = {
        "_dq_failed_rules",
        "_dq_warnings",
        "_dq_warning_count",
        "_dq_is_valid"
    }

    missing_columns = required_columns - set(evaluated_df.columns)

    if missing_columns:
        raise ValueError(
            f"Missing DQ columns for audit: {sorted(missing_columns)}"
        )

    # --------------------------------------------------
    # 2. Build aggregate expressions
    # --------------------------------------------------

    aggregate_expressions = [
        F.count("*").alias("input_records"),

        F.coalesce(
            F.sum(
                F.when(F.col("_dq_is_valid"), 1).otherwise(0)
            ),
            F.lit(0)
        ).cast("long").alias("valid_records"),

        F.coalesce(
            F.sum(
                F.when(~F.col("_dq_is_valid"), 1).otherwise(0)
            ),
            F.lit(0)
        ).cast("long").alias("quarantined_records"),

        F.coalesce(
            F.sum(
                F.when(
                    F.col("_dq_warning_count") > 0, 1
                ).otherwise(0)
            ),
            F.lit(0)
        ).cast("long").alias("warning_records")
    ]

    # One failure-count expression per enabled rule
    for index, rule in enumerate(rules):

        rule_id = rule["rule_id"]
        message = f"{rule_id}: {rule['description']}"

        array_column = (
            "_dq_failed_rules"
            if rule["severity"] == "CRITICAL"
            else "_dq_warnings"
        )

        aggregate_expressions.append(
            F.coalesce(
                F.sum(
                    F.when(
                        F.array_contains(
                            F.col(array_column),
                            F.lit(message)
                        ),
                        1
                    ).otherwise(0)
                ),
                F.lit(0)
            ).cast("long").alias(f"rule_failures_{index}")
        )

    aggregate_df = evaluated_df.agg(*aggregate_expressions)

    # --------------------------------------------------
    # 3. Create batch history DataFrame
    # --------------------------------------------------

    batch_history_df = aggregate_df.select(
        F.lit(source_name).alias("source_name"),
        F.lit(batch_id).alias("batch_id"),
        F.col("input_records"),
        F.col("valid_records"),
        F.col("quarantined_records"),
        F.col("warning_records"),
        F.lit(processing_status).alias("processing_status"),
        F.current_timestamp().alias("processed_at")
    )

    # --------------------------------------------------
    # 4. Create rule metrics DataFrame
    # --------------------------------------------------

    metrics_df = None

    for index, rule in enumerate(rules):

        failure_column = f"rule_failures_{index}"

        rule_metrics = aggregate_df.select(
            F.lit(source_name).alias("source_name"),
            F.lit(batch_id).alias("batch_id"),
            F.lit(rule["rule_id"]).alias("rule_id"),
            F.lit(rule["severity"]).alias("severity"),
            F.col("input_records").alias("total_records"),
            F.col(failure_column).alias("failed_records"),
            (
                F.col("input_records") - F.col(failure_column)
            ).alias("passed_records"),
            F.current_timestamp().alias("processed_at")
        )

        if metrics_df is None:
            metrics_df = rule_metrics
        else:
            metrics_df = metrics_df.unionByName(rule_metrics)

    # --------------------------------------------------
    # 5. Write rule metrics
    # --------------------------------------------------

    if metrics_df is not None:

        _merge_delta_table(
            metrics_df,
            metrics_table,
            """
            target.source_name = source.source_name
            AND target.batch_id = source.batch_id
            AND target.rule_id = source.rule_id
            """
        )

    # --------------------------------------------------
    # 6. Write batch history
    # --------------------------------------------------

    _merge_delta_table(
        batch_history_df,
        history_table,
        """
        target.source_name = source.source_name
        AND target.batch_id = source.batch_id
        """
    )

    logger.info(
        "Audit processing completed: source=%s, batch=%s",
        source_name,
        batch_id
    )
