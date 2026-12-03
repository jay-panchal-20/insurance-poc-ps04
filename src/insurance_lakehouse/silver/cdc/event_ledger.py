
from __future__ import annotations

from typing import Any

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


# ---------------------------------------------------------------------
# Configuration validation
# ---------------------------------------------------------------------

def _get_ledger_table(
    source_config: dict[str, Any],
) -> str:
    """Return the fully qualified CDC event ledger table."""

    table_name = (
        source_config
        .get("cdc", {})
        .get("event_ledger_table")
    )

    if not table_name or not isinstance(table_name, str):
        raise ValueError(
            "CDC configuration must define event_ledger_table."
        )

    table_name = table_name.strip()

    if len(table_name.split(".")) != 3:
        raise ValueError(
            "CDC event ledger must use a fully qualified "
            "catalog.schema.table name."
        )

    return table_name


def _table_exists(
    spark,
    table_name: str,
) -> bool:
    """Check whether the CDC event ledger exists."""

    return spark.catalog.tableExists(table_name)


# ---------------------------------------------------------------------
# Filter already processed events
# ---------------------------------------------------------------------

def filter_unprocessed_events(
    events_df: DataFrame,
    source_config: dict[str, Any],
) -> DataFrame:
    """
    Return unique CDC events that have not been processed previously.

    Processing:
    1. Validate event identity column.
    2. Deduplicate incoming events.
    3. Check existing event IDs in the ledger.
    4. Exclude previously processed events.

    If the ledger does not exist, all unique incoming events are returned.
    """

    if "_cdc_event_id" not in events_df.columns:
        raise ValueError(
            "Events DataFrame must contain _cdc_event_id. "
            "Normalize CDC events first."
        )

    ledger_table = _get_ledger_table(
        source_config
    )

    spark = events_df.sparkSession

    # Remove duplicate events within the incoming batch.
    unique_events = events_df.dropDuplicates(
        ["_cdc_event_id"]
    )

    if not _table_exists(spark, ledger_table):
        return unique_events

    # Retrieve previously processed event identities.
    processed_ids = (
        spark.table(ledger_table)
        .select(
            F.col("cdc_event_id").alias("_processed_event_id")
        )
        .filter(
            F.col("_processed_event_id").isNotNull()
        )
        .dropDuplicates(
            ["_processed_event_id"]
        )
    )

    # Retain only events that are absent from the ledger.
    unprocessed_events = unique_events.join(
        processed_ids,
        unique_events["_cdc_event_id"]
        == processed_ids["_processed_event_id"],
        "left_anti",
    )

    return unprocessed_events


# ---------------------------------------------------------------------
# Record successfully processed events
# ---------------------------------------------------------------------

def record_processed_events(
    applied_events_df: DataFrame,
    source_config: dict[str, Any],
    batch_id: str,
) -> None:
    """
    Record successfully handled CDC events in the event ledger.

    Delta MERGE ensures that an existing event ID is not inserted again.

    This function must be called only after all configured Silver
    dimension and fact processors have completed successfully.
    """

    from delta.tables import DeltaTable

    if "_cdc_event_id" not in applied_events_df.columns:
        raise ValueError(
            "Applied events DataFrame must contain _cdc_event_id."
        )

    required_columns = [
        "_cdc_business_key",
        "_cdc_operation",
        "_cdc_event_type",
        "_cdc_start_lsn",
        "_cdc_seqval",
        "_cdc_event_timestamp",
    ]

    missing_columns = [
        column
        for column in required_columns
        if column not in applied_events_df.columns
    ]

    if missing_columns:
        raise ValueError(
            "Applied events DataFrame is missing columns: "
            f"{missing_columns}"
        )

    source = source_config.get("source", {})

    if not source.get("name") or not source.get("table"):
        raise ValueError(
            "CDC source name and source table must be configured."
        )

    ledger_table = _get_ledger_table(
        source_config
    )

    # Prepare the ledger records.
    ledger_df = (
        applied_events_df
        .select(
            F.col("_cdc_event_id").alias("cdc_event_id"),
            F.lit(source["name"]).alias("source_name"),
            F.lit(source["table"]).alias("source_table"),
            F.col("_cdc_business_key").alias("business_key"),
            F.col("_cdc_operation").alias("operation"),
            F.col("_cdc_event_type").alias("event_type"),
            F.col("_cdc_start_lsn").alias("start_lsn"),
            F.col("_cdc_seqval").alias("seqval"),
            F.col("_cdc_event_timestamp").alias("event_timestamp"),
        )
        .filter(
            F.col("cdc_event_id").isNotNull()
        )
        .dropDuplicates(
            ["cdc_event_id"]
        )
        .withColumn(
            "batch_id",
            F.lit(str(batch_id)),
        )
        .withColumn(
            "processed_at",
            F.current_timestamp(),
        )
    )

    spark = applied_events_df.sparkSession

    # Create the ledger table on the first successful batch.
    if not _table_exists(spark, ledger_table):

        (
            ledger_df.write
            .format("delta")
            .mode("append")
            .saveAsTable(ledger_table)
        )

        return

    # Insert only event IDs that do not already exist.
    target = DeltaTable.forName(
        spark,
        ledger_table,
    )

    (
        target.alias("target")
        .merge(
            ledger_df.alias("source"),
            "target.cdc_event_id = source.cdc_event_id",
        )
        .whenNotMatchedInsertAll()
        .execute()
    )
