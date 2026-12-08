
from functools import reduce

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from insurance_lakehouse.common.logger import get_logger, log_context

logger = get_logger(__name__)


def write_quarantine(
    quarantine_df: DataFrame,
    config: dict,
    batch_id: str,
    record_key_columns: list[str],
) -> None:
    """
    Write critical DQ failures into a Delta quarantine table.

    Uses business keys when available. If business keys are
    null or blank, falls back to a deterministic hash of the
    complete source record.

    Delta MERGE prevents duplicate records during retries.
    """

    quarantine_config = config.get("quarantine", {})

    if not quarantine_config.get("enabled", True):
        logger.info("Quarantine is disabled for this source")
        return

    if not record_key_columns:
        raise ValueError(
            "record_key_columns must be provided for "
            "idempotent quarantine writes"
        )

    source_name = config["source"]["name"]
    source_table = config["source"]["table"]
    target_table = quarantine_config["table"]

    with log_context(layer="QUARANTINE", source=source_name.upper()):
        logger.info("Quarantine write started")
        logger.info("Source table: %s", source_table)
        logger.info("Quarantine table: %s", target_table)
        logger.info("Batch ID: %s", batch_id)

    # --------------------------------------------------
    # 1. Validate identity columns
    # --------------------------------------------------

    missing_columns = [
        column
        for column in record_key_columns
        if column not in quarantine_df.columns
    ]

    if missing_columns:
        raise ValueError(
            f"Quarantine identity columns missing: {missing_columns}"
        )

    # --------------------------------------------------
    # 2. Determine whether business keys are available
    # --------------------------------------------------

    key_conditions = [
        (
            F.col(column).isNotNull()
            & (
                F.length(
                    F.trim(F.col(column).cast("string"))
                ) > 0
            )
        )
        for column in record_key_columns
    ]

    business_key_available = reduce(
        lambda left, right: left & right,
        key_conditions,
    )

    # --------------------------------------------------
    # 3. Generate deterministic identities
    # --------------------------------------------------

    business_key_payload = F.struct(
        F.lit(source_name).alias("_source"),
        *[
            F.col(column).alias(column)
            for column in record_key_columns
        ],
    )

    # Use the complete incoming record when a business key
    # is missing or blank. This includes source metadata
    # columns such as bronze_source_file, when available.
    fallback_payload = F.struct(
        F.lit(source_name).alias("_source"),
        *[
            F.col(column).alias(column)
            for column in quarantine_df.columns
        ],
    )

    business_key_hash = F.sha2(
        F.to_json(
            business_key_payload,
            options={"ignoreNullFields": "false"},
        ),
        256,
    )

    fallback_hash = F.sha2(
        F.to_json(
            fallback_payload,
            options={"ignoreNullFields": "false"},
        ),
        256,
    )

    quarantine_output = (
        quarantine_df
        .withColumn(
            "_quarantine_record_id",
            F.when(
                business_key_available,
                business_key_hash,
            ).otherwise(fallback_hash),
        )
        .withColumn("_quarantine_source", F.lit(source_name))
        .withColumn("_quarantine_source_table", F.lit(source_table))
        .withColumn("_quarantine_batch_id", F.lit(batch_id))
        .withColumn("_quarantined_at", F.current_timestamp())
        .withColumn(
            "_quarantine_last_seen_at",
            F.current_timestamp(),
        )
    )

    # --------------------------------------------------
    # 4. Check for duplicate identities within this batch
    # --------------------------------------------------

    duplicate_records = (
        quarantine_output
        .groupBy("_quarantine_record_id")
        .count()
        .filter(F.col("count") > 1)
    )

    if duplicate_records.limit(1).count() > 0:
        raise ValueError(
            "Duplicate quarantine record identities detected "
            "within the incoming batch. Check whether the source "
            "contains identical records without unique row identifiers."
        )

    # --------------------------------------------------
    # 5. Create the Delta table if it does not exist
    # --------------------------------------------------

    if not spark_table_exists(target_table, quarantine_output):
        (
            quarantine_output.write
            .format("delta")
            .mode("overwrite")
            .saveAsTable(target_table)
        )

        logger.info(
            "Created quarantine table %s",
            target_table,
        )

        return

    # --------------------------------------------------
    # 6. Merge records using stable record identity
    # --------------------------------------------------

    from delta.tables import DeltaTable

    target = DeltaTable.forName(
        quarantine_output.sparkSession,
        target_table,
    )

    update_columns = [
        column
        for column in quarantine_output.columns
        if column != "_quarantined_at"
    ]

    update_mapping = {
        column: f"source.`{column}`"
        for column in update_columns
    }

    (
        target.alias("target")
        .merge(
            quarantine_output.alias("source"),
            """
            target._quarantine_record_id =
            source._quarantine_record_id
            """,
        )
        .whenMatchedUpdate(set=update_mapping)
        .whenNotMatchedInsertAll()
        .execute()
    )

    logger.info("Quarantine table: %s", target_table)
    logger.info("Quarantine write completed")


def spark_table_exists(
    table_name: str,
    df: DataFrame,
) -> bool:
    """Check whether a Spark catalog table exists."""

    return df.sparkSession.catalog.tableExists(table_name)
