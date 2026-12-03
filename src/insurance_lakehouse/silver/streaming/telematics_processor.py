
# from typing import Any

# from pyspark.sql import DataFrame, SparkSession
# from pyspark.sql import functions as F

# from insurance_lakehouse.common.logger import get_logger
# from insurance_lakehouse.silver.config_loader import load_configuration
# from insurance_lakehouse.silver.dq_engine import process_source_data
# from insurance_lakehouse.silver.quarantine_writer import write_quarantine
# from insurance_lakehouse.silver.audit_writer import write_audit_records
# from insurance_lakehouse.silver.fact_processor import (
#     _apply_dimension_lookups,
#     _apply_date_lookups,
# )

# logger = get_logger(__name__)


# def _process_telematics_micro_batch(
#     batch_df: DataFrame,
#     batch_id: int,
#     source_config: dict[str, Any],
#     target_config: dict[str, Any],
#     streaming_config: dict[str, Any],
# ) -> None:
#     """
#     Apply DQ, quarantine, lookups and append-only fact
#     writing for one Telematics micro-batch.

#     Audit is written only after successful fact processing.
#     """

#     if batch_df.limit(1).count() == 0:
#         logger.info(
#             "Telematics micro-batch %s is empty. Skipping.",
#             batch_id,
#         )
#         return

#     batch_reference = f"telematics_{batch_id}"

#     source_count = batch_df.count()

#     logger.info(
#         "Processing Telematics micro-batch %s: source_count=%s",
#         batch_id,
#         source_count,
#     )

#     # --------------------------------------------------
#     # 1. Data quality evaluation
#     # --------------------------------------------------

#     dq_result = process_source_data(
#         source_df=batch_df,
#         config=source_config,
#     )

#     valid_df = dq_result.valid_records
#     quarantine_df = dq_result.quarantined_records
#     evaluated_df = dq_result.evaluated_records

#     valid_count = valid_df.count()
#     quarantine_count = quarantine_df.count()

#     logger.info(
#         "Telematics DQ completed: valid=%s, quarantined=%s",
#         valid_count,
#         quarantine_count,
#     )

#     # --------------------------------------------------
#     # 2. Quarantine invalid records
#     # --------------------------------------------------

#     if quarantine_count > 0:
#         write_quarantine(
#             quarantine_df=quarantine_df,
#             config=source_config,
#             batch_id=batch_reference,
#             record_key_columns=[
#                 "eventhub_partition",
#                 "eventhub_offset",
#             ],
#         )

#     # --------------------------------------------------
#     # 3. Handle micro-batches with no valid records
#     # --------------------------------------------------

#     if valid_count == 0:
#         logger.warning(
#             "No valid Telematics events in micro-batch %s.",
#             batch_id,
#         )

#         write_audit_records(
#             evaluated_df=evaluated_df,
#             config=source_config,
#             batch_id=batch_reference,
#             processing_status="DQ_QUARANTINED",
#         )

#         return

#     # --------------------------------------------------
#     # 4. Deduplicate within the micro-batch
#     # --------------------------------------------------

#     dedup_config = source_config.get(
#         "processing", {}
#     ).get("deduplication", {})

#     if dedup_config.get("enabled", False):
#         dedup_columns = dedup_config.get(
#             "key_columns", ["event_id"]
#         )
#     else:
#         dedup_columns = ["event_id"]

#     valid_df = valid_df.dropDuplicates(dedup_columns)

#     # --------------------------------------------------
#     # 5. Prepare the Telematics fact source
#     # --------------------------------------------------

#     fact_df = valid_df.select(
#         F.col("event_id"),
#         F.trim(F.col("vehicle_vin")).alias("vehicle_vin"),
#         F.col("ts").alias("event_timestamp"),
#         F.col("speed_kmh"),
#         F.col("harsh_braking"),
#         F.col("harsh_acceleration"),
#         F.col("eventhub_enqueued_time"),
#         F.col("eventhub_partition"),
#         F.col("eventhub_offset"),
#         F.col("raw_ingestion_timestamp"),
#         F.col("bronze_ingestion_timestamp"),
#     )

#     # --------------------------------------------------
#     # 6. Resolve vehicle surrogate key
#     # --------------------------------------------------

#     fact_df = _apply_dimension_lookups(
#         fact_df=fact_df,
#         lookups=target_config.get("dimension_lookups", []),
#         spark=batch_df.sparkSession,
#     )

#     # --------------------------------------------------
#     # 7. Resolve event date surrogate key
#     # --------------------------------------------------

#     fact_df = _apply_date_lookups(
#         fact_df=fact_df,
#         lookups=target_config.get("date_lookups", []),
#         spark=batch_df.sparkSession,
#     )

#     # --------------------------------------------------
#     # 8. Add Silver ingestion timestamp
#     # --------------------------------------------------

#     fact_df = fact_df.withColumn(
#         "silver_ingestion_timestamp",
#         F.current_timestamp(),
#     )

#     # --------------------------------------------------
#     # 9. Select final fact table columns
#     # --------------------------------------------------

#     fact_df = fact_df.select(
#         "event_id",
#         "vehicle_sk",
#         "vehicle_vin",
#         "event_timestamp",
#         "event_date_sk",
#         "speed_kmh",
#         "harsh_braking",
#         "harsh_acceleration",
#         "eventhub_enqueued_time",
#         "eventhub_partition",
#         "eventhub_offset",
#         "raw_ingestion_timestamp",
#         "bronze_ingestion_timestamp",
#         "silver_ingestion_timestamp",
#     )

#     # --------------------------------------------------
#     # 10. Append-only Delta write
#     # --------------------------------------------------

#     target_table = (
#         f"insurance_catalog.silver.{target_config['name']}"
#     )

#     transaction_app_id = streaming_config[
#         "transaction_app_id"
#     ]

#     (
#         fact_df.write
#         .format("delta")
#         .mode("append")
#         .option("txnAppId", transaction_app_id)
#         .option("txnVersion", int(batch_id))
#         .saveAsTable(target_table)
#     )

#     logger.info(
#         "Telematics micro-batch %s completed: appended to %s",
#         batch_id,
#         target_table,
#     )

#     # --------------------------------------------------
#     # 11. Write audit after successful fact append
#     # --------------------------------------------------

#     processing_status = (
#         "SUCCESS_WITH_QUARANTINE"
#         if quarantine_count > 0
#         else "SUCCESS"
#     )

#     write_audit_records(
#         evaluated_df=evaluated_df,
#         config=source_config,
#         batch_id=batch_reference,
#         processing_status=processing_status,
#     )

#     logger.info(
#         "Telematics micro-batch %s audit completed: status=%s",
#         batch_id,
#         processing_status,
#     )


# def run_silver_telematics_streaming(
#     spark: SparkSession,
#     config_directory: str | None = None,
# ) -> None:
#     """
#     Run the Silver Telematics streaming pipeline.

#     Reads Bronze Telematics as a stream and processes
#     each micro-batch using DQ and append-only writes.
#     """

#     logger.info("========================================")
#     logger.info("SILVER TELEMATICS STREAMING STARTED")
#     logger.info("========================================")

#     source_config = load_configuration(
#         "telematics",
#         config_directory=config_directory,
#     )

#     if source_config["source"]["source_type"].upper() != "STREAMING":
#         raise ValueError(
#             "Telematics source must have source_type STREAMING."
#         )

#     target_config = source_config["targets"][0]

#     if target_config.get("type", "").upper() != "FACT":
#         raise ValueError(
#             "Telematics streaming target must be a FACT."
#         )

#     if target_config.get("load_strategy", "").upper() != "APPEND":
#         raise ValueError(
#             "Telematics fact must use APPEND load strategy."
#         )

#     streaming_config = source_config.get("streaming", {})

#     checkpoint_path = streaming_config.get("checkpoint_path")

#     if not checkpoint_path:
#         raise ValueError(
#             "Telematics streaming checkpoint path is missing."
#         )

#     raw_table = source_config["source"]["table"]

#     logger.info("Source table: %s", raw_table)
#     logger.info(
#         "Target table: insurance_catalog.silver.%s",
#         target_config["name"],
#     )
#     logger.info("Checkpoint: %s", checkpoint_path)

#     raw_stream = spark.readStream.table(raw_table)

#     writer = (
#         raw_stream.writeStream
#         .foreachBatch(
#             lambda batch_df, batch_id: _process_telematics_micro_batch(
#                 batch_df=batch_df,
#                 batch_id=batch_id,
#                 source_config=source_config,
#                 target_config=target_config,
#                 streaming_config=streaming_config,
#             )
#         )
#         .option("checkpointLocation", checkpoint_path)
#     )

#     if streaming_config.get("trigger_available_now", True):
#         writer = writer.trigger(availableNow=True)
#     else:
#         writer = writer.trigger(
#             processingTime="30 seconds"
#         )

#     query = writer.start()

#     logger.info("Telematics Silver streaming query started.")

#     query.awaitTermination()

#     logger.info("========================================")
#     logger.info("SILVER TELEMATICS STREAMING COMPLETED")
#     logger.info("========================================")



# ========================================================================



# =======================================================================





from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from insurance_lakehouse.common.logger import get_logger
from insurance_lakehouse.silver.config_loader import load_configuration
from insurance_lakehouse.silver.dq_engine import process_source_data
from insurance_lakehouse.silver.quarantine_writer import write_quarantine
from insurance_lakehouse.silver.audit_writer import write_audit_records
from insurance_lakehouse.silver.fact_processor import (
    _apply_dimension_lookups,
    _apply_date_lookups,
)


logger = get_logger(__name__)


def _process_telematics_micro_batch(
    batch_df: DataFrame,
    batch_id: int,
    source_config: dict[str, Any],
    target_config: dict[str, Any],
    streaming_config: dict[str, Any],
) -> None:
    """
    Process one Telematics micro-batch.

    Processing stages:
        1. Read micro-batch
        2. Evaluate data quality
        3. Quarantine invalid records
        4. Deduplicate valid records
        5. Resolve dimension and date lookups
        6. Append to Silver fact
        7. Write audit records
    """

    batch_reference = f"telematics_{batch_id}"

    logger.info("========================================")
    logger.info(
        "TELEMATICS MICRO-BATCH PROCESSING STARTED: %s",
        batch_reference,
    )
    logger.info("========================================")

    try:
        # --------------------------------------------------
        # 1. Check micro-batch
        # --------------------------------------------------

        logger.info(
            "Checking incoming Bronze records: batch_id=%s",
            batch_reference,
        )

        if batch_df.limit(1).count() == 0:
            logger.info(
                "No new Bronze records found in micro-batch: %s",
                batch_reference,
            )
            return

        source_count = batch_df.count()

        logger.info(
            "Found %s Bronze records for Telematics.",
            source_count,
        )

        # --------------------------------------------------
        # 2. Data quality evaluation
        # --------------------------------------------------

        logger.info(
            "Starting data quality evaluation for Telematics."
        )

        dq_result = process_source_data(
            source_df=batch_df,
            config=source_config,
        )

        valid_df = dq_result.valid_records
        quarantine_df = dq_result.quarantined_records
        evaluated_df = dq_result.evaluated_records

        valid_count = valid_df.count()
        quarantine_count = quarantine_df.count()

        logger.info(
            "DQ evaluation completed for Telematics."
        )

        logger.info(
            "Telematics DQ results: source=%s, valid=%s, quarantined=%s",
            source_count,
            valid_count,
            quarantine_count,
        )

        # --------------------------------------------------
        # 3. Quarantine invalid records
        # --------------------------------------------------

        if quarantine_count > 0:

            logger.warning(
                "Found %s invalid Telematics records. "
                "Starting quarantine processing.",
                quarantine_count,
            )

            write_quarantine(
                quarantine_df=quarantine_df,
                config=source_config,
                batch_id=batch_reference,
                record_key_columns=[
                    "eventhub_partition",
                    "eventhub_offset",
                ],
            )

            logger.info(
                "Quarantine processing completed: "
                "table=%s, records=%s",
                source_config.get("quarantine", {}).get(
                    "table",
                    "configured quarantine table",
                ),
                quarantine_count,
            )

        else:
            logger.info(
                "No invalid Telematics records found. "
                "Quarantine skipped."
            )

        # --------------------------------------------------
        # 4. Handle batches with no valid records
        # --------------------------------------------------

        if valid_count == 0:

            logger.warning(
                "All %s Telematics records failed DQ. "
                "No records will be appended to fact_telematics.",
                source_count,
            )

            write_audit_records(
                evaluated_df=evaluated_df,
                config=source_config,
                batch_id=batch_reference,
                processing_status="DQ_QUARANTINED",
            )

            logger.info(
                "DQ audit completed for fully quarantined batch: %s",
                batch_reference,
            )

            return

        # --------------------------------------------------
        # 5. Deduplicate valid records
        # --------------------------------------------------

        logger.info(
            "Starting event deduplication for Telematics."
        )

        dedup_config = source_config.get(
            "processing", {}
        ).get("deduplication", {})

        if dedup_config.get("enabled", False):
            dedup_columns = dedup_config.get(
                "key_columns",
                ["event_id"],
            )
        else:
            dedup_columns = ["event_id"]

        before_dedup_count = valid_count

        valid_df = valid_df.dropDuplicates(dedup_columns)

        after_dedup_count = valid_df.count()

        duplicate_count = (
            before_dedup_count - after_dedup_count
        )

        logger.info(
            "Deduplication completed: before=%s, after=%s, duplicates_removed=%s",
            before_dedup_count,
            after_dedup_count,
            duplicate_count,
        )

        if after_dedup_count == 0:
            logger.warning(
                "No records remaining after deduplication. "
                "Skipping fact processing."
            )

            write_audit_records(
                evaluated_df=evaluated_df,
                config=source_config,
                batch_id=batch_reference,
                processing_status=(
                    "SUCCESS_WITH_QUARANTINE"
                    if quarantine_count > 0
                    else "SUCCESS"
                ),
            )
            return

        # --------------------------------------------------
        # 6. Prepare Telematics fact source
        # --------------------------------------------------

        logger.info(
            "Preparing Telematics fact source DataFrame."
        )

        fact_df = valid_df.select(
            F.col("event_id"),
            F.trim(F.col("vehicle_vin")).alias("vehicle_vin"),
            F.col("ts").alias("event_timestamp"),
            F.col("speed_kmh"),
            F.col("harsh_braking"),
            F.col("harsh_acceleration"),
            F.col("eventhub_enqueued_time"),
            F.col("eventhub_partition"),
            F.col("eventhub_offset"),
            F.col("raw_ingestion_timestamp"),
            F.col("bronze_ingestion_timestamp"),
        )

        logger.info(
            "Telematics fact source prepared: records=%s",
            after_dedup_count,
        )

        # --------------------------------------------------
        # 7. Vehicle dimension lookup
        # --------------------------------------------------

        logger.info(
            "Starting vehicle dimension lookup for Telematics."
        )

        fact_df = _apply_dimension_lookups(
            fact_df=fact_df,
            lookups=target_config.get(
                "dimension_lookups", []
            ),
            spark=batch_df.sparkSession,
        )

        logger.info(
            "Vehicle dimension lookup completed."
        )

        # --------------------------------------------------
        # 8. Event date dimension lookup
        # --------------------------------------------------

        logger.info(
            "Starting event date dimension lookup."
        )

        fact_df = _apply_date_lookups(
            fact_df=fact_df,
            lookups=target_config.get(
                "date_lookups", []
            ),
            spark=batch_df.sparkSession,
        )

        logger.info(
            "Event date dimension lookup completed."
        )

        # --------------------------------------------------
        # 9. Add Silver ingestion timestamp
        # --------------------------------------------------

        logger.info(
            "Adding Silver ingestion timestamp."
        )

        fact_df = fact_df.withColumn(
            "silver_ingestion_timestamp",
            F.current_timestamp(),
        )

        # --------------------------------------------------
        # 10. Select final fact table columns
        # --------------------------------------------------

        fact_df = fact_df.select(
            "event_id",
            "vehicle_sk",
            "vehicle_vin",
            "event_timestamp",
            "event_date_sk",
            "speed_kmh",
            "harsh_braking",
            "harsh_acceleration",
            "eventhub_enqueued_time",
            "eventhub_partition",
            "eventhub_offset",
            "raw_ingestion_timestamp",
            "bronze_ingestion_timestamp",
            "silver_ingestion_timestamp",
        )

        # --------------------------------------------------
        # 11. Append-only Delta write
        # --------------------------------------------------

        target_table = (
            f"insurance_catalog.silver.{target_config['name']}"
        )

        transaction_app_id = streaming_config[
            "transaction_app_id"
        ]

        logger.info(
            "Starting append-only fact processing: "
            "table=%s, records=%s",
            target_table,
            after_dedup_count,
        )

        (
            fact_df.write
            .format("delta")
            .mode("append")
            .option("txnAppId", transaction_app_id)
            .option("txnVersion", int(batch_id))
            .saveAsTable(target_table)
        )

        logger.info(
            "Telematics fact append completed successfully: "
            "table=%s, records=%s",
            target_table,
            after_dedup_count,
        )

        # --------------------------------------------------
        # 12. Write audit records
        # --------------------------------------------------

        processing_status = (
            "SUCCESS_WITH_QUARANTINE"
            if quarantine_count > 0
            else "SUCCESS"
        )

        logger.info(
            "Starting Telematics DQ audit processing."
        )

        write_audit_records(
            evaluated_df=evaluated_df,
            config=source_config,
            batch_id=batch_reference,
            processing_status=processing_status,
        )

        logger.info(
            "Telematics audit processing completed: status=%s",
            processing_status,
        )

        # --------------------------------------------------
        # 13. Final micro-batch summary
        # --------------------------------------------------

        logger.info("========================================")
        logger.info(
            "TELEMATICS MICRO-BATCH PROCESSING COMPLETED"
        )
        logger.info("Batch ID: %s", batch_reference)
        logger.info("Source records: %s", source_count)
        logger.info("Valid records: %s", valid_count)
        logger.info("Quarantined records: %s", quarantine_count)
        logger.info("Duplicates removed: %s", duplicate_count)
        logger.info("Fact records appended: %s", after_dedup_count)
        logger.info("Processing status: %s", processing_status)
        logger.info("========================================")

    except Exception:
        logger.exception(
            "Telematics micro-batch processing failed: batch_id=%s",
            batch_reference,
        )
        raise


def run_silver_telematics_streaming(
    spark: SparkSession,
    config_directory: str | None = None,
) -> None:
    """
    Run the Silver Telematics streaming pipeline.
    """

    logger.info("========================================")
    logger.info("SILVER TELEMATICS STREAMING STARTED")
    logger.info("========================================")

    source_config = load_configuration(
        "telematics",
        config_directory=config_directory,
    )

    if source_config["source"]["source_type"].upper() != "STREAMING":
        raise ValueError(
            "Telematics source must have source_type STREAMING."
        )

    target_config = source_config["targets"][0]

    if target_config.get("type", "").upper() != "FACT":
        raise ValueError(
            "Telematics streaming target must be a FACT."
        )

    if target_config.get("load_strategy", "").upper() != "APPEND":
        raise ValueError(
            "Telematics fact must use APPEND load strategy."
        )

    streaming_config = source_config.get("streaming", {})

    checkpoint_path = streaming_config.get("checkpoint_path")

    if not checkpoint_path:
        raise ValueError(
            "Telematics streaming checkpoint path is missing."
        )

    raw_table = source_config["source"]["table"]

    logger.info(
        "Configuration loaded successfully for source: telematics"
    )

    logger.info("Source table: %s", raw_table)

    target_table = (
        f"insurance_catalog.silver.{target_config['name']}"
    )

    logger.info("Target table: %s", target_table)
    logger.info("Checkpoint: %s", checkpoint_path)

    raw_stream = spark.readStream.table(raw_table)

    logger.info(
        "Bronze Telematics streaming DataFrame initialized."
    )

    writer = (
        raw_stream.writeStream
        .foreachBatch(
            lambda batch_df, batch_id: _process_telematics_micro_batch(
                batch_df=batch_df,
                batch_id=batch_id,
                source_config=source_config,
                target_config=target_config,
                streaming_config=streaming_config,
            )
        )
        .option("checkpointLocation", checkpoint_path)
    )

    if streaming_config.get("trigger_available_now", True):
        logger.info(
            "Streaming trigger configured: availableNow=True"
        )
        writer = writer.trigger(availableNow=True)

    else:
        logger.info(
            "Streaming trigger configured: processingTime=30 seconds"
        )
        writer = writer.trigger(
            processingTime="30 seconds"
        )

    logger.info(
        "Starting Telematics Silver streaming query."
    )

    query = writer.start()

    logger.info(
        "Telematics Silver streaming query started: query_id=%s",
        query.id,
    )

    query.awaitTermination()

    logger.info(
        "Telematics Silver streaming query terminated successfully."
    )

    logger.info("========================================")
    logger.info("SILVER TELEMATICS STREAMING COMPLETED")
    logger.info("========================================")
