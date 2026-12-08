
from pyspark.sql import functions as F

from insurance_lakehouse.common.logger import (
    StageClock,
    bind_log_context,
    get_logger,
    log_stream_result,
    reset_log_context,
)
from insurance_lakehouse.ingestion.schema_manager import load_spark_schema
from insurance_lakehouse.ingestion.bronze_writer import write_to_bronze


logger = get_logger(__name__)


def process_telematics(spark, source_config: dict) -> None:
    """
    Read raw telematics events, parse JSON and write
    structured records into the Bronze Delta table.
    """

    clock = StageClock()
    tokens = bind_log_context(layer="BRONZE", source="TELEMATICS")
    logger.info("Processing started")

    # --------------------------------------------------
    # 1. Read configuration
    # --------------------------------------------------

    raw_table = source_config["raw_table"]
    target_table = source_config["bronze_table"]
    checkpoint_path = source_config["bronze_checkpoint_path"]
    schema_path = source_config["schema_config"]

    # --------------------------------------------------
    # 2. Load JSON schema
    # --------------------------------------------------

    vehicle_schema = load_spark_schema(schema_path)

    logger.info("Telematics schema loaded")

    # --------------------------------------------------
    # 3. Read Raw streaming table
    # --------------------------------------------------

    raw_stream = spark.readStream.table(raw_table)

    # --------------------------------------------------
    # 4. Decode and parse JSON
    # --------------------------------------------------

    parsed_df = (
        raw_stream
        .withColumn(
            "json_string",
            F.col("value").cast("string")
        )
        .withColumn(
            "parsed_data",
            F.from_json(
                F.col("json_string"),
                vehicle_schema
            )
        )
    )

    # --------------------------------------------------
    # 5. Flatten and add Bronze metadata
    # --------------------------------------------------

    bronze_df = (
        parsed_df
        .select(
            F.col("parsed_data.event_id").alias("event_id"),

            F.trim(
                F.col("parsed_data.vehicle_vin")
            ).alias("vehicle_vin"),

            F.col("parsed_data.ts").alias("ts"),

            F.col("parsed_data.speed_kmh").alias("speed_kmh"),

            F.col("parsed_data.harsh_braking").alias("harsh_braking"),

            F.col("parsed_data.harsh_acceleration").alias(
                "harsh_acceleration"
            ),

            # Event Hub metadata
            F.col("eventhub_enqueued_time"),
            F.col("eventhub_partition"),
            F.col("eventhub_offset"),

            # Raw ingestion metadata
            F.col("raw_ingestion_timestamp"),

            # Bronze ingestion metadata
            F.current_timestamp().alias(
                "bronze_ingestion_timestamp"
            )
        )
    )

    # --------------------------------------------------
    # 6. Write into managed Bronze table
    # --------------------------------------------------

    query = write_to_bronze(
        dataframe=bronze_df,
        target_table=target_table,
        checkpoint_path=checkpoint_path,
        output_mode="append",
        trigger_available_now=True
    )

    try:
        logger.info("Source: %s", raw_table)
        logger.info("Target: %s", target_table)
        logger.info("Checkpoint: %s", checkpoint_path)
        try:
            query.awaitTermination()
        except Exception:
            logger.exception(
                "Processing failed after %.2f seconds",
                clock.elapsed,
            )
            raise
        log_stream_result(
            query,
            layer="BRONZE",
            source="TELEMATICS",
            target=target_table,
            checkpoint=checkpoint_path,
            duration_seconds=clock.elapsed,
            origin=raw_table,
        )
    finally:
        reset_log_context(tokens)


def run_telematics_processing(spark, config: dict) -> None:
    """
    Entry point for Telematics Bronze processing.
    """

    telematics_config = config["sources"]["telematics"]

    process_telematics(
        spark=spark,
        source_config=telematics_config
    )
