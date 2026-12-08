from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    DecimalType,
    DateType
)

from insurance_lakehouse.common.logger import (
    StageClock,
    bind_log_context,
    get_logger,
    log_pipeline_summary,
    log_stream_result,
    reset_log_context,
)
from insurance_lakehouse.ingestion.bronze_writer import write_to_bronze


logger = get_logger(__name__)


# ============================================================
# 1. CDC DATA SCHEMAS
# ============================================================

def get_claim_schema():

    return StructType([
        StructField("claim_id", StringType()),
        StructField("policy_id", StringType()),
        StructField("claim_type", StringType()),
        StructField("claim_description", StringType()),
        StructField("claim_category", StringType()),
        StructField("incident_date", DateType()),
        StructField("reported_date", DateType()),
        StructField("claim_amount", DecimalType(18, 2)),
        StructField("approved_amount", DecimalType(18, 2)),
        StructField("settlement_amount", DecimalType(18, 2)),
        StructField("claim_status", StringType())
    ])


def get_payment_schema():

    return StructType([
        StructField("payment_id", StringType()),
        StructField("policy_id", StringType()),
        StructField("installment_number", StringType()),
        StructField("due_date", DateType()),
        StructField("amount_due", DecimalType(18, 2)),
        StructField("amount_paid", DecimalType(18, 2)),
        StructField("payment_status", StringType()),
        StructField("payment_date", DateType())
    ])


# ============================================================
# 2. COMMON CDC METADATA SCHEMA
# ============================================================

def get_metadata_schema():

    return StructType([
        StructField("start_lsn", StringType()),
        StructField("seqval", StringType()),
        StructField("operation", IntegerType()),
        StructField("operation_name", StringType()),
        StructField("update_mask", StringType())
    ])


# ============================================================
# 3. COMMON CDC PAYLOAD SCHEMA
# ============================================================

def get_payload_schema(data_schema):

    return StructType([
        StructField("source", StringType()),
        StructField("schema", StringType()),
        StructField("table", StringType()),
        StructField("event_type", StringType()),
        StructField("cdc_metadata", get_metadata_schema()),
        StructField("data", data_schema),
        StructField("event_created_at_utc", StringType())
    ])


# ============================================================
# 4. FLATTEN CDC EVENTS
# ============================================================

def flatten_cdc_events(
    raw_stream,
    source_table: str,
    data_schema
):

    payload_schema = get_payload_schema(data_schema)

    parsed_df = (
        raw_stream
        .withColumn(
            "decoded_value",
            F.col("value").cast("string")
        )
        .withColumn(
            "payload",
            F.from_json(
                F.col("decoded_value"),
                payload_schema
            )
        )
    )

    # Preserve all four CDC operation types.
    valid_operations = [1, 2, 3, 4]

    filtered_df = parsed_df.filter(
        (F.col("payload.table") == source_table) &
        (F.col("payload.cdc_metadata.operation").isin(valid_operations))
    )

    # Extract the business data fields dynamically.
    data_columns = [
        F.col(f"payload.data.{field.name}").alias(field.name)
        for field in data_schema.fields
    ]

    metadata_columns = [
        F.col("payload.event_type").alias("event_type"),
        F.col("payload.cdc_metadata.operation").alias("operation"),
        F.col("payload.cdc_metadata.operation_name").alias("operation_name"),
        F.col("payload.cdc_metadata.start_lsn").alias("start_lsn"),
        F.col("payload.cdc_metadata.seqval").alias("seqval"),
        F.col("payload.cdc_metadata.update_mask").alias("update_mask"),
        F.col("payload.event_created_at_utc").alias("event_created_at_utc")
    ]

    event_columns = [
        F.col("eventhub_enqueued_time"),
        F.col("eventhub_partition"),
        F.col("eventhub_offset"),
        F.col("raw_ingestion_timestamp")
    ]

    return filtered_df.select(
        *data_columns,
        *metadata_columns,
        *event_columns
    )


# ============================================================
# 5. PROCESS INDIVIDUAL CDC TABLE
# ============================================================

def process_cdc_table(
    spark,
    source_config: dict,
    source_table: str,
    target_table: str,
    data_schema
):

    raw_table = source_config["raw_table"]

    checkpoint_root = source_config["bronze_checkpoint_root"]

    checkpoint_name = source_table.replace("dbo_", "")

    checkpoint_path = (
        checkpoint_root.rstrip("/") +
        "/" + checkpoint_name + "/"
    )

    # Read Raw CDC table as a streaming source.
    raw_stream = spark.readStream.table(raw_table)

    # Parse and flatten events for this source table.
    bronze_df = flatten_cdc_events(
        raw_stream=raw_stream,
        source_table=source_table,
        data_schema=data_schema
    )

    # Append to managed Bronze Delta table.
    query = write_to_bronze(
        dataframe=bronze_df,
        target_table=target_table,
        checkpoint_path=checkpoint_path,
        output_mode="append",
        trigger_available_now=True
    )

    clock = StageClock()
    tokens = bind_log_context(layer="BRONZE", source=source_table.upper())
    try:
        logger.info("Processing started")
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
            source=source_table.upper(),
            target=target_table,
            checkpoint=checkpoint_path,
            duration_seconds=clock.elapsed,
            origin=raw_table,
        )
    finally:
        reset_log_context(tokens)


# ============================================================
# 6. CDC ORCHESTRATOR
# ============================================================

def run_cdc_processing(spark, config: dict):

    clock = StageClock()
    logger.info("CDC Bronze processing started")

    cdc_config = config["sources"]["cdc"]

    if not cdc_config.get("preserve_all_operations", False):
        raise ValueError(
            "CDC configuration must preserve all operations."
        )

    tables = cdc_config["tables"]

    # Claim CDC
    if "dbo_claim" in tables:

        process_cdc_table(
            spark=spark,
            source_config=cdc_config,
            source_table="dbo_claim",
            target_table=tables["dbo_claim"],
            data_schema=get_claim_schema()
        )

    # Premium Payment CDC
    if "dbo_premiumpayment" in tables:

        process_cdc_table(
            spark=spark,
            source_config=cdc_config,
            source_table="dbo_premiumpayment",
            target_table=tables["dbo_premiumpayment"],
            data_schema=get_payment_schema()
        )

    log_pipeline_summary(
        pipeline="BRONZE CDC",
        status="SUCCESS",
        duration_seconds=clock.elapsed,
        details=["Sources: CLAIM, PREMIUM PAYMENT"],
    )
