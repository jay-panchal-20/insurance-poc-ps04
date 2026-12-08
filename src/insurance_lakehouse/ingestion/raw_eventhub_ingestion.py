from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from insurance_lakehouse.common.logger import (
    StageClock,
    bind_log_context,
    get_logger,
    log_context,
    log_pipeline_banner,
    log_pipeline_summary,
    log_stream_result,
    reset_log_context,
)
from insurance_lakehouse.common.secrets import resolve_secret

logger = get_logger(__name__)


def get_eventhub_connection_options(
    namespace: str,
    eventhub_name: str,
    connection_string: str,
    starting_offsets: str = "earliest",
    consumer_group: str | None = None,
) -> dict:

    jaas_config = (
        'kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required '
        'username="$ConnectionString" '
        f'password="{connection_string}";'
    )

    options = {
        "kafka.bootstrap.servers": f"{namespace}.servicebus.windows.net:9093",
        "subscribe": eventhub_name,
        "startingOffsets": starting_offsets,
        "failOnDataLoss": "false",
        "kafka.security.protocol": "SASL_SSL",
        "kafka.sasl.mechanism": "PLAIN",
        "kafka.sasl.jaas.config": jaas_config,
    }

    if consumer_group:
        options["groupIdPrefix"] = consumer_group

    return options


def ingest_raw_eventhub(
    spark: SparkSession,
    source_name: str,
    source_config: dict
) -> None:

    namespace = source_config["eventhub_namespace"]
    eventhub_name = source_config["eventhub_name"]
    target_table = source_config["raw_table"]
    checkpoint_path = source_config["raw_checkpoint_path"]
    consumer_group = source_config.get("consumer_group")
    clock = StageClock()
    tokens = bind_log_context(layer="RAW", source=source_name.upper())

    try:
        logger.info("Processing started")
        logger.info("Event Hub namespace: %s", namespace)
        logger.info("Event Hub: %s", eventhub_name)
        logger.info("Consumer group: %s", consumer_group or "-")
        logger.info("Target: %s", target_table)
        logger.info("Checkpoint: %s", checkpoint_path)
        logger.info("Trigger: availableNow")

        connection_string = source_config.get("connection_string")
        if not connection_string:
            connection_string = resolve_secret(
                secret_scope=source_config.get("secret_scope"),
                secret_key=source_config.get("secret_key"),
                env_var=source_config.get("env_var"),
                spark=spark,
            )

        kafka_options = get_eventhub_connection_options(
            namespace=namespace,
            eventhub_name=eventhub_name,
            connection_string=connection_string,
            starting_offsets=source_config.get(
                "starting_offsets", "earliest"
            ),
            consumer_group=source_config.get("consumer_group"),
        )

        eventhub_stream = (
            spark.readStream
            .format("kafka")
            .options(**kafka_options)
            .load()
        )

        raw_df = eventhub_stream.select(
            F.col("value").cast("string").alias("value"),
            F.col("key").cast("string").alias("eventhub_key"),
            F.col("timestamp").alias("eventhub_enqueued_time"),
            F.col("partition").alias("eventhub_partition"),
            F.col("offset").alias("eventhub_offset"),
            F.current_timestamp().alias("raw_ingestion_timestamp")
        )

        query = (
            raw_df.writeStream
            .format("delta")
            .outputMode("append")
            .option("checkpointLocation", checkpoint_path)
            .trigger(availableNow=True)
            .toTable(target_table)
        )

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
            layer="RAW",
            source=source_name.upper(),
            target=target_table,
            checkpoint=checkpoint_path,
            duration_seconds=clock.elapsed,
            origin=eventhub_name,
        )
    finally:
        reset_log_context(tokens)


def ingest_raw_cdc(spark: SparkSession, config: dict) -> None:

    ingest_raw_eventhub(
        spark=spark,
        source_name="CDC",
        source_config=config["sources"]["cdc"]
    )


def ingest_raw_telematics(spark: SparkSession, config: dict) -> None:

    ingest_raw_eventhub(
        spark=spark,
        source_name="Telematics",
        source_config=config["sources"]["telematics"]
    )


def run_raw_eventhub_ingestion(
    spark: SparkSession,
    config: dict
) -> None:

    environment = config.get("environment", "-")
    clock = StageClock()
    with log_context(layer="RAW", source="EVENTHUB", environment=environment):
        log_pipeline_banner(pipeline="RAW EVENTHUB", environment=environment)
        try:
            ingest_raw_cdc(spark, config)
            ingest_raw_telematics(spark, config)
        except Exception:
            logger.exception(
                "Raw Event Hub ingestion failed after %.2f seconds",
                clock.elapsed,
            )
            log_pipeline_summary(
                pipeline="RAW EVENTHUB",
                status="FAILED",
                duration_seconds=clock.elapsed,
                details=["Sources: CDC, TELEMATICS"],
            )
            raise
        log_pipeline_summary(
            pipeline="RAW EVENTHUB",
            status="SUCCESS",
            duration_seconds=clock.elapsed,
            details=["Sources: CDC, TELEMATICS", "Successful Sources: 2", "Failed Sources: 0"],
        )


def run_raw_cdc_ingestion(
    spark: SparkSession,
    config: dict
) -> None:

    environment = config.get("environment", "-")
    clock = StageClock()
    with log_context(layer="RAW", source="CDC", environment=environment):
        log_pipeline_banner(pipeline="RAW CDC", environment=environment)
        try:
            ingest_raw_cdc(spark=spark, config=config)
        except Exception:
            logger.exception("CDC Event Hub to Raw ingestion failed after %.2f seconds", clock.elapsed)
            log_pipeline_summary(pipeline="RAW CDC", status="FAILED", duration_seconds=clock.elapsed)
            raise
        log_pipeline_summary(pipeline="RAW CDC", status="SUCCESS", duration_seconds=clock.elapsed)


def run_raw_telematics_ingestion(
    spark: SparkSession,
    config: dict
) -> None:

    environment = config.get("environment", "-")
    clock = StageClock()
    with log_context(layer="RAW", source="TELEMATICS", environment=environment):
        log_pipeline_banner(pipeline="RAW TELEMATICS", environment=environment)
        try:
            ingest_raw_telematics(spark=spark, config=config)
        except Exception:
            logger.exception(
                "Telematics Event Hub to Raw ingestion failed after %.2f seconds",
                clock.elapsed,
            )
            log_pipeline_summary(
                pipeline="RAW TELEMATICS",
                status="FAILED",
                duration_seconds=clock.elapsed,
            )
            raise
        log_pipeline_summary(
            pipeline="RAW TELEMATICS",
            status="SUCCESS",
            duration_seconds=clock.elapsed,
        )
