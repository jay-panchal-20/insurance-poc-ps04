from pyspark.sql import functions as F

from insurance_lakehouse.common.logger import (
    StageClock,
    bind_log_context,
    get_logger,
    log_stream_result,
    reset_log_context,
)
from insurance_lakehouse.common.secrets import resolve_secret


logger = get_logger(__name__)


def ingest_eventhub_to_raw(
    spark,
    source_name: str,
    source_config: dict
) -> None:
    """
    Read an Azure Event Hub stream through Kafka
    and append the raw events to a managed Delta table.
    """

    if source_config.get("source_type") != "eventhub_kafka":
        raise ValueError(
            f"Source '{source_name}' is not configured for Event Hub Kafka"
        )

    namespace = source_config["eventhub_namespace"]
    eventhub_name = source_config["eventhub_name"]

    secret_scope = source_config["secret_scope"]
    secret_key = source_config["secret_key"]

    raw_table = source_config["raw_table"]
    checkpoint_path = source_config["raw_checkpoint_path"]

    clock = StageClock()
    tokens = bind_log_context(layer="RAW", source=source_name.upper())
    try:
        logger.info("Processing started")
        logger.info("Event Hub namespace: %s", namespace)
        logger.info("Event Hub: %s", eventhub_name)
        logger.info("Target: %s", raw_table)
        logger.info("Checkpoint: %s", checkpoint_path)
        logger.info("Trigger: availableNow")

        connection_string = source_config.get("connection_string") or resolve_secret(
            secret_scope=secret_scope,
            secret_key=secret_key,
            env_var=source_config.get("env_var"),
            spark=spark,
        )

        kafka_options = {
            "kafka.bootstrap.servers": (
                f"{namespace}.servicebus.windows.net:9093"
            ),
            "subscribe": eventhub_name,
            "kafka.security.protocol": "SASL_SSL",
            "kafka.sasl.mechanism": "PLAIN",
            "kafka.sasl.jaas.config": (
                'kafkashaded.org.apache.kafka.common.security.plain.'
                'PlainLoginModule required '
                'username="$ConnectionString" '
                f'password="{connection_string}";'
            ),
            "startingOffsets": source_config.get(
                "starting_offsets", "earliest"
            )
        }

        eventhub_stream = (
            spark.readStream
            .format("kafka")
            .options(**kafka_options)
            .load()
        )

        raw_df = (
            eventhub_stream
            .select(
                F.col("value").cast("string").alias("value"),
                F.col("timestamp").alias("eventhub_enqueued_time"),
                F.col("partition").alias("eventhub_partition"),
                F.col("offset").alias("eventhub_offset"),
                F.current_timestamp().alias(
                    "raw_ingestion_timestamp"
                )
            )
        )

        query = (
            raw_df.writeStream
            .format("delta")
            .outputMode("append")
            .option("checkpointLocation", checkpoint_path)
            .trigger(availableNow=True)
            .toTable(raw_table)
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
            target=raw_table,
            checkpoint=checkpoint_path,
            duration_seconds=clock.elapsed,
            origin=eventhub_name,
        )
    finally:
        reset_log_context(tokens)
