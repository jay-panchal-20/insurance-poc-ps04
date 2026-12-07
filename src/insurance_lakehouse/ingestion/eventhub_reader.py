
from pyspark.sql import functions as F

from insurance_lakehouse.common.logger import get_logger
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

    logger.info(
        "Starting Event Hub ingestion: %s",
        source_name
    )

    # --------------------------------------------------
    # 1. Retrieve Event Hub connection string securely
    # --------------------------------------------------

    connection_string = source_config.get("connection_string") or resolve_secret(
        secret_scope=secret_scope,
        secret_key=secret_key,
        env_var=source_config.get("env_var"),
        spark=spark,
    )

    # --------------------------------------------------
    # 2. Configure Kafka connection
    # --------------------------------------------------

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

    # --------------------------------------------------
    # 3. Read Event Hub messages
    # --------------------------------------------------

    eventhub_stream = (
        spark.readStream
        .format("kafka")
        .options(**kafka_options)
        .load()
    )

    # --------------------------------------------------
    # 4. Select raw payload and metadata
    # --------------------------------------------------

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

    # --------------------------------------------------
    # 5. Append to managed Raw Delta table
    # --------------------------------------------------

    query = (
        raw_df.writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", checkpoint_path)
        .trigger(availableNow=True)
        .toTable(raw_table)
    )

    query.awaitTermination()

    logger.info(
        "Event Hub ingestion completed. Source: %s | Target: %s",
        source_name,
        raw_table
    )
