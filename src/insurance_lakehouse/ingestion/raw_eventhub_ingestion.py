
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from insurance_lakehouse.common.logger import get_logger

logger = get_logger(__name__)


def get_eventhub_connection_options(
    namespace: str,
    eventhub_name: str,
    connection_string: str,
    starting_offsets: str = "earliest"
) -> dict:

    jaas_config = (
        'kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required '
        'username="$ConnectionString" '
        f'password="{connection_string}";'
    )

    return {
        "kafka.bootstrap.servers": f"{namespace}.servicebus.windows.net:9093",
        "subscribe": eventhub_name,
        "startingOffsets": starting_offsets,
        "failOnDataLoss": "false",
        "kafka.security.protocol": "SASL_SSL",
        "kafka.sasl.mechanism": "PLAIN",
        "kafka.sasl.jaas.config": jaas_config
    }


def ingest_raw_eventhub(
    spark: SparkSession,
    source_name: str,
    source_config: dict
) -> None:

    logger.info("Starting Raw ingestion for %s", source_name)

    namespace = source_config["eventhub_namespace"]
    eventhub_name = source_config["eventhub_name"]
    connection_string = source_config["connection_string"]
    target_table = source_config["raw_table"]
    checkpoint_path = source_config["raw_checkpoint_path"]

    kafka_options = get_eventhub_connection_options(
        namespace=namespace,
        eventhub_name=eventhub_name,
        connection_string=connection_string,
        starting_offsets=source_config.get(
            "starting_offsets", "earliest"
        )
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

    query.awaitTermination()

    logger.info(
        "Raw ingestion completed: %s -> %s",
        source_name,
        target_table
    )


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

    logger.info("Raw Event Hub ingestion started")

    ingest_raw_cdc(spark, config)
    ingest_raw_telematics(spark, config)

    logger.info("Raw Event Hub ingestion completed successfully")



def run_raw_cdc_ingestion(
    spark: SparkSession,
    config: dict
) -> None:

    logger.info("CDC Event Hub to Raw ingestion started")

    ingest_raw_cdc(
        spark=spark,
        config=config
    )

    logger.info("CDC Event Hub to Raw ingestion completed")


def run_raw_telematics_ingestion(
    spark: SparkSession,
    config: dict
) -> None:

    logger.info("Telematics Event Hub to Raw ingestion started")

    ingest_raw_telematics(
        spark=spark,
        config=config
    )

    logger.info("Telematics Event Hub to Raw ingestion completed")