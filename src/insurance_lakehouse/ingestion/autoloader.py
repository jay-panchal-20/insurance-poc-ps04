from pyspark.sql import functions as F

from insurance_lakehouse.common.logger import (
    StageClock,
    bind_log_context,
    get_logger,
    log_stream_result,
    reset_log_context,
)


logger = get_logger(__name__)


def ingest_with_autoloader(spark, source_name: str, source_config: dict) -> None:
    """
    Ingest files from ADLS into a managed Bronze Delta table using Auto Loader.

    Supports JSON and CSV sources.
    """

    source_type = source_config["source_type"]
    file_format = source_config["format"].lower()

    source_path = source_config["source_path"]
    schema_path = source_config["schema_path"]
    checkpoint_path = source_config["checkpoint_path"]
    target_table = source_config["target_table"]

    if source_type != "autoloader":
        raise ValueError(
            f"Source '{source_name}' is not configured for Auto Loader"
        )

    if file_format not in ("json", "csv"):
        raise ValueError(
            f"Unsupported Auto Loader format: {file_format}"
        )

    clock = StageClock()
    tokens = bind_log_context(layer="BRONZE", source=source_name.upper())
    try:
        logger.info("Processing started")
        logger.info("Source path: %s", source_path)
        logger.info("File format: %s", file_format)
        logger.info("Target: %s", target_table)
        logger.info("Checkpoint: %s", checkpoint_path)
        logger.info("Schema location: %s", schema_path)
        logger.info("Trigger: availableNow")

        reader = (
            spark.readStream
            .format("cloudFiles")
            .option("cloudFiles.format", file_format)
            .option("cloudFiles.schemaLocation", schema_path)
            .option(
                "cloudFiles.inferColumnTypes",
                str(source_config.get("infer_column_types", True)).lower()
            )
            .option(
                "cloudFiles.schemaEvolutionMode",
                source_config.get("schema_evolution_mode", "addNewColumns")
            )
        )

        if file_format == "json":
            reader = reader.option(
                "multiLine",
                str(source_config.get("multiline", False)).lower()
            )

        elif file_format == "csv":
            reader = (
                reader
                .option(
                    "header",
                    str(source_config.get("header", True)).lower()
                )
                .option(
                    "multiLine",
                    str(source_config.get("multiline", False)).lower()
                )
            )

        source_df = reader.load(source_path)

        bronze_df = (
            source_df
            .withColumn(
                "bronze_ingestion_timestamp",
                F.current_timestamp()
            )
            .withColumn(
                "bronze_source_file",
                F.col("_metadata.file_name")
            )
        )

        query = (
            bronze_df.writeStream
            .format("delta")
            .outputMode("append")
            .option("checkpointLocation", checkpoint_path)
            .option("mergeSchema", "true")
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
            layer="BRONZE",
            source=source_name.upper(),
            target=target_table,
            checkpoint=checkpoint_path,
            duration_seconds=clock.elapsed,
            origin=source_path,
        )
    finally:
        reset_log_context(tokens)
