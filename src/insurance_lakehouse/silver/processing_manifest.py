
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from delta.tables import DeltaTable

from insurance_lakehouse.common.logger import get_logger


logger = get_logger("silver.processing_manifest")


DEFAULT_MANIFEST_TABLE = (
    "insurance_catalog.dq_audit.processed_source_files"
)


def get_manifest_table(env_config: dict | None = None) -> str:
    """Resolve the environment-specific processing manifest table."""

    if not env_config:
        return DEFAULT_MANIFEST_TABLE

    catalog = env_config["catalog"]
    dq_audit_schema = env_config["schemas"]["dq_audit"]
    return f"{catalog}.{dq_audit_schema}.processed_source_files"

SOURCE_FILE_COLUMN = "bronze_source_file"
INGESTION_TIMESTAMP_COLUMN = "bronze_ingestion_timestamp"


def ensure_manifest_table(
    spark: SparkSession,
    manifest_table: str = DEFAULT_MANIFEST_TABLE,
) -> None:
    """
    Create the processing manifest table if it does not exist.
    """

    catalog, schema, _ = manifest_table.split(".")

    spark.sql(
        f"""
        CREATE SCHEMA IF NOT EXISTS `{catalog}`.`{schema}`
        """
    )

    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {manifest_table} (
            source_name STRING,
            source_file STRING,
            bronze_ingestion_timestamp TIMESTAMP,
            batch_id STRING,
            record_count BIGINT,
            processing_status STRING,
            started_at TIMESTAMP,
            processed_at TIMESTAMP,
            error_message STRING
        )
        USING DELTA
        """
    )


def get_pending_source_batches(
    source_df: DataFrame,
    source_name: str,
    manifest_table: str = DEFAULT_MANIFEST_TABLE,
) -> tuple[DataFrame, DataFrame]:
    """
    Return Bronze records and file-ingestion batches that have
    not yet completed successfully in the Silver layer.

    A batch is identified by:
        source_name
        bronze_source_file
        bronze_ingestion_timestamp
    """

    spark = source_df.sparkSession

    required_columns = [
        SOURCE_FILE_COLUMN,
        INGESTION_TIMESTAMP_COLUMN,
    ]

    missing_columns = [
        column
        for column in required_columns
        if column not in source_df.columns
    ]

    if missing_columns:
        raise ValueError(
            "Bronze source is missing required incremental "
            f"metadata columns: {missing_columns}"
        )

    ensure_manifest_table(spark, manifest_table)

    invalid_metadata = source_df.filter(
        F.col(SOURCE_FILE_COLUMN).isNull()
        | F.col(INGESTION_TIMESTAMP_COLUMN).isNull()
    )

    if invalid_metadata.limit(1).count() > 0:
        raise ValueError(
            "Bronze source contains records with null file "
            "or ingestion timestamp metadata."
        )

    source_batches = (
        source_df
        .groupBy(
            SOURCE_FILE_COLUMN,
            INGESTION_TIMESTAMP_COLUMN,
        )
        .agg(
            F.count("*").cast("long").alias("record_count")
        )
    )

    successful_batches = (
        spark.table(manifest_table)
        .filter(
            (F.col("source_name") == source_name)
            & (F.col("processing_status") == "SUCCESS")
        )
        .select(
            F.col("source_file").alias(SOURCE_FILE_COLUMN),
            F.col("bronze_ingestion_timestamp").alias(
                INGESTION_TIMESTAMP_COLUMN
            ),
        )
        .dropDuplicates()
    )

    pending_batches = source_batches.join(
        successful_batches,
        on=[
            SOURCE_FILE_COLUMN,
            INGESTION_TIMESTAMP_COLUMN,
        ],
        how="left_anti",
    )

    pending_source_df = source_df.join(
        pending_batches.select(
            SOURCE_FILE_COLUMN,
            INGESTION_TIMESTAMP_COLUMN,
        ),
        on=[
            SOURCE_FILE_COLUMN,
            INGESTION_TIMESTAMP_COLUMN,
        ],
        how="inner",
    )

    return pending_source_df, pending_batches



def update_manifest_status(
    spark: SparkSession,
    batches_df: DataFrame,
    source_name: str,
    batch_id: str,
    processing_status: str,
    manifest_table: str = DEFAULT_MANIFEST_TABLE,
    error_message: str | None = None,
) -> None:
    """
    Insert or update manifest entries for a processing attempt.

    Supported statuses:
        IN_PROGRESS
        SUCCESS
        FAILED
    """

    allowed_statuses = {
        "IN_PROGRESS",
        "SUCCESS",
        "FAILED",
    }

    status = processing_status.upper()

    if status not in allowed_statuses:
        raise ValueError(
            f"Unsupported manifest status: {processing_status}"
        )

    ensure_manifest_table(spark, manifest_table)

    required_columns = [
        SOURCE_FILE_COLUMN,
        INGESTION_TIMESTAMP_COLUMN,
        "record_count",
    ]

    missing_columns = [
        column
        for column in required_columns
        if column not in batches_df.columns
    ]

    if missing_columns:
        raise ValueError(
            f"Manifest batch dataframe is missing columns: "
            f"{missing_columns}"
        )

    manifest_updates = (
        batches_df
        .select(
            F.lit(source_name).alias("source_name"),
            F.col(SOURCE_FILE_COLUMN).alias("source_file"),
            F.col(INGESTION_TIMESTAMP_COLUMN).alias(
                "bronze_ingestion_timestamp"
            ),
            F.lit(batch_id).alias("batch_id"),
            F.col("record_count").cast("long").alias("record_count"),
        )
        .withColumn("processing_status", F.lit(status))
        .withColumn("started_at", F.current_timestamp())
        .withColumn(
            "processed_at",
            F.when(
                F.lit(status in {"SUCCESS", "FAILED"}),
                F.current_timestamp(),
            ).otherwise(F.lit(None).cast("timestamp")),
        )
        .withColumn("error_message", F.lit(error_message))
    )

    (
        DeltaTable.forName(spark, manifest_table)
        .alias("target")
        .merge(
            manifest_updates.alias("source"),
            """
            target.source_name = source.source_name
            AND target.source_file = source.source_file
            AND target.bronze_ingestion_timestamp =
                source.bronze_ingestion_timestamp
            """,
        )
        .whenMatchedUpdate(
            set={
                "source_name": "source.source_name",
                "source_file": "source.source_file",
                "bronze_ingestion_timestamp":
                    "source.bronze_ingestion_timestamp",
                "batch_id": "source.batch_id",
                "record_count": "source.record_count",
                "processing_status": "source.processing_status",
                "started_at": """
                    CASE
                        WHEN target.batch_id = source.batch_id
                        THEN target.started_at
                        ELSE source.started_at
                    END
                """,
                "processed_at": "source.processed_at",
                "error_message": "source.error_message",
            }
        )
        .whenNotMatchedInsertAll()
        .execute()
    )

    logger.info(
        "Manifest updated: source=%s, batch_id=%s, status=%s",
        source_name,
        batch_id,
        status,
    )
