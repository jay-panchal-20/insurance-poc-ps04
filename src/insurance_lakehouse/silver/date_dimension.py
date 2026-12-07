
from datetime import date

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from insurance_lakehouse.common.logger import get_logger


logger = get_logger("silver.date_dimension")

DEFAULT_START_DATE = "2024-01-01"
DEFAULT_END_DATE = "2028-12-31"

DEFAULT_DATE_TABLE = "insurance_catalog.silver.dim_date"


def get_date_dimension_settings(
    env_config: dict | None = None,
) -> dict[str, str]:
    """Resolve date dimension table name and calendar range from environment config."""

    if not env_config:
        return {
            "table_name": DEFAULT_DATE_TABLE,
            "start_date": DEFAULT_START_DATE,
            "end_date": DEFAULT_END_DATE,
        }

    catalog = env_config["catalog"]
    silver_schema = env_config["schemas"]["silver"]
    silver_cfg = env_config.get("silver", {})

    return {
        "table_name": f"{catalog}.{silver_schema}.dim_date",
        "start_date": silver_cfg.get("date_dimension_start", DEFAULT_START_DATE),
        "end_date": silver_cfg.get("date_dimension_end", DEFAULT_END_DATE),
    }


def generate_date_dimension(
    spark: SparkSession,
    start_date: str = DEFAULT_START_DATE,
    end_date: str = DEFAULT_END_DATE
) -> DataFrame:
    """
    Generate a calendar date dimension.

    Creates one row per calendar date and an additional
    unknown member with date_sk = -1.
    """

    start = date.fromisoformat(start_date)
    end = date.fromisoformat(end_date)

    if start > end:
        raise ValueError(
            "start_date cannot be greater than end_date"
        )

    logger.info(
        "Generating date dimension from %s to %s",
        start_date,
        end_date
    )

    calendar_df = spark.sql(
        f"""
        SELECT EXPLODE(
            SEQUENCE(
                TO_DATE('{start_date}'),
                TO_DATE('{end_date}'),
                INTERVAL 1 DAY
            )
        ) AS full_date
        """
    )

    # --------------------------------------------------
    # Calendar attributes
    # --------------------------------------------------

    calendar_df = (
        calendar_df

        .withColumn(
            "date_sk",
            F.date_format("full_date", "yyyyMMdd").cast("INT")
        )

        .withColumn(
            "day_of_month",
            F.dayofmonth("full_date")
        )

        .withColumn(
            "day_name",
            F.date_format("full_date", "EEEE")
        )

        # Monday = 1, Sunday = 7
        .withColumn(
            "day_of_week",
            ((F.dayofweek("full_date") + 5) % 7) + 1
        )

        .withColumn(
            "week_of_year",
            F.weekofyear("full_date")
        )

        .withColumn(
            "month_number",
            F.month("full_date")
        )

        .withColumn(
            "month_name",
            F.date_format("full_date", "MMMM")
        )

        .withColumn(
            "quarter",
            F.quarter("full_date")
        )

        .withColumn(
            "year",
            F.year("full_date")
        )

        .withColumn(
            "is_weekend",
            F.dayofweek("full_date").isin(1, 7)
        )

        .withColumn(
            "month_start_date",
            F.trunc("full_date", "month")
        )

        .withColumn(
            "month_end_date",
            F.last_day("full_date")
        )

        # Quarter start: January, April, July or October 1st.
        .withColumn(
            "quarter_start_date",
            F.make_date(
                F.year("full_date"),
                ((F.quarter("full_date") - 1) * 3) + 1,
                F.lit(1)
            )
        )

        # Quarter end: last day of the third month.
        .withColumn(
            "quarter_end_date",
            F.last_day(
                F.add_months(
                    F.col("quarter_start_date"),
                    2
                )
            )
        )

        .withColumn(
            "year_start_date",
            F.make_date(
                F.year("full_date"),
                F.lit(1),
                F.lit(1)
            )
        )

        .withColumn(
            "year_end_date",
            F.make_date(
                F.year("full_date"),
                F.lit(12),
                F.lit(31)
            )
        )
    )

    # --------------------------------------------------
    # Unknown date member
    # --------------------------------------------------

    unknown_member = (
        calendar_df.limit(0)
        .select(
            F.lit(-1).cast("INT").alias("date_sk"),
            F.lit(None).cast("DATE").alias("full_date"),
            F.lit(None).cast("INT").alias("day_of_month"),
            F.lit(None).cast("STRING").alias("day_name"),
            F.lit(None).cast("INT").alias("day_of_week"),
            F.lit(None).cast("INT").alias("week_of_year"),
            F.lit(None).cast("INT").alias("month_number"),
            F.lit(None).cast("STRING").alias("month_name"),
            F.lit(None).cast("INT").alias("quarter"),
            F.lit(None).cast("INT").alias("year"),
            F.lit(None).cast("BOOLEAN").alias("is_weekend"),
            F.lit(None).cast("DATE").alias("month_start_date"),
            F.lit(None).cast("DATE").alias("month_end_date"),
            F.lit(None).cast("DATE").alias("quarter_start_date"),
            F.lit(None).cast("DATE").alias("quarter_end_date"),
            F.lit(None).cast("DATE").alias("year_start_date"),
            F.lit(None).cast("DATE").alias("year_end_date")
        )
    )

    # --------------------------------------------------
    # Final schema
    # --------------------------------------------------

    result_df = calendar_df.select(
        "date_sk",
        "full_date",
        "day_of_month",
        "day_name",
        "day_of_week",
        "week_of_year",
        "month_number",
        "month_name",
        "quarter",
        "year",
        "is_weekend",
        "month_start_date",
        "month_end_date",
        "quarter_start_date",
        "quarter_end_date",
        "year_start_date",
        "year_end_date"
    )

    result_df = result_df.unionByName(unknown_member)

    logger.info(
        "Date dimension DataFrame generated successfully"
    )

    return result_df


def ensure_date_dimension(
    spark: SparkSession,
    table_name: str = DEFAULT_DATE_TABLE,
    start_date: str = DEFAULT_START_DATE,
    end_date: str = DEFAULT_END_DATE
) -> None:
    """
    Create or incrementally maintain the Silver date dimension.

    Existing date members are preserved.
    New date members are inserted.
    """

    from delta.tables import DeltaTable

    logger.info(
        "Maintaining date dimension: %s",
        table_name
    )

    # --------------------------------------------------
    # Create schema if required
    # --------------------------------------------------

    catalog, schema, _ = table_name.split(".")

    spark.sql(
        f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.`{schema}`"
    )

    source_df = generate_date_dimension(
        spark=spark,
        start_date=start_date,
        end_date=end_date
    )

    # --------------------------------------------------
    # Initial table creation
    # --------------------------------------------------

    if not spark.catalog.tableExists(table_name):

        (
            source_df.write
            .format("delta")
            .mode("append")
            .saveAsTable(table_name)
        )

        logger.info(
            "Date dimension created successfully: %s",
            table_name
        )

        return

    # --------------------------------------------------
    # Incremental Delta MERGE
    # --------------------------------------------------

    target = DeltaTable.forName(
        spark,
        table_name
    )

    (
        target.alias("target")
        .merge(
            source_df.alias("source"),
            "target.date_sk = source.date_sk"
        )
        .whenNotMatchedInsertAll()
        .execute()
    )

    logger.info(
        "Date dimension maintained successfully: %s",
        table_name
    )
