
import logging
import time
from pathlib import Path

from pyspark.sql import SparkSession


logger = logging.getLogger(__name__)


def execute_gold_sql(
    spark: SparkSession,
    sql_path: Path
) -> float:

    start_time = time.perf_counter()

    if not sql_path.is_file():
        raise FileNotFoundError(
            f"Gold SQL file not found: {sql_path}"
        )

    sql_query = sql_path.read_text(
        encoding="utf-8"
    ).strip()

    if not sql_query:
        raise ValueError(
            f"Gold SQL file is empty: {sql_path.name}"
        )

    logger.info(
        "Executing Gold SQL file: %s",
        sql_path.name
    )

    spark.sql(sql_query)

    duration = round(
        time.perf_counter() - start_time,
        2
    )

    logger.info(
        "Successfully executed %s in %.2f seconds",
        sql_path.name,
        duration
    )

    return duration
