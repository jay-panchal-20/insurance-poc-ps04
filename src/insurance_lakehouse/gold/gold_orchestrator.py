
import logging
from pathlib import Path

from pyspark.sql import SparkSession

from insurance_lakehouse.gold.gold_processor import (
    execute_gold_sql,
)


logger = logging.getLogger(__name__)


def run_gold_processing(
    spark: SparkSession
) -> dict:

    logger.info("========================================")
    logger.info("GOLD LAYER PROCESSING STARTED")
    logger.info("========================================")

    sql_directory = Path(__file__).resolve().parent / "sql"

    results = {}

    try:

        if not sql_directory.is_dir():
            raise FileNotFoundError(
                f"Gold SQL directory not found: {sql_directory}"
            )

        sql_files = sorted(
            sql_directory.glob("*.sql")
        )

        if not sql_files:
            raise FileNotFoundError(
                "No Gold SQL files found."
            )

        logger.info(
            "Found %d Gold SQL files",
            len(sql_files)
        )

        for sql_path in sql_files:

            kpi_name = sql_path.stem

            logger.info(
                "Processing Gold KPI: %s",
                kpi_name
            )

            try:

                duration = execute_gold_sql(
                    spark=spark,
                    sql_path=sql_path
                )

                results[kpi_name] = {
                    "status": "SUCCESS",
                    "duration_seconds": duration
                }

            except Exception:

                logger.exception(
                    "Gold KPI processing failed: %s",
                    kpi_name
                )

                results[kpi_name] = {
                    "status": "FAILED"
                }

                raise

    finally:

        logger.info("========================================")
        logger.info("GOLD PROCESSING RESULTS: %s", results)
        logger.info("========================================")

    logger.info("GOLD LAYER PROCESSING COMPLETED")

    return results
