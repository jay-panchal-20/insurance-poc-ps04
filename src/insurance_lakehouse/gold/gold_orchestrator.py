from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING, Any

from insurance_lakehouse.common.config_loader import load_config
from insurance_lakehouse.common.logger import (
    StageClock,
    get_logger,
    log_context,
    log_pipeline_banner,
    log_pipeline_summary,
)
from insurance_lakehouse.gold.gold_processor import (
    execute_gold_sql,
)

if TYPE_CHECKING:
    from pyspark.sql import SparkSession


logger = get_logger(__name__)


def run_gold_processing(
    spark: SparkSession,
    config: dict[str, Any] | None = None,
) -> dict:

    resolved_config = config if config is not None else load_config("dev")
    environment = resolved_config.get("environment", "dev")
    clock = StageClock()
    with log_context(layer="GOLD", source="PIPELINE", environment=environment):
        log_pipeline_banner(pipeline="GOLD", environment=environment)
    catalog = resolved_config["catalog"]
    gold_schema = resolved_config["schemas"]["gold"]

    spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.`{gold_schema}`")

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
                    sql_path=sql_path,
                    config=resolved_config,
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
        successful = sum(1 for item in results.values() if item.get("status") == "SUCCESS")
        failed = sum(1 for item in results.values() if item.get("status") == "FAILED")
        status = "FAILED" if failed else "SUCCESS"
        log_pipeline_summary(
            pipeline="GOLD",
            status=status,
            duration_seconds=clock.elapsed,
            details=[
                f"Total Views: {len(results)}",
                f"Successful Views: {successful}",
                f"Failed Views: {failed}",
            ],
        )

    return results
