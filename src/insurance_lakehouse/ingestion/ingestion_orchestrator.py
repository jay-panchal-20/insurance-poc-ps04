
from insurance_lakehouse.common.logger import get_logger
from insurance_lakehouse.ingestion.autoloader import ingest_with_autoloader


logger = get_logger(__name__)


def run_bronze_ingestion(spark, config: dict) -> None:
    """
    Orchestrates file-based Bronze ingestion.

    Currently handles:
        - Vehicle JSON through Auto Loader
        - Policy CSV through Auto Loader

    CDC and Telematics will be handled by separate processors.
    """

    logger.info("Bronze ingestion orchestration started")

    sources = config.get("sources", {})

    for source_name, source_config in sources.items():

        source_type = source_config.get("source_type")

        if source_type == "autoloader":

            logger.info(
                "Starting Auto Loader ingestion for source: %s",
                source_name
            )

            try:
                ingest_with_autoloader(
                    spark=spark,
                    source_name=source_name,
                    source_config=source_config
                )

                logger.info(
                    "Successfully completed source: %s",
                    source_name
                )

            except Exception:
                logger.exception(
                    "Auto Loader ingestion failed for source: %s",
                    source_name
                )
                raise

        else:
            logger.info(
                "Skipping source '%s'. Ingestion type: %s",
                source_name,
                source_type
            )

    logger.info("Bronze ingestion orchestration completed")
