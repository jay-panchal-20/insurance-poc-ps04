# from insurance_lakehouse.common.logger import get_logger

# from insurance_lakehouse.ingestion.autoloader import (
#     ingest_with_autoloader
# )


# logger = get_logger(__name__)


# def run_batch_ingestion(spark, config: dict) -> None:
#     """
#     Orchestrate Vehicle API and Policy batch ingestion.
#     """

#     logger.info("========================================")
#     logger.info("BATCH INGESTION STARTED")
#     logger.info("========================================")

#     sources = config.get("sources", {})

#     batch_sources = ["vehicle", "policy"]

#     for source_name in batch_sources:

#         source_config = sources.get(source_name)

#         if not source_config:
#             raise ValueError(
#                 f"Missing configuration for source: {source_name}"
#             )

#         if source_config.get("source_type") != "autoloader":
#             raise ValueError(
#                 f"Invalid source type for {source_name}"
#             )

#         logger.info(
#             "Starting ingestion for source: %s",
#             source_name
#         )

#         ingest_with_autoloader(
#             spark=spark,
#             source_name=source_name,
#             source_config=source_config
#         )

#         logger.info(
#             "Completed ingestion for source: %s",
#             source_name
#         )

#     logger.info("========================================")
#     logger.info("BATCH INGESTION COMPLETED")
#     logger.info("========================================")




# ========================new==========================



from insurance_lakehouse.common.logger import get_logger

from insurance_lakehouse.ingestion.autoloader import (
    ingest_with_autoloader
)


logger = get_logger(__name__)


def run_source_ingestion(
    spark,
    config: dict,
    source_name: str
) -> None:
    """
    Execute Auto Loader ingestion for one configured source.
    """

    logger.info(
        "Starting ingestion for source: %s",
        source_name
    )

    sources = config.get("sources", {})
    source_config = sources.get(source_name)

    if not source_config:
        raise ValueError(
            f"Missing configuration for source: {source_name}"
        )

    if source_config.get("source_type") != "autoloader":
        raise ValueError(
            f"Invalid source type for {source_name}"
        )

    ingest_with_autoloader(
        spark=spark,
        source_name=source_name,
        source_config=source_config
    )

    logger.info(
        "Completed ingestion for source: %s",
        source_name
    )


def run_api_ingestion(spark, config: dict) -> None:
    """Ingest Vehicle API JSON files from Raw to Bronze."""

    logger.info("VEHICLE API INGESTION STARTED")

    run_source_ingestion(
        spark=spark,
        config=config,
        source_name="vehicle"
    )

    logger.info("VEHICLE API INGESTION COMPLETED")


def run_batch_ingestion(spark, config: dict) -> None:
    """Ingest Policy batch CSV files from Raw to Bronze."""

    logger.info("POLICY BATCH INGESTION STARTED")

    run_source_ingestion(
        spark=spark,
        config=config,
        source_name="policy"
    )

    logger.info("POLICY BATCH INGESTION COMPLETED")
