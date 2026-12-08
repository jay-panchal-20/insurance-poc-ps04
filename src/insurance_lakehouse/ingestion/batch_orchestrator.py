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



from insurance_lakehouse.common.logger import (
    StageClock,
    get_logger,
    log_context,
    log_pipeline_banner,
    log_pipeline_summary,
)

from insurance_lakehouse.ingestion.autoloader import (
    ingest_with_autoloader
)


logger = get_logger(__name__)


def _run_autoloader_pipeline(spark, config: dict, source_name: str, pipeline: str) -> None:
    environment = config.get("environment", "-")
    clock = StageClock()
    with log_context(layer="BRONZE", source=source_name.upper(), environment=environment):
        log_pipeline_banner(pipeline=pipeline, environment=environment)
        try:
            run_source_ingestion(
                spark=spark,
                config=config,
                source_name=source_name,
            )
        except Exception:
            logger.exception(
                "Processing failed after %.2f seconds",
                clock.elapsed,
            )
            log_pipeline_summary(
                pipeline=pipeline,
                status="FAILED",
                duration_seconds=clock.elapsed,
                details=[f"Source: {source_name.upper()}", "Failed Sources: 1"],
            )
            raise
        log_pipeline_summary(
            pipeline=pipeline,
            status="SUCCESS",
            duration_seconds=clock.elapsed,
            details=[
                f"Source: {source_name.upper()}",
                "Successful Sources: 1",
                "Failed Sources: 0",
            ],
        )


def run_source_ingestion(
    spark,
    config: dict,
    source_name: str
) -> None:
    """
    Execute Auto Loader ingestion for one configured source.
    """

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

    logger.info("Starting ingestion for source: %s", source_name)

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

    _run_autoloader_pipeline(spark, config, "vehicle", "BRONZE VEHICLE")


def run_batch_ingestion(spark, config: dict) -> None:
    """Ingest Policy batch CSV files from Raw to Bronze."""

    _run_autoloader_pipeline(spark, config, "policy", "BRONZE POLICY")
