
from insurance_lakehouse.common.logger import (
    StageClock,
    get_logger,
    log_context,
    log_pipeline_banner,
    log_pipeline_summary,
)

from insurance_lakehouse.ingestion.cdc_processor import (
    run_cdc_processing
)

from insurance_lakehouse.ingestion.telematics_processor import (
    run_telematics_processing
)


logger = get_logger(__name__)


def run_streaming_bronze_ingestion(spark, config: dict) -> None:
    """
    Orchestrate Raw-to-Bronze processing for:
        - CDC events
        - Telematics events

    Both processors read from existing Raw Delta tables.
    """

    environment = config.get("environment", "-")
    clock = StageClock()
    with log_context(layer="BRONZE", source="STREAMING", environment=environment):
        log_pipeline_banner(pipeline="BRONZE STREAMING", environment=environment)

    sources = config.get("sources", {})

    # --------------------------------------------------
    # 1. CDC Bronze processing
    # --------------------------------------------------

    if "cdc" not in sources:
        raise ValueError("CDC configuration is missing.")

    logger.info("Starting CDC Bronze processing")

    run_cdc_processing(
        spark=spark,
        config=config
    )

    logger.info("CDC Bronze processing completed")

    # --------------------------------------------------
    # 2. Telematics Bronze processing
    # --------------------------------------------------

    if "telematics" not in sources:
        raise ValueError("Telematics configuration is missing.")

    logger.info("Starting Telematics Bronze processing")

    run_telematics_processing(
        spark=spark,
        config=config
    )

    logger.info("Telematics Bronze processing completed")

    log_pipeline_summary(
        pipeline="BRONZE STREAMING",
        status="SUCCESS",
        duration_seconds=clock.elapsed,
        details=["Sources: CDC, TELEMATICS", "Successful Sources: 2", "Failed Sources: 0"],
    )



# =========new=========================

def run_cdc_bronze_ingestion(
    spark,
    config: dict,
    source_table: str | None = None,
) -> None:
    """
    Orchestrate Raw-to-Bronze CDC processing for all CDC tables or one table.
    """

    logger.info("CDC Bronze ingestion started")

    if "cdc" not in config.get("sources", {}):
        raise ValueError("CDC configuration is missing.")

    source_tables = (source_table,) if source_table else None
    run_cdc_processing(
        spark=spark,
        config=config,
        source_tables=source_tables,
    )

    logger.info("CDC Bronze ingestion completed")


def run_telematics_bronze_ingestion(spark, config: dict) -> None:
    """
    Orchestrate Raw-to-Bronze Telematics processing.
    """

    logger.info("Telematics Bronze ingestion started")

    if "telematics" not in config.get("sources", {}):
        raise ValueError("Telematics configuration is missing.")

    run_telematics_processing(
        spark=spark,
        config=config
    )

    logger.info("Telematics Bronze ingestion completed")