
import argparse

from pyspark.sql import SparkSession

from insurance_lakehouse.common.config_loader import load_config
from insurance_lakehouse.common.logger import (
    StageClock,
    get_logger,
    log_context,
    log_pipeline_banner,
    log_pipeline_summary,
    new_run_id,
)
from insurance_lakehouse.common.exceptions import ConfigurationError

from insurance_lakehouse.gold.gold_orchestrator import (
    run_gold_processing,
)

from insurance_lakehouse.ingestion.batch_orchestrator import (
    run_batch_ingestion,
    run_api_ingestion,
)

from insurance_lakehouse.ingestion.raw_eventhub_ingestion import (
    run_raw_eventhub_ingestion,
    run_raw_cdc_ingestion,
    run_raw_telematics_ingestion,
)

from insurance_lakehouse.ingestion.streaming_orchestrator import (
    run_streaming_bronze_ingestion,
    run_cdc_bronze_ingestion,
    run_telematics_bronze_ingestion,
)

from insurance_lakehouse.silver.silver_orchestrator import (
    run_silver_processing,
    run_silver_source_processing
)

from insurance_lakehouse.silver.cdc.orchestrator import (
    run_cdc_processing,
    run_silver_cdc_processing,
)

from insurance_lakehouse.silver.streaming.telematics_processor import (
    run_silver_telematics_streaming
)

from insurance_lakehouse.silver.validation import (
    run_silver_validation,
)


def main():

    # --------------------------------------------------
    # 1. Application arguments
    # --------------------------------------------------

    parser = argparse.ArgumentParser(
        description="Insurance Lakehouse Application"
    )

    parser.add_argument(
        "--environment",
        default="dev",
        choices=["dev", "uat", "prod"],
        help="Execution environment"
    )

    parser.add_argument(
        "--catalog",
        default="",
        help="Optional Unity Catalog name override"
    )

    parser.add_argument(
        "--storage-account",
        default="",
        help="Optional ADLS storage account name override"
    )

    parser.add_argument(
        "--eventhub-secret-scope",
        default="",
        help="Optional Databricks secret scope override for Event Hubs"
    )

    parser.add_argument(
        "--process",
        default="batch",
        choices=[
            "api",
            "batch",
            "raw",
            "streaming",
            "silver_snapshot",
            "silver_cdc",
            "silver_streaming",
            "silver_api",
            "silver_batch",
            "raw_cdc",
            "raw_telematics",
            "cdc",
            "bronze_claim_cdc",
            "bronze_premium_payment_cdc",
            "telematics",
            "silver_claim_cdc",
            "silver_premium_payment_cdc",
            "silver_validation",
            "gold",
        ],
        help="Process to execute"
    )

    args = parser.parse_args()

    logger = get_logger("insurance_lakehouse")

    try:

        logger.info("========================================")
        logger.info("INSURANCE LAKEHOUSE APPLICATION STARTED")
        logger.info("========================================")

        # --------------------------------------------------
        # 2. Load configuration
        # --------------------------------------------------

        import os

        if args.catalog.strip():
            os.environ["INSURANCE_CATALOG"] = args.catalog.strip()
        if args.storage_account.strip():
            os.environ["INSURANCE_STORAGE_ACCOUNT"] = args.storage_account.strip()
        if args.eventhub_secret_scope.strip():
            os.environ["INSURANCE_EVENTHUB_SECRET_SCOPE"] = args.eventhub_secret_scope.strip()

        config = load_config(args.environment)

        logger.info(
            "Environment: %s",
            config["environment"]
        )

        logger.info(
            "Catalog: %s",
            config["catalog"]
        )

        logger.info(
            "Process: %s",
            args.process
        )

        logger.info("Configuration loaded successfully")
        run_id = new_run_id()
        pipeline_clock = StageClock()
        with log_context(
            layer="APP",
            source=args.process.upper(),
            environment=config["environment"],
            run_id=run_id,
        ):
            log_pipeline_banner(
            pipeline=args.process.upper(),
            environment=config["environment"],
            run_id=run_id,
        )

        # --------------------------------------------------
        # 3. Initialize Spark
        # --------------------------------------------------

        spark = (
            SparkSession.builder
            .appName(
                f"Insurance-Lakehouse-{args.process.title()}"
            )
            .getOrCreate()
        )

        logger.info("Spark session initialized")

        # --------------------------------------------------
        # 4. Execute selected process
        # --------------------------------------------------

        if args.process == "api":

            logger.info("Executing Vehicle API ingestion")

            run_api_ingestion(
                spark=spark,
                config=config
            )

        elif args.process == "batch":

            logger.info("Executing Policy Batch ingestion")

            run_batch_ingestion(
                spark=spark,
                config=config
            )
       

        elif args.process == "raw_cdc":

            logger.info("Executing CDC Event Hub to Raw ingestion")

            run_raw_cdc_ingestion(
                spark=spark,
                config=config
            )

        elif args.process == "raw_telematics":

            logger.info("Executing Telematics Event Hub to Raw ingestion")

            run_raw_telematics_ingestion(
                spark=spark,
                config=config
            )

        elif args.process == "raw":

            logger.info("Executing combined Event Hub to Raw ingestion")

            run_raw_eventhub_ingestion(
                spark=spark,
                config=config
            )

        elif args.process == "cdc":

            logger.info("Executing Raw CDC to Bronze processing")

            run_cdc_bronze_ingestion(
                spark=spark,
                config=config
            )

        elif args.process == "bronze_claim_cdc":

            logger.info("Executing Raw CDC to Bronze Claim processing")

            run_cdc_bronze_ingestion(
                spark=spark,
                config=config,
                source_table="dbo_claim",
            )

        elif args.process == "bronze_premium_payment_cdc":

            logger.info("Executing Raw CDC to Bronze Premium Payment processing")

            run_cdc_bronze_ingestion(
                spark=spark,
                config=config,
                source_table="dbo_premiumpayment",
            )

        elif args.process == "telematics":

            logger.info("Executing Raw Telematics to Bronze processing")

            run_telematics_bronze_ingestion(
                spark=spark,
                config=config
            )

        elif args.process == "streaming":

            logger.info("Executing combined CDC + Telematics Bronze processing")

            run_streaming_bronze_ingestion(
                spark=spark,
                config=config
            )

        elif args.process == "silver_api":

            logger.info("Executing Silver Vehicle Processing")

            result = run_silver_source_processing(
                spark=spark,
                source_name="vehicle",
                config=config,
            )

            logger.info(
                "Silver API processing result: %s",
                result
            )

        elif args.process == "silver_batch":

            logger.info("Executing Silver Policy Admin Processing")

            result = run_silver_source_processing(
                spark=spark,
                source_name="policy_admin",
                config=config,
            )

            logger.info(
                "Silver Batch processing result: %s",
                result
            )

        elif args.process == "silver_snapshot":

            logger.info(
                "Executing Silver Snapshot Processing "
                "(Policy Admin + Vehicle)"
            )

            run_silver_processing(
                spark=spark,
                config=config,
            )

        elif args.process == "silver_cdc":

            logger.info(
                "Executing Silver CDC Processing "
                "(Claim + Premium Payment)"
            )

            run_silver_cdc_processing(
                spark=spark,
                config=config,
            )

        elif args.process == "silver_claim_cdc":

            logger.info("Executing Silver Claim CDC Processing")

            result = run_cdc_processing(
                spark=spark,
                config_name="claim_cdc",
                config=config,
            )

            logger.info("Silver Claim CDC result: %s", result)

        elif args.process == "silver_premium_payment_cdc":

            logger.info("Executing Silver Premium Payment CDC Processing")

            result = run_cdc_processing(
                spark=spark,
                config_name="premium_payment_cdc",
                config=config,
            )

            logger.info("Silver Premium Payment CDC result: %s", result)

        elif args.process == "silver_streaming":

            logger.info(
                "Executing Silver Telematics Streaming Processing"
            )

            run_silver_telematics_streaming(
                spark=spark,
                config=config,
            )

        elif args.process == "silver_validation":

            logger.info("Executing Silver Layer Validation")

            result = run_silver_validation(
                spark=spark,
                config=config,
            )

            logger.info("Silver validation result: %s", result)
        elif args.process == "gold":

            logger.info("Executing Gold Layer Processing")

            result = run_gold_processing(
                spark=spark,
                config=config,
            )

            logger.info(
                "Gold processing result: %s",
                result
            )

        log_pipeline_summary(
            pipeline=args.process.upper(),
            status="SUCCESS",
            duration_seconds=pipeline_clock.elapsed,
        )
        logger.info(
            "Selected process completed successfully"
        )

        logger.info("========================================")
        logger.info("APPLICATION COMPLETED")
        logger.info("========================================")

    except ConfigurationError:

        logger.exception(
            "Application configuration failed"
        )
        raise

    except Exception:

        logger.exception(
            "Insurance Lakehouse execution failed"
        )
        if "pipeline_clock" in locals():
            log_pipeline_summary(
                pipeline=args.process.upper(),
                status="FAILED",
                duration_seconds=pipeline_clock.elapsed,
            )
        raise


if __name__ == "__main__":
    main()
