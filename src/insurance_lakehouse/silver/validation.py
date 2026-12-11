from __future__ import annotations

from typing import TYPE_CHECKING, Any

from insurance_lakehouse.common.config_loader import load_config
from insurance_lakehouse.common.logger import (
    StageClock,
    get_logger,
    log_pipeline_summary,
)

if TYPE_CHECKING:
    from pyspark.sql import SparkSession


logger = get_logger(__name__)

SILVER_DIMENSIONS = (
    "dim_vehicle",
    "dim_customer",
    "dim_agent",
    "dim_product",
    "dim_policy",
    "dim_region",
    "dim_claim",
    "dim_date",
)

SILVER_FACTS = (
    "fact_policy",
    "fact_claim",
    "fact_premium_payment",
    "fact_telematics",
)

SILVER_QUARANTINE_TABLES = (
    "vehicle",
    "policy_admin",
    "claim_cdc",
    "premium_payment_cdc",
    "telematics",
)


def _count_if_exists(spark: SparkSession, full_table_name: str) -> int | None:
    """Return row count when a table exists, otherwise None."""

    if not spark.catalog.tableExists(full_table_name):
        return None
    return int(spark.table(full_table_name).count())


def run_silver_validation(
    spark: SparkSession,
    config: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """
    Validate Silver layer outputs after centralized Silver processing.

    Checks existence and row counts across Silver dimensions, facts,
    quarantine tables, and control tables without modifying data.
    """

    resolved_config = config if config is not None else load_config("dev")
    catalog = resolved_config["catalog"]
    schemas = resolved_config["schemas"]
    silver_schema = schemas["silver"]
    quarantine_schema = schemas["quarantine"]
    dq_audit_schema = schemas["dq_audit"]

    clock = StageClock()
    logger.info("SILVER VALIDATION STARTED")

    dimension_counts = {
        table: _count_if_exists(spark, f"{catalog}.{silver_schema}.{table}")
        for table in SILVER_DIMENSIONS
    }
    fact_counts = {
        table: _count_if_exists(spark, f"{catalog}.{silver_schema}.{table}")
        for table in SILVER_FACTS
    }
    quarantine_counts = {
        table: _count_if_exists(spark, f"{catalog}.{quarantine_schema}.{table}")
        for table in SILVER_QUARANTINE_TABLES
    }
    control_counts = {
        "silver_snapshot_manifest": _count_if_exists(
            spark, f"{catalog}.{silver_schema}.silver_snapshot_manifest"
        ),
        "processed_cdc_events": _count_if_exists(
            spark, f"{catalog}.{silver_schema}.processed_cdc_events"
        ),
        "dq_rule_metrics": _count_if_exists(
            spark, f"{catalog}.{dq_audit_schema}.rule_metrics"
        ),
        "dq_batch_history": _count_if_exists(
            spark, f"{catalog}.{dq_audit_schema}.batch_history"
        ),
    }

    missing_required = []
    if fact_counts.get("fact_policy") is not None and dimension_counts.get("dim_vehicle") is None:
        missing_required.append(f"{catalog}.{silver_schema}.dim_vehicle")
    if (
        (fact_counts.get("fact_claim") is not None or fact_counts.get("fact_premium_payment") is not None)
        and dimension_counts.get("dim_policy") is None
    ):
        missing_required.append(f"{catalog}.{silver_schema}.dim_policy")
    if any(count is not None for count in fact_counts.values()) and dimension_counts.get("dim_date") is None:
        missing_required.append(f"{catalog}.{silver_schema}.dim_date")

    if missing_required:
        log_pipeline_summary(
            pipeline="SILVER VALIDATION",
            status="FAILED",
            duration_seconds=clock.elapsed,
            details=[f"Missing required dimensions: {', '.join(missing_required)}"],
        )
        raise ValueError(
            f"Silver validation failed; missing required dimension tables: {', '.join(missing_required)}"
        )

    details = [
        *[f"Dim {name}: {count if count is not None else 'MISSING'}" for name, count in dimension_counts.items()],
        *[f"Fact {name}: {count if count is not None else 'MISSING'}" for name, count in fact_counts.items()],
        *[f"Quarantine {name}: {count if count is not None else 'MISSING'}" for name, count in quarantine_counts.items()],
    ]
    log_pipeline_summary(
        pipeline="SILVER VALIDATION",
        status="SUCCESS",
        duration_seconds=clock.elapsed,
        details=details,
    )

    return {
        "status": "SUCCESS",
        "dimensions": dimension_counts,
        "facts": fact_counts,
        "quarantine": quarantine_counts,
        "control": control_counts,
    }
