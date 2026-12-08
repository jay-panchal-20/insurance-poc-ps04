
from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from pyspark.sql import SparkSession

from insurance_lakehouse.common.logger import (
    StageClock,
    get_logger,
    log_pipeline_summary,
)

from insurance_lakehouse.silver.config_loader import (
    load_configuration,
    resolve_silver_target_table,
)

from insurance_lakehouse.silver.cdc.event_processor import (
    normalize_cdc_events,
    order_cdc_events,
)

from insurance_lakehouse.silver.cdc.event_ledger import (
    filter_unprocessed_events,
    record_processed_events,
)

from insurance_lakehouse.silver.cdc.dimension_processor import (
    process_cdc_dimension,
)

from insurance_lakehouse.silver.cdc.fact_processor import (
    process_cdc_fact,
)

from insurance_lakehouse.silver.dq_engine import (
    process_source_data,
)

from insurance_lakehouse.silver.quarantine_writer import (
    write_quarantine,
)

from insurance_lakehouse.silver.audit_writer import (
    write_audit_records,
)


logger = get_logger("silver.cdc.orchestrator")


# ---------------------------------------------------------------------
# Configuration helpers
# ---------------------------------------------------------------------

def _get_target_table(
    source_config: dict[str, Any],
    target_config: dict[str, Any],
    env_config: dict[str, Any] | None = None,
) -> str:
    """
    Resolve the Silver target table.

    An explicitly configured table takes priority.
    Otherwise, derive the catalog and silver schema from config.
    """

    return resolve_silver_target_table(
        source_config=source_config,
        target_config=target_config,
        env_config=env_config,
    )


def _validate_cdc_source_config(
    source_config: dict[str, Any],
) -> None:
    """Validate the configuration required by CDC orchestration."""

    source = source_config.get("source", {})

    if source.get("source_type", "").upper() != "CDC":
        raise ValueError(
            "CDC orchestrator requires source_type='CDC'."
        )

    if not source.get("table"):
        raise ValueError(
            "CDC source table is not configured."
        )

    cdc_config = source_config.get("cdc", {})

    required_cdc_fields = [
        "operation_column",
        "event_timestamp_column",
        "transaction_order_columns",
        "event_identity_columns",
        "operations",
        "state_change_operations",
        "event_ledger_table",
    ]

    missing = [
        field
        for field in required_cdc_fields
        if not cdc_config.get(field)
    ]

    if missing:
        raise ValueError(
            "CDC configuration is missing required properties: "
            f"{missing}"
        )

    if not source_config.get("targets"):
        raise ValueError(
            "CDC configuration contains no targets."
        )

    target_types = {
        str(target.get("type", "")).upper()
        for target in source_config["targets"]
    }

    if not target_types.issubset({"DIMENSION", "FACT"}):
        raise ValueError(
            "CDC configuration contains an unsupported target type."
        )

    if not target_types:
        raise ValueError(
            "CDC configuration requires at least one target."
        )


# ---------------------------------------------------------------------
# Main CDC orchestration
# ---------------------------------------------------------------------

def run_cdc_processing(
    spark: SparkSession,
    config_name: str,
    config_directory: str | None = None,
    config: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """
    Execute configuration-driven CDC processing.

    Processing sequence:

    1. Load and validate configuration.
    2. Read Bronze CDC source.
    3. Normalize CDC events.
    4. Order CDC events.
    5. Filter previously processed events.
    6. Evaluate shared data quality rules.
    7. Write invalid events to quarantine.
    8. Process valid events through CDC dimensions.
    9. Process valid events through CDC facts.
    10. Write DQ audit metrics and batch history.
    11. Record successfully handled events in the event ledger.

    Quarantined events are not recorded in the event ledger.

    The event ledger is updated only after all configured
    dimension and fact processors complete successfully.
    """

    clock = StageClock()
    logger.info("CDC SILVER PROCESSING STARTED")

    # -------------------------------------------------------------
    # 1. Load and validate configuration.
    # -------------------------------------------------------------

    source_config = load_configuration(
        config_name,
        config_directory=config_directory,
        env_config=config,
    )

    _validate_cdc_source_config(
        source_config
    )

    source = source_config["source"]

    source_table = source["table"]
    source_name = source["name"]

    batch_id = datetime.now(
        timezone.utc
    ).strftime("%Y%m%dT%H%M%S%fZ")

    logger.info(
        "CDC source: %s",
        source_name,
    )

    logger.info(
        "Bronze table: %s",
        source_table,
    )

    logger.info(
        "Batch ID: %s",
        batch_id,
    )

    # -------------------------------------------------------------
    # 2. Read Bronze CDC source.
    # -------------------------------------------------------------

    if not spark.catalog.tableExists(source_table):
        raise ValueError(
            f"CDC Bronze source table does not exist: {source_table}"
        )

    source_df = spark.table(
        source_table
    )

    source_count = source_df.count()

    logger.info(
        "Bronze CDC records available: %s",
        source_count,
    )

    if source_count == 0:

        logger.info(
            "No Bronze CDC records available. Processing skipped."
        )

        return {
            "source": source_name,
            "batch_id": batch_id,
            "source_count": 0,
            "unprocessed_count": 0,
            "valid_events": 0,
            "quarantined_events": 0,
            "dimension_counts": {},
            "fact_counts": {},
            "processed_events": 0,
            "status": "NO_DATA",
        }

    # -------------------------------------------------------------
    # 3. Normalize CDC events.
    # -------------------------------------------------------------

    normalized_events = normalize_cdc_events(
        source_df,
        source_config,
    )

    # -------------------------------------------------------------
    # 4. Order CDC events.
    # -------------------------------------------------------------

    ordered_events = order_cdc_events(
        normalized_events,
        source_config,
    )

    # -------------------------------------------------------------
    # 5. Filter previously processed events.
    # -------------------------------------------------------------

    pending_events = filter_unprocessed_events(
        ordered_events,
        source_config,
    )

    pending_count = pending_events.count()

    logger.info(
        "Unprocessed CDC events: %s",
        pending_count,
    )

    if pending_count == 0:

        logger.info(
            "No new CDC events to process."
        )

        return {
            "source": source_name,
            "batch_id": batch_id,
            "source_count": source_count,
            "unprocessed_count": 0,
            "valid_events": 0,
            "quarantined_events": 0,
            "dimension_counts": {},
            "fact_counts": {},
            "processed_events": 0,
            "status": "NO_NEW_EVENTS",
        }

    # -------------------------------------------------------------
    # 6. Apply shared Data Quality framework.
    # -------------------------------------------------------------

    dq_result = process_source_data(
        source_df=pending_events,
        config=source_config,
    )

    valid_events = dq_result.valid_records

    quarantined_events = dq_result.quarantined_records

    evaluated_events = dq_result.evaluated_records

    valid_count = valid_events.count()

    quarantined_count = quarantined_events.count()

    logger.info(
        "CDC DQ evaluation completed: valid=%s, quarantined=%s",
        valid_count,
        quarantined_count,
    )

    # -------------------------------------------------------------
    # 7. Write invalid events to quarantine.
    # -------------------------------------------------------------

    if quarantined_count > 0:

        write_quarantine(
            quarantine_df=quarantined_events,
            config=source_config,
            batch_id=batch_id,
            record_key_columns=["_cdc_event_id"],
        )

        logger.warning(
            "CDC events quarantined: %s",
            quarantined_count,
        )

    # -------------------------------------------------------------
    # 8. Split configured targets.
    # -------------------------------------------------------------

    targets = source_config["targets"]

    dimension_targets = [
        target
        for target in targets
        if str(target.get("type", "")).upper() == "DIMENSION"
    ]

    fact_targets = [
        target
        for target in targets
        if str(target.get("type", "")).upper() == "FACT"
    ]

    dimension_counts: dict[str, int] = {}

    fact_counts: dict[str, int] = {}

    # -------------------------------------------------------------
    # 9. Process valid events through CDC dimensions.
    # -------------------------------------------------------------

    if valid_count > 0:

        for target_config in dimension_targets:

            target_name = target_config["name"]

            target_table = _get_target_table(
                source_config,
                target_config,
                env_config=config,
            )

            logger.info(
                "Processing CDC dimension: %s",
                target_table,
            )

            process_cdc_dimension(
                events_df=valid_events,
                source_config=source_config,
                target_config=target_config,
                target_table=target_table,
            )

            dimension_counts[target_name] = (
                valid_events
                .select("_cdc_event_id")
                .distinct()
                .count()
            )

            logger.info(
                "CDC dimension completed: %s",
                target_table,
            )

        # ---------------------------------------------------------
        # 10. Process valid events through CDC facts.
        # ---------------------------------------------------------

        for target_config in fact_targets:

            target_name = target_config["name"]

            target_table = _get_target_table(
                source_config,
                target_config,
                env_config=config,
            )

            logger.info(
                "Processing CDC fact: %s",
                target_table,
            )

            processed_count = process_cdc_fact(
                events_df=valid_events,
                source_config=source_config,
                target_config=target_config,
                target_table=target_table,
            )

            fact_counts[target_name] = processed_count

            logger.info(
                "CDC fact completed: %s, records=%s",
                target_table,
                processed_count,
            )

    # -------------------------------------------------------------
    # 11. Determine final processing status.
    # -------------------------------------------------------------

    if valid_count == 0:

        processing_status = "DQ_QUARANTINED"

    elif quarantined_count > 0:

        processing_status = "SUCCESS_WITH_QUARANTINE"

    else:

        processing_status = "SUCCESS"

    # -------------------------------------------------------------
    # 12. Write DQ audit records.
    # -------------------------------------------------------------

    write_audit_records(
        evaluated_df=evaluated_events,
        config=source_config,
        batch_id=batch_id,
        processing_status=processing_status,
    )

    logger.info(
        "CDC DQ audit completed: status=%s",
        processing_status,
    )

    # -------------------------------------------------------------
    # 13. Record only valid events in the CDC event ledger.
    # -------------------------------------------------------------

    if valid_count > 0:

        record_processed_events(
            applied_events_df=valid_events,
            source_config=source_config,
            batch_id=batch_id,
        )

        processed_event_count = (
            valid_events
            .select("_cdc_event_id")
            .distinct()
            .count()
        )

    else:

        processed_event_count = 0

    logger.info(
        "CDC event ledger updated: %s events",
        processed_event_count,
    )

    # -------------------------------------------------------------
    # 14. Return execution summary.
    # -------------------------------------------------------------

    result = {
        "source": source_name,
        "batch_id": batch_id,
        "source_count": source_count,
        "unprocessed_count": pending_count,
        "valid_events": valid_count,
        "quarantined_events": quarantined_count,
        "dimension_counts": dimension_counts,
        "fact_counts": fact_counts,
        "processed_events": processed_event_count,
        "status": processing_status,
    }

    log_pipeline_summary(
        pipeline=f"SILVER CDC {source_name.upper()}",
        status=processing_status,
        duration_seconds=clock.elapsed,
        details=[
            f"Source: {source_name.upper()}",
            f"Input: {source_count}",
            f"Unprocessed: {pending_count}",
            f"Valid: {valid_count}",
            f"Quarantined: {quarantined_count}",
            f"Processed events: {processed_event_count}",
            f"Dimension results: {dimension_counts}",
            f"Fact results: {fact_counts}",
        ],
    )

    return result



def run_silver_cdc_processing(
    spark: SparkSession,
    config_directory: str | None = None,
    config: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """
    Execute all configured Silver CDC sources sequentially.

    Claim CDC runs before Premium Payment CDC.
    Each source retains its independent DQ, quarantine,
    audit, target processing, and event-ledger execution.
    """

    cdc_source_names = (
        "claim_cdc",
        "premium_payment_cdc",
    )

    workflow_clock = StageClock()
    logger.info("SILVER CDC WORKFLOW STARTED")

    source_results = {}

    for config_name in cdc_source_names:

        logger.info(
            "Starting Silver CDC source: %s",
            config_name,
        )

        result = run_cdc_processing(
            spark=spark,
            config_name=config_name,
            config_directory=config_directory,
            config=config,
        )

        source_results[config_name] = result

        logger.info(
            "Silver CDC source completed: %s, status=%s",
            config_name,
            result["status"],
        )

    statuses = {
        result["status"]
        for result in source_results.values()
    }

    if "DQ_QUARANTINED" in statuses:
        overall_status = "SUCCESS_WITH_QUARANTINE"
    else:
        overall_status = "SUCCESS"

    summary = {
        "status": overall_status,
        "sources": source_results,
    }

    details = [f"Total Sources: {len(source_results)}"]
    for name, result in source_results.items():
        details.extend(
            [
                f"Source: {name.upper()}",
                f"Input: {result.get('source_count', 0)}",
                f"Valid: {result.get('valid_events', 0)}",
                f"Quarantined: {result.get('quarantined_events', 0)}",
                f"Processed events: {result.get('processed_events', 0)}",
                f"Status: {result.get('status', '-')}",
            ]
        )
    log_pipeline_summary(
        pipeline="SILVER CDC",
        status=overall_status,
        duration_seconds=workflow_clock.elapsed,
        details=details,
    )

    return summary

