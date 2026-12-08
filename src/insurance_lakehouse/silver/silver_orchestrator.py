
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from pyspark.sql import SparkSession

from insurance_lakehouse.common.logger import (
    StageClock,
    get_logger,
    log_pipeline_summary,
)

from insurance_lakehouse.silver.config_loader import (
    load_configuration,
)
from insurance_lakehouse.silver.dq_engine import (
    process_source_data,
)
from insurance_lakehouse.silver.dimension_processor import (
    process_dimension,
)
from insurance_lakehouse.silver.fact_processor import (
    process_fact,
)
from insurance_lakehouse.silver.quarantine_writer import (
    write_quarantine,
)
from insurance_lakehouse.silver.audit_writer import (
    write_audit_records,
)
from insurance_lakehouse.silver.date_dimension import (
    ensure_date_dimension,
    get_date_dimension_settings,
)
from insurance_lakehouse.silver.processing_manifest import (
    get_manifest_table,
    get_pending_source_batches,
    update_manifest_status,
)


logger = get_logger(__name__)


def _log_snapshot_summary(summary: dict[str, Any], duration_seconds: float) -> None:
    """Format the snapshot result that processing already calculated."""

    sources = summary.get("snapshot_sources", {})
    details = [f"Total Sources: {len(sources)}"]
    total_input = 0
    total_valid = 0
    total_quarantine = 0
    successful = 0
    failed = 0
    for name, item in sources.items():
        status = item.get("status", "-")
        source_count = int(item.get("source_count") or 0)
        valid_count = int(item.get("valid_count") or 0)
        quarantine_count = int(item.get("quarantine_count") or 0)
        total_input += source_count
        total_valid += valid_count
        total_quarantine += quarantine_count
        if status in {"SUCCESS", "NO_NEW_DATA", "PENDING"}:
            successful += 1
        elif status == "FAILED":
            failed += 1
        details.extend(
            [
                f"Source: {name.upper()}",
                f"Input: {source_count}",
                f"Valid: {valid_count}",
                f"Quarantined: {quarantine_count}",
                f"Status: {status}",
            ]
        )
    details.extend(
        [
            f"Successful Sources: {successful}",
            f"Failed Sources: {failed}",
            f"Total Input Records: {total_input}",
            f"Total Valid Records: {total_valid}",
            f"Total Quarantined Records: {total_quarantine}",
        ]
    )
    log_pipeline_summary(
        pipeline="SILVER SNAPSHOT",
        status=summary.get("status", "SUCCESS"),
        duration_seconds=duration_seconds,
        details=details,
    )


DEFAULT_CONFIG_DIRECTORY = (
    Path(__file__).resolve().parents[1]
    / "config"
    / "silver"
    / "sources"
)

# Only these two snapshot sources are included in this workflow.
SNAPSHOT_SOURCE_NAMES = (
    "vehicle",
    "policy_admin",
)


def _create_batch_id(source_name: str) -> str:
    """Create a unique processing batch identifier."""

    timestamp = datetime.now(
        timezone.utc
    ).strftime("%Y%m%dT%H%M%S%fZ")

    return f"{source_name}_{timestamp}"


def _load_source_configurations(
    config_directory: str | Path | None = None,
    env_config: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    """Load only the configured snapshot source files."""

    directory = Path(
        config_directory or DEFAULT_CONFIG_DIRECTORY
    )

    if not directory.exists():
        raise FileNotFoundError(
            f"Silver configuration directory does not exist: {directory}"
        )

    configurations = []

    for source_name in SNAPSHOT_SOURCE_NAMES:

        config_file = directory / f"{source_name}.json"

        if not config_file.is_file():
            raise FileNotFoundError(
                f"Required snapshot configuration not found: {config_file}"
            )

        configuration = load_configuration(
            source_name,
            config_directory=directory,
            env_config=env_config,
        )

        actual_source_name = configuration["source"]["name"]
        source_type = configuration["source"]["source_type"].upper()

        if actual_source_name != source_name:
            raise ValueError(
                f"Configuration name mismatch: expected '{source_name}', "
                f"found '{actual_source_name}'."
            )

        if source_type == "CDC":
            raise ValueError(
                f"CDC source '{source_name}' cannot run in snapshot processing."
            )

        configurations.append(configuration)

    return configurations


def _get_source_business_keys(
    source_config: dict,
) -> list[str]:
    """Resolve source-level business key columns."""

    business_keys = source_config["source"].get(
        "business_key"
    )

    if isinstance(business_keys, str):
        business_keys = [business_keys]

    if not business_keys:
        raise ValueError(
            f"Source '{source_config['source']['name']}' "
            "does not define business_key."
        )

    return business_keys


def _mark_manifest_failed(
    spark: SparkSession,
    source_result: dict[str, Any],
    error_message: str,
    manifest_table: str | None = None,
) -> None:
    """Mark a source's pending batches as failed."""

    batches_df = source_result.get("manifest_batches")

    if batches_df is None:
        return

    resolved_manifest = manifest_table or get_manifest_table(
        source_result.get("env_config")
    )

    try:
        update_manifest_status(
            spark=spark,
            batches_df=batches_df,
            source_name=source_result["source_name"],
            batch_id=source_result["batch_id"],
            processing_status="FAILED",
            manifest_table=resolved_manifest,
            error_message=error_message[:4000],
        )

    except Exception:
        logger.exception(
            "Could not mark manifest FAILED for source '%s'.",
            source_result["source_name"],
        )


def _finalize_snapshot_source(
    spark: SparkSession,
    source_result: dict[str, Any],
) -> None:
    """
    Write the DQ audit and mark manifest batches successful.

    This function must only be called after all configured
    dimensions and facts have completed successfully.
    """

    if not source_result.get("has_new_data", False):
        return

    source_name = source_result["source_name"]
    batch_id = source_result["batch_id"]

    try:
        # Audit is written only after downstream processing succeeds.
        valid_count = source_result["valid_count"]
        quarantine_count = source_result["quarantine_count"]

        if valid_count == 0 and quarantine_count > 0:
            processing_status = "DQ_QUARANTINED"

        elif quarantine_count > 0:
            processing_status = "SUCCESS_WITH_QUARANTINE"

        else:
            processing_status = "SUCCESS"

        write_audit_records(
            evaluated_df=source_result["evaluated_records"],
            config=source_result["source_config"],
            batch_id=batch_id,
            processing_status=processing_status,
        )

        # Mark source batches successful only after audit succeeds.
        update_manifest_status(
            spark=spark,
            batches_df=source_result["manifest_batches"],
            source_name=source_name,
            batch_id=batch_id,
            processing_status="SUCCESS",
            manifest_table=get_manifest_table(source_result.get("env_config")),
        )

        logger.info(
            "Snapshot source finalized successfully: %s",
            source_name,
        )

    except Exception as exc:
        _mark_manifest_failed(
            spark=spark,
            source_result=source_result,
            error_message=str(exc),
        )
        raise


def _process_snapshot_source(
    spark: SparkSession,
    source_config: dict,
    batch_id: str,
    env_config: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Process only unprocessed Bronze file-ingestion batches."""

    source = source_config["source"]
    source_name = source["name"]
    source_table = source["table"]
    manifest_table = get_manifest_table(env_config)

    logger.info(
        "Starting incremental snapshot processing: %s",
        source_name,
    )

    if not spark.catalog.tableExists(source_table):
        raise ValueError(
            f"Bronze source table does not exist: {source_table}"
        )

    bronze_df = spark.table(source_table)

    pending_df, pending_batches = get_pending_source_batches(
        source_df=bronze_df,
        source_name=source_name,
        manifest_table=manifest_table,
    )

    pending_count = pending_df.count()

    if pending_count == 0:
        logger.info(
            "No new Bronze records found for source '%s'.",
            source_name,
        )

        return {
            "source_name": source_name,
            "batch_id": None,
            "source_count": 0,
            "valid_count": 0,
            "quarantine_count": 0,
            "valid_records": None,
            "source_config": source_config,
            "manifest_batches": None,
            "evaluated_records": None,
            "has_new_data": False,
        }

    logger.info(
        "Found %s pending Bronze records for '%s'.",
        pending_count,
        source_name,
    )

    # Register the processing attempt before running DQ.
    update_manifest_status(
        spark=spark,
        batches_df=pending_batches,
        source_name=source_name,
        batch_id=batch_id,
        processing_status="IN_PROGRESS",
        manifest_table=manifest_table,
    )

    try:
        dq_result = process_source_data(
            pending_df,
            source_config,
        )

        valid_count = dq_result.valid_records.count()
        quarantine_count = dq_result.quarantined_records.count()

        logger.info(
            "DQ completed for '%s': valid=%s, quarantined=%s",
            source_name,
            valid_count,
            quarantine_count,
        )

        if quarantine_count > 0:
            write_quarantine(
                quarantine_df=dq_result.quarantined_records,
                config=source_config,
                batch_id=batch_id,
                record_key_columns=_get_source_business_keys(
                    source_config
                ),
            )

        return {
            "source_name": source_name,
            "batch_id": batch_id,
            "source_count": pending_count,
            "valid_count": valid_count,
            "quarantine_count": quarantine_count,
            "valid_records": dq_result.valid_records,
            "source_config": source_config,
            "env_config": env_config,
            "manifest_batches": pending_batches,
            "evaluated_records": dq_result.evaluated_records,
            "has_new_data": True,
        }

    except Exception as exc:
        try:
            update_manifest_status(
                spark=spark,
                batches_df=pending_batches,
                source_name=source_name,
                batch_id=batch_id,
                processing_status="FAILED",
                manifest_table=manifest_table,
                error_message=str(exc)[:4000],
            )

        except Exception:
            logger.exception(
                "Could not mark manifest FAILED for source '%s'.",
                source_name,
            )

        raise


def _process_snapshot_dimensions(
    source_results: list[dict[str, Any]],
) -> dict[str, int]:
    """Process all configured snapshot dimensions."""

    dimension_counts = {}

    for source_result in source_results:

        if not source_result.get("has_new_data", True):
            continue

        source_config = source_result["source_config"]
        source_name = source_result["source_name"]
        valid_records = source_result["valid_records"]

        for target_config in source_config["targets"]:

            if target_config["type"].upper() != "DIMENSION":
                continue

            dimension_name = target_config["name"]

            logger.info(
                "Processing dimension '%s' from source '%s'.",
                dimension_name,
                source_name,
            )

            process_dimension(
                source_df=valid_records,
                source_config=source_config,
                target_config=target_config,
            )

            dimension_counts[dimension_name] = 1

    return dimension_counts


def _process_snapshot_facts(
    spark: SparkSession,
    source_results: list[dict[str, Any]],
    env_config: dict[str, Any] | None = None,
) -> dict[str, int]:
    """Process snapshot facts after all dimensions exist."""

    fact_counts = {}

    active_results = [
        result
        for result in source_results
        if result.get("has_new_data", True)
    ]

    fact_targets_exist = any(
        target_config["type"].upper() == "FACT"
        for result in active_results
        for target_config in result["source_config"]["targets"]
    )

    if fact_targets_exist:
        date_settings = get_date_dimension_settings(env_config)
        ensure_date_dimension(
            spark,
            table_name=date_settings["table_name"],
            start_date=date_settings["start_date"],
            end_date=date_settings["end_date"],
        )

    for source_result in active_results:

        source_config = source_result["source_config"]
        source_name = source_result["source_name"]
        valid_records = source_result["valid_records"]
        batch_id = source_result["batch_id"]

        for target_config in source_config["targets"]:

            if target_config["type"].upper() != "FACT":
                continue

            fact_name = target_config["name"]

            logger.info(
                "Processing fact '%s' from source '%s'.",
                fact_name,
                source_name,
            )

            processed_count = process_fact(
                source_df=valid_records,
                source_config=source_config,
                target_config=target_config,
                batch_id=batch_id,
            )

            fact_counts[fact_name] = processed_count

    return fact_counts


def run_silver_processing(
    spark: SparkSession,
    config_directory: str | Path | None = None,
    config: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """
    Execute the Silver snapshot processing workflow.

    Included sources:
        1. Vehicle
        2. Policy Admin

    Processing order:
        1. Load source configurations.
        2. Identify pending Bronze batches.
        3. Run source-level DQ and quarantine.
        4. Process all dimensions.
        5. Generate date dimension if required.
        6. Process snapshot facts.
        7. Write audits and finalize manifests.

    CDC and streaming sources are intentionally excluded.
    """

    clock = StageClock()
    logger.info("SILVER SNAPSHOT PROCESSING STARTED")

    configurations = _load_source_configurations(
        config_directory,
        env_config=config,
    )

    source_priority = {
        "vehicle": 1,
        "policy_admin": 2,
    }

    configurations.sort(
        key=lambda config: source_priority[
            config["source"]["name"]
        ]
    )

    source_results = []
    source_summaries = {}

    # --------------------------------------------------
    # 1. Identify pending batches and run source-level DQ.
    # --------------------------------------------------

    try:
        for source_config in configurations:

            source_name = source_config["source"]["name"]
            batch_id = _create_batch_id(source_name)

            result = _process_snapshot_source(
                spark=spark,
                source_config=source_config,
                batch_id=batch_id,
                env_config=config,
            )

            source_results.append(result)

            source_summaries[source_name] = {
                "batch_id": result["batch_id"],
                "source_count": result["source_count"],
                "valid_count": result["valid_count"],
                "quarantine_count": result["quarantine_count"],
                "status": (
                    "PENDING"
                    if result["has_new_data"]
                    else "NO_NEW_DATA"
                ),
            }

    except Exception as exc:
        # Earlier sources may already be IN_PROGRESS.
        for source_result in source_results:
            _mark_manifest_failed(
                spark=spark,
                source_result=source_result,
                error_message=str(exc),
            )

        raise

    active_results = [
        result
        for result in source_results
        if result.get("has_new_data", False)
    ]

    if not active_results:
        summary = {
            "status": "NO_NEW_DATA",
            "snapshot_sources": source_summaries,
            "dimensions": {},
            "facts": {},
        }

        logger.info(
            "No new snapshot data available. Skipping Silver transformations."
        )
        _log_snapshot_summary(summary, clock.elapsed)

        return summary

    # --------------------------------------------------
    # 2. Process dimensions and facts.
    # --------------------------------------------------

    try:
        dimension_counts = _process_snapshot_dimensions(
            source_results
        )

        fact_counts = _process_snapshot_facts(
            spark=spark,
            source_results=source_results,
            env_config=config,
        )

    except Exception as exc:
        # All active sources must remain retryable.
        for source_result in active_results:
            _mark_manifest_failed(
                spark=spark,
                source_result=source_result,
                error_message=str(exc),
            )

        raise

    # --------------------------------------------------
    # 3. Write audit and mark manifest SUCCESS.
    # --------------------------------------------------

    for source_result in active_results:

        _finalize_snapshot_source(
            spark=spark,
            source_result=source_result,
        )

        source_name = source_result["source_name"]
        source_summaries[source_name]["status"] = "SUCCESS"

    summary = {
        "status": "SUCCESS",
        "snapshot_sources": source_summaries,
        "dimensions": dimension_counts,
        "facts": fact_counts,
    }

    _log_snapshot_summary(summary, clock.elapsed)

    return summary


def run_silver_source_processing(
    spark: SparkSession,
    source_name: str,
    config_directory: str | Path | None = None,
    config: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """
    Execute Silver processing for one snapshot source.

    Supported sources:
        - vehicle
        - policy_admin

    Processing:
        1. Load and validate source configuration.
        2. Identify pending Bronze batches.
        3. Run source-level DQ and quarantine.
        4. Process configured dimensions.
        5. Process configured facts.
        6. Write audit and finalize manifest.
    """

    if source_name not in SNAPSHOT_SOURCE_NAMES:
        raise ValueError(
            f"Unsupported Silver snapshot source: {source_name}. "
            f"Supported sources: {SNAPSHOT_SOURCE_NAMES}"
        )

    logger.info(
        "========================================"
    )
    logger.info(
        "SILVER SOURCE PROCESSING STARTED: %s",
        source_name,
    )
    logger.info(
        "========================================"
    )

    directory = Path(
        config_directory or DEFAULT_CONFIG_DIRECTORY
    )

    config_file = directory / f"{source_name}.json"

    if not config_file.is_file():
        raise FileNotFoundError(
            f"Required snapshot configuration not found: {config_file}"
        )

    source_config = load_configuration(
        source_name,
        config_directory=directory,
        env_config=config,
    )

    actual_source_name = source_config["source"]["name"]

    if actual_source_name != source_name:
        raise ValueError(
            f"Configuration name mismatch: expected '{source_name}', "
            f"found '{actual_source_name}'."
        )

    if source_config["source"]["source_type"].upper() == "CDC":
        raise ValueError(
            f"CDC source '{source_name}' cannot run in snapshot processing."
        )

    batch_id = _create_batch_id(source_name)

    # --------------------------------------------------
    # 1. Source-level DQ and quarantine.
    # --------------------------------------------------

    source_result = _process_snapshot_source(
        spark=spark,
        source_config=source_config,
        batch_id=batch_id,
        env_config=config,
    )

    if not source_result["has_new_data"]:
        summary = {
            "status": "NO_NEW_DATA",
            "source": source_name,
            "batch_id": None,
            "source_count": 0,
            "valid_count": 0,
            "quarantine_count": 0,
            "dimensions": {},
            "facts": {},
        }

        logger.info(
            "No new Bronze data found for source '%s'.",
            source_name,
        )

        return summary

    try:
        # --------------------------------------------------
        # 2. Process dimensions.
        # --------------------------------------------------

        dimension_counts = _process_snapshot_dimensions(
            [source_result]
        )

        # --------------------------------------------------
        # 3. Validate fact dependencies.
        # --------------------------------------------------

        has_fact_targets = any(
            target["type"].upper() == "FACT"
            for target in source_config["targets"]
        )

        if source_name == "policy_admin" and has_fact_targets:
            catalog = (
                config["catalog"]
                if config
                else source_config["source"]["table"].split(".")[0]
            )
            silver_schema = (
                config["schemas"]["silver"]
                if config
                else source_config.get("_resolved_schemas", {}).get("silver", "silver")
            )
            vehicle_dimension = f"{catalog}.{silver_schema}.dim_vehicle"

            if not spark.catalog.tableExists(vehicle_dimension):
                raise ValueError(
                    "Required dimension table does not exist: "
                    f"{vehicle_dimension}. Run the Vehicle Silver workflow "
                    "before the Policy Admin Silver workflow."
                )

        # --------------------------------------------------
        # 4. Process facts.
        # --------------------------------------------------

        fact_counts = _process_snapshot_facts(
            spark=spark,
            source_results=[source_result],
            env_config=config,
        )

        # --------------------------------------------------
        # 5. Write audit and finalize manifest.
        # --------------------------------------------------

        _finalize_snapshot_source(
            spark=spark,
            source_result=source_result,
        )

    except Exception as exc:
        _mark_manifest_failed(
            spark=spark,
            source_result=source_result,
            error_message=str(exc),
        )
        raise

    summary = {
        "status": "SUCCESS",
        "source": source_name,
        "batch_id": batch_id,
        "source_count": source_result["source_count"],
        "valid_count": source_result["valid_count"],
        "quarantine_count": source_result["quarantine_count"],
        "dimensions": dimension_counts,
        "facts": fact_counts,
    }

    logger.info(
        "Silver source processing completed: %s",
        summary,
    )

    return summary
