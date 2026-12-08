
from __future__ import annotations

from insurance_lakehouse.common.logger import get_logger
from typing import Any

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from insurance_lakehouse.silver.config_loader import (
    resolve_silver_target_table,
)
from insurance_lakehouse.silver.transformations import (
    apply_attribute_mapping,
)


logger = get_logger(__name__)


# ---------------------------------------------------------------------
# Configuration helpers
# ---------------------------------------------------------------------

def _get_business_keys(
    target_config: dict[str, Any],
) -> list[str]:

    business_keys = target_config.get("business_key")

    if isinstance(business_keys, str):
        business_keys = [business_keys]

    if not isinstance(business_keys, list) or not business_keys:
        raise ValueError(
            "CDC dimension business_key must be a non-empty string or list."
        )

    return business_keys


def _get_cdc_timestamp_columns(
    source_config: dict[str, Any],
) -> tuple[str, str]:

    cdc_config = source_config.get("cdc", {})

    effective_from = cdc_config.get(
        "dimension_effective_timestamp_column",
        "effective_from_timestamp",
    )

    effective_to = cdc_config.get(
        "dimension_expiry_timestamp_column",
        "effective_to_timestamp",
    )

    return effective_from, effective_to


def _get_delete_indicator_column(
    source_config: dict[str, Any],
) -> str:

    return source_config.get("cdc", {}).get(
        "delete_indicator_column",
        "is_deleted",
    )


def _get_delete_operation(
    source_config: dict[str, Any],
) -> int:

    operations = source_config.get("cdc", {}).get(
        "operations",
        {},
    )

    delete_operation = operations.get("DELETE")

    if delete_operation is None:
        raise ValueError(
            "CDC configuration must define operations.DELETE."
        )

    return int(delete_operation)


def _get_valid_operations(
    source_config: dict[str, Any],
) -> list[int]:

    operations = source_config.get("cdc", {}).get(
        "operations",
        {},
    )

    if not operations:
        raise ValueError(
            "CDC configuration must define operation mappings."
        )

    return [
        int(value)
        for value in operations.values()
    ]


# ---------------------------------------------------------------------
# Configuration validation
# ---------------------------------------------------------------------

def _validate_cdc_dimension_config(
    source_config: dict[str, Any],
    target_config: dict[str, Any],
) -> None:

    if str(target_config.get("type", "")).upper() != "DIMENSION":
        raise ValueError(
            "CDC target must have type DIMENSION."
        )

    if target_config.get("scd_type") != 2:
        raise ValueError(
            "CDC dimension processing requires SCD Type 2."
        )

    _get_business_keys(target_config)

    if not target_config.get("surrogate_key"):
        raise ValueError(
            "CDC dimension surrogate_key is required."
        )

    if not target_config.get("attributes"):
        raise ValueError(
            "CDC dimension attributes cannot be empty."
        )

    tracked_columns = target_config.get(
        "scd2_tracked_columns",
        [],
    )

    if not tracked_columns:
        raise ValueError(
            "CDC dimension requires SCD2 tracked columns."
        )

    attribute_names = set(
        target_config["attributes"]
    )

    if not set(tracked_columns).issubset(attribute_names):
        raise ValueError(
            "CDC SCD2 tracked columns must exist in target attributes."
        )

    cdc_config = source_config.get("cdc", {})

    if not cdc_config.get("state_change_operations"):
        raise ValueError(
            "CDC state_change_operations cannot be empty."
        )

    valid_operations = _get_valid_operations(
        source_config
    )

    state_operations = [
        int(value)
        for value in cdc_config["state_change_operations"]
    ]

    if not set(state_operations).issubset(set(valid_operations)):
        raise ValueError(
            "CDC state_change_operations contains an undefined operation."
        )

    delete_operation = _get_delete_operation(
        source_config
    )

    if delete_operation not in state_operations:
        raise ValueError(
            "DELETE operation must be included in state_change_operations."
        )

    delete_indicator = _get_delete_indicator_column(
        source_config
    )

    if delete_indicator in attribute_names:
        raise ValueError(
            f"Delete indicator '{delete_indicator}' cannot also be "
            "configured as a dimension attribute."
        )

    effective_from, effective_to = _get_cdc_timestamp_columns(
        source_config
    )

    if effective_from == effective_to:
        raise ValueError(
            "CDC effective-from and effective-to columns must differ."
        )


# ---------------------------------------------------------------------
# Target table creation
# ---------------------------------------------------------------------

def create_cdc_dimension_table(
    spark,
    target_table: str,
    source_config: dict[str, Any],
    target_config: dict[str, Any],
) -> None:
    """
    Create a timestamp-based CDC dimension table.

    The CDC dimension schema is intentionally separate from
    the date-based snapshot dimension schema.
    """

    if spark.catalog.tableExists(target_table):
        logger.info(
            "CDC dimension table already exists: %s",
            target_table,
        )
        return

    surrogate_key = target_config["surrogate_key"]

    business_keys = _get_business_keys(
        target_config
    )

    attributes = target_config["attributes"]

    effective_from, effective_to = (
        _get_cdc_timestamp_columns(source_config)
    )

    delete_indicator = _get_delete_indicator_column(
        source_config
    )

    columns = [
        f"`{surrogate_key}` BIGINT GENERATED BY DEFAULT AS IDENTITY "
        "(START WITH 1 INCREMENT BY 1)"
    ]

    for key in business_keys:
        columns.append(
            f"`{key}` STRING"
        )

    for name, config in attributes.items():
        columns.append(
            f"`{name}` {config['data_type']}"
        )

    columns.extend([
        f"`{delete_indicator}` BOOLEAN",
        "_scd_hash STRING",
        f"`{effective_from}` TIMESTAMP",
        f"`{effective_to}` TIMESTAMP",
        "is_current BOOLEAN",
        "_cdc_event_id STRING",
        "start_lsn STRING",
        "seqval STRING",
        "created_at TIMESTAMP",
        "updated_at TIMESTAMP",
        "source_name STRING",
    ])

    column_sql = ",\n".join(columns)

    spark.sql(
        f"""
        CREATE TABLE {target_table} (
            {column_sql}
        )
        USING DELTA
        """
    )

    logger.info(
        "Created CDC dimension table: %s",
        target_table,
    )


# ---------------------------------------------------------------------
# Source preparation
# ---------------------------------------------------------------------

def _prepare_cdc_dimension_events(
    events_df: DataFrame,
    source_config: dict[str, Any],
    target_config: dict[str, Any],
) -> DataFrame:
    """
    Apply target attribute mappings and calculate a version hash.

    UPDATE_BEFORE events are excluded from state changes.
    DELETE events produce tombstone records.
    """

    business_keys = _get_business_keys(
        target_config
    )

    attributes = target_config["attributes"]

    tracked_columns = target_config["scd2_tracked_columns"]

    cdc_config = source_config["cdc"]

    delete_operation = _get_delete_operation(
        source_config
    )

    delete_indicator = _get_delete_indicator_column(
        source_config
    )

    state_operations = [
        int(value)
        for value in cdc_config["state_change_operations"]
    ]

    valid_operations = _get_valid_operations(
        source_config
    )

    required_columns = (
        business_keys
        + [
            "_cdc_event_id",
            "_cdc_operation",
            "_cdc_event_type",
            "_cdc_event_timestamp",
            "_cdc_start_lsn",
            "_cdc_seqval",
        ]
    )

    missing = set(required_columns) - set(events_df.columns)

    if missing:
        raise ValueError(
            f"CDC events are missing required columns: {sorted(missing)}"
        )

    # Validate event identity and timestamp.
    invalid_events = events_df.filter(
        F.col("_cdc_event_id").isNull()
        | F.col("_cdc_event_timestamp").isNull()
        | F.col("_cdc_start_lsn").isNull()
        | F.col("_cdc_seqval").isNull()
        | F.col("_cdc_operation").isNull()
    )

    if invalid_events.limit(1).count() > 0:
        raise ValueError(
            "CDC event ID, timestamp, operation and transaction "
            "ordering columns cannot be NULL."
        )

    # Validate business keys.
    invalid_key_condition = None

    for key in business_keys:

        condition = (
            F.col(key).isNull()
            | (
                F.trim(F.col(key).cast("string")) == ""
            )
        )

        invalid_key_condition = (
            condition
            if invalid_key_condition is None
            else invalid_key_condition | condition
        )

    if events_df.filter(
        invalid_key_condition
    ).limit(1).count() > 0:

        raise ValueError(
            "Null or blank CDC dimension business key found."
        )

    # Reject operations not configured in the source mapping.
    if events_df.filter(
        ~F.col("_cdc_operation").isin(valid_operations)
    ).limit(1).count() > 0:

        raise ValueError(
            "Unknown CDC operation encountered. "
            "Check the source operation configuration."
        )

    # Keep only state-changing operations.
    state_events = events_df.filter(
        F.col("_cdc_operation").isin(state_operations)
    )

    # Apply configured target attribute mappings.
    prepared = apply_attribute_mapping(
        state_events,
        attributes,
    )

    # Derive the configured deletion indicator.
    prepared = prepared.withColumn(
        delete_indicator,
        F.col("_cdc_operation") == F.lit(delete_operation),
    )

    # Include deletion status in the SCD hash.
    hash_columns = tracked_columns + [
        delete_indicator
    ]

    hash_struct = F.to_json(
        F.struct(
            *[
                F.col(column).alias(column)
                for column in hash_columns
            ]
        )
    )

    prepared = prepared.withColumn(
        "_scd_hash",
        F.sha2(hash_struct, 256),
    )

    return prepared


# ---------------------------------------------------------------------
# Existing event detection
# ---------------------------------------------------------------------

def _remove_events_already_applied(
    events_df: DataFrame,
    target_table: str,
) -> DataFrame:
    """
    Remove events already represented by a dimension version.

    This protects against retries after the dimension MERGE succeeded
    but before the separate event-ledger MERGE completed.
    """

    spark = events_df.sparkSession

    if not spark.catalog.tableExists(target_table):
        return events_df

    applied_ids = (
        spark.table(target_table)
        .select(
            F.col("_cdc_event_id").alias(
                "_applied_event_id"
            )
        )
        .filter(
            F.col("_applied_event_id").isNotNull()
        )
        .dropDuplicates([
            "_applied_event_id"
        ])
    )

    return events_df.join(
        applied_ids,
        events_df["_cdc_event_id"]
        == applied_ids["_applied_event_id"],
        "left_anti",
    )


# ---------------------------------------------------------------------
# Current version validation
# ---------------------------------------------------------------------

def _validate_current_dimension(
    spark,
    target_table: str,
    business_keys: list[str],
) -> None:
    """
    Ensure a business key has at most one current dimension version.
    """

    current_df = spark.table(target_table).filter(
        F.col("is_current") == True
    )

    duplicates = (
        current_df
        .groupBy(*business_keys)
        .count()
        .filter(F.col("count") > 1)
    )

    if duplicates.limit(1).count() > 0:
        raise ValueError(
            f"Multiple current versions found in {target_table}."
        )


# ---------------------------------------------------------------------
# Event ordering and change detection
# ---------------------------------------------------------------------


def _identify_state_changes(
    prepared_df: DataFrame,
    current_df: DataFrame,
    business_keys: list[str],
) -> DataFrame:
    """
    Compare incoming events against the current dimension state.

    Events older than or equal to the current dimension transaction
    are ignored. This handles retries where a previous dimension
    MERGE succeeded but the central event-ledger MERGE failed.

    Only actual state changes create new SCD2 versions.
    """

    current_state = current_df.select(
        *[
            F.col(key)
            for key in business_keys
        ],
        F.col("_scd_hash").alias("_existing_hash"),
        F.col("start_lsn").alias("_existing_lsn"),
        F.col("seqval").alias("_existing_seqval"),
    )

    joined = prepared_df.join(
        current_state,
        business_keys,
        "left",
    )

    # Keep only events newer than the current dimension state.
    is_newer_event = (
        F.col("_existing_lsn").isNull()
        | (
            F.col("_cdc_start_lsn")
            > F.col("_existing_lsn")
        )
        | (
            (
                F.col("_cdc_start_lsn")
                == F.col("_existing_lsn")
            )
            & (
                F.col("_cdc_seqval")
                > F.col("_existing_seqval")
            )
        )
    )

    newer_events = joined.filter(
        is_newer_event
    )

    event_window = (
        Window
        .partitionBy(*business_keys)
        .orderBy(
            F.col("_cdc_start_lsn").asc(),
            F.col("_cdc_seqval").asc(),
            F.col("_cdc_operation").asc(),
        )
    )

    newer_events = newer_events.withColumn(
        "_previous_event_hash",
        F.lag("_scd_hash").over(event_window),
    )

    newer_events = newer_events.withColumn(
        "_previous_hash",
        F.coalesce(
            F.col("_previous_event_hash"),
            F.col("_existing_hash"),
        ),
    )

    changed = newer_events.filter(
        F.col("_previous_hash").isNull()
        | ~F.col("_scd_hash").eqNullSafe(
            F.col("_previous_hash")
        )
    )

    return changed.drop(
        "_existing_hash",
        "_existing_lsn",
        "_existing_seqval",
        "_previous_event_hash",
        "_previous_hash",
    )


# ---------------------------------------------------------------------
# Expire existing current versions
# ---------------------------------------------------------------------

def _expire_existing_versions(
    changed_events_df: DataFrame,
    target_table: str,
    business_keys: list[str],
    effective_to_column: str,
) -> None:
    """
    Expire the existing current version at the timestamp of the
    earliest incoming state change for each business key.
    """

    from delta.tables import DeltaTable

    spark = changed_events_df.sparkSession

    first_event_window = (
        Window
        .partitionBy(*business_keys)
        .orderBy(
            F.col("_cdc_start_lsn").asc(),
            F.col("_cdc_seqval").asc(),
            F.col("_cdc_operation").asc(),
        )
    )

    first_events = (
        changed_events_df
        .withColumn(
            "_first_event_number",
            F.row_number().over(first_event_window),
        )
        .filter(
            F.col("_first_event_number") == 1
        )
        .select(
            *business_keys,
            F.col("_cdc_event_timestamp").alias(
                "_first_event_timestamp"
            ),
        )
    )

    if first_events.limit(1).count() == 0:
        return

    merge_condition = " AND ".join(
        [
            f"target.`{key}` = source.`{key}`"
            for key in business_keys
        ]
    )

    merge_condition += " AND target.is_current = true"

    target = DeltaTable.forName(
        spark,
        target_table,
    )

    (
        target.alias("target")
        .merge(
            first_events.alias("source"),
            merge_condition,
        )
        .whenMatchedUpdate(
            set={
                effective_to_column: (
                    "source._first_event_timestamp"
                ),
                "is_current": "false",
                "updated_at": "current_timestamp()",
            }
        )
        .execute()
    )


# ---------------------------------------------------------------------
# Insert new CDC versions
# ---------------------------------------------------------------------

def _insert_cdc_versions(
    changed_events_df: DataFrame,
    target_table: str,
    source_name: str,
    target_config: dict[str, Any],
    source_config: dict[str, Any],
) -> None:
    """
    Insert all state-changing event versions.

    The event ID is the MERGE key, making the insert replay-safe.
    """

    from delta.tables import DeltaTable

    spark = changed_events_df.sparkSession

    business_keys = _get_business_keys(
        target_config
    )

    attributes = list(
        target_config["attributes"].keys()
    )

    delete_indicator = _get_delete_indicator_column(
        source_config
    )

    effective_from, effective_to = (
        _get_cdc_timestamp_columns(source_config)
    )

    event_window = (
        Window
        .partitionBy(*business_keys)
        .orderBy(
            F.col("_cdc_start_lsn").asc(),
            F.col("_cdc_seqval").asc(),
            F.col("_cdc_operation").asc(),
        )
    )

    staged = (
        changed_events_df
        .withColumn(
            "_next_event_timestamp",
            F.lead("_cdc_event_timestamp").over(
                event_window
            ),
        )
        .withColumn(
            "_next_event_id",
            F.lead("_cdc_event_id").over(
                event_window
            ),
        )
    )

    staged = (
        staged
        .withColumn(
            effective_from,
            F.col("_cdc_event_timestamp"),
        )
        .withColumn(
            effective_to,
            F.coalesce(
                F.col("_next_event_timestamp"),
                F.lit(
                    "9999-12-31 23:59:59"
                ).cast("timestamp"),
            ),
        )
        .withColumn(
            "is_current",
            F.col("_next_event_id").isNull(),
        )
        .withColumn(
            "created_at",
            F.current_timestamp(),
        )
        .withColumn(
            "updated_at",
            F.current_timestamp(),
        )
        .withColumn(
            "source_name",
            F.lit(source_name),
        )
    )

    insert_mapping = {}

    for column in business_keys + attributes:
        insert_mapping[column] = (
            f"source.`{column}`"
        )

    insert_mapping.update({
        delete_indicator: f"source.`{delete_indicator}`",
        "_scd_hash": "source._scd_hash",
        effective_from: f"source.`{effective_from}`",
        effective_to: f"source.`{effective_to}`",
        "is_current": "source.is_current",
        "_cdc_event_id": "source._cdc_event_id",
        "start_lsn": "source._cdc_start_lsn",
        "seqval": "source._cdc_seqval",
        "created_at": "source.created_at",
        "updated_at": "source.updated_at",
        "source_name": "source.source_name",
    })

    target = DeltaTable.forName(
        spark,
        target_table,
    )

    (
        target.alias("target")
        .merge(
            staged.alias("source"),
            "target._cdc_event_id = source._cdc_event_id",
        )
        .whenNotMatchedInsert(
            values=insert_mapping,
        )
        .execute()
    )

    logger.info(
        "Inserted CDC dimension versions into %s",
        target_table,
    )


# ---------------------------------------------------------------------
# Main CDC dimension processor
# ---------------------------------------------------------------------

def process_cdc_dimension(
    events_df: DataFrame,
    source_config: dict[str, Any],
    target_config: dict[str, Any],
    target_table: str | None = None,
) -> DataFrame:
    """
    Apply normalized CDC events to a timestamp-based SCD2 dimension.

    Returns all supplied events after successful dimension processing.
    The returned DataFrame can be used by the orchestrator to update
    the separate processed-event ledger.

    Expected input:
        Output of normalize_cdc_events().

    The event ledger should filter previously processed events before
    this function is called.
    """

    _validate_cdc_dimension_config(
        source_config,
        target_config,
    )

    spark = events_df.sparkSession

    source_name = source_config["source"]["name"]

    dimension_name = target_config["name"]

    business_keys = _get_business_keys(
        target_config
    )

    effective_from, effective_to = (
        _get_cdc_timestamp_columns(source_config)
    )

    delete_indicator = _get_delete_indicator_column(
        source_config
    )

    logger.info(
        "Starting CDC dimension processing: %s",
        target_table or dimension_name,
    )

    if target_table is None:
        target_table = resolve_silver_target_table(
            source_config=source_config,
            target_config=target_config,
        )

    # Create timestamp-based target if absent.
    create_cdc_dimension_table(
        spark,
        target_table,
        source_config,
        target_config,
    )

    # Validate required target columns.
    required_target_columns = (
        business_keys
        + list(target_config["attributes"].keys())
        + [
            delete_indicator,
            "_scd_hash",
            effective_from,
            effective_to,
            "is_current",
            "_cdc_event_id",
            "start_lsn",
            "seqval",
            "created_at",
            "updated_at",
            "source_name",
        ]
    )

    existing_columns = set(
        spark.table(target_table).columns
    )

    missing_target_columns = (
        set(required_target_columns) - existing_columns
    )

    if missing_target_columns:
        raise ValueError(
            "CDC dimension target schema is incompatible. "
            f"Missing columns: {sorted(missing_target_columns)}"
        )

    # Preserve incoming events for ledger recording.
    events_to_record = events_df

    # Remove events already applied to the dimension.
    remaining_events = _remove_events_already_applied(
        events_df,
        target_table,
    )

    # Prepare state-changing events.
    prepared = _prepare_cdc_dimension_events(
        remaining_events,
        source_config,
        target_config,
    )

    if prepared.limit(1).count() == 0:

        logger.info(
            "No new CDC state changes for %s",
            target_table,
        )

        return events_to_record

    # Validate existing current dimension state.
    _validate_current_dimension(
        spark,
        target_table,
        business_keys,
    )

    current_df = (
        spark.table(target_table)
        .filter(
            F.col("is_current") == True
        )
        .select(
            *business_keys,
            "_scd_hash",
            "start_lsn",
            "seqval",
        )
    )

    # Identify actual state changes.
    changed_events = _identify_state_changes(
        prepared,
        current_df,
        business_keys,
    )

    if changed_events.limit(1).count() == 0:

        logger.info(
            "CDC events contained no dimension attribute changes: %s",
            target_table,
        )

        return events_to_record

    # Expire previous current versions.
    _expire_existing_versions(
        changed_events,
        target_table,
        business_keys,
        effective_to,
    )

    # Insert new versions, including delete tombstones.
    _insert_cdc_versions(
        changed_events,
        target_table,
        source_name,
        target_config,
        source_config,
    )

    logger.info(
        "CDC dimension processing completed: %s",
        target_table,
    )

    return events_to_record
