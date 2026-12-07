
from __future__ import annotations

from typing import Any

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from insurance_lakehouse.common.logger import get_logger
from insurance_lakehouse.silver.config_loader import resolve_silver_target_table
from insurance_lakehouse.silver.fact_processor import (
    _assert_unique_lookup,
    _apply_date_lookups,
    _validate_table_name,
    _validate_fact_business_keys,
)
from insurance_lakehouse.silver.transformations import (
    apply_attribute_mapping,
)


logger = get_logger("silver.cdc.fact_processor")


# ---------------------------------------------------------------------
# Configuration helpers
# ---------------------------------------------------------------------

def _business_keys(
    target_config: dict[str, Any],
) -> list[str]:

    keys = target_config.get("business_key")

    if isinstance(keys, str):
        keys = [keys]

    if not isinstance(keys, list) or not keys:
        raise ValueError(
            "CDC fact business_key must be a non-empty string or list."
        )

    return keys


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


def _get_delete_operation(
    source_config: dict[str, Any],
) -> int:

    operations = source_config.get("cdc", {}).get(
        "operations",
        {},
    )

    if operations.get("DELETE") is None:
        raise ValueError(
            "CDC configuration must define operations.DELETE."
        )

    return int(operations["DELETE"])


def _get_delete_indicator_column(
    source_config: dict[str, Any],
) -> str:

    column = source_config.get("cdc", {}).get(
        "delete_indicator_column"
    )

    if not column:
        raise ValueError(
            "CDC configuration must define delete_indicator_column."
        )

    return column


# ---------------------------------------------------------------------
# Configuration validation
# ---------------------------------------------------------------------

def _validate_cdc_fact_config(
    source_config: dict[str, Any],
    target_config: dict[str, Any],
) -> None:

    if str(target_config.get("type", "")).upper() != "FACT":
        raise ValueError(
            "CDC target must have type FACT."
        )

    _business_keys(target_config)

    if not target_config.get("name"):
        raise ValueError(
            "CDC fact target name is required."
        )

    if not target_config.get("surrogate_key"):
        raise ValueError(
            "CDC fact surrogate_key is required."
        )

    if not target_config.get("dimension_lookups"):
        raise ValueError(
            "CDC fact requires dimension_lookups."
        )

    cdc_config = source_config.get("cdc", {})

    if cdc_config.get("delete_handling") != "SOFT_DELETE":
        raise ValueError(
            "CDC fact processor currently requires SOFT_DELETE handling."
        )

    valid_operations = set(
        _get_valid_operations(source_config)
    )

    delete_operation = _get_delete_operation(
        source_config
    )

    delete_indicator = _get_delete_indicator_column(
        source_config
    )

    state_operations = cdc_config.get(
        "state_change_operations"
    )

    if not state_operations:
        raise ValueError(
            "CDC state_change_operations cannot be empty."
        )

    state_operations = {
        int(value)
        for value in state_operations
    }

    if not state_operations.issubset(valid_operations):
        raise ValueError(
            "CDC state_change_operations contains undefined operations."
        )

    if delete_operation not in state_operations:
        raise ValueError(
            "DELETE operation must be included in state_change_operations."
        )

    attributes = set(
        target_config.get("attributes", {})
    )

    measures = set(
        target_config.get("measures", {})
    )

    if delete_indicator in attributes or delete_indicator in measures:
        raise ValueError(
            f"Delete indicator '{delete_indicator}' cannot also be "
            "configured as a fact attribute or measure."
        )

    if delete_indicator in _business_keys(target_config):
        raise ValueError(
            "Delete indicator cannot be a fact business key."
        )

    if not isinstance(
        target_config.get("dimension_lookups", []),
        list,
    ):
        raise ValueError(
            "CDC dimension_lookups must be a list."
        )

    if not isinstance(
        target_config.get("date_lookups", []),
        list,
    ):
        raise ValueError(
            "CDC date_lookups must be a list."
        )


# ---------------------------------------------------------------------
# Source preparation
# ---------------------------------------------------------------------

def _prepare_cdc_fact_source(
    events_df: DataFrame,
    source_config: dict[str, Any],
    target_config: dict[str, Any],
) -> DataFrame:
    """
    Prepare the latest state-changing event per fact business key.

    UPDATE_BEFORE events are excluded.

    The fact table maintains one current row per business key.
    Therefore, only the latest state-changing event in the incoming
    batch is applied to the fact table.

    All incoming events must still be recorded in the event ledger
    after successful processing.
    """

    business_keys = _business_keys(
        target_config
    )

    required = (
        business_keys
        + [
            "_cdc_event_id",
            "_cdc_operation",
            "_cdc_start_lsn",
            "_cdc_seqval",
            "_cdc_event_timestamp",
        ]
    )

    missing = set(required) - set(events_df.columns)

    if missing:
        raise ValueError(
            f"CDC fact source is missing columns: {sorted(missing)}"
        )

    # Validate business keys.
    _validate_fact_business_keys(
        events_df,
        business_keys,
        target_config["name"],
    )

    # Validate event metadata.
    invalid_events = events_df.filter(
        F.col("_cdc_event_id").isNull()
        | F.col("_cdc_operation").isNull()
        | F.col("_cdc_start_lsn").isNull()
        | F.col("_cdc_seqval").isNull()
        | F.col("_cdc_event_timestamp").isNull()
    )

    if invalid_events.limit(1).count() > 0:
        raise ValueError(
            "CDC fact events contain NULL event identity, operation, "
            "timestamp or transaction ordering metadata."
        )

    cdc_config = source_config["cdc"]

    valid_operations = _get_valid_operations(
        source_config
    )

    state_operations = [
        int(value)
        for value in cdc_config["state_change_operations"]
    ]

    # Reject undefined operations.
    if events_df.filter(
        ~F.col("_cdc_operation").isin(valid_operations)
    ).limit(1).count() > 0:

        raise ValueError(
            "Unknown CDC operation encountered in fact source."
        )

    # Exclude UPDATE_BEFORE and other non-state-changing operations.
    state_events = events_df.filter(
        F.col("_cdc_operation").isin(state_operations)
    )

    # Select latest event using transaction ordering.
    latest_window = (
        Window
        .partitionBy(*business_keys)
        .orderBy(
            F.col("_cdc_start_lsn").desc(),
            F.col("_cdc_seqval").desc(),
            F.col("_cdc_operation").desc(),
        )
    )

    latest = (
        state_events
        .withColumn(
            "_cdc_row_number",
            F.row_number().over(latest_window),
        )
        .filter(
            F.col("_cdc_row_number") == 1
        )
        .drop("_cdc_row_number")
    )

    return latest


# ---------------------------------------------------------------------
# Current dimension lookup
# ---------------------------------------------------------------------


def _resolve_current_dimension_keys(
    fact_df: DataFrame,
    lookups: list,
    spark,
) -> DataFrame:
    """
    Resolve current dimension surrogate keys.

    Mandatory references must resolve to an existing current
    dimension record. Unresolved references are rejected instead
    of being assigned an unknown surrogate key such as -1.

    Expected missing references should already have been caught
    and quarantined by source-level DQ processing.
    """

    result = fact_df

    for index, lookup in enumerate(lookups):

        dimension_table = _validate_table_name(
            lookup.get("dimension_table")
            or lookup.get("table")
        )

        dimension_key = (
            lookup.get("dimension_business_key")
            or lookup.get("business_key")
        )

        dimension_sk = (
            lookup.get("dimension_surrogate_key")
            or lookup.get("surrogate_key")
        )

        source_column = lookup.get("source_column")
        fact_column = lookup.get("fact_column")

        if not dimension_key or not dimension_sk:
            raise ValueError(
                f"Invalid dimension lookup configuration: {lookup}"
            )

        if not source_column or not fact_column:
            raise ValueError(
                "Dimension lookup requires source_column and "
                f"fact_column: {lookup}"
            )

        if source_column not in result.columns:
            raise ValueError(
                f"Missing dimension lookup source column: {source_column}"
            )

        dimension_df = spark.table(dimension_table)

        required = {
            dimension_key,
            dimension_sk,
            "is_current",
        }

        missing_columns = required - set(dimension_df.columns)

        if missing_columns:
            raise ValueError(
                f"Missing lookup columns in {dimension_table}: "
                f"{sorted(missing_columns)}"
            )

        dimension_df = dimension_df.filter(
            F.col("is_current") == True
        )

        _assert_unique_lookup(
            dimension_df,
            dimension_key,
            dimension_table,
        )

        key_alias = f"__cdc_key_{index}"
        sk_alias = f"__cdc_sk_{index}"

        lookup_df = dimension_df.select(
            F.col(dimension_key).alias(key_alias),
            F.col(dimension_sk).alias(sk_alias),
        )

        result = result.join(
            lookup_df,
            F.col(source_column) == F.col(key_alias),
            "left",
        )

        # A missing source key or unresolved parent is invalid.
        invalid_condition = (
            F.col(source_column).isNull()
            | (
                F.trim(F.col(source_column).cast("string")) == ""
            )
            | F.col(sk_alias).isNull()
        )

        invalid_count = (
            result
            .filter(invalid_condition)
            .count()
        )

        if invalid_count > 0:

            examples = [
                row.asDict()
                for row in (
                    result
                    .filter(invalid_condition)
                    .select(source_column)
                    .limit(5)
                    .collect()
                )
            ]

            raise ValueError(
                "Unresolved mandatory dimension reference. "
                f"Table={dimension_table}, "
                f"source_column={source_column}, "
                f"fact_column={fact_column}, "
                f"invalid_records={invalid_count}, "
                f"examples={examples}. "
                "The records must be quarantined by DQ processing "
                "before fact processing."
            )

        # Assign only the real dimension surrogate key.
        result = (
            result
            .withColumn(
                fact_column,
                F.col(sk_alias).cast("long"),
            )
            .drop(
                key_alias,
                sk_alias,
            )
        )

    return result



# ---------------------------------------------------------------------
# Build fact dataframe
# ---------------------------------------------------------------------

def _build_cdc_fact_dataframe(
    source_df: DataFrame,
    source_config: dict[str, Any],
    target_config: dict[str, Any],
) -> DataFrame:
    """
    Build the CDC fact dataframe.

    Preserves:
    - Business keys
    - Dimension and date surrogate keys
    - Configured measures and attributes
    - Configured original CDC metadata
    - Normalized CDC event metadata
    - Audit columns
    """

    spark = source_df.sparkSession

    business_keys = _business_keys(
        target_config
    )

    delete_operation = _get_delete_operation(
        source_config
    )

    delete_indicator_column = _get_delete_indicator_column(
        source_config
    )

    # -------------------------------------------------------------
    # Validate configured source metadata.
    # -------------------------------------------------------------

    metadata_columns = target_config.get(
        "metadata_columns",
        [],
    )

    missing_metadata = (
        set(metadata_columns) - set(source_df.columns)
    )

    if missing_metadata:
        raise ValueError(
            "Configured CDC metadata columns are missing from source: "
            f"{sorted(missing_metadata)}"
        )

    # -------------------------------------------------------------
    # Resolve dimension surrogate keys.
    # -------------------------------------------------------------

    result = _resolve_current_dimension_keys(
        source_df,
        target_config.get("dimension_lookups", []),
        spark,
    )

    # -------------------------------------------------------------
    # Resolve date surrogate keys.
    # -------------------------------------------------------------

    result = _apply_date_lookups(
        result,
        target_config.get("date_lookups", []),
        spark,
    )

    # -------------------------------------------------------------
    # Apply configured attributes.
    # -------------------------------------------------------------

    attributes = target_config.get(
        "attributes",
        {},
    )

    if attributes:
        result = apply_attribute_mapping(
            result,
            attributes,
        )

    # -------------------------------------------------------------
    # Apply configured measures.
    # -------------------------------------------------------------

    for target_column, config in target_config.get(
        "measures",
        {},
    ).items():

        source_column = config["source_column"]
        data_type = config["data_type"]

        if source_column not in result.columns:
            raise ValueError(
                f"Missing measure source column: {source_column}"
            )

        result = result.withColumn(
            target_column,
            F.col(source_column).cast(data_type),
        )

    # -------------------------------------------------------------
    # Derive configured deletion indicator.
    # -------------------------------------------------------------

    result = result.withColumn(
        delete_indicator_column,
        F.col("_cdc_operation") == F.lit(delete_operation),
    )

    # -------------------------------------------------------------
    # Preserve normalized CDC metadata.
    # -------------------------------------------------------------

    result = (
        result
        .withColumn(
            "cdc_event_id",
            F.col("_cdc_event_id"),
        )
        .withColumn(
            "cdc_event_timestamp",
            F.col("_cdc_event_timestamp"),
        )
        .withColumn(
            "cdc_start_lsn",
            F.col("_cdc_start_lsn"),
        )
        .withColumn(
            "cdc_seqval",
            F.col("_cdc_seqval"),
        )
    )

    # -------------------------------------------------------------
    # Audit columns.
    # -------------------------------------------------------------

    audit_columns = target_config.get(
        "audit_columns",
        {},
    )

    created_column = audit_columns.get(
        "created_at",
        "silver_created_at",
    )

    updated_column = audit_columns.get(
        "updated_at",
        "silver_updated_at",
    )

    result = (
        result
        .withColumn(
            created_column,
            F.current_timestamp(),
        )
        .withColumn(
            updated_column,
            F.current_timestamp(),
        )
    )

    # -------------------------------------------------------------
    # Select final target columns.
    # -------------------------------------------------------------

    selected = []

    # Business keys.
    for column in business_keys:
        if column not in selected:
            selected.append(column)

    # Dimension foreign keys.
    for lookup in target_config.get(
        "dimension_lookups",
        [],
    ):

        column = lookup["fact_column"]

        if column not in selected:
            selected.append(column)

    # Date foreign keys.
    for lookup in target_config.get(
        "date_lookups",
        [],
    ):

        column = lookup["fact_column"]

        if column not in selected:
            selected.append(column)

    # Measures and attributes.
    for section in ("measures", "attributes"):

        for column in target_config.get(section, {}):

            if column not in selected:
                selected.append(column)

    # Delete indicator.
    if delete_indicator_column not in selected:
        selected.append(delete_indicator_column)

    # Normalized CDC metadata.
    selected.extend([
        "cdc_event_id",
        "cdc_event_timestamp",
        "cdc_start_lsn",
        "cdc_seqval",
    ])

    # Original source metadata.
    selected.extend(metadata_columns)

    # Audit metadata.
    selected.extend([
        created_column,
        updated_column,
    ])

    # Remove duplicate selections while preserving order.
    selected = list(
        dict.fromkeys(selected)
    )

    missing_selected = (
        set(selected) - set(result.columns)
    )

    if missing_selected:
        raise ValueError(
            "CDC fact output contains missing columns: "
            f"{sorted(missing_selected)}"
        )

    return result.select(*selected)


# ---------------------------------------------------------------------
# Create target table
# ---------------------------------------------------------------------

def _create_cdc_fact_table(
    spark,
    target_table: str,
    fact_df: DataFrame,
    surrogate_key: str,
) -> None:

    if spark.catalog.tableExists(target_table):
        return

    definitions = [
        f"`{surrogate_key}` BIGINT GENERATED BY DEFAULT AS IDENTITY"
    ]

    for field in fact_df.schema.fields:

        definitions.append(
            f"`{field.name}` "
            f"{field.dataType.simpleString().upper()}"
        )

    spark.sql(
        f"""
        CREATE TABLE {target_table} (
            {", ".join(definitions)}
        )
        USING DELTA
        """
    )

    logger.info(
        "Created CDC fact table: %s",
        target_table,
    )


# ---------------------------------------------------------------------
# Existing fact validation
# ---------------------------------------------------------------------

def _validate_cdc_fact_target(
    target_df: DataFrame,
    fact_df: DataFrame,
    business_keys: list[str],
    target_table: str,
) -> None:
    """
    Validate the existing fact target before applying CDC updates.
    """

    missing_columns = (
        set(fact_df.columns) - set(target_df.columns)
    )

    if missing_columns:
        raise ValueError(
            f"CDC fact target is missing columns: "
            f"{sorted(missing_columns)}"
        )

    duplicate_keys = (
        target_df
        .groupBy(*business_keys)
        .count()
        .filter(
            F.col("count") > 1
        )
        .limit(1)
        .count()
    )

    if duplicate_keys:
        raise ValueError(
            f"Duplicate business keys found in {target_table}."
        )


# ---------------------------------------------------------------------
# Filter older events
# ---------------------------------------------------------------------

def _filter_newer_fact_events(
    fact_df: DataFrame,
    target_df: DataFrame,
    business_keys: list[str],
) -> DataFrame:
    """
    Keep only events newer than the existing fact state.

    LSN and sequence values must use consistent fixed-width
    hexadecimal representations for lexicographic ordering.
    """

    required_target_columns = {
        "cdc_start_lsn",
        "cdc_seqval",
    }

    if not required_target_columns.issubset(target_df.columns):
        raise ValueError(
            "Existing CDC fact target is missing transaction ordering "
            "columns: "
            f"{sorted(required_target_columns - set(target_df.columns))}"
        )

    current_fact = target_df.select(
        *business_keys,
        "cdc_start_lsn",
        "cdc_seqval",
    )

    joined = (
        fact_df.alias("source")
        .join(
            current_fact.alias("target"),
            business_keys,
            "left",
        )
    )

    is_newer = (
        F.col("target.cdc_start_lsn").isNull()
        | (
            F.col("source.cdc_start_lsn")
            > F.col("target.cdc_start_lsn")
        )
        | (
            (
                F.col("source.cdc_start_lsn")
                == F.col("target.cdc_start_lsn")
            )
            & (
                F.col("source.cdc_seqval")
                > F.col("target.cdc_seqval")
            )
        )
    )

    return (
        joined
        .filter(is_newer)
        .select("source.*")
    )


# ---------------------------------------------------------------------
# Main CDC fact processor
# ---------------------------------------------------------------------

def process_cdc_fact(
    events_df: DataFrame,
    source_config: dict[str, Any],
    target_config: dict[str, Any],
    target_table: str | None = None,
) -> int:
    """
    Maintain one current fact row per business key.

    Processing expectations:
    - CDC events are normalized before processing.
    - CDC dimension processing runs before fact processing.
    - UPDATE_BEFORE events are excluded.
    - Only the latest state-changing event per business key
      is applied to the current-state fact table.
    - DELETE operations update the configured soft-delete flag.
    - Physical fact deletion is never performed.
    - All incoming events are recorded separately in the event ledger.
    """

    _validate_cdc_fact_config(
        source_config,
        target_config,
    )

    spark = events_df.sparkSession

    target_name = target_config["name"]

    surrogate_key = target_config["surrogate_key"]

    business_keys = _business_keys(
        target_config
    )

    if target_table is None:
        target_table = resolve_silver_target_table(
            source_config=source_config,
            target_config=target_config,
        )

    target_table = _validate_table_name(
        target_table
    )

    logger.info(
        "Starting CDC fact processing: %s",
        target_table,
    )

    # -------------------------------------------------------------
    # Prepare latest state-changing event per business key.
    # -------------------------------------------------------------

    latest_events = _prepare_cdc_fact_source(
        events_df,
        source_config,
        target_config,
    )

    if latest_events.limit(1).count() == 0:

        logger.info(
            "No CDC fact events to process: %s",
            target_table,
        )

        return 0

    # -------------------------------------------------------------
    # Build final fact dataframe.
    # -------------------------------------------------------------

    fact_df = _build_cdc_fact_dataframe(
        latest_events,
        source_config,
        target_config,
    )

    # -------------------------------------------------------------
    # Create target table if it does not exist.
    # -------------------------------------------------------------

    _create_cdc_fact_table(
        spark,
        target_table,
        fact_df,
        surrogate_key,
    )

    target_df = spark.table(
        target_table
    )

    # -------------------------------------------------------------
    # Validate target schema and uniqueness.
    # -------------------------------------------------------------

    _validate_cdc_fact_target(
        target_df,
        fact_df,
        business_keys,
        target_table,
    )

    # -------------------------------------------------------------
    # Ignore events older than the existing fact state.
    # -------------------------------------------------------------

    fact_df = _filter_newer_fact_events(
        fact_df,
        target_df,
        business_keys,
    )

    if fact_df.limit(1).count() == 0:

        logger.info(
            "No newer CDC fact events to apply: %s",
            target_table,
        )

        return 0

    # -------------------------------------------------------------
    # Delta MERGE.
    # -------------------------------------------------------------

    from delta.tables import DeltaTable

    merge_condition = " AND ".join(
        [
            f"target.`{key}` <=> source.`{key}`"
            for key in business_keys
        ]
    )

    audit_columns = target_config.get(
        "audit_columns",
        {},
    )

    created_column = audit_columns.get(
        "created_at",
        "silver_created_at",
    )

    update_columns = [
        column
        for column in fact_df.columns
        if column not in business_keys
        and column != surrogate_key
        and column != created_column
    ]

    update_mapping = {
        column: f"source.`{column}`"
        for column in update_columns
    }

    insert_mapping = {
        column: f"source.`{column}`"
        for column in fact_df.columns
        if column != surrogate_key
    }

    delta_target = DeltaTable.forName(
        spark,
        target_table,
    )

    (
        delta_target.alias("target")
        .merge(
            fact_df.alias("source"),
            merge_condition,
        )
        .whenMatchedUpdate(
            set=update_mapping,
        )
        .whenNotMatchedInsert(
            values=insert_mapping,
        )
        .execute()
    )

    processed_count = fact_df.count()

    logger.info(
        "CDC fact processing completed: table=%s, records=%s",
        target_table,
        processed_count,
    )

    return processed_count
