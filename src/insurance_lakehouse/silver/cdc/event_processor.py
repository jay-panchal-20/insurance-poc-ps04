
from __future__ import annotations

from typing import Any

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


# ---------------------------------------------------------------------
# Configuration and validation
# ---------------------------------------------------------------------

def _get_business_keys(source_config: dict[str, Any]) -> list[str]:
    """Return source business keys as a list."""
    business_key = source_config.get("source", {}).get("business_key")

    if isinstance(business_key, str):
        business_keys = [business_key]
    elif isinstance(business_key, list):
        business_keys = business_key
    else:
        raise ValueError("CDC source business_key must be a string or list.")

    if not business_keys:
        raise ValueError("CDC source business_key cannot be empty.")

    return business_keys


def _required_cdc_config(source_config: dict[str, Any]) -> dict[str, Any]:
    """Validate and return the CDC-specific configuration."""
    cdc_config = source_config.get("cdc")

    if not isinstance(cdc_config, dict):
        raise ValueError("Missing or invalid 'cdc' configuration section.")

    required_fields = [
        "operation_column",
        "event_timestamp_column",
        "transaction_order_columns",
        "event_identity_columns",
        "operations",
        "state_change_operations",
    ]

    missing = [
        field for field in required_fields
        if field not in cdc_config
    ]

    if missing:
        raise ValueError(
            f"Missing required CDC configuration fields: {missing}"
        )

    order_columns = cdc_config["transaction_order_columns"]

    if len(order_columns) != 2:
        raise ValueError(
            "CDC currently requires exactly two transaction ordering "
            "columns, such as start_lsn and seqval."
        )

    return cdc_config


def validate_cdc_columns(
    source_df: DataFrame,
    source_config: dict[str, Any],
) -> None:
    """Validate all source columns required for CDC processing."""
    cdc_config = _required_cdc_config(source_config)
    business_keys = _get_business_keys(source_config)

    required_columns = set(business_keys)
    required_columns.add(cdc_config["operation_column"])
    required_columns.add(cdc_config["event_timestamp_column"])
    required_columns.update(cdc_config["transaction_order_columns"])
    required_columns.update(cdc_config["event_identity_columns"])

    missing_columns = sorted(
        required_columns - set(source_df.columns)
    )

    if missing_columns:
        raise ValueError(
            f"CDC source is missing required columns: {missing_columns}"
        )


# ---------------------------------------------------------------------
# CDC event normalization
# ---------------------------------------------------------------------

def normalize_cdc_events(
    source_df: DataFrame,
    source_config: dict[str, Any],
) -> DataFrame:
    """
    Normalize CDC events using source configuration.

    SQL Server operation codes:
        1 = DELETE
        2 = INSERT
        3 = UPDATE_BEFORE
        4 = UPDATE_AFTER

    All incoming events are retained. This function does not
    apply changes to Silver tables or mark events as processed.
    """
    validate_cdc_columns(source_df, source_config)

    cdc_config = _required_cdc_config(source_config)
    business_keys = _get_business_keys(source_config)

    source_name = source_config["source"]["name"]

    operation_column = cdc_config["operation_column"]
    timestamp_column = cdc_config["event_timestamp_column"]
    order_columns = cdc_config["transaction_order_columns"]
    identity_columns = cdc_config["event_identity_columns"]

    df = source_df

    # Normalize operation code.
    df = df.withColumn(
        "_cdc_operation",
        F.col(operation_column).cast("int"),
    )

    # Normalize transaction ordering columns.
    df = (
        df
        .withColumn(
            "_cdc_start_lsn",
            F.upper(F.trim(F.col(order_columns[0]).cast("string"))),
        )
        .withColumn(
            "_cdc_seqval",
            F.upper(F.trim(F.col(order_columns[1]).cast("string"))),
        )
    )

    # Parse source event timestamp.
    df = df.withColumn(
        "_cdc_event_timestamp",
        F.to_timestamp(F.col(timestamp_column).cast("string")),
    )

    # Map operation codes to event names.
    operation_map = cdc_config["operations"]

    event_type_expression = F.lit("UNKNOWN")

    for event_name, operation_code in operation_map.items():
        event_type_expression = F.when(
            F.col("_cdc_operation") == int(operation_code),
            F.lit(event_name),
        ).otherwise(event_type_expression)

    df = df.withColumn(
        "_cdc_event_type",
        event_type_expression,
    )

    # Create a stable business key representation.
    business_key_struct = F.struct(
        *[
            F.col(column).alias(column)
            for column in business_keys
        ]
    )

    df = df.withColumn(
        "_cdc_business_key",
        F.to_json(business_key_struct),
    )

    # Create a deterministic event identifier.
    # Source name is included to avoid collisions across CDC sources.
    identity_struct = F.struct(
        F.lit(source_name).alias("_source_name"),
        *[
            F.col(column).alias(column)
            for column in identity_columns
        ],
    )

    df = df.withColumn(
        "_cdc_event_id",
        F.sha2(F.to_json(identity_struct), 256),
    )

    # Identify events that represent a new state.
    state_change_operations = [
        int(value)
        for value in cdc_config["state_change_operations"]
    ]

    df = df.withColumn(
        "_cdc_is_state_change",
        F.col("_cdc_operation").isin(state_change_operations),
    )

    return df


# ---------------------------------------------------------------------
# CDC event ordering
# ---------------------------------------------------------------------

def order_cdc_events(
    source_df: DataFrame,
    source_config: dict[str, Any],
) -> DataFrame:
    """
    Sort CDC events using configured SQL Server transaction metadata.

    The configured LSN and sequence values must have consistent,
    fixed-width hexadecimal representations for lexical ordering.
    """
    cdc_config = _required_cdc_config(source_config)

    if "_cdc_start_lsn" not in source_df.columns:
        raise ValueError(
            "Normalized CDC DataFrame is missing _cdc_start_lsn."
        )

    if "_cdc_seqval" not in source_df.columns:
        raise ValueError(
            "Normalized CDC DataFrame is missing _cdc_seqval."
        )

    return source_df.orderBy(
        F.col("_cdc_start_lsn").asc(),
        F.col("_cdc_seqval").asc(),
    )
