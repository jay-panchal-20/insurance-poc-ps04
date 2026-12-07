
from __future__ import annotations

from typing import Any

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from insurance_lakehouse.common.logger import get_logger
from insurance_lakehouse.silver.config_loader import resolve_silver_target_table
from insurance_lakehouse.silver.transformations import apply_attribute_mapping


logger = get_logger("silver.fact_processor")


# ---------------------------------------------------------------------
# Configuration validation
# ---------------------------------------------------------------------

def _required(config: dict, key: str, context: str) -> Any:
    value = config.get(key)

    if value is None or value == "":
        raise ValueError(
            f"Missing required configuration '{key}' in {context}."
        )

    return value


def _validate_table_name(table_name: str) -> str:
    if not isinstance(table_name, str):
        raise ValueError(f"Invalid table name: {table_name}")

    parts = table_name.split(".")

    if len(parts) != 3 or not all(
        part.replace("_", "").isalnum()
        for part in parts
    ):
        raise ValueError(
            f"Expected a three-part Unity Catalog table name, got: {table_name}"
        )

    return table_name


# ---------------------------------------------------------------------
# Deduplication
# ---------------------------------------------------------------------

def _parse_order_columns(order_by: list) -> list:
    expressions = []

    for item in order_by:

        if isinstance(item, str):
            column_name = item
            direction = "DESC"

        elif isinstance(item, dict):
            column_name = _required(
                item,
                "column",
                "deduplication.order_by"
            )
            direction = str(
                item.get("direction", "DESC")
            ).upper()

        else:
            raise ValueError(
                f"Invalid deduplication order item: {item}"
            )

        if direction not in {"ASC", "DESC"}:
            raise ValueError(
                f"Invalid sort direction: {direction}"
            )

        expression = (
            F.col(column_name).asc()
            if direction == "ASC"
            else F.col(column_name).desc()
        )

        expressions.append(expression)

    return expressions


def _deduplicate_fact_source(
    source_df: DataFrame,
    target_config: dict,
) -> DataFrame:

    dedup_config = target_config.get(
        "deduplication",
        {}
    )

    if not dedup_config.get("enabled", False):
        return source_df

    business_keys = target_config["business_key"]

    if isinstance(business_keys, str):
        business_keys = [business_keys]

    key_columns = (
        dedup_config.get("key_columns")
        or business_keys
    )

    order_by = dedup_config.get("order_by", [])

    order_columns = [
        item if isinstance(item, str)
        else item.get("column")
        for item in order_by
    ]

    required_columns = key_columns + order_columns

    missing = [
        column
        for column in required_columns
        if column and column not in source_df.columns
    ]

    if missing:
        raise ValueError(
            f"Fact deduplication columns are missing: {missing}"
        )

    if not order_by:
        raise ValueError(
            "Fact deduplication is enabled but order_by is not configured."
        )

    order_expressions = _parse_order_columns(order_by)

    rank_window = (
        Window
        .partitionBy(*key_columns)
        .orderBy(*order_expressions)
    )

    ranked_df = source_df.withColumn(
        "_fact_dedup_rank",
        F.rank().over(rank_window)
    )

    # Detect conflicting records tied at the latest ordering values.
    payload_columns = sorted(source_df.columns)

    payload = F.to_json(
        F.struct(
            *[
                F.col(column)
                for column in payload_columns
            ]
        )
    )

    conflicting_keys = (
        ranked_df
        .filter(F.col("_fact_dedup_rank") == 1)
        .withColumn(
            "_fact_payload_hash",
            F.sha2(payload, 256)
        )
        .groupBy(*key_columns)
        .agg(
            F.countDistinct(
                "_fact_payload_hash"
            ).alias("_payload_count")
        )
        .filter(F.col("_payload_count") > 1)
    )

    if dedup_config.get(
        "reject_conflicting_ties",
        False
    ):

        if conflicting_keys.limit(1).count() > 0:

            examples = [
                row.asDict()
                for row in conflicting_keys.limit(5).collect()
            ]

            raise ValueError(
                "Conflicting fact records have identical latest "
                "ordering values. Example business keys: "
                f"{examples}"
            )

    # Select one latest record per business key.
    row_window = (
        Window
        .partitionBy(*key_columns)
        .orderBy(*order_expressions)
    )

    result = (
        source_df
        .withColumn(
            "_fact_row_number",
            F.row_number().over(row_window)
        )
        .filter(F.col("_fact_row_number") == 1)
        .drop("_fact_row_number")
    )

    return result



def _validate_fact_business_keys(
    source_df: DataFrame,
    business_keys: list,
    target_name: str,
) -> None:

    missing_keys = [
        key for key in business_keys
        if key not in source_df.columns
    ]

    if missing_keys:
        raise ValueError(
            f"Fact business keys are missing from source "
            f"'{target_name}': {missing_keys}"
        )

    invalid_condition = None

    for key in business_keys:
        key_condition = (
            F.col(key).isNull()
            | (F.trim(F.col(key).cast("string")) == "")
        )

        invalid_condition = (
            key_condition
            if invalid_condition is None
            else invalid_condition | key_condition
        )

    invalid_records = source_df.filter(invalid_condition)

    invalid_count = invalid_records.count()

    if invalid_count > 0:

        examples = [
            row.asDict()
            for row in invalid_records
                .select(*business_keys)
                .limit(5)
                .collect()
        ]

        raise ValueError(
            f"Fact source '{target_name}' contains "
            f"{invalid_count} records with null or blank "
            f"business keys. Example keys: {examples}"
        )



# ---------------------------------------------------------------------
# Lookup validation
# ---------------------------------------------------------------------

def _assert_unique_lookup(
    lookup_df: DataFrame,
    business_key: str,
    table_name: str,
) -> None:

    duplicate = (
        lookup_df
        .groupBy(business_key)
        .count()
        .filter(F.col("count") > 1)
        .limit(1)
        .count()
    )

    if duplicate:
        raise ValueError(
            f"Lookup key '{business_key}' is not unique "
            f"in {table_name}. Lookup would multiply fact rows."
        )


# ---------------------------------------------------------------------
# Dimension lookups
# ---------------------------------------------------------------------


def _apply_dimension_lookups(
    fact_df: DataFrame,
    lookups: list,
    spark,
) -> DataFrame:

    result = fact_df

    for index, lookup in enumerate(lookups):

        source_column = _required(
            lookup,
            "source_column",
            "dimension_lookups"
        )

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

        fact_sk = _required(
            lookup,
            "fact_column",
            "dimension_lookups"
        )

        if not dimension_key or not dimension_sk:
            raise ValueError(
                f"Incomplete dimension lookup configuration: {lookup}"
            )

        if source_column not in result.columns:
            raise ValueError(
                f"Fact lookup source column '{source_column}' is missing."
            )

        dimension_df = spark.table(dimension_table)

        required_columns = [
            dimension_key,
            dimension_sk
        ]

        missing = [
            column
            for column in required_columns
            if column not in dimension_df.columns
        ]

        if missing:
            raise ValueError(
                f"Missing columns in dimension "
                f"{dimension_table}: {missing}"
            )

        lookup_type = str(
            lookup.get("lookup_type", "CURRENT")
        ).upper()

        if lookup_type == "CURRENT":

            if "is_current" in dimension_df.columns:
                dimension_df = dimension_df.filter(
                    F.col("is_current") == F.lit(True)
                )

        elif lookup_type != "ALL":
            raise ValueError(
                f"Unsupported dimension lookup type: {lookup_type}"
            )

        _assert_unique_lookup(
            dimension_df,
            dimension_key,
            dimension_table
        )

        key_alias = f"__lookup_key_{index}"
        sk_alias = f"__lookup_sk_{index}"

        dimension_lookup = dimension_df.select(
            F.col(dimension_key).alias(key_alias),
            F.col(dimension_sk).alias(sk_alias)
        )

        result = result.join(
            dimension_lookup,
            F.col(source_column) == F.col(key_alias),
            "left"
        )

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
                f"fact_column={fact_sk}, "
                f"invalid_records={invalid_count}, "
                f"examples={examples}. "
                "Validate and quarantine these records before "
                "fact processing."
            )

        result = (
            result
            .withColumn(
                fact_sk,
                F.col(sk_alias).cast("long")
            )
            .drop(
                key_alias,
                sk_alias
            )
        )

    return result



# ---------------------------------------------------------------------
# Date dimension lookups
# ---------------------------------------------------------------------



def _apply_date_lookups(
    fact_df: DataFrame,
    lookups: list,
    spark,
) -> DataFrame:

    result = fact_df

    for index, lookup in enumerate(lookups):

        source_column = _required(
            lookup,
            "source_column",
            "date_lookups"
        )

        date_table = _validate_table_name(
            lookup.get("date_dimension_table")
            or lookup.get("dimension_table")
            or lookup.get("table")
        )

        date_key = (
            lookup.get("date_business_key")
            or lookup.get("business_key")
            or "full_date"
        )

        date_sk = (
            lookup.get("date_surrogate_key")
            or lookup.get("surrogate_key")
            or "date_sk"
        )

        fact_sk = _required(
            lookup,
            "fact_column",
            "date_lookups"
        )

        null_handling = str(
            lookup.get("null_handling", "PRESERVE_NULL")
        ).upper()

        if null_handling not in {
            "PRESERVE_NULL",
            "UNKNOWN_MEMBER",
        }:
            raise ValueError(
                f"Unsupported date lookup null_handling: {null_handling}"
            )

        # Strict Silver policy: never substitute an unknown date key.
        if null_handling == "UNKNOWN_MEMBER":
            raise ValueError(
                f"Date lookup '{fact_sk}' uses UNKNOWN_MEMBER. "
                "Unknown date surrogate keys are not permitted. "
                "Use PRESERVE_NULL for genuinely null source dates."
            )

        if source_column not in result.columns:
            raise ValueError(
                f"Fact date lookup source column "
                f"'{source_column}' is missing."
            )

        date_df = spark.table(date_table)

        missing = [
            column
            for column in [date_key, date_sk]
            if column not in date_df.columns
        ]

        if missing:
            raise ValueError(
                f"Missing columns in date dimension "
                f"{date_table}: {missing}"
            )

        _assert_unique_lookup(
            date_df,
            date_key,
            date_table
        )

        key_alias = f"__date_key_{index}"
        sk_alias = f"__date_sk_{index}"

        date_lookup = date_df.select(
            F.col(date_key).alias(key_alias),
            F.col(date_sk).alias(sk_alias)
        )

        result = result.join(
            date_lookup,
            F.to_date(F.col(source_column)) == F.col(key_alias),
            "left"
        )

        # A non-null source date must resolve to a real date SK.
        # A genuinely null source date is allowed to remain NULL.
        invalid_condition = (
            F.col(source_column).isNotNull()
            & F.col(sk_alias).isNull()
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
                "Date lookup failed for non-null source dates. "
                f"Date table={date_table}, "
                f"source_column={source_column}, "
                f"fact_column={fact_sk}, "
                f"invalid_records={invalid_count}, "
                f"examples={examples}. "
                "These dates must be validated and quarantined "
                "before fact processing."
            )

        result = (
            result
            .withColumn(
                fact_sk,
                F.when(
                    F.col(source_column).isNull(),
                    F.lit(None).cast("int")
                ).otherwise(
                    F.col(sk_alias).cast("int")
                )
            )
            .drop(
                key_alias,
                sk_alias
            )
        )

    return result



# ---------------------------------------------------------------------
# Measures
# ---------------------------------------------------------------------

def _cast_configured_columns(
    fact_df: DataFrame,
    column_configs: dict,
    section_name: str,
) -> DataFrame:

    result = fact_df

    for target_column, item in column_configs.items():

        source_column = item.get("source_column")
        data_type = item.get("data_type")

        if not source_column or not data_type:
            raise ValueError(
                f"Incomplete {section_name} configuration "
                f"for target column '{target_column}'."
            )

        if source_column not in result.columns:
            raise ValueError(
                f"Configured {section_name} source column "
                f"'{source_column}' does not exist."
            )

        result = result.withColumn(
            target_column,
            F.col(source_column).cast(data_type)
        )

    return result


# ---------------------------------------------------------------------
# Build fact dataframe
# ---------------------------------------------------------------------

def _build_fact_dataframe(
    source_df: DataFrame,
    source_config: dict,
    target_config: dict,
) -> DataFrame:

    spark = source_df.sparkSession

    business_keys = target_config["business_key"]

    if isinstance(business_keys, str):
        business_keys = [business_keys]

    target_name = target_config.get("name", "unknown_fact")

    _validate_fact_business_keys(
        source_df,
        business_keys,
        target_name
    )

    result = _deduplicate_fact_source(
        source_df,
        target_config
    )


    # Dimension foreign-key lookups.
    result = _apply_dimension_lookups(
        result,
        target_config.get("dimension_lookups", []),
        spark
    )

    # Date foreign-key lookups.
    result = _apply_date_lookups(
        result,
        target_config.get("date_lookups", []),
        spark
    )

    # Apply configured descriptive attribute transformations.
    attributes = target_config.get("attributes", {})

    if attributes:
        result = apply_attribute_mapping(
            result,
            attributes
        )

    # Apply configured measure casts.
    measures = target_config.get("measures", {})

    result = _cast_configured_columns(
        result,
        measures,
        "measures"
    )

    # Determine the final fact output columns.
    selected_columns = []

    surrogate_key = _required(
        target_config,
        "surrogate_key",
        "fact target"
    )

    # Business keys.
    for key in business_keys:
        if key not in selected_columns:
            selected_columns.append(key)

    # Dimension foreign keys.
    for lookup in target_config.get(
        "dimension_lookups",
        []
    ):

        column = lookup["fact_column"]

        if column not in selected_columns:
            selected_columns.append(column)

    # Date foreign keys.
    for lookup in target_config.get(
        "date_lookups",
        []
    ):

        column = lookup["fact_column"]

        if column not in selected_columns:
            selected_columns.append(column)

    # Measures and attributes.
    for section in ["measures", "attributes"]:

        for target_column in target_config.get(
            section,
            {}
        ):

            if target_column not in selected_columns:
                selected_columns.append(target_column)

    # Source metadata.
    for column in target_config.get(
        "metadata_columns",
        []
    ):

        if isinstance(column, dict):
            column = column.get("source_column")

        if (
            column
            and column in result.columns
            and column not in selected_columns
        ):
            selected_columns.append(column)

    # Audit columns.
    audit_columns = target_config.get(
        "audit_columns",
        {}
    )

    created_column = audit_columns.get(
        "created_at",
        "silver_created_at"
    )

    updated_column = audit_columns.get(
        "updated_at",
        "silver_updated_at"
    )

    if created_column not in selected_columns:
        selected_columns.append(created_column)

    if updated_column not in selected_columns:
        selected_columns.append(updated_column)

    # Validate all configured output columns.
    missing_columns = [
        column
        for column in selected_columns
        if column not in result.columns
        and column not in {
            created_column,
            updated_column
        }
    ]

    if missing_columns:
        raise ValueError(
            f"Configured fact output columns are missing: "
            f"{missing_columns}"
        )

    result = result.withColumn(
        created_column,
        F.current_timestamp()
    )

    result = result.withColumn(
        updated_column,
        F.current_timestamp()
    )

    return result.select(*selected_columns)


# ---------------------------------------------------------------------
# Create Delta fact table
# ---------------------------------------------------------------------


def _create_fact_table(
    spark,
    table_name: str,
    fact_df: DataFrame,
    surrogate_key: str,
) -> None:

    table_name = _validate_table_name(table_name)

    if surrogate_key in fact_df.columns:
        raise ValueError(
            f"Surrogate key '{surrogate_key}' must not be "
            "present in the source fact dataframe."
        )

    column_definitions = [
        f"`{surrogate_key}` BIGINT GENERATED BY DEFAULT AS IDENTITY"
    ]

    for field in fact_df.schema.fields:

        column_definitions.append(
            f"`{field.name}` {field.dataType.simpleString().upper()}"
        )

    ddl = (
        f"CREATE TABLE IF NOT EXISTS {table_name} "
        f"({', '.join(column_definitions)}) USING DELTA"
    )

    spark.sql(ddl)

# ---------------------------------------------------------------------
# Target validation
# ---------------------------------------------------------------------


def _validate_existing_fact_target(
    target_df: DataFrame,
    fact_df: DataFrame,
    business_keys: list,
    table_name: str,
    surrogate_key: str,
) -> None:

    target_columns = target_df.columns

    # Validate surrogate key existence.
    if surrogate_key not in target_columns:
        raise ValueError(
            f"Fact table {table_name} is missing surrogate key "
            f"'{surrogate_key}'."
        )

    # Validate surrogate key type.
    target_surrogate_type = (
        target_df.schema[surrogate_key]
        .dataType.simpleString()
    )

    if target_surrogate_type != "bigint":
        raise ValueError(
            f"Surrogate key '{surrogate_key}' in {table_name} "
            f"must be BIGINT, found {target_surrogate_type}."
        )

    # Validate all incoming fact columns exist in target.
    missing_columns = [
        column
        for column in fact_df.columns
        if column not in target_columns
    ]

    if missing_columns:
        raise ValueError(
            f"Fact table {table_name} is missing columns: "
            f"{missing_columns}. Review the target schema."
        )

    # Validate column data types.
    incompatible_columns = []

    for field in fact_df.schema.fields:

        target_type = (
            target_df.schema[field.name]
            .dataType
        )

        if target_type != field.dataType:
            incompatible_columns.append({
                "column": field.name,
                "source_type": field.dataType.simpleString(),
                "target_type": target_type.simpleString()
            })

    if incompatible_columns:
        raise ValueError(
            f"Fact table {table_name} has incompatible column "
            f"data types: {incompatible_columns}"
        )

    # Validate business-key columns.
    missing_keys = [
        key
        for key in business_keys
        if key not in target_columns
    ]

    if missing_keys:
        raise ValueError(
            f"Fact table {table_name} is missing business keys: "
            f"{missing_keys}"
        )

    # Prevent MERGE against a target containing duplicate keys.
    duplicate_target_keys = (
        target_df
        .groupBy(*business_keys)
        .count()
        .filter(F.col("count") > 1)
        .limit(1)
        .count()
    )

    if duplicate_target_keys:
        raise ValueError(
            f"Existing fact table {table_name} contains duplicate "
            f"business keys: {business_keys}"
        )


# ---------------------------------------------------------------------
# Main fact processor
# ---------------------------------------------------------------------

def process_fact(
    source_df: DataFrame,
    source_config: dict,
    target_config: dict,
    batch_id: str | None = None,
) -> int:

    """
    Process one configured fact target.

    Processing flow:
        1. Validate fact configuration.
        2. Deduplicate source records.
        3. Resolve dimension foreign keys.
        4. Resolve date foreign keys.
        5. Apply attribute transformations.
        6. Cast measures.
        7. Create or MERGE the Delta fact table.

    Returns:
        Number of deduplicated source records processed.
    """

    from delta.tables import DeltaTable

    if str(
        target_config.get("type", "")
    ).upper() != "FACT":

        raise ValueError(
            f"Target '{target_config.get('name')}' "
            "is not configured as FACT."
        )

    if not target_config.get("business_key"):
        raise ValueError(
            "Fact target must define business_key."
        )

    if str(
        target_config.get("load_strategy", "MERGE")
    ).upper() != "MERGE":

        raise ValueError(
            "Currently only MERGE load strategy is supported."
        )

    target_name = _required(
        target_config,
        "name",
        "fact target"
    )

    table_name = _validate_table_name(
        resolve_silver_target_table(
            source_config=source_config,
            target_config=target_config,
        )
    )

    surrogate_key = _required(
        target_config,
        "surrogate_key",
        "fact target"
    )

    business_keys = target_config["business_key"]

    if isinstance(business_keys, str):
        business_keys = [business_keys]

    # Build the transformed fact dataframe.
    fact_df = _build_fact_dataframe(
        source_df,
        source_config,
        target_config
    )

    # Return when there is no source data.
    if fact_df.limit(1).count() == 0:

        logger.info(
            "No records to process for fact target %s.",
            table_name
        )

        return 0

    # Create schema if necessary.
    catalog, schema, _ = table_name.split(".")

    source_df.sparkSession.sql(
        f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.`{schema}`"
    )

    # Create target table if it does not exist.
    _create_fact_table(
        source_df.sparkSession,
        table_name,
        fact_df,
        surrogate_key
    )

    target_df = source_df.sparkSession.table(
        table_name
    )

    # Validate target schema and duplicate business keys.
    _validate_existing_fact_target(
        target_df,
        fact_df,
        business_keys,
        table_name,
        surrogate_key
    )

    # MERGE condition based on configured business keys.
    
    # MERGE condition based on configured business keys.
    merge_condition = " AND ".join(
        [
            f"target.`{key}` <=> source.`{key}`"
            for key in business_keys
        ]
    )

    audit_columns = target_config.get(
        "audit_columns",
        {}
    )

    created_column = audit_columns.get(
        "created_at",
        "silver_created_at"
    )

    updated_column = audit_columns.get(
        "updated_at",
        "silver_updated_at"
    )

    # Columns that can be updated when a record changes.
    update_columns = [
        column
        for column in fact_df.columns
        if column not in business_keys
        and column != surrogate_key
        and column != created_column
    ]

    # Exclude the update timestamp from change detection.
    change_columns = [
        column
        for column in update_columns
        if column != updated_column
    ]

    # Update only when at least one actual data value changes.
    change_condition = None

    if change_columns:
        change_condition = " OR ".join(
            [
                f"NOT (target.`{column}` <=> source.`{column}`)"
                for column in change_columns
            ]
        )

    update_values = {
        column: f"source.`{column}`"
        for column in update_columns
    }

    # Insert all source columns except the identity surrogate key.
    insert_values = {
        column: f"source.`{column}`"
        for column in fact_df.columns
        if column != surrogate_key
    }

    delta_target = DeltaTable.forName(
        source_df.sparkSession,
        table_name
    )

    merge_builder = (
        delta_target.alias("target")
        .merge(
            fact_df.alias("source"),
            merge_condition
        )
    )

    # Matched records are updated only if data has changed.
    if change_condition and update_values:
        merge_builder = merge_builder.whenMatchedUpdate(
            condition=change_condition,
            set=update_values
        )

    # New records are inserted.
    (
        merge_builder
        .whenNotMatchedInsert(
            values=insert_values
        )
        .execute()
    )


    processed_count = fact_df.count()

    logger.info(
        "Fact processing completed: table=%s, batch_id=%s, "
        "processed_records=%s",
        table_name,
        batch_id,
        processed_count
    )

    return processed_count
