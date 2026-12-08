
from insurance_lakehouse.common.logger import get_logger

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from insurance_lakehouse.silver.config_loader import (
    resolve_silver_target_table,
)
from insurance_lakehouse.silver.transformations import (
    apply_attribute_mapping
)

logger = get_logger(__name__)


def validate_dimension_config(target_config: dict) -> None:
    """
    Validate the configuration for an individual dimension.
    """

    required_fields = [
        "name",
        "type",
        "scd_type",
        "business_key",
        "surrogate_key",
        "attributes"
    ]

    for field in required_fields:
        if field not in target_config:
            raise ValueError(
                f"Missing '{field}' in dimension configuration"
            )

    if target_config["type"].upper() != "DIMENSION":
        raise ValueError(
            f"{target_config['name']} is not a DIMENSION target"
        )

    if target_config["scd_type"] not in (1, 2):
        raise ValueError(
            f"Unsupported SCD type: {target_config['scd_type']}"
        )

    if not target_config["business_key"]:
        raise ValueError("Dimension business_key cannot be empty")

    if not target_config["attributes"]:
        raise ValueError("Dimension attributes cannot be empty")

    attribute_names = set(target_config["attributes"].keys())

    tracked_columns = set(
        target_config.get("scd2_tracked_columns", [])
    )

    type1_columns = set(
        target_config.get("type1_columns", [])
    )

    if target_config["scd_type"] == 2:

        if not tracked_columns.issubset(attribute_names):
            raise ValueError(
                "SCD2 tracked columns must exist in attributes"
            )

        if not type1_columns.issubset(attribute_names):
            raise ValueError(
                "Type 1 columns must exist in attributes"
            )

        if tracked_columns.intersection(type1_columns):
            raise ValueError(
                "SCD2 tracked columns and Type 1 columns "
                "must not overlap"
            )


def calculate_scd_hash(
    df: DataFrame,
    tracked_columns: list
) -> DataFrame:
    """
    Generate a SHA-256 hash using configured SCD2
    tracked attributes.

    JSON serialization avoids collisions caused by
    simple string concatenation and handles NULL values.
    """

    if not tracked_columns:
        return df.withColumn(
            "_scd_hash",
            F.lit(None).cast("string")
        )

    missing_columns = set(tracked_columns) - set(df.columns)

    if missing_columns:
        raise ValueError(
            f"Missing tracked columns: {sorted(missing_columns)}"
        )

    tracked_values = F.to_json(
        F.struct(
            *[
                F.col(column).alias(column)
                for column in tracked_columns
            ]
        )
    )

    return df.withColumn(
        "_scd_hash",
        F.sha2(tracked_values, 256)
    )


def prepare_dimension_source(
    source_df: DataFrame,
    source_config: dict,
    target_config: dict
) -> DataFrame:
    """
    Prepare source records for dimension processing.

    Steps:
      1. Validate target configuration.
      2. Apply configured attribute transformations.
      3. Preserve business keys and Bronze metadata.
      4. Validate business keys.
      5. Derive effective date from ingestion timestamp.
      6. Deduplicate by business key using latest source record.
      7. Calculate SCD hash.
    """

    validate_dimension_config(target_config)

    source_metadata = source_config.get("metadata", {})
    processing_config = source_config.get("processing", {})

    business_keys = target_config["business_key"]
    attributes = target_config["attributes"]
    scd_type = target_config["scd_type"]

    ingestion_column = source_metadata.get(
        "ingestion_timestamp_column"
    )

    source_file_column = source_metadata.get(
        "source_file_column"
    )

    # ------------------------------------------
    # 1. Validate source business key columns
    # ------------------------------------------

    missing_keys = set(business_keys) - set(source_df.columns)

    if missing_keys:
        raise ValueError(
            f"Missing business key columns in source: "
            f"{sorted(missing_keys)}"
        )

    if ingestion_column and ingestion_column not in source_df.columns:
        raise ValueError(
            f"Ingestion timestamp column '{ingestion_column}' "
            f"does not exist in source"
        )

    # ------------------------------------------
    # 2. Apply configured attribute mappings
    # ------------------------------------------

    prepared_df = apply_attribute_mapping(
        source_df,
        attributes
    )

    # ------------------------------------------
    # 3. Validate business key values
    # ------------------------------------------

    invalid_key_condition = None

    for key in business_keys:

        condition = (
            F.col(key).isNull()
            | (F.trim(F.col(key).cast("string")) == "")
        )

        invalid_key_condition = (
            condition
            if invalid_key_condition is None
            else invalid_key_condition | condition
        )

    if prepared_df.filter(invalid_key_condition).limit(1).count() > 0:
        raise ValueError(
            f"Null or blank business key found for "
            f"dimension {target_config['name']}"
        )

    # ------------------------------------------
    # 4. Create effective date
    # ------------------------------------------

    if ingestion_column:

        prepared_df = prepared_df.withColumn(
            "_effective_from_date",
            F.to_date(F.col(ingestion_column))
        )

    else:

        prepared_df = prepared_df.withColumn(
            "_effective_from_date",
            F.current_date()
        )

    # ------------------------------------------
    # 5. Deduplicate dimension business keys
    # ------------------------------------------

    order_columns = []

    if ingestion_column:
        order_columns.append(
            F.col(ingestion_column).desc_nulls_last()
        )

    if source_file_column and source_file_column in prepared_df.columns:
        order_columns.append(
            F.col(source_file_column).desc_nulls_last()
        )

    if order_columns:

        window_spec = (
            Window
            .partitionBy(*business_keys)
            .orderBy(*order_columns)
        )

        prepared_df = (
            prepared_df
            .withColumn(
                "_dimension_row_number",
                F.row_number().over(window_spec)
            )
            .filter(F.col("_dimension_row_number") == 1)
            .drop("_dimension_row_number")
        )

    else:

        prepared_df = prepared_df.dropDuplicates(business_keys)

    # ------------------------------------------
    # 6. Calculate SCD hash
    # ------------------------------------------

    if scd_type == 2:

        prepared_df = calculate_scd_hash(
            prepared_df,
            target_config.get("scd2_tracked_columns", [])
        )

    else:

        prepared_df = prepared_df.withColumn(
            "_scd_hash",
            F.lit(None).cast("string")
        )

    logger.info(
        "Prepared dimension source: %s",
        target_config["name"]
    )

    return prepared_df




def create_dimension_table(
    spark,
    target_table: str,
    target_config: dict
) -> None:
    """
    Create a Silver dimension Delta table with an identity SK
    if it does not already exist.
    """

    if spark.catalog.tableExists(target_table):
        logger.info("Dimension table already exists: %s", target_table)
        return

    surrogate_key = target_config["surrogate_key"]
    business_keys = target_config["business_key"]
    attributes = target_config["attributes"]

    attribute_types = {
        name: config["data_type"]
        for name, config in attributes.items()
    }

    columns = [
        f"`{surrogate_key}` BIGINT GENERATED BY DEFAULT AS IDENTITY "
        "(START WITH 1 INCREMENT BY 1)"
    ]

    for key in business_keys:
        columns.append(f"`{key}` STRING")

    for name, data_type in attribute_types.items():
        columns.append(f"`{name}` {data_type}")

    columns.extend([
        "_scd_hash STRING",
        "active_from_date DATE",
        "active_to_date DATE",
        "is_current BOOLEAN",
        "created_at TIMESTAMP",
        "updated_at TIMESTAMP",
        "source_name STRING"
    ])

    column_sql = ",\n".join(columns)

    spark.sql(f"""
        CREATE TABLE {target_table} (
            {column_sql}
        )
        USING DELTA
    """)

    logger.info("Created dimension table: %s", target_table)


def ensure_unknown_member(
    spark,
    target_table: str,
    target_config: dict,
    source_name: str
) -> None:
    """
    Insert an unknown member when configured and missing.

    The configured unknown SK is explicitly inserted using
    GENERATED BY DEFAULT AS IDENTITY.
    """

    unknown_config = target_config.get("unknown_member", {})

    if not unknown_config.get("enabled", False):
        return

    surrogate_key = target_config["surrogate_key"]
    business_keys = target_config["business_key"]
    attributes = target_config["attributes"]

    unknown_sk = unknown_config.get("surrogate_key", -1)

    if unknown_sk >= 0:
        raise ValueError(
            "Unknown member surrogate key must be negative"
        )

    unknown_business_key = "UNKNOWN"

    # Check whether the unknown member already exists.
    existing = spark.table(target_table).filter(
        F.col(surrogate_key) == unknown_sk
    ).limit(1).count()

    if existing:
        logger.info(
            "Unknown member already exists: %s",
            target_table
        )
        return

    # Construct unknown member values.
    values = {
        surrogate_key: unknown_sk,
        "_scd_hash": None,
        "active_from_date": None,
        "active_to_date": None,
        "is_current": True,
        "created_at": None,
        "updated_at": None,
        "source_name": source_name
    }

    for key in business_keys:
        values[key] = unknown_business_key

    for attribute in attributes:
        values[attribute] = None

    unknown_df = spark.createDataFrame(
        [values],
        schema=spark.table(target_table).schema
    )

    (
        unknown_df.write
        .format("delta")
        .mode("append")
        .saveAsTable(target_table)
    )

    logger.info(
        "Inserted unknown member into %s with SK %s",
        target_table,
        unknown_sk
    )




def process_scd1(
    source_df: DataFrame,
    target_table: str,
    target_config: dict,
    source_name: str
) -> None:
    """
    Process an SCD Type 1 dimension.

    New business keys are inserted.
    Existing records are updated in place.
    Surrogate keys remain unchanged.
    """

    spark = source_df.sparkSession

    surrogate_key = target_config["surrogate_key"]
    business_keys = target_config["business_key"]
    attributes = list(target_config["attributes"].keys())

    # --------------------------------------------------
    # 1. Prepare source columns for target
    # --------------------------------------------------

    target_columns = (
        business_keys
        + attributes
        + [
            "_scd_hash",
            "_effective_from_date",
            "created_at",
            "updated_at",
            "source_name"
        ]
    )

    source = source_df.select(
        *[
            F.col(column)
            for column in business_keys + attributes
        ],
        F.lit(None).cast("string").alias("_scd_hash"),
        F.col("_effective_from_date"),
        F.current_timestamp().alias("created_at"),
        F.current_timestamp().alias("updated_at"),
        F.lit(source_name).alias("source_name")
    )

    # --------------------------------------------------
    # 2. Build merge condition
    # --------------------------------------------------

    merge_condition = " AND ".join(
        [
            f"target.`{key}` = source.`{key}`"
            for key in business_keys
        ]
    )

    # --------------------------------------------------
    # 3. Build update mapping
    # --------------------------------------------------

    update_mapping = {
        column: f"source.`{column}`"
        for column in attributes
    }

    update_mapping.update({
        "updated_at": "source.updated_at",
        "source_name": "source.source_name"
    })

    # --------------------------------------------------
    # 4. Build insert mapping
    # --------------------------------------------------

    insert_mapping = {
        column: f"source.`{column}`"
        for column in business_keys + attributes
    }

    insert_mapping.update({
        "_scd_hash": "source._scd_hash",
        "active_from_date": "source._effective_from_date",
        "active_to_date": "DATE '9999-12-31'",
        "is_current": "true",
        "created_at": "source.created_at",
        "updated_at": "source.updated_at",
        "source_name": "source.source_name"
    })

    # --------------------------------------------------
    # 5. Execute Delta MERGE
    # --------------------------------------------------

    from delta.tables import DeltaTable

    target = DeltaTable.forName(spark, target_table)

    (
        target.alias("target")
        .merge(
            source.alias("source"),
            merge_condition
        )
        .whenMatchedUpdate(
            set=update_mapping
        )
        .whenNotMatchedInsert(
            values=insert_mapping
        )
        .execute()
    )

    logger.info(
        "SCD1 processing completed: %s",
        target_table
    )




def process_scd2(
    source_df: DataFrame,
    target_table: str,
    target_config: dict,
    source_name: str
) -> None:
    """
    Process an SCD Type 2 dimension using two Delta MERGE operations.

    1. Identify new, changed and unchanged business keys.
    2. Expire previous versions for changed records.
    3. Insert new and changed versions.
    4. Apply Type 1 attribute updates without creating versions.
    """

    from delta.tables import DeltaTable

    spark = source_df.sparkSession

    surrogate_key = target_config["surrogate_key"]
    business_keys = target_config["business_key"]
    attributes = list(target_config["attributes"].keys())

    tracked_columns = target_config.get(
        "scd2_tracked_columns", []
    )

    type1_columns = target_config.get(
        "type1_columns", []
    )

    # --------------------------------------------------
    # 1. Validate input
    # --------------------------------------------------

    required_columns = (
        business_keys
        + attributes
        + ["_scd_hash", "_effective_from_date"]
    )

    missing_columns = (
        set(required_columns) - set(source_df.columns)
    )

    if missing_columns:
        raise ValueError(
            f"Missing columns for SCD2 processing: "
            f"{sorted(missing_columns)}"
        )

    if not tracked_columns:
        raise ValueError(
            f"SCD2 tracked columns are required for "
            f"{target_config['name']}"
        )

    if source_df.filter(
        F.col("_effective_from_date").isNull()
    ).limit(1).count() > 0:
        raise ValueError(
            "Effective date cannot be NULL during SCD2 processing"
        )

    # --------------------------------------------------
    # 2. Read current dimension records
    # --------------------------------------------------

    current_df = (
        spark.table(target_table)
        .filter(F.col("is_current") == True)
    )

    source_alias = source_df.alias("source")
    current_alias = current_df.alias("current")

    join_condition = None

    for key in business_keys:

        condition = (
            F.col(f"source.`{key}`")
            == F.col(f"current.`{key}`")
        )

        join_condition = (
            condition
            if join_condition is None
            else join_condition & condition
        )

    # --------------------------------------------------
    # 3. Classify incoming records
    # --------------------------------------------------

    joined_df = source_alias.join(
        current_alias,
        join_condition,
        "left"
    )

    classified_df = joined_df.select(
        "source.*",
        F.when(
            F.col(f"current.`{surrogate_key}`").isNull(),
            F.lit(True)
        ).when(
            ~F.col("source._scd_hash").eqNullSafe(
                F.col("current._scd_hash")
            ),
            F.lit(True)
        ).otherwise(
            F.lit(False)
        ).alias("_scd_insert_required")
    )

    # --------------------------------------------------
    # 4. Identify changed existing records
    # --------------------------------------------------

    changed_condition = None

    for key in business_keys:

        condition = (
            F.col(f"source.`{key}`")
            == F.col(f"current.`{key}`")
        )

        changed_condition = (
            condition
            if changed_condition is None
            else changed_condition & condition
        )

    changed_df = (
        source_alias
        .join(current_alias, changed_condition, "inner")
        .filter(
            ~F.col("source._scd_hash").eqNullSafe(
                F.col("current._scd_hash")
            )
        )
        .select("source.*")
    )

    # --------------------------------------------------
    # 5. Validate effective-date chronology
    # --------------------------------------------------

    invalid_dates = (
        changed_df.alias("source")
        .join(
            current_df.alias("current"),
            join_condition,
            "inner"
        )
        .filter(
            F.col("source._effective_from_date")
            <= F.col("current.active_from_date")
        )
    )

    if invalid_dates.limit(1).count() > 0:
        raise ValueError(
            "SCD2 effective date must be later than the "
            "current version's active_from_date. "
            "Check the source ingestion dates."
        )

    # --------------------------------------------------
    # 6. Expire previous versions
    # --------------------------------------------------

    if changed_df.limit(1).count() > 0:

        expire_condition = " AND ".join(
            [
                f"target.`{key}` = source.`{key}`"
                for key in business_keys
            ]
        )

        target = DeltaTable.forName(
            spark,
            target_table
        )

        (
            target.alias("target")
            .merge(
                changed_df.alias("source"),
                f"({expire_condition}) AND target.is_current = true"
            )
            .whenMatchedUpdate(
                set={
                    "active_to_date":
                        "date_sub(source._effective_from_date, 1)",
                    "is_current": "false",
                    "updated_at": "current_timestamp()"
                }
            )
            .execute()
        )

        logger.info(
            "Expired previous versions for %s",
            target_config["name"]
        )

    # --------------------------------------------------
    # 7. Prepare new and unchanged records
    # --------------------------------------------------

    staged_df = classified_df.withColumn(
        "_scd_processing_timestamp",
        F.current_timestamp()
    )

    target = DeltaTable.forName(
        spark,
        target_table
    )

    # Only unchanged records should match the current target.
    # New or changed records deliberately do not match.
    merge_condition = " AND ".join(
        [
            f"target.`{key}` = source.`{key}`"
            for key in business_keys
        ]
    )

    merge_condition += (
        " AND target.is_current = true"
        " AND source._scd_insert_required = false"
    )

    # --------------------------------------------------
    # 8. Prepare Type 1 update mapping
    # --------------------------------------------------

    update_mapping = {
        column: f"source.`{column}`"
        for column in type1_columns
    }

    update_mapping.update({
        "updated_at": "source._scd_processing_timestamp",
        "source_name": f"'{source_name}'"
    })

    # --------------------------------------------------
    # 9. Prepare insert mapping
    # --------------------------------------------------

    insert_mapping = {
        column: f"source.`{column}`"
        for column in business_keys + attributes
    }

    insert_mapping.update({
        "_scd_hash": "source._scd_hash",
        "active_from_date": "source._effective_from_date",
        "active_to_date": "DATE '9999-12-31'",
        "is_current": "true",
        "created_at": "source._scd_processing_timestamp",
        "updated_at": "source._scd_processing_timestamp",
        "source_name": f"'{source_name}'"
    })

    # --------------------------------------------------
    # 10. Execute second MERGE
    # --------------------------------------------------

    merge_builder = (
        target.alias("target")
        .merge(
            staged_df.alias("source"),
            merge_condition
        )
    )

    # Apply Type 1 updates only to unchanged current versions.
    if type1_columns:

        merge_builder = merge_builder.whenMatchedUpdate(
            set=update_mapping
        )

    # New and changed records receive new identity SKs.
    merge_builder = merge_builder.whenNotMatchedInsert(
        values=insert_mapping
    )

    merge_builder.execute()

    logger.info(
        "SCD2 processing completed: %s",
        target_table
    )



def process_dimension(
    source_df: DataFrame,
    source_config: dict,
    target_config: dict,
    target_table: str = None
) -> None:
    """
    Main entry point for processing a Silver dimension.

    Automatically selects SCD1 or SCD2 based on JSON config.

    source_df should contain records that have already passed
    source-level data quality validation.
    """

    spark = source_df.sparkSession

    # ------------------------------------------
    # 1. Validate dimension configuration
    # ------------------------------------------

    validate_dimension_config(target_config)

    dimension_name = target_config["name"]
    source_name = source_config["source"]["name"]

    # ------------------------------------------
    # 2. Resolve target table
    # ------------------------------------------

    if target_table is None:
        target_table = resolve_silver_target_table(
            source_config=source_config,
            target_config=target_config,
        )

    logger.info(
        "Starting dimension processing: %s",
        target_table
    )

    # ------------------------------------------
    # 3. Create target table if required
    # ------------------------------------------

    create_dimension_table(
        spark,
        target_table,
        target_config
    )

    # ------------------------------------------
    # 4. Initialize unknown member
    # ------------------------------------------

    ensure_unknown_member(
        spark,
        target_table,
        target_config,
        source_name
    )

    # ------------------------------------------
    # 5. Prepare incoming dimension records
    # ------------------------------------------

    prepared_df = prepare_dimension_source(
        source_df,
        source_config,
        target_config
    )

    # ------------------------------------------
    # 6. Execute appropriate SCD processor
    # ------------------------------------------

    scd_type = target_config["scd_type"]

    if scd_type == 1:

        process_scd1(
            prepared_df,
            target_table,
            target_config,
            source_name
        )

    elif scd_type == 2:

        process_scd2(
            prepared_df,
            target_table,
            target_config,
            source_name
        )

    else:
        raise ValueError(
            f"Unsupported SCD type: {scd_type}"
        )

    logger.info(
        "Dimension processing completed: %s (SCD Type %s)",
        target_table,
        scd_type
    )
