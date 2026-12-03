from pyspark.sql import functions as F


def ingest_with_autoloader(spark, source_name: str, source_config: dict) -> None:
    """
    Ingest files from ADLS into a managed Bronze Delta table using Auto Loader.

    Supports JSON and CSV sources.
    """

    # --------------------------------------------------
    # 1. Read source configuration
    # --------------------------------------------------

    source_type = source_config["source_type"]
    file_format = source_config["format"].lower()

    source_path = source_config["source_path"]
    schema_path = source_config["schema_path"]
    checkpoint_path = source_config["checkpoint_path"]
    target_table = source_config["target_table"]

    if source_type != "autoloader":
        raise ValueError(
            f"Source '{source_name}' is not configured for Auto Loader"
        )

    if file_format not in ("json", "csv"):
        raise ValueError(
            f"Unsupported Auto Loader format: {file_format}"
        )

    print("=" * 60)
    print(f"AUTO LOADER STARTED: {source_name.upper()}")
    print("=" * 60)

    # --------------------------------------------------
    # 2. Configure Auto Loader
    # --------------------------------------------------

    reader = (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", file_format)
        .option("cloudFiles.schemaLocation", schema_path)
        .option(
            "cloudFiles.inferColumnTypes",
            str(source_config.get("infer_column_types", True)).lower()
        )
        .option(
            "cloudFiles.schemaEvolutionMode",
            source_config.get("schema_evolution_mode", "addNewColumns")
        )
    )

    # --------------------------------------------------
    # 3. Apply format-specific options
    # --------------------------------------------------

    if file_format == "json":
        reader = reader.option(
            "multiLine",
            str(source_config.get("multiline", False)).lower()
        )

    elif file_format == "csv":
        reader = (
            reader
            .option(
                "header",
                str(source_config.get("header", True)).lower()
            )
            .option(
                "multiLine",
                str(source_config.get("multiline", False)).lower()
            )
        )

    # --------------------------------------------------
    # 4. Read incoming files
    # --------------------------------------------------

    source_df = reader.load(source_path)

    # --------------------------------------------------
    # 5. Add Bronze metadata
    # --------------------------------------------------

    bronze_df = (
        source_df
        .withColumn(
            "bronze_ingestion_timestamp",
            F.current_timestamp()
        )
        .withColumn(
            "bronze_source_file",
            F.col("_metadata.file_name")
        )
    )

    # --------------------------------------------------
    # 6. Write to managed Bronze Delta table
    # --------------------------------------------------

    query = (
        bronze_df.writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", checkpoint_path)
        .option("mergeSchema", "true")
        .trigger(availableNow=True)
        .toTable(target_table)
    )

    query.awaitTermination()

    print(f"[SUCCESS] Source: {source_name}")
    print(f"[SUCCESS] Target: {target_table}")
    print("[SUCCESS] Auto Loader ingestion completed.")
    print("=" * 60)
