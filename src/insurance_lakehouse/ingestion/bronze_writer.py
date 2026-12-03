
# from pyspark.sql import DataFrame


# def write_to_bronze(
#     dataframe: DataFrame,
#     target_table: str,
#     checkpoint_path: str,
#     output_mode: str = "append",
#     trigger_available_now: bool = True
# ):
#     """
#     Write a streaming DataFrame into a managed Bronze Delta table.

#     Parameters:
#         dataframe: Input streaming DataFrame.
#         target_table: Unity Catalog target table.
#         checkpoint_path: Unique ADLS checkpoint path.
#         output_mode: Append or other supported streaming output mode.
#         trigger_available_now: Process available data and stop.
#     """

#     if not dataframe.isStreaming:
#         raise ValueError(
#             "Expected a streaming DataFrame for Bronze ingestion."
#         )

#     if output_mode not in ("append", "update", "complete"):
#         raise ValueError(
#             f"Unsupported output mode: {output_mode}"
#         )

#     writer = (
#         dataframe.writeStream
#         .format("delta")
#         .outputMode(output_mode)
#         .option("checkpointLocation", checkpoint_path)
#         .option("mergeSchema", "true")
#     )

#     if trigger_available_now:
#         writer = writer.trigger(availableNow=True)

#     query = writer.toTable(target_table)

#     return query



# ================================



from pyspark.sql import DataFrame

from insurance_lakehouse.common.logger import get_logger


logger = get_logger(__name__)


def write_to_bronze(
    dataframe: DataFrame,
    target_table: str,
    checkpoint_path: str,
    output_mode: str = "append",
    trigger_available_now: bool = True
):
    """
    Write a streaming DataFrame into a managed Bronze Delta table.
    """

    if not dataframe.isStreaming:
        raise ValueError(
            "Expected a streaming DataFrame for Bronze ingestion."
        )

    if not target_table:
        raise ValueError("Target table cannot be empty.")

    if not checkpoint_path:
        raise ValueError("Checkpoint path cannot be empty.")

    if output_mode not in ("append", "update", "complete"):
        raise ValueError(
            f"Unsupported output mode: {output_mode}"
        )

    logger.info(
        "Starting Bronze write: target=%s, checkpoint=%s",
        target_table,
        checkpoint_path
    )

    writer = (
        dataframe.writeStream
        .format("delta")
        .outputMode(output_mode)
        .option("checkpointLocation", checkpoint_path)
        .option("mergeSchema", "true")
    )

    if trigger_available_now:
        writer = writer.trigger(availableNow=True)

    query = writer.toTable(target_table)

    logger.info(
        "Bronze streaming query started: %s",
        target_table
    )

    return query
