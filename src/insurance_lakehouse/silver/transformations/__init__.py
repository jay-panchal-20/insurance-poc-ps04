
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def apply_transform(
    df: DataFrame,
    source_column: str,
    transform: str
):
    """
    Return a Spark Column after applying
    the requested transformation.
    """

    column = F.col(source_column)

    transformations = {
        "TRIM": lambda: F.trim(column),

        "CAST_DATE": lambda: F.expr(
            f"try_cast(`{source_column}` AS DATE)"
        ),

        "CAST_STRING": lambda: column.cast("string"),

        "CAST_INT": lambda: F.expr(
            f"try_cast(`{source_column}` AS INT)"
        ),

        "CAST_DECIMAL_18_2": lambda: F.expr(
            f"try_cast(`{source_column}` AS DECIMAL(18,2))"
        ),

        "NULL_IF_NA": lambda: F.when(
            F.upper(F.trim(column)) == "NA",
            F.lit(None)
        ).otherwise(F.trim(column))
    }

    if transform not in transformations:
        raise ValueError(
            f"Unsupported transformation: {transform}"
        )

    return transformations[transform]()


def apply_attribute_mapping(
    df: DataFrame,
    attributes: dict
) -> DataFrame:
    """
    Apply configured attribute transformations
    and create the target attribute columns.
    """

    for target_column, config in attributes.items():

        source_column = config["source_column"]
        transform = config["transform"]

        if source_column not in df.columns:
            raise ValueError(
                f"Source column '{source_column}' "
                f"does not exist in DataFrame"
            )

        transformed_column = apply_transform(
            df,
            source_column,
            transform
        )

        df = df.withColumn(
            target_column,
            transformed_column.cast(config["data_type"])
        )

    return df
