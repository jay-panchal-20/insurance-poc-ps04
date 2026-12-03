
import json
from importlib.resources import files

from pyspark.sql.types import StructType

from insurance_lakehouse.common.exceptions import ConfigurationError
from insurance_lakehouse.common.logger import get_logger


logger = get_logger(__name__)


def load_spark_schema(schema_path: str) -> StructType:
    """
    Load a Spark StructType schema from the installed
    insurance_lakehouse package.
    """

    try:
        resource_path = files("insurance_lakehouse")

        for part in schema_path.replace("\\", "/").split("/"):
            if part in ("", ".", ".."):
                raise ConfigurationError(
                    f"Invalid schema resource path: {schema_path}"
                )

            resource_path = resource_path.joinpath(part)

        if not resource_path.is_file():
            raise ConfigurationError(
                f"Schema file not found: {schema_path}"
            )

        schema_json = json.loads(
            resource_path.read_text(encoding="utf-8")
        )

        schema = StructType.fromJson(schema_json)

        logger.info(
            "Schema loaded successfully: %s",
            schema_path
        )

        return schema

    except ConfigurationError:
        raise

    except json.JSONDecodeError as exc:
        raise ConfigurationError(
            f"Invalid JSON schema file: {schema_path}"
        ) from exc

    except Exception as exc:
        raise ConfigurationError(
            f"Unable to load Spark schema: {schema_path}"
        ) from exc
