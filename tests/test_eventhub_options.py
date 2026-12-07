import sys
import types
import unittest


def _ensure_pyspark_stub():
    if "pyspark" in sys.modules:
        return

    pyspark_mod = types.ModuleType("pyspark")
    sql_mod = types.ModuleType("pyspark.sql")
    sql_mod.SparkSession = object
    sql_mod.functions = types.SimpleNamespace()
    pyspark_mod.sql = sql_mod
    sys.modules["pyspark"] = pyspark_mod
    sys.modules["pyspark.sql"] = sql_mod


class TestEventHubOptions(unittest.TestCase):
    def test_kafka_options_include_consumer_group_prefix_without_invalid_group_id(self):
        _ensure_pyspark_stub()
        from insurance_lakehouse.ingestion.raw_eventhub_ingestion import (
            get_eventhub_connection_options,
        )

        options = get_eventhub_connection_options(
            namespace="eventhub-namespace-ps4",
            eventhub_name="oltp-cdc",
            connection_string="Endpoint=sb://example/;SharedAccessKeyName=k;SharedAccessKey=s",
            starting_offsets="earliest",
            consumer_group="cg-insurance-cdc-uat",
        )

        self.assertEqual(
            options["kafka.bootstrap.servers"],
            "eventhub-namespace-ps4.servicebus.windows.net:9093",
        )
        self.assertEqual(options["subscribe"], "oltp-cdc")
        self.assertEqual(options["groupIdPrefix"], "cg-insurance-cdc-uat")
        self.assertNotIn("kafka.group.id", options)


if __name__ == "__main__":
    unittest.main()
