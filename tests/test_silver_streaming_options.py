import sys
import types
import unittest


def _ensure_pyspark_streaming_stubs():
    if "pyspark.sql.DataFrame" in sys.modules:
        return

    pyspark_mod = sys.modules.get("pyspark") or types.ModuleType("pyspark")
    sql_mod = sys.modules.get("pyspark.sql") or types.ModuleType("pyspark.sql")
    sql_mod.SparkSession = object
    sql_mod.DataFrame = object
    sql_mod.Window = object
    sql_mod.Column = object
    sql_mod.functions = types.SimpleNamespace()
    pyspark_mod.sql = sql_mod
    sys.modules["pyspark"] = pyspark_mod
    sys.modules["pyspark.sql"] = sql_mod


class _FakeStreamReader:
    def __init__(self):
        self.options_received = {}
        self.table_read = None

    def option(self, key, value):
        self.options_received[key] = value
        return self

    def table(self, table_name):
        self.table_read = table_name
        return self


class TestSilverStreamingOptions(unittest.TestCase):
    def test_build_telematics_stream_sets_ignore_deletes_by_default(self):
        _ensure_pyspark_streaming_stubs()
        from insurance_lakehouse.silver.streaming.telematics_processor import (
            _build_telematics_stream,
        )

        reader = _FakeStreamReader()
        fake_spark = types.SimpleNamespace(readStream=reader)

        result = _build_telematics_stream(
            spark=fake_spark,
            raw_table="insurance_catalog.bronze.bronze_telematics",
            streaming_config={"ignore_deletes": True, "skip_change_commits": False},
        )

        self.assertIs(result, reader)
        self.assertEqual(reader.table_read, "insurance_catalog.bronze.bronze_telematics")
        self.assertEqual(reader.options_received, {"ignoreDeletes": "true"})

    def test_build_telematics_stream_supports_skip_change_commits(self):
        _ensure_pyspark_streaming_stubs()
        from insurance_lakehouse.silver.streaming.telematics_processor import (
            _build_telematics_stream,
        )

        reader = _FakeStreamReader()
        fake_spark = types.SimpleNamespace(readStream=reader)

        _build_telematics_stream(
            spark=fake_spark,
            raw_table="insurance_catalog_uat.bronze.bronze_telematics",
            streaming_config={"ignore_deletes": True, "skip_change_commits": True},
        )

        self.assertEqual(
            reader.options_received,
            {"ignoreDeletes": "true", "skipChangeCommits": "true"},
        )

    def test_gold_orchestrator_imports_cleanly_without_real_pyspark(self):
        _ensure_pyspark_streaming_stubs()
        import insurance_lakehouse.gold.gold_orchestrator as gold_orch

        self.assertTrue(callable(gold_orch.run_gold_processing))

    def test_deduplicate_quarantine_records_callable(self):
        _ensure_pyspark_streaming_stubs()
        from insurance_lakehouse.silver.streaming.telematics_processor import (
            _deduplicate_quarantine_records,
        )

        self.assertTrue(callable(_deduplicate_quarantine_records))

    def test_resolve_checkpoint_txn_app_id_uses_stream_uuid(self):
        _ensure_pyspark_streaming_stubs()
        from insurance_lakehouse.silver.streaming.telematics_processor import (
            _resolve_checkpoint_txn_app_id,
        )

        class _FakeTextDF:
            def limit(self, _n):
                return self

            def collect(self):
                return [('{"id":"4cd99313-f960-4ef0-a7d9-33e0d7726719"}',)]

        fake_spark = types.SimpleNamespace(
            read=types.SimpleNamespace(text=lambda _path: _FakeTextDF())
        )

        app_id = _resolve_checkpoint_txn_app_id(
            spark=fake_spark,
            base_app_id="insurance_silver_telematics",
            checkpoint_path="abfss://raw@acct.dfs.core.windows.net/checkpoint/dev/silver_telematics/",
            target_table="insurance_catalog.silver.fact_telematics",
        )
        self.assertEqual(
            app_id,
            "insurance_silver_telematics:4cd99313-f960-4ef0-a7d9-33e0d7726719",
        )

    def test_resolve_checkpoint_txn_app_id_falls_back_when_metadata_missing(self):
        _ensure_pyspark_streaming_stubs()
        from insurance_lakehouse.silver.streaming.telematics_processor import (
            _resolve_checkpoint_txn_app_id,
        )

        def _raise(_path):
            raise FileNotFoundError("no metadata")

        fake_spark = types.SimpleNamespace(
            read=types.SimpleNamespace(text=_raise)
        )

        app_id = _resolve_checkpoint_txn_app_id(
            spark=fake_spark,
            base_app_id="insurance_silver_telematics",
            checkpoint_path="abfss://raw@acct.dfs.core.windows.net/checkpoint/uat/silver_telematics/",
            target_table="insurance_catalog_uat.silver.fact_telematics",
        )
        self.assertEqual(
            app_id,
            "insurance_silver_telematics:insurance_catalog_uat.silver.fact_telematics",
        )


if __name__ == "__main__":
    unittest.main()
