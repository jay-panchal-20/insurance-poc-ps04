import re
import sys
import types
import unittest
from pathlib import Path
from unittest.mock import patch


def _ensure_pyspark_stubs():
    if "pyspark" not in sys.modules:
        pyspark_mod = types.ModuleType("pyspark")
        sys.modules["pyspark"] = pyspark_mod
    else:
        pyspark_mod = sys.modules["pyspark"]

    if "pyspark.sql" not in sys.modules:
        sql_mod = types.ModuleType("pyspark.sql")
        sys.modules["pyspark.sql"] = sql_mod
    else:
        sql_mod = sys.modules["pyspark.sql"]

    if not hasattr(sql_mod, "SparkSession"):
        sql_mod.SparkSession = object
    if not hasattr(sql_mod, "DataFrame"):
        sql_mod.DataFrame = object
    if not hasattr(sql_mod, "Window"):
        sql_mod.Window = types.SimpleNamespace(partitionBy=lambda *a, **kw: None)
    if not hasattr(sql_mod, "functions"):
        sql_mod.functions = types.SimpleNamespace()
    if "pyspark.sql.types" not in sys.modules:
        types_mod = types.ModuleType("pyspark.sql.types")
        sys.modules["pyspark.sql.types"] = types_mod
    else:
        types_mod = sys.modules["pyspark.sql.types"]

    for attr in (
        "BooleanType",
        "DateType",
        "DecimalType",
        "DoubleType",
        "IntegerType",
        "LongType",
        "StringType",
        "StructField",
        "StructType",
        "TimestampType",
    ):
        if not hasattr(types_mod, attr):
            setattr(types_mod, attr, lambda *a, **kw: None)
    sql_mod.types = types_mod

    pyspark_mod.sql = sql_mod


class _FakeTable:
    def __init__(self, row_count: int) -> None:
        self._row_count = row_count

    def count(self) -> int:
        return self._row_count


class _FakeSpark:
    def __init__(self, tables: dict[str, int]) -> None:
        self._tables = tables
        self.catalog = types.SimpleNamespace(
            tableExists=lambda name: name in self._tables
        )

    def table(self, name: str) -> _FakeTable:
        return _FakeTable(self._tables[name])


class TestLayerBasedJobs(unittest.TestCase):
    def setUp(self) -> None:
        self.repo_root = Path(__file__).resolve().parents[1]

    def test_databricks_yml_includes_only_four_layer_jobs(self) -> None:
        databricks_yml = (self.repo_root / "databricks.yml").read_text(encoding="utf-8")
        includes = re.findall(r"^\s*-\s+(resources/[^\s#]+)", databricks_yml, flags=re.MULTILINE)
        self.assertEqual(
            includes,
            [
                "resources/insurance_raw_job.yml",
                "resources/insurance_bronze_job.yml",
                "resources/insurance_silver_job.yml",
                "resources/insurance_gold_job.yml",
            ],
        )

    def test_layer_job_files_have_no_schedules_and_expected_tasks(self) -> None:
        expected_tasks = {
            "resources/insurance_raw_job.yml": ["raw_cdc", "raw_telematics"],
            "resources/insurance_bronze_job.yml": [
                "bronze_policy_admin",
                "bronze_vehicle",
                "bronze_claim_cdc",
                "bronze_premium_payment_cdc",
                "bronze_telematics",
            ],
            "resources/insurance_silver_job.yml": [
                "silver_vehicle",
                "silver_policy_admin",
                "silver_claim_cdc",
                "silver_premium_payment_cdc",
                "silver_telematics",
                "silver_validation",
            ],
            "resources/insurance_gold_job.yml": ["gold_kpi_processing"],
        }

        for rel_path, tasks in expected_tasks.items():
            content = (self.repo_root / rel_path).read_text(encoding="utf-8")
            self.assertNotIn("schedule:", content, f"Unexpected schedule in {rel_path}")
            self.assertNotIn("continuous:", content, f"Unexpected continuous trigger in {rel_path}")
            found_tasks = re.findall(r"^        -\s+task_key:\s+([A-Za-z0-9_]+)", content, flags=re.MULTILINE)
            self.assertEqual(found_tasks, tasks, f"Task list mismatch in {rel_path}")

    def test_cdc_bronze_processing_supports_single_table_execution(self) -> None:
        _ensure_pyspark_stubs()
        from insurance_lakehouse.ingestion.cdc_processor import run_cdc_processing

        config = {
            "sources": {
                "cdc": {
                    "preserve_all_operations": True,
                    "tables": {
                        "dbo_claim": "insurance_catalog.bronze.bronze_claim_cdc",
                        "dbo_premiumpayment": "insurance_catalog.bronze.bronze_premium_payment_cdc",
                    },
                }
            }
        }

        with (
            patch("insurance_lakehouse.ingestion.cdc_processor.process_cdc_table") as mock_process,
            patch("insurance_lakehouse.ingestion.cdc_processor.get_claim_schema", return_value="claim_schema"),
            patch("insurance_lakehouse.ingestion.cdc_processor.get_payment_schema", return_value="payment_schema"),
        ):
            run_cdc_processing(spark=object(), config=config, source_tables=("dbo_claim",))
            mock_process.assert_called_once()
            self.assertEqual(mock_process.call_args.kwargs["source_table"], "dbo_claim")
            self.assertEqual(
                mock_process.call_args.kwargs["target_table"],
                "insurance_catalog.bronze.bronze_claim_cdc",
            )

        with self.assertRaises(ValueError):
            run_cdc_processing(spark=object(), config=config, source_tables=("dbo_unknown",))

    def test_silver_validation_reports_counts_and_enforces_required_dims(self) -> None:
        _ensure_pyspark_stubs()
        from insurance_lakehouse.silver.validation import run_silver_validation

        config = {
            "catalog": "insurance_catalog",
            "schemas": {
                "silver": "silver",
                "quarantine": "quarantine",
                "dq_audit": "dq_audit",
            },
        }
        healthy_spark = _FakeSpark(
            {
                "insurance_catalog.silver.dim_vehicle": 10,
                "insurance_catalog.silver.dim_policy": 8,
                "insurance_catalog.silver.dim_date": 1827,
                "insurance_catalog.silver.fact_policy": 8,
                "insurance_catalog.silver.fact_telematics": 50,
            }
        )
        result = run_silver_validation(spark=healthy_spark, config=config)
        self.assertEqual(result["status"], "SUCCESS")
        self.assertEqual(result["dimensions"]["dim_vehicle"], 10)
        self.assertEqual(result["facts"]["fact_telematics"], 50)

        broken_spark = _FakeSpark(
            {
                "insurance_catalog.silver.fact_claim": 3,
                "insurance_catalog.silver.dim_date": 1827,
            }
        )
        with self.assertRaises(ValueError):
            run_silver_validation(spark=broken_spark, config=config)


if __name__ == "__main__":
    unittest.main()
