import os
import unittest
from pathlib import Path
from unittest.mock import patch

from insurance_lakehouse.common.config_loader import load_config
from insurance_lakehouse.common.exceptions import ConfigurationError
from insurance_lakehouse.gold.gold_processor import render_gold_sql


SQL_DIR = (
    Path(__file__).resolve().parents[1]
    / "src"
    / "insurance_lakehouse"
    / "gold"
    / "sql"
)


class TestGoldSQLRendering(unittest.TestCase):
    def test_all_gold_sql_files_render_for_all_environments(self):
        sql_files = sorted(SQL_DIR.glob("*.sql"))
        self.assertEqual(len(sql_files), 10)

        env_cases = [
            ("dev", {}, "insurance_catalog"),
            ("uat", {"INSURANCE_STORAGE_ACCOUNT": "uatstor"}, "insurance_catalog_uat"),
            ("prod", {"INSURANCE_STORAGE_ACCOUNT": "prodstor"}, "insurance_catalog_prod"),
        ]

        for env_name, env_vars, expected_catalog in env_cases:
            with self.subTest(env=env_name), patch.dict(os.environ, env_vars, clear=True):
                env_config = load_config(env_name)
                for sql_path in sql_files:
                    rendered = render_gold_sql(sql_path, config=env_config)
                    self.assertIn(f"{expected_catalog}.gold.", rendered)
                    self.assertIn(f"{expected_catalog}.silver.", rendered)
                    self.assertNotIn("${", rendered)
                    if env_name != "dev":
                        self.assertNotIn("insurance_catalog.", rendered)

    def test_unknown_placeholder_raises_configuration_error(self):
        tmp_sql = SQL_DIR.parent / "_tmp_test_invalid.sql"
        try:
            tmp_sql.write_text("SELECT * FROM ${unknown_var}.tbl;", encoding="utf-8")
            with patch.dict(os.environ, {}, clear=True):
                dev_cfg = load_config("dev")
            with self.assertRaises(ConfigurationError):
                render_gold_sql(tmp_sql, config=dev_cfg)
        finally:
            if tmp_sql.exists():
                tmp_sql.unlink()


if __name__ == "__main__":
    unittest.main()
