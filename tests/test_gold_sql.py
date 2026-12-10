import os
import re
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

EXPECTED_GOLD_VIEWS = {
    "gold_agent_performance_kpis",
    "gold_claim_settlement_kpis",
    "gold_claims_breakdown_kpis",
    "gold_claims_kpis",
    "gold_customer_360",
    "gold_executive_summary_kpis",
    "gold_fraud_analysis_kpis",
    "gold_monthly_trends_kpis",
    "gold_policy_kpis",
    "gold_policy_performance_kpis",
    "gold_premium_payment_kpis",
    "gold_product_performance_kpis",
    "gold_regional_performance_kpis",
    "gold_telematics_risk_kpis",
    "gold_vehicle_360",
}


class TestGoldSQLRendering(unittest.TestCase):
    def test_all_gold_sql_files_render_for_all_environments(self):
        sql_files = sorted(SQL_DIR.glob("*.sql"))
        self.assertEqual(len(sql_files), 15)
        self.assertEqual({path.stem for path in sql_files}, EXPECTED_GOLD_VIEWS)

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
                    self.assertIn(
                        f"CREATE OR REPLACE VIEW {expected_catalog}.gold.{sql_path.stem}",
                        rendered,
                    )
                    self.assertIn(f"{expected_catalog}.silver.", rendered)
                    self.assertNotIn("${", rendered)
                    if env_name != "dev":
                        self.assertNotIn("insurance_catalog.", rendered)

    def test_gold_views_include_enriched_kpis_and_scd2_safe_policy_joins(self):
        with patch.dict(os.environ, {}, clear=True):
            dev_cfg = load_config("dev")

        expected_columns = {
            "gold_customer_360": ("settled_loss_ratio_pct", "customer_risk_segment", "dim_policy"),
            "gold_vehicle_360": ("harsh_events_per_100_events", "settled_loss_ratio_pct", "dim_policy"),
            "gold_policy_kpis": ("active_policy_rate_pct", "expiring_in_next_30_days"),
            "gold_policy_performance_kpis": ("claims_to_premium_ratio_pct", "settled_loss_ratio_pct"),
            "gold_agent_performance_kpis": ("premium_volume_rank", "premium_collection_rate_pct", "dim_policy"),
            "gold_product_performance_kpis": ("net_underwriting_margin", "settled_loss_ratio_pct", "dim_policy"),
            "gold_claims_kpis": ("avg_days_to_report", "late_reported_claims"),
            "gold_claim_settlement_kpis": ("approved_awaiting_payout_claims", "pending_claim_exposure_amount"),
            "gold_premium_payment_kpis": ("on_time_payment_rate_pct", "avg_late_payment_delay_days"),
            "gold_fraud_analysis_kpis": ("fraud_risk_tier", "outside_coverage_period_flag", "dim_policy"),
            "gold_executive_summary_kpis": ("settled_loss_ratio_pct", "premium_collection_rate_pct"),
            "gold_monthly_trends_kpis": ("year_month", "new_written_premium"),
            "gold_regional_performance_kpis": ("claims_per_100_policies", "settled_loss_ratio_pct"),
            "gold_telematics_risk_kpis": ("driving_risk_score", "risk_segment"),
            "gold_claims_breakdown_kpis": ("claim_volume_share_pct", "avg_days_to_report"),
        }

        for view_name, tokens in expected_columns.items():
            rendered = render_gold_sql(SQL_DIR / f"{view_name}.sql", config=dev_cfg)
            for token in tokens:
                self.assertIn(token, rendered, f"Missing '{token}' in {view_name}.sql")
            self.assertIsNone(
                re.search(r"\bON\b[^\n;]*\(\s*SELECT\b", rendered, flags=re.IGNORECASE),
                f"Scalar subquery found in JOIN ON clause in {view_name}.sql",
            )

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
