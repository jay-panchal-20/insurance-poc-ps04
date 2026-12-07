import os
import unittest
from unittest.mock import patch

from insurance_lakehouse.common.config_loader import load_config
from insurance_lakehouse.silver.config_loader import (
    ConfigurationError as SilverConfigurationError,
    load_configuration,
    resolve_silver_placeholders,
    resolve_silver_target_table,
)


SILVER_SOURCES = (
    "vehicle",
    "policy_admin",
    "claim_cdc",
    "premium_payment_cdc",
    "telematics",
)


class TestSilverConfig(unittest.TestCase):
    def test_all_silver_sources_resolve_cleanly_for_all_environments(self):
        env_cases = [
            ("dev", {}, "insurance_catalog", "checkpoint/dev/"),
            ("uat", {}, "insurance_catalog_uat", "checkpoint/uat/"),
            ("prod", {}, "insurance_catalog_prod", "checkpoint/prod/"),
        ]

        for env_name, env_vars, expected_catalog, expected_storage in env_cases:
            with self.subTest(env=env_name), patch.dict(os.environ, env_vars, clear=True):
                env_config = load_config(env_name)
                for source_name in SILVER_SOURCES:
                    cfg = load_configuration(source_name, env_config=env_config)
                    self.assertTrue(
                        cfg["source"]["table"].startswith(f"{expected_catalog}.bronze."),
                        f"{source_name} source table did not use {expected_catalog}",
                    )
                    self.assertTrue(
                        cfg["quarantine"]["table"].startswith(f"{expected_catalog}.quarantine.")
                    )
                    self.assertTrue(
                        cfg["audit"]["metrics_table"].startswith(f"{expected_catalog}.dq_audit.")
                    )
                    self.assertNotIn("${", str(cfg))

                    for target in cfg["targets"]:
                        resolved_target = resolve_silver_target_table(
                            source_config=cfg,
                            target_config=target,
                            env_config=env_config,
                        )
                        self.assertEqual(
                            resolved_target,
                            f"{expected_catalog}.silver.{target['name']}",
                        )

                telematics_cfg = load_configuration("telematics", env_config=env_config)
                self.assertIn(
                    expected_storage,
                    telematics_cfg["streaming"]["checkpoint_path"],
                )

    def test_missing_placeholder_value_raises_silver_config_error(self):
        with self.assertRaises(SilverConfigurationError):
            resolve_silver_placeholders(
                {"table": "${catalog}.${silver_schema}.dim_policy"},
                {"catalog": "", "schemas": {"silver": "silver"}},
            )


if __name__ == "__main__":
    unittest.main()
