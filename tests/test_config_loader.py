import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from insurance_lakehouse.common.config_loader import (
    SUPPORTED_ENVIRONMENTS,
    load_config,
    validate_config,
)
from insurance_lakehouse.common.exceptions import ConfigurationError


class TestConfigLoader(unittest.TestCase):
    def test_supported_environments(self):
        self.assertEqual(SUPPORTED_ENVIRONMENTS, ("dev", "uat", "prod"))

    def test_load_dev_config_preserves_existing_defaults(self):
        with patch.dict(os.environ, {}, clear=True):
            cfg = load_config("dev")

        self.assertEqual(cfg["environment"], "dev")
        self.assertEqual(cfg["catalog"], "insurance_catalog")
        self.assertEqual(cfg["storage"]["account_name"], "ps04storageaccount")
        self.assertEqual(cfg["eventhub"]["namespace"], "eventhub-namespace-ps4")
        self.assertEqual(cfg["eventhub"]["cdc"]["eventhub_name"], "oltp-cdc")
        self.assertEqual(cfg["eventhub"]["telematics"]["eventhub_name"], "telematics")

        sources = cfg["sources"]
        self.assertEqual(
            sources["vehicle"]["target_table"],
            "insurance_catalog.bronze.bronze_vehicle",
        )
        self.assertEqual(
            sources["policy"]["target_table"],
            "insurance_catalog.bronze.bronze_policy_admin",
        )
        self.assertEqual(
            sources["cdc"]["raw_table"],
            "insurance_catalog.raw.raw_cdc",
        )
        self.assertEqual(
            sources["vehicle"]["source_path"],
            "abfss://raw@ps04storageaccount.dfs.core.windows.net/vehicle/",
        )
        self.assertEqual(
            sources["policy"]["source_path"],
            "abfss://raw@ps04storageaccount.dfs.core.windows.net/policy/",
        )
        self.assertEqual(
            sources["cdc"]["raw_checkpoint_path"],
            "abfss://raw@ps04storageaccount.dfs.core.windows.net/checkpoint/dev/raw_cdc/",
        )
        self.assertEqual(
            sources["vehicle"]["schema_path"],
            "abfss://raw@ps04storageaccount.dfs.core.windows.net/checkpoint/dev/schemas/vehicle/",
        )
        self.assertEqual(cfg["eventhub"]["secret_scope"], "insurance-dev")
        self.assertEqual(sources["cdc"]["consumer_group"], "insurance-dev-cg")
        self.assertEqual(sources["telematics"]["consumer_group"], "insurance-dev-cg")
        self.assertEqual(
            sources["telematics"]["bronze_table"],
            "insurance_catalog.bronze.bronze_telematics",
        )

    def test_no_plaintext_secrets_in_environment_configs(self):
        env_dir = (
            Path(__file__).resolve().parents[1]
            / "src"
            / "insurance_lakehouse"
            / "config"
            / "environments"
        )
        for env in ("dev", "uat", "prod"):
            content = (env_dir / f"{env}.json").read_text(encoding="utf-8")
            self.assertNotIn("SharedAccessKey=", content)
            self.assertNotIn("connection_string", content)

    def test_shared_landing_zone_and_eventhub_isolated_checkpoints(self):
        configs = {}
        with patch.dict(os.environ, {}, clear=True):
            for env in ("dev", "uat", "prod"):
                configs[env] = load_config(env)

        self.assertEqual(
            {cfg["sources"]["vehicle"]["source_path"] for cfg in configs.values()},
            {"abfss://raw@ps04storageaccount.dfs.core.windows.net/vehicle/"},
        )
        self.assertEqual(
            {cfg["sources"]["policy"]["source_path"] for cfg in configs.values()},
            {"abfss://raw@ps04storageaccount.dfs.core.windows.net/policy/"},
        )

        for cfg in configs.values():
            self.assertEqual(cfg["storage"]["account_name"], "ps04storageaccount")
            self.assertEqual(cfg["eventhub"]["namespace"], "eventhub-namespace-ps4")
            self.assertEqual(cfg["eventhub"]["secret_scope"], "insurance-dev")
            self.assertEqual(cfg["eventhub"]["cdc"]["eventhub_name"], "oltp-cdc")
            self.assertEqual(cfg["eventhub"]["telematics"]["eventhub_name"], "telematics")
            self.assertEqual(
                cfg["eventhub"]["cdc"]["secret_key"],
                "eventhub-cdc-connection-string",
            )
            self.assertEqual(
                cfg["eventhub"]["telematics"]["secret_key"],
                "eventhub-telematics-connection-string",
            )
            self.assertEqual(
                cfg["sources"]["cdc"]["consumer_group"],
                cfg["sources"]["telematics"]["consumer_group"],
            )

        self.assertEqual(
            {
                env: cfg["sources"]["cdc"]["consumer_group"]
                for env, cfg in configs.items()
            },
            {
                "dev": "insurance-dev-cg",
                "uat": "insurance-uat-cg",
                "prod": "insurance-prod-cg",
            },
        )
        self.assertEqual(
            {
                env: cfg["catalog"]
                for env, cfg in configs.items()
            },
            {
                "dev": "insurance_catalog",
                "uat": "insurance_catalog_uat",
                "prod": "insurance_catalog_prod",
            },
        )

        account = "ps04storageaccount"
        for env, cfg in configs.items():
            root = f"abfss://raw@{account}.dfs.core.windows.net/checkpoint/{env}/"
            sources = cfg["sources"]
            self.assertEqual(sources["vehicle"]["checkpoint_path"], f"{root}vehicle/")
            self.assertEqual(sources["policy"]["checkpoint_path"], f"{root}policy/")
            self.assertEqual(sources["vehicle"]["schema_path"], f"{root}schemas/vehicle/")
            self.assertEqual(sources["policy"]["schema_path"], f"{root}schemas/policy/")
            self.assertEqual(sources["cdc"]["raw_checkpoint_path"], f"{root}raw_cdc/")
            self.assertEqual(sources["cdc"]["bronze_checkpoint_root"], f"{root}bronze_cdc/")
            self.assertEqual(sources["telematics"]["raw_checkpoint_path"], f"{root}raw_telematics/")
            self.assertEqual(
                sources["telematics"]["bronze_checkpoint_path"],
                f"{root}bronze_telematics/",
            )

    def test_unsupported_environment_raises(self):
        with self.assertRaises(ConfigurationError):
            load_config("staging")

    def test_missing_required_keys_raises(self):
        with self.assertRaises(ConfigurationError):
            validate_config({"environment": "dev"})

    def test_custom_config_path_environment_mismatch_raises(self):
        with tempfile.NamedTemporaryFile(
            mode="w", suffix=".json", delete=False, encoding="utf-8"
        ) as handle:
            json.dump({"environment": "dev", "catalog": "c", "storage": {}, "sources": {}}, handle)
            tmp_path = handle.name

        try:
            with patch.dict(os.environ, {"INSURANCE_CONFIG_PATH": tmp_path}, clear=True):
                with self.assertRaises(ConfigurationError):
                    load_config("prod")
        finally:
            os.unlink(tmp_path)


if __name__ == "__main__":
    unittest.main()
