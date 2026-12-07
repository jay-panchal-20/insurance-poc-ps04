import builtins
import os
import sys
import types
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from insurance_lakehouse.common.exceptions import ConfigurationError
from insurance_lakehouse.common.secrets import resolve_secret


class TestSecrets(unittest.TestCase):
    def test_resolve_secret_prefers_env_var(self):
        with patch.dict(
            os.environ,
            {"TEST_SECRET_ENV": "Endpoint=sb://test/;SharedAccessKey=abc"},
            clear=True,
        ):
            value = resolve_secret(
                secret_scope="scope",
                secret_key="key",
                env_var="TEST_SECRET_ENV",
            )
        self.assertEqual(value, "Endpoint=sb://test/;SharedAccessKey=abc")

    def test_resolve_secret_uses_dbutils_when_env_missing(self):
        fake_dbutils = SimpleNamespace(
            secrets=SimpleNamespace(
                get=lambda scope, key: f"secret-for-{scope}-{key}"
            )
        )
        with patch.dict(os.environ, {}, clear=True):
            with patch.object(builtins, "dbutils", fake_dbutils, create=True):
                value = resolve_secret(
                    secret_scope="insurance-uat-secrets",
                    secret_key="eventhub-cdc-connection-string",
                    env_var="UNSET_ENV_VAR",
                )
        self.assertEqual(
            value,
            "secret-for-insurance-uat-secrets-eventhub-cdc-connection-string",
        )

    def test_resolve_secret_uses_databricks_sdk_runtime_on_serverless(self):
        fake_sdk_dbutils = SimpleNamespace(
            secrets=SimpleNamespace(
                get=lambda scope, key: f"sdk-secret-{scope}-{key}"
            )
        )
        databricks_mod = types.ModuleType("databricks")
        sdk_mod = types.ModuleType("databricks.sdk")
        runtime_mod = types.ModuleType("databricks.sdk.runtime")
        runtime_mod.dbutils = fake_sdk_dbutils

        with patch.dict(os.environ, {}, clear=True):
            with patch.dict(
                sys.modules,
                {
                    "databricks": databricks_mod,
                    "databricks.sdk": sdk_mod,
                    "databricks.sdk.runtime": runtime_mod,
                },
            ):
                value = resolve_secret(
                    secret_scope="insurance-dev",
                    secret_key="eventhub-telematics-connection-string",
                    env_var="UNSET_ENV_VAR",
                )
        self.assertEqual(
            value,
            "sdk-secret-insurance-dev-eventhub-telematics-connection-string",
        )

    def test_resolve_secret_raises_when_unavailable(self):
        with patch.dict(os.environ, {}, clear=True):
            if hasattr(builtins, "dbutils"):
                delattr(builtins, "dbutils")
            with self.assertRaises(ConfigurationError):
                resolve_secret(
                    secret_scope="insurance-prod-secrets",
                    secret_key="eventhub-cdc-connection-string",
                    env_var="UNSET_ENV_VAR",
                )

    def test_resolve_secret_raises_when_scope_or_key_missing(self):
        with patch.dict(os.environ, {}, clear=True):
            with self.assertRaises(ConfigurationError):
                resolve_secret(secret_scope="", secret_key="key")


if __name__ == "__main__":
    unittest.main()
