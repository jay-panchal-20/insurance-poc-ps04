# CI/CD & Multi-Environment Deployment Guide

This repository uses **GitHub Actions** and **Databricks Asset Bundles (DAB)** to lint, test, validate, and deploy the `insurance_lakehouse` project across `DEV`, `UAT`, and `PROD`.

---

## 1. Branch-to-Environment Promotion Flow

| Trigger | Target | GitHub Environment | Approval Policy |
|---|---|---|---|
| Pull Request to `develop`, `uat`, `main`, `master` | None (CI only) | N/A | Automated lint, unit tests, wheel build |
| Merge / push to `develop` | `dev` | `dev` | Automatic deployment |
| Merge / push to `uat` | `uat` | `uat` | Automatic deployment |
| Merge / push to `main` or `master` | `prod` | `prod` | **Manual approval required** (via GitHub Environment Required Reviewers) |
| Manual `workflow_dispatch` | Selected target (`dev`/`uat`/`prod`) | Matching environment | Enforces environment protection rules |

---

## 2. GitHub Environments & Secrets Setup

In your GitHub repository, go to **Settings → Environments** and create three environments:
1. `dev`
2. `uat`
3. `prod` — enable **Required reviewers** (and optionally restrict deployment branches to `main`/`master`) so `PROD` deployments always pause for manual approval.

Inside **each** GitHub Environment (`dev`, `uat`, `prod`), configure these **Environment Secrets** for Databricks Service Principal OAuth M2M authentication:

| Secret Name | Value |
|---|---|
| `DATABRICKS_HOST` | Workspace URL (e.g., `https://adb-7405610750325122.2.azuredatabricks.net`) |
| `DATABRICKS_CLIENT_ID` | Azure / Databricks Service Principal Application (Client) ID |
| `DATABRICKS_CLIENT_SECRET` | Service Principal OAuth secret (Databricks SP secret or Entra ID client secret) |

> **Security Notes:**
> - Secrets are scoped per GitHub Environment and injected only as environment variables to the `databricks bundle validate` and `databricks bundle deploy` steps.
> - Credentials are never printed in workflow commands or stored in `databricks.yml` or environment JSON files.

---

## 3. Databricks Service Principal & Unity Catalog Permissions

Grant the Service Principal used by GitHub Actions:
- Workspace access & entitlement to deploy bundles / create jobs.
- Unity Catalog privileges on `insurance_catalog` (`DEV`), `insurance_catalog_uat` (`UAT`), and `insurance_catalog_prod` (`PROD`): `USE CATALOG`, `USE SCHEMA`, `CREATE TABLE`, `CREATE SCHEMA`, `MODIFY`, `SELECT`.
- `READ` permission on the Databricks secret scope (`insurance-dev`, or environment-specific scope if separated later) for Event Hub connection strings.
- Storage / External Location access on `abfss://raw@ps04storageaccount.dfs.core.windows.net/`.

---

## 4. Environment Configuration & Shared Event Hub Design

Environment configuration files live in `src/insurance_lakehouse/config/environments/`:
- [dev.json](file:///d:/Kenexai/insurance-ps-04/src/insurance_lakehouse/config/environments/dev.json)
- [uat.json](file:///d:/Kenexai/insurance-ps-04/src/insurance_lakehouse/config/environments/uat.json)
- [prod.json](file:///d:/Kenexai/insurance-ps-04/src/insurance_lakehouse/config/environments/prod.json)

### Shared Event Hub & Landing Zone Isolation
- **Shared landing files:** `abfss://raw@ps04storageaccount.dfs.core.windows.net/vehicle/` and `/policy/`
- **Shared Event Hub namespace & topics:** `eventhub-namespace-ps4` (`oltp-cdc`, `telematics`)
- **Isolated checkpoints & schema locations per environment:**
  - `dev`: `abfss://raw@ps04storageaccount.dfs.core.windows.net/checkpoint/dev/...`
  - `uat`: `abfss://raw@ps04storageaccount.dfs.core.windows.net/checkpoint/uat/...`
  - `prod`: `abfss://raw@ps04storageaccount.dfs.core.windows.net/checkpoint/prod/...`
- **Dedicated consumer group per environment:**
  - `insurance-dev-cg`
  - `insurance-uat-cg`
  - `insurance-prod-cg`
  > Note: Make sure `insurance-dev-cg`, `insurance-uat-cg`, and `insurance-prod-cg` exist on both `oltp-cdc` and `telematics` Event Hubs (requires Standard tier or higher; Basic tier only supports `$Default`).

### Event Hub Secrets
Runtime secrets are resolved by [secrets.py](file:///d:/Kenexai/insurance-ps-04/src/insurance_lakehouse/common/secrets.py) in order:
1. Environment variable override (`INSURANCE_EVENTHUB_CDC_CONNECTION_STRING` / `INSURANCE_EVENTHUB_TELEMATICS_CONNECTION_STRING`) for local/CI runs.
2. `databricks.sdk.runtime.dbutils.secrets.get(scope, key)` on Databricks Serverless compute.
3. `pyspark.dbutils.DBUtils(spark)` / notebook `dbutils` fallback on classic clusters.

---

## 5. Databricks Serverless & Streaming Notes

1. **`SparkSession` on Databricks Serverless:**
   - `from pyspark.sql import SparkSession` and `SparkSession.builder.getOrCreate()` in `main.py` are supported on Databricks Serverless (Spark Connect).
   - Type-only imports in helper modules (such as `gold_orchestrator.py` and `gold_processor.py`) use `TYPE_CHECKING` so unit tests run locally without requiring `pyspark`.
   - `dbutils` on Serverless requires `databricks.sdk.runtime.dbutils` (handled in `common/secrets.py`).

2. **Handling `DELTA_SOURCE_IGNORE_DELETE` in `telematics_bronze_to_silver`:**
   - `src/insurance_lakehouse/config/silver/sources/telematics.json` configures `"ignore_deletes": true` (and optional `"skip_change_commits": false`), applied via `.option("ignoreDeletes", "true")` in `silver/streaming/telematics_processor.py`.
   - This allows the streaming query to advance past Delta `DELETE` commits on `bronze_telematics`. If `bronze_telematics` also receives `UPDATE`/`MERGE` commits that need to be skipped, set `"skip_change_commits": true` in `telematics.json`. If you intentionally truncated/reloaded `bronze_telematics` and want to reprocess all current rows from scratch, delete/rotate the environment's `silver_telematics` checkpoint directory and re-run.

---

## 6. Local Verification Commands

```bash
# Install dev dependencies
pip install -e ".[dev]"

# Lint & test
ruff check src tests
pytest -v

# Build wheel & validate DAB bundle locally (using your configured CLI profile)
python -m pip wheel . --no-deps --wheel-dir dist
databricks bundle validate -t dev -p adb-7405610750325122
```
