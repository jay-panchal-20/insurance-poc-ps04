# PS-04 Insurance Lakehouse - Technical Investigation

## 1. Executive summary

This repository implements a configuration-driven Azure Databricks medallion lakehouse for:

- Policy administration batch CSV files.
- Vehicle API JSON files.
- SQL Server claim and premium-payment CDC events received through Azure Event Hubs.
- Telematics events received through Azure Event Hubs.

The implementation is split into Raw, Bronze, Silver, and Gold:

- Raw stores Kafka/Event Hub records or file landing data and contains source metadata.
- Bronze uses managed Delta tables and Auto Loader or Structured Streaming.
- Silver performs incremental batch, CDC, or streaming processing, DQ, quarantine, dimensions, and facts.
- Gold creates environment-specific SQL views for insurance KPIs and 360-degree reporting.

The strongest implemented mechanisms are:

- Auto Loader checkpoints for API and batch Bronze ingestion.
- Separate Delta checkpoints for CDC and telematics Raw/Bronze streaming.
- A successful-source-file manifest for snapshot Silver processing.
- A processed-event ledger for Silver CDC.
- Delta transaction IDs for telematics Silver append idempotency.
- Configuration-driven DQ, referential integrity, quarantine, and audit.

Important limitations verified from code:

- CDC and snapshot Silver jobs read the complete Bronze Delta table before applying incremental filtering.
- CDC quarantine events are not written to the processed event ledger.
- The CDC fact processor count means newer fact rows applied, not distinct valid CDC events.
- Silver telematics code contains an older commented implementation and an active replacement implementation.
- Gold is implemented as physical SQL views, not materialized tables.
- Full repository execution scheduling/dependencies are only partly provided; each resource job has dependencies where included.

## 2. Project overview

The package is `insurance_lakehouse`, version `0.1.0`, with a console entry point `main`.

Important entry points:

- CLI: `main.py`
- Batch/API Bronze: `ingestion/autoloader.py`
- Event Hub Raw: `ingestion/raw_eventhub_ingestion.py`
- CDC Bronze: `ingestion/cdc_processor.py`
- Telematics Bronze: `ingestion/telematics_processor.py`
- Snapshot Silver: `silver/silver_orchestrator.py`
- CDC Silver: `silver/cdc/orchestrator.py`
- Telematics Silver: `silver/streaming/telematics_processor.py`
- Gold: `gold/gold_orchestrator.py`

See [main.py](/d:/Kenexai/insurance-ps-04/src/insurance_lakehouse/main.py), [pyproject.toml](/d:/Kenexai/insurance-ps-04/pyproject.toml), and [databricks.yml](/d:/Kenexai/insurance-ps-04/databricks.yml).

## 3. Repository structure

```text
src/insurance_lakehouse/
  main.py                 CLI entry point and process selector
  common/                 Environment/configuration, logging, secrets, exceptions
  config/
    environments/         DEV/UAT/PROD base settings
    silver/sources/       Vehicle, policy, claim CDC, payment CDC, telematics
    batch_ingestion_config.json
  ingestion/              Raw and Bronze ingestion
  silver/
    dq_engine.py          DQ and referential-integrity orchestration
    rule_evaluator.py     Rule expression implementation
    quarantine_writer.py  Idempotent quarantine merge
    audit_writer.py       Rule metrics and batch history
    processing_manifest.py Snapshot file-batch processing manifest
    silver_orchestrator.py Snapshot Silver orchestrator
    cdc/                  CDC normalization, ledger, dimensions, facts
    streaming/            Telematics Silver micro-batch processor
  gold/
    gold_orchestrator.py  Gold view job coordinator
    gold_processor.py     SQL template rendering and execution
    sql/                  Ten Gold view definitions
resources/                Databricks Asset Bundle jobs
.github/workflows/        Wheel build and environment deployment
tests/                    Configuration, logging, streaming, and Gold tests
docs/                     Project documentation
```

## 4. Technology stack

- Azure Databricks
- Unity Catalog
- Azure Data Lake Storage Gen2
- Managed Delta Lake tables
- Apache Spark Structured Streaming
- Databricks Auto Loader
- Azure Event Hubs through Kafka protocol
- SQL Server CDC events
- Databricks Asset Bundles
- GitHub Actions CI/CD
- Python 3.12 in workflows

No external SQL Server extractor is present in the repository. SQL Server CDC payloads are assumed to arrive in the configured Event Hub.

## 5. Overall architecture

```mermaid
flowchart LR
    P["Policy CSV"] --> AL1["Auto Loader"]
    V["Vehicle JSON API files"] --> AL2["Auto Loader"]
    EH1["CDC Event Hub"] --> RAW1["raw_cdc"]
    EH2["Telematics Event Hub"] --> RAW2["raw_telematics"]

    AL1 --> B1["bronze_policy_admin"]
    AL2 --> B2["bronze_vehicle"]
    RAW1 --> B3["bronze_claim_cdc"]
    RAW1 --> B4["bronze_premium_payment_cdc"]
    RAW2 --> B5["bronze_telematics"]

    B1 --> SM["Snapshot Silver"]
    B2 --> SM
    B3 --> CM["CDC Silver"]
    B4 --> CM
    B5 --> TM["Streaming Silver"]

    SM --> D1["Customer/Agent/Product/Policy/Region dimensions"]
    SM --> F1["fact_policy"]
    CM --> D2["dim_claim"]
    CM --> F2["fact_claim"]
    CM --> F3["fact_premium_payment"]
    TM --> F4["fact_telematics"]

    D1 --> G["Gold views"]
    D2 --> G
    F1 --> G
    F2 --> G
    F3 --> G
    F4 --> G

    SM --> Q["DQ quarantine/audit"]
    CM --> Q
    TM --> Q
```

### Databricks environments

`databricks.yml` defines:

| Target | Catalog | Development mode | Event Hub scope |
|---|---|---|---|
| dev | `insurance_catalog` | development | `insurance-dev` |
| uat | `insurance_catalog_uat` | production | `insurance-dev` |
| prod | `insurance_catalog_prod` | production | `insurance-dev` |

Landing storage is shared; checkpoint roots include the environment name:

- DEV: `abfss://raw@ps04storageaccount.dfs.core.windows.net/checkpoint/dev/`
- UAT: `.../checkpoint/uat/`
- PROD: `.../checkpoint/prod/`

The environment JSON files define catalogs, schemas, storage, Event Hub names, consumer groups, and trigger settings.

## 6. Source systems

### Policy administration

- Format: CSV
- Source type: `BATCH_SNAPSHOT`
- Bronze: `insurance_catalog.bronze.bronze_policy_admin`
- Silver: snapshot dimensions and `fact_policy`
- Incremental mechanism: `processed_source_files` manifest keyed by source file and ingestion timestamp
- Configuration: [policy_admin.json](/d:/Kenexai/insurance-ps-04/src/insurance_lakehouse/config/silver/sources/policy_admin.json)

### Vehicle API

- Format: JSON
- Source type: `BATCH_SNAPSHOT`
- Bronze: `insurance_catalog.bronze.bronze_vehicle`
- Silver: `dim_vehicle`
- Incremental mechanism: same file-batch manifest as policy
- Configuration: [vehicle.json](/d:/Kenexai/insurance-ps-04/src/insurance_lakehouse/config/silver/sources/vehicle.json)

### SQL Server claim CDC

- Format: Event Hub payload containing SQL Server CDC metadata and operation
- Bronze: `insurance_catalog.bronze.bronze_claim_cdc`
- Silver: SCD2 `dim_claim` and `fact_claim`
- Incremental mechanism: normalized `_cdc_event_id` and `processed_cdc_events`
- Configuration: [claim_cdc.json](/d:/Kenexai/insurance-ps-04/src/insurance_lakehouse/config/silver/sources/claim_cdc.json)

### SQL Server premium-payment CDC

- Format: Event Hub CDC payload
- Bronze: `insurance_catalog.bronze.bronze_premium_payment_cdc`
- Silver: `fact_premium_payment`
- Incremental mechanism: `_cdc_event_id` ledger
- Configuration: [premium_payment_cdc.json](/d:/Kenexai/insurance-ps-04/src/insurance_lakehouse/config/silver/sources/premium_payment_cdc.json)

### Telematics

- Format: JSON messages in Azure Event Hubs
- Bronze: `insurance_catalog.bronze.bronze_telematics`
- Silver: append-only `fact_telematics`
- Bronze/Silver mechanisms: Structured Streaming checkpoints and Event Hub partition/offset metadata
- Configuration: [telematics.json](/d:/Kenexai/insurance-ps-04/src/insurance_lakehouse/config/silver/sources/telematics.json)

## 7. Raw layer

### File sources

Vehicle and policy files originate from the ADLS locations:

- `abfss://raw@ps04storageaccount.dfs.core.windows.net/vehicle/`
- `abfss://raw@ps04storageaccount.dfs.core.windows.net/policy/`

Auto Loader reads them with a file-format-specific reader and writes directly to Bronze. It does not create a separate file Raw table.

Implementation: [autoloader.py](/d:/Kenexai/insurance-ps-04/src/insurance_lakehouse/ingestion/autoloader.py)

The Bronze streaming row adds:

- `bronze_ingestion_timestamp`
- `bronze_source_file` from `_metadata.file_name`

### Event Hub sources

`ingest_raw_eventhub()` reads Kafka-formatted Event Hubs events and appends them to:

- `insurance_catalog.raw.raw_cdc`
- `insurance_catalog.raw.raw_telematics`

Raw columns:

- `value`
- `eventhub_key`
- `eventhub_enqueued_time`
- `eventhub_partition`
- `eventhub_offset`
- `raw_ingestion_timestamp`

Implementation: [raw_eventhub_ingestion.py](/d:/Kenexai/insurance-ps-04/src/insurance_lakehouse/ingestion/raw_eventhub_ingestion.py)

Both Raw jobs use `availableNow=True`, an environment-specific checkpoint, and `failOnDataLoss=false`.

## 8. Bronze layer

### Policy and vehicle

Auto Loader:

- JSON: multiLine supported
- CSV: header and multiLine support
- Schema inference: enabled
- Schema evolution: `addNewColumns`
- Trigger: `availableNow=True`
- Output: Delta append
- Merge schema: enabled

The Bronze tables are:

- `bronze_vehicle`
- `bronze_policy_admin`

### SQL Server CDC

The Raw CDC stream is filtered by `source_table` and flattened into the source-specific Bronze tables:

- `bronze_claim_cdc`
- `bronze_premium_payment_cdc`

The Bronze processor preserves all operation codes:

| Code | Operation |
|---:|---|
| 1 | DELETE |
| 2 | INSERT |
| 3 | UPDATE_BEFORE |
| 4 | UPDATE_AFTER |

Each source has a separate Bronze streaming checkpoint under `checkpoint_root/bronze_cdc/<source>/`.

Implementation: [cdc_processor.py](/d:/Kenexai/insurance-ps-04/src/insurance_lakehouse/ingestion/cdc_processor.py)

### Telematics

The Raw Telematics JSON is decoded using [telematics_schema.json](/d:/Kenexai/insurance-ps-04/src/insurance_lakehouse/schemas/telematics_schema.json) and written to:

`insurance_catalog.bronze.bronze_telematics`

Bronze columns include:

- `event_id`
- `vehicle_vin`
- `ts`
- `speed_kmh`
- `harsh_braking`
- `harsh_acceleration`
- Event Hub metadata
- Raw/Bronze ingestion timestamps

Implementation: [telematics_processor.py](/d:/Kenexai/insurance-ps-04/src/insurance_lakehouse/ingestion/telematics_processor.py)

## 9. Silver snapshot processing

Vehicle and policy use `_process_snapshot_source()`:

1. Read the Bronze table.
2. Build source batches by `bronze_source_file` and `bronze_ingestion_timestamp`.
3. Compare successful manifest rows.
4. Return Bronze rows belonging only to pending batches.
5. Mark pending batches `IN_PROGRESS`.
6. Run DQ.
7. Process dimensions.
8. Process facts.
9. Write DQ audit.
10. Mark batches `SUCCESS`, or `FAILED` on exception.

Implementation: [silver_orchestrator.py](/d:/Kenexai/insurance-ps-04/src/insurance_lakehouse/silver/silver_orchestrator.py)

The manifest table is `insurance_catalog.dq_audit.processed_source_files`.

Manifest fields include:

- `source_name`
- `source_file`
- `bronze_ingestion_timestamp`
- `batch_id`
- `record_count`
- `processing_status`
- `started_at`
- `processed_at`
- `error_message`

Implementation: [processing_manifest.py](/d:/Kenexai/insurance-ps-04/src/insurance_lakehouse/silver/processing_manifest.py)

This prevents reprocessing completed file batches, but the Silver job still reads the complete Bronze table to calculate pending batches.

## 10. Silver CDC processing

The CDC orchestrator performs:

1. Load and validate source configuration.
2. Read the complete Bronze table.
3. Normalize CDC events.
4. Order events using LSN and sequence value.
5. Generate `_cdc_event_id`.
6. Deduplicate event IDs.
7. Remove IDs found in `processed_cdc_events`.
8. Run DQ.
9. Quarantine critical failures.
6. Process dimensions and facts.
11. Write DQ audit.
12. Merge valid event IDs into the ledger.

Implementation: [orchestrator.py](/d:/Kenexai/insurance-ps-04/src/insurance_lakehouse/silver/cdc/orchestrator.py)

The ledger table is configured as `${catalog}.${silver_schema}.processed_cdc_events`.

### Event identity

The event ID is a SHA-256 hash of:

- Source name
- Claim/payment ID
- Start LSN
- Sequence value
- Operation code

Implementation: [event_processor.py](/d:/Kenexai/insurance-ps-04/src/insurance_lakehouse/silver/cdc/event_processor.py)

Before DQ, `filter_unprocessed_events()` removes duplicate event IDs and ledger matches:

- [event_ledger.py](/d:/Kenexai/insurance-ps-04/src/insurance_lakehouse/silver/cdc/event_ledger.py)

Valid event IDs are recorded only after target processing succeeds. Quarantined events are omitted from the ledger.

### CDC fact behavior

CDC fact processors:

- Exclude `UPDATE_BEFORE`.
- Keep only the latest state-changing event per business key.
- Order by LSN descending, sequence descending, and operation descending.
- MERGE into one current fact row by business key.
- Never physically delete facts.
- Use `is_deleted=true` for DELETE operations.

The fact count is the number of newer fact rows MERGE’d, not the number of ledger-valid CDC events.

## 11. Silver Telematics streaming

The active implementation in [telematics_processor.py](/d:/Kenexai/insurance-ps-04/src/insurance_lakehouse/silver/streaming/telematics_processor.py) reads the Bronze Delta table as a stream:

- `ignoreDeletes=true`
- `skipChangeCommits=false`
- `foreachBatch`
- `availableNow=true` or 30-second processing trigger
- Silver checkpoint separate from Bronze/Event Hub checkpoints

For each micro-batch:

1. Evaluate DQ.
2. Deduplicate quarantine rows using partition and offset.
3. Write quarantine.
4. Deduplicate valid rows by `event_id`.
5. Resolve vehicle and date dimensions.
6. Append fact rows.
7. Append DQ audit.
8. Use Delta transaction application and micro-batch version IDs.

The transaction application ID is scoped to the stream UUID found in checkpoint metadata, falling back to base-app-ID plus target table.

The Delta write uses:

- `txnAppId`
- `txnVersion=batch_id`
- append mode

This is separate from the Structured Streaming checkpoint. The checkpoint records source progress; Delta transaction metadata prevents repeat application of the same micro-batch version.

## 12. Data Quality framework

The DQ framework supports:

- `NOT_NULL`
- `NOT_BLANK`
- `REGEX`
- `POSITIVE`
- `NON_NEGATIVE`
- `DATE_AFTER`
- `IN_SET`
- `MIN_VALUE`
- `MAX_VALUE`

Implementation: [rule_evaluator.py](/d:/Kenexai/insurance-ps-04/src/insurance_lakehouse/silver/rule_evaluator.py)

Critical failures populate `_dq_failed_rules` and set `_dq_is_valid=false`.

Warning failures populate `_dq_warnings`, increment `_dq_warning_count`, and do not invalidate the record.

Referential-integrity checks are critical-only and quarantine the row on missing/null/blank parent references.

Implementation: [dq_engine.py](/d:/Kenexai/insurance-ps-04/src/insurance_lakehouse/silver/dq_engine.py)

### Configured key rules

| Source | Rule examples |
|---|---|
| Vehicle | VIN required/not blank; make/model required; year minimum 1886; fuel allowed values |
| Policy | IDs required; EMI/FULL payment plan; positive coverage/premium; end date after start date |
| Claim CDC | claim ID, operation, LSN, sequence, timestamp; policy foreign key |
| Payment CDC | payment ID, operation, LSN, sequence, timestamp; policy foreign key |
| Telematics | event ID, VIN, timestamp, non-negative speed; current vehicle foreign key |

Warning rules do not remove records. Critical and referential-integrity failures do.

There is no general duplicate rule in the DQ engine. Duplicates are handled separately:

- Snapshot: pending file-batch manifest
- CDC: event ledger
- Telematics: `dropDuplicates(["event_id"])`
- Quarantine: stable partition/offset or business-key/fallback hashes

## 13. Quarantine framework

Quarantine output is written by [quarantine_writer.py](/d:/Kenexai/insurance-ps-04/src/insurance_lakehouse/silver/quarantine_writer.py).

Identity selection:

- Snapshot/CDC: source business key or configured record key
- Telematics: partition plus offset
- If no business key exists, use SHA-256 of the complete source record

The quarantine table uses MERGE, preventing identical `_quarantine_record_id` values from being inserted twice.

Repeated matching rows update:

- `_quarantine_last_seen_at`
- Batch/source metadata
- DQ/source record fields

The quarantine table differs from dropping invalid rows because:

- Source values remain available.
- DQ failures remain visible.
- Source/batch lineage is retained.
- A retry can update or insert the stable identity.

Quarantine records are not automatically repaired or reprocessed. A corrected source event may require another Bronze/Silver run and separate business-key or identity matching logic.

## 14. Audit framework

DQ audit writes:

- Rule metrics: `insurance_catalog.dq_audit.rule_metrics`
- Batch history: `insurance_catalog.dq_audit.batch_history`

The batch-history merge key is:

- `source_name`
- `batch_id`

The rule-metrics merge key is:

- `source_name`
- `batch_id`
- `rule_id`

Implementation: [audit_writer.py](/d:/Kenexai/insurance-ps-04/src/insurance_lakehouse/silver/audit_writer.py)

Batch statuses include:

- `SUCCESS`
- `SUCCESS_WITH_QUARANTINE`
- `DQ_QUARANTINED`
- `NO_NEW_EVENTS`
- `NO_NEW_DATA`
- Manifest `IN_PROGRESS`, `SUCCESS`, `FAILED`

## 15. Incremental processing and checkpoints

### Snapshot manifest

The manifest uses source file plus ingestion timestamp as the batch key.

Statuses:

- `IN_PROGRESS`: downstream processing has started.
- `SUCCESS`: downstream processing and audit completed.
- `FAILED`: processing failed.

A successful rerun skips successful batches. Failed or in-progress behavior is not always isolated because manifest and downstream writes are separate commits.

### CDC ledger

The ledger filters processed event IDs and performs a Delta MERGE to prevent repeated IDs.

The ledger is not a Bronze checkpoint. This run pattern still reads the complete Bronze CDC table.

Quarantined events remain absent from the ledger and can be re-presented on every run.

### Telematics

There are four related concepts:

| Concept | Purpose |
|---|---|
| Event Hub partition/offset | Exact source-message location |
| Source checkpoint | Structured Streaming offset progress |
| Micro-batch ID | Incremental batch transaction version |
| Delta transaction ID | Prevent repeat micro-batch write commits |

The source offset and checkpoint live at the Raw, Bronze, and Silver streaming layers. The Delta `txnAppId` and `txnVersion` protect fact writes.

## 16. Silver dimensions and facts

### Snapshot dimensions

Configured in `policy_admin.json` and `vehicle.json`:

| Table | Natural key | SCD |
|---|---|---|
| `dim_customer` | `customer_id` | Type 2 |
| `dim_agent` | `agent_id` | Type 2 |
| `dim_product` | `product_id` | Type 2 |
| `dim_policy` | `policy_id` | Type 2 |
| `dim_region` | `region_id` | Type 1 |
| `dim_vehicle` | `vin` | Type 2 |
| `dim_date` | `full_date` | Generated date dimension |

SCD2 dimensions expire the current row and create a new row when configured tracked attributes change.

SCD1 `dim_region` updates the existing record.

### Snapshot facts

| Table | Grain | Load |
|---|---|---|
| `fact_policy` | One row per policy | MERGE |

### Claim CDC

| Table | Grain | Load |
|---|---|---|
| `dim_claim` | One current or historical claim version | SCD2 |
| `fact_claim` | One row per claim | MERGE |

### Premium payment CDC

| Table | Grain | Load |
|---|---|---|
| `fact_premium_payment` | One row per payment | MERGE |

### Telematics

| Table | Grain | Load |
|---|---|---|
| `fact_telematics` | One row per event | APPEND |

Date lookups use `dim_date.full_date` and `dim_date.date_sk`.

## 17. CDC example

Suppose a claim record arrives:

```text
operation = 4
claim_id = C100
start_lsn = 0000002C
seqval = 00000008
policy_id = P100
claim_status = Settled
settlement_amount = 5000
```

The implementation:

1. Normalizes operation to `_cdc_operation=4`.
2. Maps it to `UPDATE_AFTER`.
3. Builds `_cdc_event_id` from source plus identity columns.
4. Excludes it if the ledger already contains that ID.
5. Checks required CDC fields.
6. Checks `P100` in current `dim_policy`.
7. Creates a new SCD2 `dim_claim` version if tracked attributes changed.
8. Resolves claim/policy/date surrogate keys.
9. MERGEs `fact_claim` on `claim_id`.
10. MERGEs the valid event ID into `processed_cdc_events`.

Before-image code `operation=3` is excluded from fact and dimension state changes.

DELETE code `operation=1` sets the configured delete indicator and updates the current soft-deleted state rather than deleting fact rows.

## 18. Telematics end-to-end example

An Event Hub message becomes:

```text
partition
offset
eventhub_enqueued_time
raw_ingestion_timestamp
```

The Bronze transform adds:

```text
event_id
vehicle_vin
ts
speed_kmh
harsh_braking
harsh_acceleration
bronze_ingestion_timestamp
```

Silver:

1. DQ checks event and VIN fields.
2. Quarantines missing/invalid records.
3. Deduplicates valid records by `event_id`.
4. Resolves current `dim_vehicle` by VIN.
5. Resolves `dim_date` by event date.
6. Appends to `fact_telematics`.
7. Uses checkpoint/micro-batch/transaction protections for recovery.

Business-level deduplication uses `event_id`. Source-message replay protection uses partition and offset.

## 19. Gold layer

Gold uses `CREATE OR REPLACE VIEW` statements. It does not physically create Gold tables.

The SQL templates are rendered using `${catalog}` and `${gold_schema}/${silver_schema}` placeholders.

| Gold view | Key source tables | Purpose |
|---|---|---|
| `gold_policy_kpis` | `fact_policy` | Policy counts, financial totals, payment plan and coverage distribution |
| `gold_claims_kpis` | `fact_claim` | Claim statuses, amounts, approval and settlement rates |
| `gold_claim_settlement_kpis` | `fact_claim` | Approval-to-settlement and settlement ratios |
| `gold_premium_payment_kpis` | `fact_premium_payment`, `dim_date` | Collection, outstanding, overdue and partial-payment KPIs |
| `gold_customer_360` | Policy, customer, claim, payment, date | Customer-level policy/claim/payment profile |
| `gold_vehicle_360` | Vehicle, policy, claim, payment, telematics | Vehicle insurance, claim, payment and driving profile |
| `gold_agent_performance_kpis` | Policy, claim, agent | Agent portfolio and settlement performance |
| `gold_product_performance_kpis` | Policy, claim, product | Product sales and claim performance |
| `gold_policy_performance_kpis` | Policy and policy dimensions | Policy portfolio details and segment performance |
| `gold_fraud_analysis_kpis` | Claim, policy, vehicle, telematics, date | Rule-based fraud indicators and risk count |

Implementation: [gold_orchestrator.py](/d:/Kenexai/insurance-ps-04/src/insurance_lakehouse/gold/gold_orchestrator.py) and [gold_processor.py](/d:/Kenexai/insurance-ps-04/src/insurance_lakehouse/gold/gold_processor.py)

Gold SQL files are sorted alphabetically and executed sequentially. A failure stops the remaining loop and raises.

## 20. Complete end-to-end lineage

### Policy lineage

```text
Policy CSV
-> /vehicle or /policy ADLS landing
-> Auto Loader
-> bronze_policy_admin
-> processed_source_files manifest
-> Silver DQ/quarantine/audit
-> dim_customer, dim_agent, dim_product, dim_policy, dim_region
-> fact_policy
-> Gold policy, agent, product, customer, vehicle views
```

### Vehicle lineage

```text
Vehicle API JSON
-> vehicle ADLS landing
-> Auto Loader
-> bronze_vehicle
-> processed_source_files manifest
-> Silver DQ/quarantine/audit
-> dim_vehicle
-> Vehicle FK lookup by VIN
-> Gold vehicle/customer/fraud views
```

### Claim CDC lineage

```text
SQL Server CDC
-> Event Hub oltp-cdc
-> raw_cdc
-> bronze_claim_cdc
-> normalize/order/filter ledger
-> DQ/quarantine/audit
-> dim_claim SCD2
-> fact_claim MERGE
-> processed_cdc_events
-> Gold claim/fraud/customer/vehicle views
```

### Premium-payment CDC lineage

```text
SQL Server CDC
-> Event Hub oltp-cdc
-> raw_cdc
-> bronze_premium_payment_cdc
-> normalize/order/filter ledger
-> DQ/quarantine/audit
-> dim_policy lookup
-> fact_premium_payment MERGE
-> processed_cdc_events
-> Gold payment/customer/vehicle views
```

### Telematics lineage

```text
Telematics Event Hub
-> raw_telematics
-> bronze_telematics
-> Silver Structured Streaming checkpoint
-> foreachBatch DQ/quarantine/deduplication
-> dim_vehicle and dim_date lookups
-> fact_telematics append
-> Gold vehicle/fraud views
```

## 21. Execution and orchestration

CLI process choices:

- `api`
- `batch`
- `raw`
- `streaming`
- `silver_snapshot`
- `silver_cdc`
- `silver_streaming`
- `silver_api`
- `silver_batch`
- `raw_cdc`
- `raw_telematics`
- `cdc`
- `telematics`
- `gold`

Examples supported by the repository:

```bash
insurance-lakehouse --environment dev --process api
insurance-lakehouse --environment dev --process batch
insurance-lakehouse --environment dev --process raw_cdc
insurance-lakehouse --environment dev --process cdc
insurance-lakehouse --environment dev --process silver_cdc
insurance-lakehouse --environment dev --process raw_telematics
insurance-lakehouse --environment dev --process telematics
insurance-lakehouse --environment dev --process silver_streaming
insurance-lakehouse --environment dev --process gold
```

Bundle jobs provide dependencies for:

- API: Bronze → Silver API
- Batch: Bronze → Silver Batch
- CDC: Raw CDC → Bronze CDC → Silver CDC
- Telematics: Raw Telematics → Bronze Telematics → Silver Telematics

There is no repository-provided end-to-end master job showing all sources and Gold in one dependency graph.

## 22. Failure recovery and idempotency

### Snapshot

- Auto Loader avoids re-ingesting successfully processed raw files through its checkpoint.
- The Silver manifest avoids reprocessing successful Bronze file batches.
- Failed manifest batches can be retried because they are not marked `SUCCESS`.
- Downstream partial writes remain possible if dimensions/facts succeed before DQ audit or manifest success updates fail.

### CDC

- Valid events are ledgered after all dimension/fact targets succeed.
- If a downstream processor fails, the ledger is not updated.
- The ledger MERGE is repeat-safe.
- Quarantined events are not ledgered, so corrected/reprocessed behavior must be handled explicitly.

### Telematics

- Raw/Bronze/Silver each use separate streaming checkpoints.
- Delta append is protected by `txnAppId` and `txnVersion`.
- Valid-event deduplication is only within a micro-batch.
- There is no cross-batch event ledger in the active Silver implementation.
- A replayed Bronze row may therefore be appended more than once if it appears in a later micro-batch and the Delta transaction ID differs.

## 23. Technical gaps and recommendations

| Severity | Finding | Evidence | Impact | Recommendation |
|---|---|---|---|---|
| Critical | CDC quarantine events are not recorded in the processed ledger | `record_processed_events()` receives only `valid_events` | Quarantined events remain pending and may be revisited repeatedly | Add a quarantine status ledger or advance LSN only with separate quarantine handling |
| Critical | Snapshot finalization is not one transaction | Dimension/fact writes, audit, and manifest success are separate operations | Partial application with retry/manifest inconsistency | Add explicit batch state machine and reconcile downstream facts |
| High | CDC Silver reads the complete Bronze table | `spark.table(source_table)` plus `.count()` and ledger anti-join | I/O and cost grow with Bronze history | Add partition/filter or LSN checkpoints after ledger success |
| High | Snapshot Silver reads the complete Bronze table | Bronze table loaded before manifest batch anti-join | Detecting pending files becomes more expensive over time | Predicate by ingestion timestamp or partition Bronze by source file/batch |
| High | Telematics valid-event deduplication is micro-batch-only | `dropDuplicates(["event_id"])` is per foreachBatch | Duplicate event ID across retries or micro-batches can append | Maintain a cross-batch event ledger or uniqueness constraint |
| High | Telematics writes lack a fact uniqueness constraint | Append strategy and no MERGE/dedup ledger | Duplicate fact rows are possible | MERGE on event ID or maintain exact processed IDs |
| High | LSN ordering is lexical | CDC event ordering is based on normalized strings | LSN/seqval ordering can be incorrect if fixed-width assumptions differ | Validate and normalize LSN as hexadecimal or use numeric/binary-safe representation |
| Medium | CDC ledger and quarantine share no source watermark | Ledger only stores exact event IDs | Late/old data must be full Bronze scanned | Add checkpoint plus ledger validation |
| Medium | Fact processors do not implement a complete SCD2 fact-effective timestamp rule | Fact MERGE compares business key and current processing metadata | Stale events may be filtered by fact-specific metadata; consistent semantics need review | Centralize CDC ordering and event-effective-time comparison |
| Medium | Gold views do not filter all dimensions to `is_current=true` | Several Gold joins use dimension surrogate keys as stored in current facts | Historical fact/Gold joins may differ if fact keys point to historical dimensions | Standardize lookup and fact-key semantics |
| Medium | RI checks use only configured parent table existence | Missing parent is quarantined, but DQ audit does not isolate due parent | Referential failures are visible but root-cause trace could be improved | Emit parent-table and missing-key details |
| Medium | No event-specific quarantine status for reprocessing | Quarantine MERGE updates record but does not mark ledger or recovery status | Corrected records may not be automatically promoted | Add quarantine lifecycle statuses: NEW/RETRYING/RESOLVED |
| Medium | Raw files are immutable by implementation assumption | No explicit archive/delete/immutability policy in code | Reprocessing duplicate file content depends on checkpoint correctness | Document raw retention and immutability policy |
| Medium | Gold KPI views have no refresh or freshness metadata | Views calculate at query time | Report freshness cannot be directly traced | Add Gold batch/freshness audit view |
| Low | Logging is strong but audit retry status is limited | Batch manifest/audit exist, but no unified run correlation table | Cross-source troubleshooting requires joining logs and tables | Add `run_id` across Raw/Bronze/Silver/Gold |
| Low | No repository tests cover CDC ledger and fact edge cases | Tests listed are mainly configuration/logger/Gold/streaming | Regressions can reach production | Add CDC ledger, late-event, duplicate, delete and quarantine tests |

## 24. Glossary

- **Raw**: Source-message or landing representation before source-specific flattening.
- **Bronze**: Typed and metadata-enriched source Delta table.
- **Silver**: Quality-checked dimension/fact representation.
- **Gold**: Reporting and KPI SQL views.
- **CDC**: SQL Server change events for insert, update, delete.
- **LSN**: SQL Server log sequence number used for transaction ordering.
- **Seqval**: Sequence value used to distinguish records within a transaction.
- **Event ID**: SHA-256 event identity computed by the CDC processor.
- **Ledger**: Table of successfully processed CDC event IDs.
- **Manifest**: Table of successfully processed snapshot source file batches.
- **Checkpoint**: Structured Streaming state that stores source offsets and batch progress.
- **Source offset**: Event Hub/Kafka partition offset.
- **Txn version**: Delta Lake transaction ordering value for append idempotency.
- **Txn application ID**: Scope of Delta transaction versions.
- **SCD1**: Existing dimension row is updated.
- **SCD2**: Existing dimension row expires and a new version is inserted.
- **Quarantine**: Delta table preserving records that fail critical DQ or RI.

## 25. Verification scope

This investigation is based on the repository source files, Databricks Asset Bundle resources, environment JSON files, Silver/Gold implementations, and configuration JSON files.

Actual Databricks runtime state, Unity Catalog table contents, Event Hub offsets, checkpoint contents, and deployed wheel revision were not available from repository code alone.
