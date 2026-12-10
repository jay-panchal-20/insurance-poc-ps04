CREATE OR REPLACE VIEW ${catalog}.${gold_schema}.gold_claims_breakdown_kpis AS

WITH active_claims AS (
    SELECT
        fc.claim_id,
        COALESCE(NULLIF(TRIM(fc.claim_type), ''), 'Unknown') AS claim_type,
        COALESCE(NULLIF(TRIM(fc.claim_category), ''), 'Unknown') AS claim_category,
        LOWER(TRIM(COALESCE(fc.claim_status, 'unknown'))) AS claim_status,
        fc.claim_amount,
        fc.approved_amount,
        fc.settlement_amount,
        DATEDIFF(rep_dt.full_date, inc_dt.full_date) AS days_to_report
    FROM ${catalog}.${silver_schema}.fact_claim fc
    LEFT JOIN ${catalog}.${silver_schema}.dim_date inc_dt
        ON fc.incident_date_sk = inc_dt.date_sk
    LEFT JOIN ${catalog}.${silver_schema}.dim_date rep_dt
        ON fc.reported_date_sk = rep_dt.date_sk
    WHERE COALESCE(fc.is_deleted, FALSE) = FALSE
)

SELECT
    claim_type,
    claim_category,
    claim_status,

    COUNT(*) AS total_claims,
    COUNT(DISTINCT claim_id) AS unique_claims,

    ROUND(
        100.0 * COUNT(*) / NULLIF(SUM(COUNT(*)) OVER (), 0),
        2
    ) AS claim_volume_share_pct,

    COALESCE(SUM(claim_amount), 0) AS total_claim_amount,
    COALESCE(SUM(approved_amount), 0) AS total_approved_amount,
    COALESCE(SUM(settlement_amount), 0) AS total_settlement_amount,

    ROUND(COALESCE(AVG(claim_amount), 0), 2) AS avg_claim_amount,
    COALESCE(MIN(claim_amount), 0) AS min_claim_amount,
    COALESCE(MAX(claim_amount), 0) AS max_claim_amount,

    ROUND(
        100.0 * COALESCE(SUM(approved_amount), 0)
        / NULLIF(SUM(claim_amount), 0),
        2
    ) AS approved_to_claimed_pct,

    ROUND(
        100.0 * COALESCE(SUM(settlement_amount), 0)
        / NULLIF(SUM(approved_amount), 0),
        2
    ) AS settlement_to_approved_pct,

    ROUND(AVG(days_to_report), 2) AS avg_days_to_report,

    SUM(
        CASE
            WHEN days_to_report IS NOT NULL AND days_to_report > 30
            THEN 1 ELSE 0
        END
    ) AS late_reported_claims

FROM active_claims
GROUP BY
    claim_type,
    claim_category,
    claim_status;
