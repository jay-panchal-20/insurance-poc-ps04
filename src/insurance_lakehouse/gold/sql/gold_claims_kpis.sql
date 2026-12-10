CREATE OR REPLACE VIEW ${catalog}.${gold_schema}.gold_claims_kpis
AS

WITH active_claims AS (

    SELECT
        fc.*,
        inc_dt.full_date AS incident_date,
        rep_dt.full_date AS reported_date
    FROM ${catalog}.${silver_schema}.fact_claim fc
    LEFT JOIN ${catalog}.${silver_schema}.dim_date inc_dt
        ON fc.incident_date_sk = inc_dt.date_sk
    LEFT JOIN ${catalog}.${silver_schema}.dim_date rep_dt
        ON fc.reported_date_sk = rep_dt.date_sk
    WHERE COALESCE(fc.is_deleted, false) = false

),

claim_summary AS (

    SELECT

        COUNT(*) AS total_claims,

        COUNT(DISTINCT claim_id) AS unique_claims,

        SUM(
            CASE
                WHEN LOWER(TRIM(claim_status)) = 'approved'
                THEN 1 ELSE 0
            END
        ) AS approved_claims,

        SUM(
            CASE
                WHEN LOWER(TRIM(claim_status)) = 'settled'
                THEN 1 ELSE 0
            END
        ) AS settled_claims,

        SUM(
            CASE
                WHEN LOWER(TRIM(claim_status))
                     IN ('approved', 'settled')
                THEN 1 ELSE 0
            END
        ) AS approved_or_settled_claims,

        SUM(
            CASE
                WHEN LOWER(TRIM(claim_status)) = 'rejected'
                THEN 1 ELSE 0
            END
        ) AS rejected_claims,

        SUM(
            CASE
                WHEN LOWER(TRIM(claim_status)) = 'under investigation'
                THEN 1 ELSE 0
            END
        ) AS under_investigation_claims,

        SUM(
            CASE
                WHEN LOWER(TRIM(claim_status)) = 'reported'
                THEN 1 ELSE 0
            END
        ) AS reported_claims,

        SUM(COALESCE(claim_amount, 0))
            AS total_claim_amount,

        SUM(COALESCE(approved_amount, 0))
            AS total_approved_amount,

        SUM(COALESCE(settlement_amount, 0))
            AS total_settlement_amount,

        ROUND(AVG(claim_amount), 2)
            AS average_claim_amount,

        MAX(claim_amount)
            AS max_claim_amount,

        ROUND(
            AVG(CASE WHEN approved_amount > 0 THEN approved_amount END),
            2
        ) AS average_approved_amount,

        ROUND(
            AVG(CASE WHEN settlement_amount > 0 THEN settlement_amount END),
            2
        ) AS average_settlement_amount,

        ROUND(
            AVG(
                CASE
                    WHEN incident_date IS NOT NULL
                     AND reported_date IS NOT NULL
                    THEN DATEDIFF(reported_date, incident_date)
                END
            ),
            2
        ) AS avg_days_to_report,

        SUM(
            CASE
                WHEN incident_date IS NOT NULL
                 AND reported_date IS NOT NULL
                 AND DATEDIFF(reported_date, incident_date) > 30
                THEN 1 ELSE 0
            END
        ) AS late_reported_claims

    FROM active_claims

)

SELECT

    total_claims,
    unique_claims,

    approved_claims,
    settled_claims,
    approved_or_settled_claims,

    rejected_claims,
    under_investigation_claims,
    reported_claims,

    under_investigation_claims + reported_claims
        AS pending_claims,

    total_claim_amount,
    total_approved_amount,
    total_settlement_amount,
    average_claim_amount,
    max_claim_amount,
    average_approved_amount,
    average_settlement_amount,
    avg_days_to_report,
    late_reported_claims,

    ROUND(
        100.0 * approved_or_settled_claims
        / NULLIF(total_claims, 0),
        2
    ) AS claim_approval_rate_pct,

    ROUND(
        100.0 * settled_claims
        / NULLIF(total_claims, 0),
        2
    ) AS claim_settlement_rate_pct,

    ROUND(
        100.0 * rejected_claims
        / NULLIF(total_claims, 0),
        2
    ) AS claim_rejection_rate_pct,

    ROUND(
        100.0 * (under_investigation_claims + reported_claims)
        / NULLIF(total_claims, 0),
        2
    ) AS claim_pending_rate_pct,

    ROUND(
        100.0 * total_approved_amount
        / NULLIF(total_claim_amount, 0),
        2
    ) AS approved_to_claimed_amount_pct,

    ROUND(
        100.0 * total_settlement_amount
        / NULLIF(total_claim_amount, 0),
        2
    ) AS settlement_to_claim_amount_pct

FROM claim_summary;
