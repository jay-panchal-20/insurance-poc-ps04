
CREATE OR REPLACE VIEW ${catalog}.${gold_schema}.gold_claims_kpis
AS

WITH active_claims AS (

    SELECT *
    FROM ${catalog}.${silver_schema}.fact_claim
    WHERE COALESCE(is_deleted, false) = false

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

        AVG(claim_amount)
            AS average_claim_amount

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
    ) AS claim_rejection_rate_pct

FROM claim_summary;
