CREATE OR REPLACE VIEW ${catalog}.${gold_schema}.gold_claim_settlement_kpis
AS

WITH active_claims AS (

    SELECT
        claim_id,
        claim_amount,
        approved_amount,
        settlement_amount,
        claim_status

    FROM ${catalog}.${silver_schema}.fact_claim

    WHERE COALESCE(is_deleted, false) = false

),

settlement_summary AS (

    SELECT

        -- Claim metrics
        COUNT(*) AS total_claims,

        COUNT(DISTINCT claim_id) AS unique_claims,

        -- Status metrics
        SUM(
            CASE
                WHEN LOWER(TRIM(claim_status)) = 'settled'
                THEN 1 ELSE 0
            END
        ) AS settled_claims,

        SUM(
            CASE
                WHEN LOWER(TRIM(claim_status)) = 'approved'
                THEN 1 ELSE 0
            END
        ) AS approved_claims,

        SUM(
            CASE
                WHEN LOWER(TRIM(claim_status)) = 'rejected'
                THEN 1 ELSE 0
            END
        ) AS rejected_claims,

        SUM(
            CASE
                WHEN LOWER(TRIM(claim_status))
                     IN ('reported', 'under investigation')
                THEN 1 ELSE 0
            END
        ) AS pending_claims,

        -- Financial metrics
        COALESCE(SUM(claim_amount), 0) AS total_claim_amount,
        COALESCE(SUM(approved_amount), 0) AS total_approved_amount,
        COALESCE(SUM(settlement_amount), 0) AS total_settlement_amount,

        COALESCE(
            SUM(
                CASE
                    WHEN LOWER(TRIM(claim_status)) IN ('reported', 'under investigation')
                    THEN claim_amount
                    ELSE 0
                END
            ),
            0
        ) AS pending_claim_exposure_amount,

        ROUND(COALESCE(AVG(claim_amount), 0), 2) AS average_claim_amount,
        ROUND(
            COALESCE(
                AVG(CASE WHEN COALESCE(approved_amount, 0) > 0 THEN approved_amount END),
                0
            ),
            2
        ) AS average_approved_amount,

        -- Settlement-specific metrics
        ROUND(
            COALESCE(
                AVG(
                    CASE
                        WHEN LOWER(TRIM(claim_status)) = 'settled'
                        THEN settlement_amount
                    END
                ),
                0
            ),
            2
        ) AS average_settlement_amount,

        SUM(
            CASE
                WHEN LOWER(TRIM(claim_status)) = 'settled'
                     AND COALESCE(settlement_amount, 0) > 0
                THEN 1 ELSE 0
            END
        ) AS claims_with_settlement_amount,

        SUM(
            CASE
                WHEN LOWER(TRIM(claim_status)) = 'approved'
                     AND COALESCE(settlement_amount, 0) = 0
                THEN 1 ELSE 0
            END
        ) AS approved_awaiting_payout_claims

    FROM active_claims

)

SELECT

    *,

    -- Settlement rate against all active claims
    ROUND(
        100.0 * settled_claims
        / NULLIF(total_claims, 0),
        2
    ) AS settlement_rate_pct,

    -- Settlement completion against approved or settled claims
    ROUND(
        100.0 * settled_claims
        / NULLIF(
            settled_claims + approved_claims,
            0
        ),
        2
    ) AS approved_to_settled_rate_pct,

    -- Approved amount compared with claimed amount
    ROUND(
        100.0 * total_approved_amount
        / NULLIF(total_claim_amount, 0),
        2
    ) AS approved_to_claimed_rate_pct,

    -- Settlement amount compared with approved amount
    ROUND(
        100.0 * total_settlement_amount
        / NULLIF(total_approved_amount, 0),
        2
    ) AS settlement_amount_rate_pct,

    -- Settlement amount compared with claimed amount
    ROUND(
        100.0 * total_settlement_amount
        / NULLIF(total_claim_amount, 0),
        2
    ) AS settlement_to_claim_rate_pct

FROM settlement_summary;
