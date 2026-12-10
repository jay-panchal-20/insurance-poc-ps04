CREATE OR REPLACE VIEW ${catalog}.${gold_schema}.gold_agent_performance_kpis AS

WITH policy_base AS (
    SELECT
        p.policy_sk,
        p.policy_id,
        da.agent_id,
        dc.customer_id,
        p.policy_status,
        p.coverage_amount,
        p.total_premium_amount
    FROM ${catalog}.${silver_schema}.fact_policy p

    INNER JOIN ${catalog}.${silver_schema}.dim_agent da
        ON p.agent_sk = da.agent_sk

    LEFT JOIN ${catalog}.${silver_schema}.dim_customer dc
        ON p.customer_sk = dc.customer_sk

    WHERE da.agent_sk <> -1
),

claim_by_policy AS (
    SELECT
        dp.policy_id,
        COUNT(DISTINCT fc.claim_id) AS total_claims,

        COUNT(DISTINCT CASE
            WHEN LOWER(TRIM(fc.claim_status)) = 'settled'
            THEN fc.claim_id
        END) AS settled_claims,

        COUNT(DISTINCT CASE
            WHEN LOWER(TRIM(fc.claim_status)) = 'rejected'
            THEN fc.claim_id
        END) AS rejected_claims,

        SUM(COALESCE(fc.claim_amount, 0)) AS total_claim_amount,
        SUM(COALESCE(fc.settlement_amount, 0)) AS total_settlement_amount

    FROM ${catalog}.${silver_schema}.fact_claim fc

    INNER JOIN ${catalog}.${silver_schema}.dim_policy dp
        ON fc.policy_sk = dp.policy_sk

    WHERE COALESCE(fc.is_deleted, FALSE) = FALSE
    GROUP BY dp.policy_id
),

payment_by_policy AS (
    SELECT
        dp.policy_id,
        SUM(COALESCE(fp.amount_due, 0)) AS total_amount_due,
        SUM(COALESCE(fp.amount_paid, 0)) AS total_amount_paid
    FROM ${catalog}.${silver_schema}.fact_premium_payment fp
    INNER JOIN ${catalog}.${silver_schema}.dim_policy dp
        ON fp.policy_sk = dp.policy_sk
    WHERE COALESCE(fp.is_deleted, FALSE) = FALSE
    GROUP BY dp.policy_id
),

agent_metrics AS (
    SELECT
        pb.agent_id,

        COUNT(DISTINCT pb.policy_id) AS total_policies,

        COUNT(DISTINCT CASE
            WHEN LOWER(TRIM(pb.policy_status)) = 'active'
            THEN pb.policy_id
        END) AS active_policies,

        COUNT(DISTINCT CASE
            WHEN LOWER(TRIM(pb.policy_status)) = 'expired'
            THEN pb.policy_id
        END) AS expired_policies,

        COUNT(DISTINCT CASE
            WHEN LOWER(TRIM(pb.policy_status)) = 'cancelled'
            THEN pb.policy_id
        END) AS cancelled_policies,

        COUNT(DISTINCT pb.customer_id) AS total_customers,

        SUM(COALESCE(pb.total_premium_amount, 0))
            AS total_premium_amount,

        AVG(pb.total_premium_amount)
            AS average_premium_amount,

        SUM(COALESCE(pb.coverage_amount, 0))
            AS total_coverage_amount,

        SUM(COALESCE(cb.total_claims, 0))
            AS total_claims,

        SUM(COALESCE(cb.settled_claims, 0))
            AS settled_claims,

        SUM(COALESCE(cb.rejected_claims, 0))
            AS rejected_claims,

        SUM(COALESCE(cb.total_claim_amount, 0))
            AS total_claim_amount,

        SUM(COALESCE(cb.total_settlement_amount, 0))
            AS total_settlement_amount,

        SUM(COALESCE(pay.total_amount_due, 0))
            AS total_amount_due,

        SUM(COALESCE(pay.total_amount_paid, 0))
            AS total_amount_paid

    FROM policy_base pb

    LEFT JOIN claim_by_policy cb
        ON pb.policy_id = cb.policy_id

    LEFT JOIN payment_by_policy pay
        ON pb.policy_id = pay.policy_id

    GROUP BY pb.agent_id
)

SELECT
    -- Agent profile
    da.agent_id,
    da.agent_name,
    da.agent_code,
    da.agent_type,

    -- Policy metrics
    COALESCE(am.total_policies, 0) AS total_policies,
    COALESCE(am.active_policies, 0) AS active_policies,
    COALESCE(am.expired_policies, 0) AS expired_policies,
    COALESCE(am.cancelled_policies, 0) AS cancelled_policies,
    COALESCE(am.total_customers, 0) AS total_customers,

    -- Financial metrics
    COALESCE(am.total_premium_amount, 0)
        AS total_premium_amount,

    COALESCE(am.average_premium_amount, 0)
        AS average_premium_amount,

    COALESCE(am.total_coverage_amount, 0)
        AS total_coverage_amount,

    -- Claim metrics
    COALESCE(am.total_claims, 0) AS total_claims,
    COALESCE(am.settled_claims, 0) AS settled_claims,
    COALESCE(am.rejected_claims, 0) AS rejected_claims,

    COALESCE(am.total_claim_amount, 0)
        AS total_claim_amount,

    COALESCE(am.total_settlement_amount, 0)
        AS total_settlement_amount,

    -- Performance & quality ratios
    ROUND(
        100.0 * COALESCE(am.active_policies, 0)
        / NULLIF(am.total_policies, 0),
        2
    ) AS active_policy_rate_pct,

    ROUND(
        100.0 * COALESCE(am.cancelled_policies, 0)
        / NULLIF(am.total_policies, 0),
        2
    ) AS policy_cancellation_rate_pct,

    ROUND(
        100.0 * COALESCE(am.total_claims, 0)
        / NULLIF(am.total_policies, 0),
        2
    ) AS claims_per_100_policies,

    ROUND(
        100.0 * COALESCE(am.total_settlement_amount, 0)
        / NULLIF(am.total_claim_amount, 0),
        2
    ) AS settlement_to_claim_amount_pct,

    ROUND(
        100.0 * COALESCE(am.total_claim_amount, 0)
        / NULLIF(am.total_premium_amount, 0),
        2
    ) AS claims_to_premium_ratio_pct,

    ROUND(
        100.0 * COALESCE(am.total_settlement_amount, 0)
        / NULLIF(am.total_premium_amount, 0),
        2
    ) AS settled_loss_ratio_pct,

    ROUND(
        100.0 * COALESCE(am.total_amount_paid, 0)
        / NULLIF(am.total_amount_due, 0),
        2
    ) AS premium_collection_rate_pct,

    ROUND(
        COALESCE(am.total_premium_amount, 0) - COALESCE(am.total_settlement_amount, 0),
        2
    ) AS net_underwriting_contribution,

    DENSE_RANK() OVER (
        ORDER BY COALESCE(am.total_premium_amount, 0) DESC
    ) AS premium_volume_rank

FROM ${catalog}.${silver_schema}.dim_agent da

LEFT JOIN agent_metrics am
    ON da.agent_id = am.agent_id

WHERE da.is_current = TRUE
  AND da.agent_sk <> -1;
