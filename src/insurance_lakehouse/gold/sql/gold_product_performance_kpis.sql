
CREATE OR REPLACE VIEW ${catalog}.${gold_schema}.gold_product_performance_kpis AS

WITH policy_base AS (
    SELECT
        p.policy_sk,
        p.policy_id,
        dp.product_id,
        p.policy_status,
        p.coverage_amount,
        p.total_premium_amount,
        p.installment_amount,
        p.installment_count,
        p.payment_plan,
        p.coverage_level
    FROM ${catalog}.${silver_schema}.fact_policy p

    INNER JOIN ${catalog}.${silver_schema}.dim_product dp
        ON p.product_sk = dp.product_sk
),

claim_by_policy AS (
    SELECT
        policy_sk,

        COUNT(DISTINCT claim_id) AS total_claims,

        COUNT(DISTINCT CASE
            WHEN LOWER(TRIM(claim_status)) = 'settled'
            THEN claim_id
        END) AS settled_claims,

        COUNT(DISTINCT CASE
            WHEN LOWER(TRIM(claim_status)) = 'rejected'
            THEN claim_id
        END) AS rejected_claims,

        SUM(COALESCE(claim_amount, 0)) AS total_claim_amount,
        SUM(COALESCE(approved_amount, 0)) AS total_approved_amount,
        SUM(COALESCE(settlement_amount, 0)) AS total_settlement_amount

    FROM ${catalog}.${silver_schema}.fact_claim
    WHERE COALESCE(is_deleted, FALSE) = FALSE
    GROUP BY policy_sk
),

product_metrics AS (
    SELECT
        pb.product_id,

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

        SUM(COALESCE(pb.total_premium_amount, 0))
            AS total_premium_amount,

        AVG(pb.total_premium_amount)
            AS average_premium_amount,

        SUM(COALESCE(pb.coverage_amount, 0))
            AS total_coverage_amount,

        AVG(pb.coverage_amount)
            AS average_coverage_amount,

        COUNT(DISTINCT CASE
            WHEN UPPER(TRIM(pb.payment_plan)) = 'EMI'
            THEN pb.policy_id
        END) AS emi_policies,

        COUNT(DISTINCT CASE
            WHEN UPPER(TRIM(pb.payment_plan)) = 'FULL'
            THEN pb.policy_id
        END) AS full_payment_policies,

        SUM(COALESCE(cb.total_claims, 0))
            AS total_claims,

        SUM(COALESCE(cb.settled_claims, 0))
            AS settled_claims,

        SUM(COALESCE(cb.rejected_claims, 0))
            AS rejected_claims,

        SUM(COALESCE(cb.total_claim_amount, 0))
            AS total_claim_amount,

        SUM(COALESCE(cb.total_approved_amount, 0))
            AS total_approved_amount,

        SUM(COALESCE(cb.total_settlement_amount, 0))
            AS total_settlement_amount

    FROM policy_base pb

    LEFT JOIN claim_by_policy cb
        ON pb.policy_sk = cb.policy_sk

    GROUP BY pb.product_id
)

SELECT
    -- Product profile
    dp.product_id,
    dp.product_name,
    dp.product_type,
    dp.coverage_type,
    dp.product_category,

    -- Policy metrics
    COALESCE(pm.total_policies, 0) AS total_policies,
    COALESCE(pm.active_policies, 0) AS active_policies,
    COALESCE(pm.expired_policies, 0) AS expired_policies,
    COALESCE(pm.cancelled_policies, 0) AS cancelled_policies,

    -- Premium and coverage metrics
    COALESCE(pm.total_premium_amount, 0)
        AS total_premium_amount,

    COALESCE(pm.average_premium_amount, 0)
        AS average_premium_amount,

    COALESCE(pm.total_coverage_amount, 0)
        AS total_coverage_amount,

    COALESCE(pm.average_coverage_amount, 0)
        AS average_coverage_amount,

    -- Payment plan metrics
    COALESCE(pm.emi_policies, 0) AS emi_policies,
    COALESCE(pm.full_payment_policies, 0) AS full_payment_policies,

    -- Claim metrics
    COALESCE(pm.total_claims, 0) AS total_claims,
    COALESCE(pm.settled_claims, 0) AS settled_claims,
    COALESCE(pm.rejected_claims, 0) AS rejected_claims,

    COALESCE(pm.total_claim_amount, 0)
        AS total_claim_amount,

    COALESCE(pm.total_approved_amount, 0)
        AS total_approved_amount,

    COALESCE(pm.total_settlement_amount, 0)
        AS total_settlement_amount,

    -- Business ratios
    ROUND(
        100.0 * COALESCE(pm.active_policies, 0)
        / NULLIF(pm.total_policies, 0),
        2
    ) AS active_policy_rate_pct,

    ROUND(
        100.0 * COALESCE(pm.total_claims, 0)
        / NULLIF(pm.total_policies, 0),
        2
    ) AS claims_per_100_policies,

    ROUND(
        100.0 * COALESCE(pm.total_claim_amount, 0)
        / NULLIF(pm.total_premium_amount, 0),
        2
    ) AS claims_to_premium_ratio_pct,

    ROUND(
        100.0 * COALESCE(pm.total_settlement_amount, 0)
        / NULLIF(pm.total_claim_amount, 0),
        2
    ) AS settlement_to_claim_amount_pct

FROM ${catalog}.${silver_schema}.dim_product dp

LEFT JOIN product_metrics pm
    ON dp.product_id = pm.product_id

WHERE dp.is_current = TRUE;
