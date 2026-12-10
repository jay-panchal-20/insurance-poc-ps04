CREATE OR REPLACE VIEW ${catalog}.${gold_schema}.gold_policy_performance_kpis AS

WITH claim_by_policy AS (
    SELECT
        dp.policy_id,
        COUNT(DISTINCT fc.claim_id) AS total_claims,
        SUM(COALESCE(fc.claim_amount, 0)) AS total_claim_amount,
        SUM(COALESCE(fc.settlement_amount, 0)) AS total_settlement_amount
    FROM ${catalog}.${silver_schema}.fact_claim fc
    INNER JOIN ${catalog}.${silver_schema}.dim_policy dp
        ON fc.policy_sk = dp.policy_sk
    WHERE COALESCE(fc.is_deleted, FALSE) = FALSE
    GROUP BY dp.policy_id
)

SELECT
    -- Product (grouped by business key so SCD2 versions do not split metrics)
    MAX(p.product_sk) AS product_sk,
    dp.product_id,
    COALESCE(dp.product_name, 'Unknown') AS product_name,
    COALESCE(dp.product_type, 'Unknown') AS product_type,
    COALESCE(dp.product_category, 'Unknown') AS product_category,

    -- Region
    MAX(p.region_sk) AS region_sk,
    dr.region_id,
    COALESCE(dr.region_name, 'Unknown') AS region_name,
    COALESCE(dr.state, 'Unknown') AS state,
    COALESCE(dr.city, 'Unknown') AS city,
    COALESCE(dr.zone, 'Unknown') AS zone,

    -- Agent
    MAX(p.agent_sk) AS agent_sk,
    da.agent_id,
    COALESCE(da.agent_name, 'Unknown') AS agent_name,
    COALESCE(da.agent_code, 'Unknown') AS agent_code,
    COALESCE(da.agent_type, 'Unknown') AS agent_type,

    -- Policy classification
    LOWER(TRIM(p.policy_status)) AS policy_status,
    LOWER(TRIM(p.coverage_level)) AS coverage_level,
    UPPER(TRIM(p.payment_plan)) AS payment_plan,

    -- Policy metrics
    COUNT(*) AS total_policies,
    COUNT(DISTINCT p.policy_id) AS unique_policies,

    SUM(
        CASE
            WHEN LOWER(TRIM(p.policy_status)) = 'active' THEN 1
            ELSE 0
        END
    ) AS active_policies,

    SUM(
        CASE
            WHEN LOWER(TRIM(p.policy_status)) = 'expired' THEN 1
            ELSE 0
        END
    ) AS expired_policies,

    SUM(
        CASE
            WHEN LOWER(TRIM(p.policy_status)) = 'cancelled' THEN 1
            ELSE 0
        END
    ) AS cancelled_policies,

    -- Financial metrics
    COALESCE(SUM(p.total_premium_amount), 0) AS total_premium_amount,
    COALESCE(AVG(p.total_premium_amount), 0) AS average_premium_amount,
    COALESCE(SUM(p.coverage_amount), 0) AS total_coverage_amount,
    COALESCE(AVG(p.coverage_amount), 0) AS average_coverage_amount,

    -- Payment plan metrics
    SUM(
        CASE
            WHEN UPPER(TRIM(p.payment_plan)) = 'EMI' THEN 1
            ELSE 0
        END
    ) AS emi_policies,

    SUM(
        CASE
            WHEN UPPER(TRIM(p.payment_plan)) = 'FULL' THEN 1
            ELSE 0
        END
    ) AS full_payment_policies,

    -- Claims & loss ratio metrics
    SUM(COALESCE(cb.total_claims, 0)) AS total_claims,
    SUM(COALESCE(cb.total_claim_amount, 0)) AS total_claim_amount,
    SUM(COALESCE(cb.total_settlement_amount, 0)) AS total_settlement_amount,

    ROUND(
        100.0 * SUM(COALESCE(cb.total_claim_amount, 0))
        / NULLIF(SUM(COALESCE(p.total_premium_amount, 0)), 0),
        2
    ) AS claims_to_premium_ratio_pct,

    ROUND(
        100.0 * SUM(COALESCE(cb.total_settlement_amount, 0))
        / NULLIF(SUM(COALESCE(p.total_premium_amount, 0)), 0),
        2
    ) AS settled_loss_ratio_pct

FROM ${catalog}.${silver_schema}.fact_policy p

LEFT JOIN ${catalog}.${silver_schema}.dim_product dp
    ON p.product_sk = dp.product_sk

LEFT JOIN ${catalog}.${silver_schema}.dim_region dr
    ON p.region_sk = dr.region_sk

LEFT JOIN ${catalog}.${silver_schema}.dim_agent da
    ON p.agent_sk = da.agent_sk

LEFT JOIN claim_by_policy cb
    ON p.policy_id = cb.policy_id

GROUP BY
    dp.product_id,
    dp.product_name,
    dp.product_type,
    dp.product_category,

    dr.region_id,
    dr.region_name,
    dr.state,
    dr.city,
    dr.zone,

    da.agent_id,
    da.agent_name,
    da.agent_code,
    da.agent_type,

    LOWER(TRIM(p.policy_status)),
    LOWER(TRIM(p.coverage_level)),
    UPPER(TRIM(p.payment_plan));
