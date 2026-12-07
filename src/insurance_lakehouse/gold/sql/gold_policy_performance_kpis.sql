
CREATE OR REPLACE VIEW ${catalog}.${gold_schema}.gold_policy_performance_kpis AS

SELECT
    -- Product
    p.product_sk,
    COALESCE(dp.product_name, 'Unknown') AS product_name,
    COALESCE(dp.product_type, 'Unknown') AS product_type,

    -- Region
    p.region_sk,
    COALESCE(dr.region_name, 'Unknown') AS region_name,
    COALESCE(dr.state, 'Unknown') AS state,
    COALESCE(dr.city, 'Unknown') AS city,
    COALESCE(dr.zone, 'Unknown') AS zone,

    -- Agent
    p.agent_sk,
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
    ) AS full_payment_policies

FROM ${catalog}.${silver_schema}.fact_policy p

LEFT JOIN ${catalog}.${silver_schema}.dim_product dp
    ON p.product_sk = dp.product_sk

LEFT JOIN ${catalog}.${silver_schema}.dim_region dr
    ON p.region_sk = dr.region_sk

LEFT JOIN ${catalog}.${silver_schema}.dim_agent da
    ON p.agent_sk = da.agent_sk

GROUP BY
    p.product_sk,
    dp.product_name,
    dp.product_type,

    p.region_sk,
    dr.region_name,
    dr.state,
    dr.city,
    dr.zone,

    p.agent_sk,
    da.agent_name,
    da.agent_code,
    da.agent_type,

    LOWER(TRIM(p.policy_status)),
    LOWER(TRIM(p.coverage_level)),
    UPPER(TRIM(p.payment_plan));
