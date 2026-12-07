
CREATE OR REPLACE VIEW ${catalog}.${gold_schema}.gold_policy_kpis
AS

SELECT

    -- Policy count metrics
    COUNT(*) AS total_policies,

    COUNT(DISTINCT policy_id) AS unique_policies,

    SUM(
        CASE
            WHEN LOWER(TRIM(policy_status)) = 'active'
            THEN 1 ELSE 0
        END
    ) AS active_policies,

    SUM(
        CASE
            WHEN LOWER(TRIM(policy_status)) = 'expired'
            THEN 1 ELSE 0
        END
    ) AS expired_policies,

    SUM(
        CASE
            WHEN LOWER(TRIM(policy_status)) = 'cancelled'
            THEN 1 ELSE 0
        END
    ) AS cancelled_policies,

    -- Financial metrics
    COALESCE(
        SUM(coverage_amount),
        0
    ) AS total_coverage_amount,

    COALESCE(
        SUM(total_premium_amount),
        0
    ) AS total_premium_amount,

    COALESCE(
        AVG(total_premium_amount),
        0
    ) AS average_premium_amount,

    -- Payment plan metrics
    SUM(
        CASE
            WHEN UPPER(TRIM(payment_plan)) = 'EMI'
            THEN 1 ELSE 0
        END
    ) AS emi_policies,

    SUM(
        CASE
            WHEN UPPER(TRIM(payment_plan)) = 'FULL'
            THEN 1 ELSE 0
        END
    ) AS full_payment_policies,

    -- Coverage level metrics
    SUM(
        CASE
            WHEN LOWER(TRIM(coverage_level)) = 'basic'
            THEN 1 ELSE 0
        END
    ) AS basic_coverage_policies,

    SUM(
        CASE
            WHEN LOWER(TRIM(coverage_level)) = 'standard'
            THEN 1 ELSE 0
        END
    ) AS standard_coverage_policies,

    SUM(
        CASE
            WHEN LOWER(TRIM(coverage_level)) = 'premium'
            THEN 1 ELSE 0
        END
    ) AS premium_coverage_policies

FROM ${catalog}.${silver_schema}.fact_policy;

