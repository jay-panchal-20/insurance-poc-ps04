CREATE OR REPLACE VIEW ${catalog}.${gold_schema}.gold_policy_kpis
AS

WITH policy_summary AS (
    SELECT
        -- Policy count metrics
        COUNT(*) AS total_policies,

        COUNT(DISTINCT p.policy_id) AS unique_policies,

        SUM(
            CASE
                WHEN LOWER(TRIM(p.policy_status)) = 'active'
                THEN 1 ELSE 0
            END
        ) AS active_policies,

        SUM(
            CASE
                WHEN LOWER(TRIM(p.policy_status)) = 'expired'
                THEN 1 ELSE 0
            END
        ) AS expired_policies,

        SUM(
            CASE
                WHEN LOWER(TRIM(p.policy_status)) = 'cancelled'
                THEN 1 ELSE 0
            END
        ) AS cancelled_policies,

        -- Financial metrics
        COALESCE(SUM(p.coverage_amount), 0) AS total_coverage_amount,
        COALESCE(AVG(p.coverage_amount), 0) AS average_coverage_amount,
        COALESCE(SUM(p.total_premium_amount), 0) AS total_premium_amount,
        COALESCE(AVG(p.total_premium_amount), 0) AS average_premium_amount,

        -- Payment plan metrics
        SUM(
            CASE
                WHEN UPPER(TRIM(p.payment_plan)) = 'EMI'
                THEN 1 ELSE 0
            END
        ) AS emi_policies,

        SUM(
            CASE
                WHEN UPPER(TRIM(p.payment_plan)) = 'FULL'
                THEN 1 ELSE 0
            END
        ) AS full_payment_policies,

        -- Coverage level metrics
        SUM(
            CASE
                WHEN LOWER(TRIM(p.coverage_level)) = 'basic'
                THEN 1 ELSE 0
            END
        ) AS basic_coverage_policies,

        SUM(
            CASE
                WHEN LOWER(TRIM(p.coverage_level)) = 'standard'
                THEN 1 ELSE 0
            END
        ) AS standard_coverage_policies,

        SUM(
            CASE
                WHEN LOWER(TRIM(p.coverage_level)) = 'premium'
                THEN 1 ELSE 0
            END
        ) AS premium_coverage_policies,

        -- Policy term duration
        ROUND(
            AVG(DATEDIFF(end_dt.full_date, start_dt.full_date)),
            1
        ) AS avg_policy_duration_days,

        -- Upcoming renewals within next 30 days
        SUM(
            CASE
                WHEN LOWER(TRIM(p.policy_status)) = 'active'
                 AND end_dt.full_date BETWEEN CURRENT_DATE() AND DATE_ADD(CURRENT_DATE(), 30)
                THEN 1 ELSE 0
            END
        ) AS expiring_in_next_30_days

    FROM ${catalog}.${silver_schema}.fact_policy p

    LEFT JOIN ${catalog}.${silver_schema}.dim_date start_dt
        ON p.policy_start_date_sk = start_dt.date_sk

    LEFT JOIN ${catalog}.${silver_schema}.dim_date end_dt
        ON p.policy_end_date_sk = end_dt.date_sk
)

SELECT
    *,

    ROUND(
        100.0 * active_policies / NULLIF(total_policies, 0),
        2
    ) AS active_policy_rate_pct,

    ROUND(
        100.0 * cancelled_policies / NULLIF(total_policies, 0),
        2
    ) AS cancellation_rate_pct,

    ROUND(
        100.0 * emi_policies / NULLIF(total_policies, 0),
        2
    ) AS emi_adoption_rate_pct,

    ROUND(
        100.0 * total_premium_amount / NULLIF(total_coverage_amount, 0),
        2
    ) AS premium_to_coverage_rate_pct

FROM policy_summary;
