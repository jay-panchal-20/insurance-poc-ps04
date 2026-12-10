CREATE OR REPLACE VIEW ${catalog}.${gold_schema}.gold_monthly_trends_kpis AS

WITH policy_monthly AS (
    SELECT
        d.year,
        d.quarter,
        d.month_number,
        d.month_name,
        d.month_start_date,
        COUNT(DISTINCT p.policy_id) AS new_policies_started,
        COALESCE(SUM(p.total_premium_amount), 0) AS new_written_premium,
        COALESCE(SUM(p.coverage_amount), 0) AS new_coverage_issued
    FROM ${catalog}.${silver_schema}.fact_policy p
    INNER JOIN ${catalog}.${silver_schema}.dim_date d
        ON p.policy_start_date_sk = d.date_sk
    WHERE d.date_sk <> -1
    GROUP BY
        d.year,
        d.quarter,
        d.month_number,
        d.month_name,
        d.month_start_date
),

claims_monthly AS (
    SELECT
        d.year,
        d.quarter,
        d.month_number,
        d.month_name,
        d.month_start_date,
        COUNT(DISTINCT c.claim_id) AS claims_reported,
        COALESCE(SUM(c.claim_amount), 0) AS claim_amount_reported,
        COALESCE(SUM(c.approved_amount), 0) AS approved_amount_reported,
        COALESCE(SUM(c.settlement_amount), 0) AS settled_amount_reported
    FROM ${catalog}.${silver_schema}.fact_claim c
    INNER JOIN ${catalog}.${silver_schema}.dim_date d
        ON c.reported_date_sk = d.date_sk
    WHERE COALESCE(c.is_deleted, FALSE) = FALSE
      AND d.date_sk <> -1
    GROUP BY
        d.year,
        d.quarter,
        d.month_number,
        d.month_name,
        d.month_start_date
),

payments_monthly AS (
    SELECT
        d.year,
        d.quarter,
        d.month_number,
        d.month_name,
        d.month_start_date,
        COUNT(DISTINCT pay.payment_id) AS payments_due_count,
        COALESCE(SUM(pay.amount_due), 0) AS total_amount_due,
        COALESCE(SUM(pay.amount_paid), 0) AS total_amount_collected
    FROM ${catalog}.${silver_schema}.fact_premium_payment pay
    INNER JOIN ${catalog}.${silver_schema}.dim_date d
        ON pay.due_date_sk = d.date_sk
    WHERE COALESCE(pay.is_deleted, FALSE) = FALSE
      AND d.date_sk <> -1
    GROUP BY
        d.year,
        d.quarter,
        d.month_number,
        d.month_name,
        d.month_start_date
),

telematics_monthly AS (
    SELECT
        d.year,
        d.quarter,
        d.month_number,
        d.month_name,
        d.month_start_date,
        COUNT(*) AS telematics_events,
        SUM(CASE WHEN t.harsh_braking = TRUE THEN 1 ELSE 0 END) AS harsh_braking_events,
        SUM(CASE WHEN t.harsh_acceleration = TRUE THEN 1 ELSE 0 END) AS harsh_acceleration_events,
        ROUND(AVG(t.speed_kmh), 2) AS avg_speed_kmh
    FROM ${catalog}.${silver_schema}.fact_telematics t
    INNER JOIN ${catalog}.${silver_schema}.dim_date d
        ON t.event_date_sk = d.date_sk
    WHERE d.date_sk <> -1
    GROUP BY
        d.year,
        d.quarter,
        d.month_number,
        d.month_name,
        d.month_start_date
),

all_months AS (
    SELECT year, quarter, month_number, month_name, month_start_date FROM policy_monthly
    UNION
    SELECT year, quarter, month_number, month_name, month_start_date FROM claims_monthly
    UNION
    SELECT year, quarter, month_number, month_name, month_start_date FROM payments_monthly
    UNION
    SELECT year, quarter, month_number, month_name, month_start_date FROM telematics_monthly
)

SELECT
    m.year,
    m.quarter,
    m.month_number,
    m.month_name,
    DATE_FORMAT(m.month_start_date, 'yyyy-MM') AS year_month,
    m.month_start_date,

    -- Policy trends
    COALESCE(pm.new_policies_started, 0) AS new_policies_started,
    COALESCE(pm.new_written_premium, 0) AS new_written_premium,
    COALESCE(pm.new_coverage_issued, 0) AS new_coverage_issued,

    -- Claim trends
    COALESCE(cm.claims_reported, 0) AS claims_reported,
    COALESCE(cm.claim_amount_reported, 0) AS claim_amount_reported,
    COALESCE(cm.approved_amount_reported, 0) AS approved_amount_reported,
    COALESCE(cm.settled_amount_reported, 0) AS settled_amount_reported,

    -- Collection trends
    COALESCE(pay.payments_due_count, 0) AS payments_due_count,
    COALESCE(pay.total_amount_due, 0) AS total_amount_due,
    COALESCE(pay.total_amount_collected, 0) AS total_amount_collected,
    ROUND(
        100.0 * COALESCE(pay.total_amount_collected, 0)
        / NULLIF(pay.total_amount_due, 0),
        2
    ) AS collection_rate_pct,

    -- Telematics trends
    COALESCE(tm.telematics_events, 0) AS telematics_events,
    COALESCE(tm.harsh_braking_events, 0) AS harsh_braking_events,
    COALESCE(tm.harsh_acceleration_events, 0) AS harsh_acceleration_events,
    tm.avg_speed_kmh

FROM all_months m
LEFT JOIN policy_monthly pm
    ON m.month_start_date = pm.month_start_date
LEFT JOIN claims_monthly cm
    ON m.month_start_date = cm.month_start_date
LEFT JOIN payments_monthly pay
    ON m.month_start_date = pay.month_start_date
LEFT JOIN telematics_monthly tm
    ON m.month_start_date = tm.month_start_date;
