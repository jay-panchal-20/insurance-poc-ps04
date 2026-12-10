CREATE OR REPLACE VIEW ${catalog}.${gold_schema}.gold_customer_360 AS

WITH policy_base AS (
    SELECT
        p.policy_sk,
        p.policy_id,
        dc.customer_id,
        dv.vin,
        p.vehicle_sk,
        p.policy_status,
        p.coverage_amount,
        p.total_premium_amount,
        p.policy_start_date_sk,
        p.policy_end_date_sk
    FROM ${catalog}.${silver_schema}.fact_policy p

    INNER JOIN ${catalog}.${silver_schema}.dim_customer dc
        ON p.customer_sk = dc.customer_sk

    LEFT JOIN ${catalog}.${silver_schema}.dim_vehicle dv
        ON p.vehicle_sk = dv.vehicle_sk
       AND dv.vehicle_sk <> -1

    WHERE dc.customer_sk <> -1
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

        COUNT(DISTINCT CASE
            WHEN LOWER(TRIM(fc.claim_status)) IN ('reported', 'under investigation')
            THEN fc.claim_id
        END) AS pending_claims,

        SUM(COALESCE(fc.claim_amount, 0)) AS total_claim_amount,
        SUM(COALESCE(fc.approved_amount, 0)) AS total_approved_amount,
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
        COUNT(DISTINCT fp.payment_id) AS total_payments,

        SUM(COALESCE(fp.amount_due, 0)) AS total_amount_due,
        SUM(COALESCE(fp.amount_paid, 0)) AS total_amount_paid,

        SUM(
            GREATEST(
                COALESCE(fp.amount_due, 0) - COALESCE(fp.amount_paid, 0),
                0
            )
        ) AS outstanding_amount

    FROM ${catalog}.${silver_schema}.fact_premium_payment fp

    INNER JOIN ${catalog}.${silver_schema}.dim_policy dp
        ON fp.policy_sk = dp.policy_sk

    WHERE COALESCE(fp.is_deleted, FALSE) = FALSE
    GROUP BY dp.policy_id
),

customer_vehicles AS (
    SELECT DISTINCT
        customer_id,
        vin
    FROM policy_base
    WHERE vin IS NOT NULL
),

telematics_by_vin AS (
    SELECT
        dv.vin,
        COUNT(*) AS total_telematics_events,
        SUM(CASE WHEN t.harsh_braking = TRUE THEN 1 ELSE 0 END) AS harsh_braking_events,
        SUM(CASE WHEN t.harsh_acceleration = TRUE THEN 1 ELSE 0 END) AS harsh_acceleration_events,
        AVG(t.speed_kmh) AS avg_speed_kmh
    FROM ${catalog}.${silver_schema}.fact_telematics t
    INNER JOIN ${catalog}.${silver_schema}.dim_vehicle dv
        ON t.vehicle_sk = dv.vehicle_sk
    WHERE dv.vehicle_sk <> -1
      AND dv.vin IS NOT NULL
    GROUP BY dv.vin
),

customer_telematics_metrics AS (
    SELECT
        cv.customer_id,
        SUM(COALESCE(tv.total_telematics_events, 0)) AS total_telematics_events,
        SUM(COALESCE(tv.harsh_braking_events, 0)) AS harsh_braking_events,
        SUM(COALESCE(tv.harsh_acceleration_events, 0)) AS harsh_acceleration_events,
        ROUND(AVG(tv.avg_speed_kmh), 2) AS average_speed_kmh
    FROM customer_vehicles cv
    LEFT JOIN telematics_by_vin tv
        ON cv.vin = tv.vin
    GROUP BY cv.customer_id
),

customer_policy_metrics AS (
    SELECT
        customer_id,

        COUNT(DISTINCT policy_id) AS total_policies,

        COUNT(DISTINCT CASE
            WHEN LOWER(TRIM(policy_status)) = 'active'
            THEN policy_id
        END) AS active_policies,

        COUNT(DISTINCT CASE
            WHEN LOWER(TRIM(policy_status)) = 'expired'
            THEN policy_id
        END) AS expired_policies,

        COUNT(DISTINCT CASE
            WHEN LOWER(TRIM(policy_status)) = 'cancelled'
            THEN policy_id
        END) AS cancelled_policies,

        COUNT(DISTINCT COALESCE(vin, CAST(vehicle_sk AS STRING))) AS insured_vehicles,

        SUM(COALESCE(total_premium_amount, 0))
            AS total_premium_amount,

        AVG(total_premium_amount)
            AS average_premium_amount,

        SUM(COALESCE(coverage_amount, 0))
            AS total_coverage_amount,

        MIN(policy_start_date_sk) AS first_policy_start_date_sk,
        MAX(policy_end_date_sk) AS latest_policy_end_date_sk

    FROM policy_base
    GROUP BY customer_id
),

customer_claim_metrics AS (
    SELECT
        pb.customer_id,

        SUM(COALESCE(cb.total_claims, 0)) AS total_claims,
        SUM(COALESCE(cb.settled_claims, 0)) AS settled_claims,
        SUM(COALESCE(cb.rejected_claims, 0)) AS rejected_claims,
        SUM(COALESCE(cb.pending_claims, 0)) AS pending_claims,

        SUM(COALESCE(cb.total_claim_amount, 0))
            AS total_claim_amount,

        SUM(COALESCE(cb.total_approved_amount, 0))
            AS total_approved_amount,

        SUM(COALESCE(cb.total_settlement_amount, 0))
            AS total_settlement_amount

    FROM policy_base pb

    LEFT JOIN claim_by_policy cb
        ON pb.policy_id = cb.policy_id

    GROUP BY pb.customer_id
),

customer_payment_metrics AS (
    SELECT
        pb.customer_id,

        SUM(COALESCE(pay.total_payments, 0)) AS total_payments,

        SUM(COALESCE(pay.total_amount_due, 0))
            AS total_amount_due,

        SUM(COALESCE(pay.total_amount_paid, 0))
            AS total_amount_paid,

        SUM(COALESCE(pay.outstanding_amount, 0))
            AS outstanding_amount

    FROM policy_base pb

    LEFT JOIN payment_by_policy pay
        ON pb.policy_id = pay.policy_id

    GROUP BY pb.customer_id
)

SELECT
    -- Customer profile
    dc.customer_id,
    dc.customer_name,
    dc.date_of_birth,
    CAST(FLOOR(MONTHS_BETWEEN(CURRENT_DATE(), dc.date_of_birth) / 12) AS INT)
        AS customer_age_years,
    dc.gender,
    dc.phone,
    dc.email,
    dc.city,
    dc.state,

    -- Policy metrics
    COALESCE(pm.total_policies, 0) AS total_policies,
    COALESCE(pm.active_policies, 0) AS active_policies,
    COALESCE(pm.expired_policies, 0) AS expired_policies,
    COALESCE(pm.cancelled_policies, 0) AS cancelled_policies,
    COALESCE(pm.insured_vehicles, 0) AS insured_vehicles,

    COALESCE(pm.total_premium_amount, 0)
        AS total_premium_amount,

    COALESCE(pm.average_premium_amount, 0)
        AS average_premium_amount,

    COALESCE(pm.total_coverage_amount, 0)
        AS total_coverage_amount,

    first_policy_date.full_date AS first_policy_start_date,
    latest_policy_date.full_date AS latest_policy_end_date,
    DATEDIFF(latest_policy_date.full_date, first_policy_date.full_date)
        AS customer_tenure_days,

    -- Claim metrics
    COALESCE(cm.total_claims, 0) AS total_claims,
    COALESCE(cm.settled_claims, 0) AS settled_claims,
    COALESCE(cm.rejected_claims, 0) AS rejected_claims,
    COALESCE(cm.pending_claims, 0) AS pending_claims,

    COALESCE(cm.total_claim_amount, 0)
        AS total_claim_amount,

    COALESCE(cm.total_approved_amount, 0)
        AS total_approved_amount,

    COALESCE(cm.total_settlement_amount, 0)
        AS total_settlement_amount,

    -- Payment metrics
    COALESCE(pay.total_payments, 0) AS total_payments,

    COALESCE(pay.total_amount_due, 0)
        AS total_amount_due,

    COALESCE(pay.total_amount_paid, 0)
        AS total_amount_paid,

    COALESCE(pay.outstanding_amount, 0)
        AS outstanding_amount,

    -- Telematics safety metrics
    COALESCE(tm.total_telematics_events, 0) AS total_telematics_events,
    COALESCE(tm.harsh_braking_events, 0) AS harsh_braking_events,
    COALESCE(tm.harsh_acceleration_events, 0) AS harsh_acceleration_events,
    tm.average_speed_kmh,

    -- Customer-level ratios & value
    ROUND(
        100.0 * COALESCE(cm.total_settlement_amount, 0)
        / NULLIF(cm.total_claim_amount, 0),
        2
    ) AS settlement_to_claim_amount_pct,

    ROUND(
        100.0 * COALESCE(pay.total_amount_paid, 0)
        / NULLIF(pay.total_amount_due, 0),
        2
    ) AS premium_collection_rate_pct,

    ROUND(
        100.0 * COALESCE(cm.total_claim_amount, 0)
        / NULLIF(pm.total_premium_amount, 0),
        2
    ) AS claims_to_premium_ratio_pct,

    ROUND(
        100.0 * COALESCE(cm.total_settlement_amount, 0)
        / NULLIF(pm.total_premium_amount, 0),
        2
    ) AS settled_loss_ratio_pct,

    ROUND(
        COALESCE(pm.total_premium_amount, 0) - COALESCE(cm.total_settlement_amount, 0),
        2
    ) AS net_underwriting_margin,

    CASE
        WHEN COALESCE(cm.total_claim_amount, 0) > COALESCE(pm.total_premium_amount, 0)
          OR (COALESCE(tm.harsh_braking_events, 0) + COALESCE(tm.harsh_acceleration_events, 0)) >= 10
        THEN 'HIGH'
        WHEN COALESCE(cm.total_claims, 0) > 0
          OR COALESCE(pay.outstanding_amount, 0) > 0
        THEN 'MEDIUM'
        ELSE 'LOW'
    END AS customer_risk_segment

FROM ${catalog}.${silver_schema}.dim_customer dc

LEFT JOIN customer_policy_metrics pm
    ON dc.customer_id = pm.customer_id

LEFT JOIN customer_claim_metrics cm
    ON dc.customer_id = cm.customer_id

LEFT JOIN customer_payment_metrics pay
    ON dc.customer_id = pay.customer_id

LEFT JOIN customer_telematics_metrics tm
    ON dc.customer_id = tm.customer_id

LEFT JOIN ${catalog}.${silver_schema}.dim_date first_policy_date
    ON pm.first_policy_start_date_sk = first_policy_date.date_sk

LEFT JOIN ${catalog}.${silver_schema}.dim_date latest_policy_date
    ON pm.latest_policy_end_date_sk = latest_policy_date.date_sk

WHERE dc.is_current = TRUE
  AND dc.customer_sk <> -1;
