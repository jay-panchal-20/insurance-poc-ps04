CREATE OR REPLACE VIEW ${catalog}.${gold_schema}.gold_vehicle_360 AS

WITH vehicle_mapping AS (
    SELECT
        vehicle_sk,
        vin
    FROM ${catalog}.${silver_schema}.dim_vehicle
    WHERE vehicle_sk <> -1
      AND vin IS NOT NULL
),

policy_base AS (
    SELECT
        p.policy_sk,
        p.policy_id,
        p.vehicle_sk,
        vm.vin,
        dc.customer_id,
        p.policy_status,
        p.coverage_amount,
        p.total_premium_amount
    FROM ${catalog}.${silver_schema}.fact_policy p

    INNER JOIN vehicle_mapping vm
        ON p.vehicle_sk = vm.vehicle_sk

    LEFT JOIN ${catalog}.${silver_schema}.dim_customer dc
        ON p.customer_sk = dc.customer_sk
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
            WHEN LOWER(TRIM(fc.claim_status))
                IN ('reported', 'under investigation')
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

policy_metrics AS (
    SELECT
        vin,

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

        COUNT(DISTINCT customer_id) AS total_customers,

        SUM(COALESCE(coverage_amount, 0)) AS total_coverage_amount,
        SUM(COALESCE(total_premium_amount, 0)) AS total_premium_amount,

        AVG(total_premium_amount) AS average_premium_amount

    FROM policy_base
    GROUP BY vin
),

claim_metrics AS (
    SELECT
        pb.vin,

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

    GROUP BY pb.vin
),

payment_metrics AS (
    SELECT
        pb.vin,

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

    GROUP BY pb.vin
),

telematics_metrics AS (
    SELECT
        vm.vin,

        COUNT(*) AS total_telematics_events,
        COUNT(DISTINCT t.event_date_sk) AS active_telematics_days,

        ROUND(AVG(t.speed_kmh), 2) AS average_speed_kmh,
        MAX(t.speed_kmh) AS maximum_speed_kmh,

        SUM(
            CASE WHEN t.harsh_braking = TRUE THEN 1 ELSE 0 END
        ) AS harsh_braking_events,

        SUM(
            CASE WHEN t.harsh_acceleration = TRUE THEN 1 ELSE 0 END
        ) AS harsh_acceleration_events,

        SUM(
            CASE WHEN t.speed_kmh > 100 THEN 1 ELSE 0 END
        ) AS high_speed_events,

        MIN(t.event_timestamp) AS first_telematics_event,
        MAX(t.event_timestamp) AS latest_telematics_event

    FROM ${catalog}.${silver_schema}.fact_telematics t

    INNER JOIN vehicle_mapping vm
        ON t.vehicle_sk = vm.vehicle_sk

    GROUP BY vm.vin
)

SELECT
    -- Current vehicle profile
    v.vehicle_sk,
    v.vin,
    v.make,
    v.model,
    v.year,
    (YEAR(CURRENT_DATE()) - v.year) AS vehicle_age_years,
    v.vehicle_type,
    v.fuel,
    v.color,
    v.license_plate,

    -- Policy metrics
    COALESCE(pm.total_policies, 0) AS total_policies,
    COALESCE(pm.active_policies, 0) AS active_policies,
    COALESCE(pm.expired_policies, 0) AS expired_policies,
    COALESCE(pm.cancelled_policies, 0) AS cancelled_policies,
    COALESCE(pm.total_customers, 0) AS total_customers,

    COALESCE(pm.total_coverage_amount, 0)
        AS total_coverage_amount,

    COALESCE(pm.total_premium_amount, 0)
        AS total_premium_amount,

    COALESCE(pm.average_premium_amount, 0)
        AS average_premium_amount,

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

    -- Premium payment metrics
    COALESCE(pay.total_payments, 0) AS total_payments,

    COALESCE(pay.total_amount_due, 0)
        AS total_amount_due,

    COALESCE(pay.total_amount_paid, 0)
        AS total_amount_paid,

    COALESCE(pay.outstanding_amount, 0)
        AS outstanding_amount,

    -- Telematics metrics
    COALESCE(tm.total_telematics_events, 0)
        AS total_telematics_events,

    COALESCE(tm.active_telematics_days, 0)
        AS active_telematics_days,

    tm.average_speed_kmh,
    tm.maximum_speed_kmh,

    COALESCE(tm.harsh_braking_events, 0)
        AS harsh_braking_events,

    COALESCE(tm.harsh_acceleration_events, 0)
        AS harsh_acceleration_events,

    COALESCE(tm.high_speed_events, 0)
        AS high_speed_events,

    tm.first_telematics_event,
    tm.latest_telematics_event,

    -- Vehicle risk & profitability ratios
    ROUND(
        100.0 * (
            COALESCE(tm.harsh_braking_events, 0)
            + COALESCE(tm.harsh_acceleration_events, 0)
        ) / NULLIF(tm.total_telematics_events, 0),
        2
    ) AS harsh_events_per_100_events,

    ROUND(
        100.0 * COALESCE(cm.total_claim_amount, 0)
        / NULLIF(pm.total_premium_amount, 0),
        2
    ) AS claims_to_premium_ratio_pct,

    ROUND(
        100.0 * COALESCE(cm.total_settlement_amount, 0)
        / NULLIF(pm.total_premium_amount, 0),
        2
    ) AS settled_loss_ratio_pct

FROM ${catalog}.${silver_schema}.dim_vehicle v

LEFT JOIN policy_metrics pm
    ON v.vin = pm.vin

LEFT JOIN claim_metrics cm
    ON v.vin = cm.vin

LEFT JOIN payment_metrics pay
    ON v.vin = pay.vin

LEFT JOIN telematics_metrics tm
    ON v.vin = tm.vin

WHERE v.is_current = TRUE
  AND v.vehicle_sk <> -1;
