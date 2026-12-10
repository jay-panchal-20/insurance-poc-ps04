CREATE OR REPLACE VIEW ${catalog}.${gold_schema}.gold_regional_performance_kpis AS

WITH policy_base AS (
    SELECT
        p.policy_id,
        dr.region_id,
        p.vehicle_sk,
        dv.vin,
        p.policy_status,
        p.coverage_amount,
        p.total_premium_amount
    FROM ${catalog}.${silver_schema}.fact_policy p
    INNER JOIN ${catalog}.${silver_schema}.dim_region dr
        ON p.region_sk = dr.region_sk
    LEFT JOIN ${catalog}.${silver_schema}.dim_vehicle dv
        ON p.vehicle_sk = dv.vehicle_sk
       AND dv.vehicle_sk <> -1
    WHERE dr.region_sk <> -1
),

claim_by_policy AS (
    SELECT
        dp.policy_id,
        COUNT(DISTINCT fc.claim_id) AS total_claims,
        COUNT(DISTINCT CASE
            WHEN LOWER(TRIM(fc.claim_status)) = 'settled'
            THEN fc.claim_id
        END) AS settled_claims,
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
        SUM(COALESCE(fp.amount_paid, 0)) AS total_amount_paid,
        SUM(
            GREATEST(COALESCE(fp.amount_due, 0) - COALESCE(fp.amount_paid, 0), 0)
        ) AS outstanding_amount
    FROM ${catalog}.${silver_schema}.fact_premium_payment fp
    INNER JOIN ${catalog}.${silver_schema}.dim_policy dp
        ON fp.policy_sk = dp.policy_sk
    WHERE COALESCE(fp.is_deleted, FALSE) = FALSE
    GROUP BY dp.policy_id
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

region_vehicles AS (
    SELECT DISTINCT
        region_id,
        vin
    FROM policy_base
    WHERE vin IS NOT NULL
),

region_telematics AS (
    SELECT
        rv.region_id,
        SUM(COALESCE(tv.total_telematics_events, 0)) AS total_telematics_events,
        SUM(COALESCE(tv.harsh_braking_events, 0)) AS harsh_braking_events,
        SUM(COALESCE(tv.harsh_acceleration_events, 0)) AS harsh_acceleration_events,
        ROUND(AVG(tv.avg_speed_kmh), 2) AS avg_speed_kmh
    FROM region_vehicles rv
    LEFT JOIN telematics_by_vin tv
        ON rv.vin = tv.vin
    GROUP BY rv.region_id
),

region_metrics AS (
    SELECT
        pb.region_id,
        COUNT(DISTINCT pb.policy_id) AS total_policies,
        COUNT(DISTINCT CASE
            WHEN LOWER(TRIM(pb.policy_status)) = 'active'
            THEN pb.policy_id
        END) AS active_policies,
        COUNT(DISTINCT CASE
            WHEN LOWER(TRIM(pb.policy_status)) = 'cancelled'
            THEN pb.policy_id
        END) AS cancelled_policies,
        COALESCE(SUM(pb.total_premium_amount), 0) AS total_premium_amount,
        COALESCE(AVG(pb.total_premium_amount), 0) AS average_premium_amount,
        COALESCE(SUM(pb.coverage_amount), 0) AS total_coverage_amount,
        SUM(COALESCE(cb.total_claims, 0)) AS total_claims,
        SUM(COALESCE(cb.settled_claims, 0)) AS settled_claims,
        SUM(COALESCE(cb.total_claim_amount, 0)) AS total_claim_amount,
        SUM(COALESCE(cb.total_settlement_amount, 0)) AS total_settlement_amount,
        SUM(COALESCE(pay.total_amount_due, 0)) AS total_amount_due,
        SUM(COALESCE(pay.total_amount_paid, 0)) AS total_amount_paid,
        SUM(COALESCE(pay.outstanding_amount, 0)) AS outstanding_amount
    FROM policy_base pb
    LEFT JOIN claim_by_policy cb
        ON pb.policy_id = cb.policy_id
    LEFT JOIN payment_by_policy pay
        ON pb.policy_id = pay.policy_id
    GROUP BY pb.region_id
)

SELECT
    dr.region_id,
    dr.region_name,
    dr.zone,
    dr.state,
    dr.city,

    -- Policy & premium metrics
    COALESCE(rm.total_policies, 0) AS total_policies,
    COALESCE(rm.active_policies, 0) AS active_policies,
    COALESCE(rm.cancelled_policies, 0) AS cancelled_policies,
    COALESCE(rm.total_premium_amount, 0) AS total_premium_amount,
    ROUND(COALESCE(rm.average_premium_amount, 0), 2) AS average_premium_amount,
    COALESCE(rm.total_coverage_amount, 0) AS total_coverage_amount,

    -- Claims & loss ratio
    COALESCE(rm.total_claims, 0) AS total_claims,
    COALESCE(rm.settled_claims, 0) AS settled_claims,
    COALESCE(rm.total_claim_amount, 0) AS total_claim_amount,
    COALESCE(rm.total_settlement_amount, 0) AS total_settlement_amount,

    ROUND(
        100.0 * COALESCE(rm.total_claims, 0) / NULLIF(rm.total_policies, 0),
        2
    ) AS claims_per_100_policies,

    ROUND(
        100.0 * COALESCE(rm.total_claim_amount, 0) / NULLIF(rm.total_premium_amount, 0),
        2
    ) AS claims_to_premium_ratio_pct,

    ROUND(
        100.0 * COALESCE(rm.total_settlement_amount, 0) / NULLIF(rm.total_premium_amount, 0),
        2
    ) AS settled_loss_ratio_pct,

    -- Collections
    COALESCE(rm.total_amount_due, 0) AS total_amount_due,
    COALESCE(rm.total_amount_paid, 0) AS total_amount_paid,
    COALESCE(rm.outstanding_amount, 0) AS outstanding_amount,

    ROUND(
        100.0 * COALESCE(rm.total_amount_paid, 0) / NULLIF(rm.total_amount_due, 0),
        2
    ) AS premium_collection_rate_pct,

    -- Telematics
    COALESCE(rt.total_telematics_events, 0) AS total_telematics_events,
    COALESCE(rt.harsh_braking_events, 0) AS harsh_braking_events,
    COALESCE(rt.harsh_acceleration_events, 0) AS harsh_acceleration_events,
    rt.avg_speed_kmh

FROM ${catalog}.${silver_schema}.dim_region dr
LEFT JOIN region_metrics rm
    ON dr.region_id = rm.region_id
LEFT JOIN region_telematics rt
    ON dr.region_id = rt.region_id
WHERE dr.is_current = TRUE
  AND dr.region_sk <> -1;
