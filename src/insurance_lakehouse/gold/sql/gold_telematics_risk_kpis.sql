CREATE OR REPLACE VIEW ${catalog}.${gold_schema}.gold_telematics_risk_kpis AS

WITH vehicle_mapping AS (
    SELECT
        vehicle_sk,
        vin
    FROM ${catalog}.${silver_schema}.dim_vehicle
    WHERE vehicle_sk <> -1
      AND vin IS NOT NULL
),

telematics_agg AS (
    SELECT
        vm.vin,
        COUNT(*) AS total_events,
        COUNT(DISTINCT t.event_date_sk) AS active_driving_days,
        ROUND(AVG(t.speed_kmh), 2) AS avg_speed_kmh,
        MAX(t.speed_kmh) AS max_speed_kmh,
        ROUND(PERCENTILE_APPROX(t.speed_kmh, 0.95), 2) AS p95_speed_kmh,
        SUM(CASE WHEN t.harsh_braking = TRUE THEN 1 ELSE 0 END) AS harsh_braking_events,
        SUM(CASE WHEN t.harsh_acceleration = TRUE THEN 1 ELSE 0 END) AS harsh_acceleration_events,
        SUM(CASE WHEN t.speed_kmh > 100 THEN 1 ELSE 0 END) AS high_speed_events,
        SUM(CASE WHEN d.is_weekend = TRUE THEN 1 ELSE 0 END) AS weekend_events,
        MIN(t.event_timestamp) AS first_event_timestamp,
        MAX(t.event_timestamp) AS latest_event_timestamp
    FROM ${catalog}.${silver_schema}.fact_telematics t
    INNER JOIN vehicle_mapping vm
        ON t.vehicle_sk = vm.vehicle_sk
    LEFT JOIN ${catalog}.${silver_schema}.dim_date d
        ON t.event_date_sk = d.date_sk
    GROUP BY vm.vin
),

claim_by_policy AS (
    SELECT
        dp.policy_id,
        COUNT(DISTINCT fc.claim_id) AS total_claims,
        SUM(COALESCE(fc.claim_amount, 0)) AS total_claim_amount
    FROM ${catalog}.${silver_schema}.fact_claim fc
    INNER JOIN ${catalog}.${silver_schema}.dim_policy dp
        ON fc.policy_sk = dp.policy_sk
    WHERE COALESCE(fc.is_deleted, FALSE) = FALSE
    GROUP BY dp.policy_id
),

claims_by_vin AS (
    SELECT
        vm.vin,
        SUM(COALESCE(cb.total_claims, 0)) AS total_claims,
        SUM(COALESCE(cb.total_claim_amount, 0)) AS total_claim_amount
    FROM ${catalog}.${silver_schema}.fact_policy p
    INNER JOIN vehicle_mapping vm
        ON p.vehicle_sk = vm.vehicle_sk
    LEFT JOIN claim_by_policy cb
        ON p.policy_id = cb.policy_id
    GROUP BY vm.vin
),

risk_scored AS (
    SELECT
        v.vin,
        v.make,
        v.model,
        v.year,
        v.vehicle_type,
        v.fuel,

        ta.total_events,
        ta.active_driving_days,
        ta.avg_speed_kmh,
        ta.max_speed_kmh,
        ta.p95_speed_kmh,
        ta.harsh_braking_events,
        ta.harsh_acceleration_events,
        ta.high_speed_events,
        ta.weekend_events,
        ta.first_event_timestamp,
        ta.latest_event_timestamp,

        COALESCE(cv.total_claims, 0) AS total_claims,
        COALESCE(cv.total_claim_amount, 0) AS total_claim_amount,

        ROUND(
            100.0 * (ta.harsh_braking_events + ta.harsh_acceleration_events)
            / NULLIF(ta.total_events, 0),
            2
        ) AS harsh_events_per_100_events,

        ROUND(
            100.0 * ta.high_speed_events / NULLIF(ta.total_events, 0),
            2
        ) AS high_speed_rate_pct,

        ROUND(
            LEAST(
                100.0,
                GREATEST(
                    0.0,
                    (
                        (100.0 * (ta.harsh_braking_events + ta.harsh_acceleration_events) / NULLIF(ta.total_events, 0)) * 2.0
                        + (100.0 * ta.high_speed_events / NULLIF(ta.total_events, 0)) * 1.5
                        + (CASE WHEN COALESCE(ta.max_speed_kmh, 0) > 120 THEN 15.0 ELSE 0.0 END)
                    )
                )
            ),
            2
        ) AS driving_risk_score

    FROM ${catalog}.${silver_schema}.dim_vehicle v
    INNER JOIN telematics_agg ta
        ON v.vin = ta.vin
    LEFT JOIN claims_by_vin cv
        ON v.vin = cv.vin
    WHERE v.is_current = TRUE
      AND v.vehicle_sk <> -1
)

SELECT
    *,
    CASE
        WHEN driving_risk_score >= 70 THEN 'SEVERE_RISK'
        WHEN driving_risk_score >= 40 THEN 'HIGH_RISK'
        WHEN driving_risk_score >= 15 THEN 'MODERATE_RISK'
        ELSE 'LOW_RISK'
    END AS risk_segment
FROM risk_scored;
