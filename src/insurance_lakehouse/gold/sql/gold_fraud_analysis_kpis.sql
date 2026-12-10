CREATE OR REPLACE VIEW ${catalog}.${gold_schema}.gold_fraud_analysis_kpis AS

WITH policy_vehicle AS (
    SELECT
        p.policy_id,
        p.policy_sk,
        p.vehicle_sk,
        p.coverage_amount,
        start_dt.full_date AS policy_start_date,
        end_dt.full_date AS policy_end_date
    FROM ${catalog}.${silver_schema}.fact_policy p
    LEFT JOIN ${catalog}.${silver_schema}.dim_date start_dt
        ON p.policy_start_date_sk = start_dt.date_sk
    LEFT JOIN ${catalog}.${silver_schema}.dim_date end_dt
        ON p.policy_end_date_sk = end_dt.date_sk
),

telematics_daily AS (
    SELECT
        vehicle_sk,
        event_date_sk,
        COUNT(*) AS telematics_event_count,
        MAX(speed_kmh) AS max_speed_kmh,

        SUM(
            CASE WHEN harsh_braking = TRUE THEN 1 ELSE 0 END
        ) AS harsh_braking_events,

        SUM(
            CASE WHEN harsh_acceleration = TRUE THEN 1 ELSE 0 END
        ) AS harsh_acceleration_events

    FROM ${catalog}.${silver_schema}.fact_telematics
    GROUP BY
        vehicle_sk,
        event_date_sk
),

claim_analysis AS (
    SELECT
        c.claim_id,
        c.policy_sk,
        dp.policy_id,
        pv.vehicle_sk,

        c.incident_date_sk,
        inc_dt.full_date AS incident_date,
        rep_dt.full_date AS reported_date,
        pv.policy_start_date,
        pv.policy_end_date,

        DATEDIFF(rep_dt.full_date, inc_dt.full_date) AS days_to_report,
        DATEDIFF(inc_dt.full_date, pv.policy_start_date) AS days_since_policy_start,

        COUNT(*) OVER (PARTITION BY dp.policy_id) AS policy_claim_count,

        c.claim_type,
        c.claim_category,
        c.claim_status,

        c.claim_amount,
        c.approved_amount,
        c.settlement_amount,
        pv.coverage_amount,

        COALESCE(t.telematics_event_count, 0)
            AS telematics_event_count,

        t.max_speed_kmh,

        COALESCE(t.harsh_braking_events, 0)
            AS harsh_braking_events,

        COALESCE(t.harsh_acceleration_events, 0)
            AS harsh_acceleration_events

    FROM ${catalog}.${silver_schema}.fact_claim c

    INNER JOIN ${catalog}.${silver_schema}.dim_policy dp
        ON c.policy_sk = dp.policy_sk

    LEFT JOIN policy_vehicle pv
        ON dp.policy_id = pv.policy_id

    LEFT JOIN ${catalog}.${silver_schema}.dim_date inc_dt
        ON c.incident_date_sk = inc_dt.date_sk

    LEFT JOIN ${catalog}.${silver_schema}.dim_date rep_dt
        ON c.reported_date_sk = rep_dt.date_sk

    LEFT JOIN telematics_daily t
        ON pv.vehicle_sk = t.vehicle_sk
        AND c.incident_date_sk = t.event_date_sk

    WHERE COALESCE(c.is_deleted, FALSE) = FALSE
),

risk_indicators AS (
    SELECT
        *,

        -- Claim amount exceeds policy coverage
        CASE
            WHEN claim_amount IS NOT NULL
             AND coverage_amount IS NOT NULL
             AND claim_amount > coverage_amount
            THEN 1 ELSE 0
        END AS claim_exceeds_coverage_flag,

        -- Approved amount exceeds claimed amount
        CASE
            WHEN approved_amount IS NOT NULL
             AND claim_amount IS NOT NULL
             AND approved_amount > claim_amount
            THEN 1 ELSE 0
        END AS approved_exceeds_claim_flag,

        -- Settlement amount exceeds approved amount
        CASE
            WHEN settlement_amount IS NOT NULL
             AND approved_amount IS NOT NULL
             AND settlement_amount > approved_amount
            THEN 1 ELSE 0
        END AS settlement_exceeds_approved_flag,

        -- Settlement recorded for a claim not marked settled
        CASE
            WHEN COALESCE(settlement_amount, 0) > 0
             AND LOWER(TRIM(claim_status)) <> 'settled'
            THEN 1 ELSE 0
        END AS settlement_status_mismatch_flag,

        -- Telematics behavior on the incident date
        CASE
            WHEN harsh_braking_events > 0
            THEN 1 ELSE 0
        END AS harsh_braking_flag,

        CASE
            WHEN harsh_acceleration_events > 0
            THEN 1 ELSE 0
        END AS harsh_acceleration_flag,

        CASE
            WHEN COALESCE(max_speed_kmh, 0) > 120
            THEN 1 ELSE 0
        END AS high_speed_incident_flag,

        -- Claim reported more than 30 days after incident (or before incident)
        CASE
            WHEN days_to_report IS NOT NULL
             AND (days_to_report > 30 OR days_to_report < 0)
            THEN 1 ELSE 0
        END AS late_reporting_flag,

        -- Incident occurred within first 30 days of policy inception
        CASE
            WHEN days_since_policy_start IS NOT NULL
             AND days_since_policy_start BETWEEN 0 AND 30
            THEN 1 ELSE 0
        END AS early_policy_claim_flag,

        -- Incident date outside policy coverage window
        CASE
            WHEN incident_date IS NOT NULL
             AND (
                 (policy_start_date IS NOT NULL AND incident_date < policy_start_date)
                 OR (policy_end_date IS NOT NULL AND incident_date > policy_end_date)
             )
            THEN 1 ELSE 0
        END AS outside_coverage_period_flag,

        -- Multiple claims filed against the same policy
        CASE
            WHEN policy_claim_count >= 2
            THEN 1 ELSE 0
        END AS repeat_claim_policy_flag

    FROM claim_analysis
),

scored_claims AS (
    SELECT
        claim_id,
        policy_sk,
        policy_id,
        vehicle_sk,
        incident_date_sk,
        incident_date,
        reported_date,
        days_to_report,
        days_since_policy_start,
        policy_claim_count,

        claim_type,
        claim_category,
        claim_status,

        claim_amount,
        approved_amount,
        settlement_amount,
        coverage_amount,

        telematics_event_count,
        max_speed_kmh,
        harsh_braking_events,
        harsh_acceleration_events,

        claim_exceeds_coverage_flag,
        approved_exceeds_claim_flag,
        settlement_exceeds_approved_flag,
        settlement_status_mismatch_flag,
        harsh_braking_flag,
        harsh_acceleration_flag,
        high_speed_incident_flag,
        late_reporting_flag,
        early_policy_claim_flag,
        outside_coverage_period_flag,
        repeat_claim_policy_flag,

        (
            claim_exceeds_coverage_flag
            + approved_exceeds_claim_flag
            + settlement_exceeds_approved_flag
            + settlement_status_mismatch_flag
            + harsh_braking_flag
            + harsh_acceleration_flag
            + high_speed_incident_flag
            + late_reporting_flag
            + early_policy_claim_flag
            + outside_coverage_period_flag
            + repeat_claim_policy_flag
        ) AS risk_indicator_count

    FROM risk_indicators
)

SELECT
    *,
    CASE
        WHEN risk_indicator_count >= 4 THEN 'CRITICAL'
        WHEN risk_indicator_count >= 2 THEN 'HIGH'
        WHEN risk_indicator_count = 1 THEN 'MEDIUM'
        ELSE 'LOW'
    END AS fraud_risk_tier
FROM scored_claims;
