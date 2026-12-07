
CREATE OR REPLACE VIEW ${catalog}.${gold_schema}.gold_fraud_analysis_kpis AS

WITH policy_vehicle AS (
    SELECT
        policy_sk,
        vehicle_sk,
        coverage_amount
    FROM ${catalog}.${silver_schema}.fact_policy
),

telematics_daily AS (
    SELECT
        vehicle_sk,
        event_date_sk,
        COUNT(*) AS telematics_event_count,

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
        pv.vehicle_sk,

        c.incident_date_sk,
        d.full_date AS incident_date,

        c.claim_type,
        c.claim_category,
        c.claim_status,

        c.claim_amount,
        c.approved_amount,
        c.settlement_amount,
        pv.coverage_amount,

        COALESCE(t.telematics_event_count, 0)
            AS telematics_event_count,

        COALESCE(t.harsh_braking_events, 0)
            AS harsh_braking_events,

        COALESCE(t.harsh_acceleration_events, 0)
            AS harsh_acceleration_events

    FROM ${catalog}.${silver_schema}.fact_claim c

    LEFT JOIN policy_vehicle pv
        ON c.policy_sk = pv.policy_sk

    LEFT JOIN ${catalog}.${silver_schema}.dim_date d
        ON c.incident_date_sk = d.date_sk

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
        END AS harsh_acceleration_flag

    FROM claim_analysis
)

SELECT
    claim_id,
    policy_sk,
    vehicle_sk,
    incident_date_sk,
    incident_date,

    claim_type,
    claim_category,
    claim_status,

    claim_amount,
    approved_amount,
    settlement_amount,
    coverage_amount,

    telematics_event_count,
    harsh_braking_events,
    harsh_acceleration_events,

    claim_exceeds_coverage_flag,
    approved_exceeds_claim_flag,
    settlement_exceeds_approved_flag,
    settlement_status_mismatch_flag,
    harsh_braking_flag,
    harsh_acceleration_flag,

    (
        claim_exceeds_coverage_flag
        + approved_exceeds_claim_flag
        + settlement_exceeds_approved_flag
        + settlement_status_mismatch_flag
        + harsh_braking_flag
        + harsh_acceleration_flag
    ) AS risk_indicator_count

FROM risk_indicators;
