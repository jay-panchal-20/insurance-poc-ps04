CREATE OR REPLACE VIEW ${catalog}.${gold_schema}.gold_executive_summary_kpis AS

WITH policy_kpi AS (
    SELECT
        COUNT(DISTINCT policy_id) AS total_policies,
        COUNT(DISTINCT CASE
            WHEN LOWER(TRIM(policy_status)) = 'active'
            THEN policy_id
        END) AS active_policies,
        COALESCE(SUM(total_premium_amount), 0) AS total_premium_amount,
        COALESCE(SUM(coverage_amount), 0) AS total_coverage_amount,
        ROUND(COALESCE(AVG(total_premium_amount), 0), 2) AS average_premium_amount
    FROM ${catalog}.${silver_schema}.fact_policy
),

claim_kpi AS (
    SELECT
        COUNT(DISTINCT claim_id) AS total_claims,
        COUNT(DISTINCT CASE
            WHEN LOWER(TRIM(claim_status)) = 'settled'
            THEN claim_id
        END) AS settled_claims,
        COUNT(DISTINCT CASE
            WHEN LOWER(TRIM(claim_status)) IN ('reported', 'under investigation')
            THEN claim_id
        END) AS pending_claims,
        COUNT(DISTINCT CASE
            WHEN LOWER(TRIM(claim_status)) = 'rejected'
            THEN claim_id
        END) AS rejected_claims,
        COALESCE(SUM(claim_amount), 0) AS total_claim_amount,
        COALESCE(SUM(approved_amount), 0) AS total_approved_amount,
        COALESCE(SUM(settlement_amount), 0) AS total_settlement_amount
    FROM ${catalog}.${silver_schema}.fact_claim
    WHERE COALESCE(is_deleted, FALSE) = FALSE
),

payment_kpi AS (
    SELECT
        COUNT(DISTINCT payment_id) AS total_payments,
        COALESCE(SUM(amount_due), 0) AS total_amount_due,
        COALESCE(SUM(amount_paid), 0) AS total_amount_collected,
        COALESCE(
            SUM(GREATEST(COALESCE(amount_due, 0) - COALESCE(amount_paid, 0), 0)),
            0
        ) AS total_outstanding_amount,
        SUM(
            CASE
                WHEN LOWER(TRIM(payment_status)) = 'overdue'
                THEN 1 ELSE 0
            END
        ) AS overdue_payments
    FROM ${catalog}.${silver_schema}.fact_premium_payment
    WHERE COALESCE(is_deleted, FALSE) = FALSE
),

telematics_kpi AS (
    SELECT
        COUNT(*) AS total_telematics_events,
        COUNT(DISTINCT vehicle_sk) AS active_telematics_vehicles,
        ROUND(AVG(speed_kmh), 2) AS avg_fleet_speed_kmh,
        SUM(CASE WHEN harsh_braking = TRUE THEN 1 ELSE 0 END) AS harsh_braking_events,
        SUM(CASE WHEN harsh_acceleration = TRUE THEN 1 ELSE 0 END) AS harsh_acceleration_events,
        SUM(CASE WHEN speed_kmh > 100 THEN 1 ELSE 0 END) AS high_speed_events
    FROM ${catalog}.${silver_schema}.fact_telematics
)

SELECT
    -- Portfolio KPIs
    p.total_policies,
    p.active_policies,
    p.total_premium_amount,
    p.total_coverage_amount,
    p.average_premium_amount,
    ROUND(100.0 * p.active_policies / NULLIF(p.total_policies, 0), 2)
        AS active_policy_rate_pct,

    -- Claims KPIs
    c.total_claims,
    c.settled_claims,
    c.pending_claims,
    c.rejected_claims,
    c.total_claim_amount,
    c.total_approved_amount,
    c.total_settlement_amount,
    ROUND(100.0 * c.total_claims / NULLIF(p.total_policies, 0), 2)
        AS claims_per_100_policies,

    -- Loss ratio & underwriting margin
    ROUND(100.0 * c.total_claim_amount / NULLIF(p.total_premium_amount, 0), 2)
        AS claims_to_premium_ratio_pct,
    ROUND(100.0 * c.total_settlement_amount / NULLIF(p.total_premium_amount, 0), 2)
        AS settled_loss_ratio_pct,
    ROUND(p.total_premium_amount - c.total_settlement_amount, 2)
        AS net_underwriting_margin,

    -- Collections KPIs
    pay.total_payments,
    pay.total_amount_due,
    pay.total_amount_collected,
    pay.total_outstanding_amount,
    pay.overdue_payments,
    ROUND(100.0 * pay.total_amount_collected / NULLIF(pay.total_amount_due, 0), 2)
        AS premium_collection_rate_pct,

    -- Telematics fleet safety KPIs
    t.total_telematics_events,
    t.active_telematics_vehicles,
    t.avg_fleet_speed_kmh,
    t.harsh_braking_events,
    t.harsh_acceleration_events,
    t.high_speed_events,
    ROUND(
        100.0 * (t.harsh_braking_events + t.harsh_acceleration_events)
        / NULLIF(t.total_telematics_events, 0),
        2
    ) AS harsh_events_per_100_events,
    ROUND(100.0 * t.high_speed_events / NULLIF(t.total_telematics_events, 0), 2)
        AS high_speed_event_rate_pct

FROM policy_kpi p
CROSS JOIN claim_kpi c
CROSS JOIN payment_kpi pay
CROSS JOIN telematics_kpi t;
