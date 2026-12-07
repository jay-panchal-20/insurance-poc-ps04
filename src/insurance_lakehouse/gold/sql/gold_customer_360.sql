
CREATE OR REPLACE VIEW ${catalog}.${gold_schema}.gold_customer_360 AS

WITH policy_base AS (
    SELECT
        p.policy_sk,
        p.policy_id,
        dc.customer_id,
        p.vehicle_sk,
        p.policy_status,
        p.coverage_amount,
        p.total_premium_amount,
        p.policy_start_date_sk,
        p.policy_end_date_sk
    FROM ${catalog}.${silver_schema}.fact_policy p

    INNER JOIN ${catalog}.${silver_schema}.dim_customer dc
        ON p.customer_sk = dc.customer_sk
),

claim_by_policy AS (
    SELECT
        policy_sk,
        COUNT(DISTINCT claim_id) AS total_claims,

        COUNT(DISTINCT CASE
            WHEN LOWER(TRIM(claim_status)) = 'settled'
            THEN claim_id
        END) AS settled_claims,

        COUNT(DISTINCT CASE
            WHEN LOWER(TRIM(claim_status)) = 'rejected'
            THEN claim_id
        END) AS rejected_claims,

        COUNT(DISTINCT CASE
            WHEN LOWER(TRIM(claim_status)) IN ('reported', 'under investigation')
            THEN claim_id
        END) AS pending_claims,

        SUM(COALESCE(claim_amount, 0)) AS total_claim_amount,
        SUM(COALESCE(approved_amount, 0)) AS total_approved_amount,
        SUM(COALESCE(settlement_amount, 0)) AS total_settlement_amount

    FROM ${catalog}.${silver_schema}.fact_claim
    WHERE COALESCE(is_deleted, FALSE) = FALSE
    GROUP BY policy_sk
),

payment_by_policy AS (
    SELECT
        policy_sk,
        COUNT(DISTINCT payment_id) AS total_payments,

        SUM(COALESCE(amount_due, 0)) AS total_amount_due,
        SUM(COALESCE(amount_paid, 0)) AS total_amount_paid,

        SUM(
            GREATEST(
                COALESCE(amount_due, 0) - COALESCE(amount_paid, 0),
                0
            )
        ) AS outstanding_amount

    FROM ${catalog}.${silver_schema}.fact_premium_payment
    WHERE COALESCE(is_deleted, FALSE) = FALSE
    GROUP BY policy_sk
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

        COUNT(DISTINCT vehicle_sk) AS insured_vehicles,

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
        ON pb.policy_sk = cb.policy_sk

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
        ON pb.policy_sk = pay.policy_sk

    GROUP BY pb.customer_id
)

SELECT
    -- Customer profile
    dc.customer_id,
    dc.customer_name,
    dc.date_of_birth,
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

    -- Customer-level ratios
    ROUND(
        100.0 * COALESCE(cm.total_settlement_amount, 0)
        / NULLIF(cm.total_claim_amount, 0),
        2
    ) AS settlement_to_claim_amount_pct,

    ROUND(
        100.0 * COALESCE(pay.total_amount_paid, 0)
        / NULLIF(pay.total_amount_due, 0),
        2
    ) AS premium_collection_rate_pct

FROM ${catalog}.${silver_schema}.dim_customer dc

LEFT JOIN customer_policy_metrics pm
    ON dc.customer_id = pm.customer_id

LEFT JOIN customer_claim_metrics cm
    ON dc.customer_id = cm.customer_id

LEFT JOIN customer_payment_metrics pay
    ON dc.customer_id = pay.customer_id

LEFT JOIN ${catalog}.${silver_schema}.dim_date first_policy_date
    ON pm.first_policy_start_date_sk = first_policy_date.date_sk

LEFT JOIN ${catalog}.${silver_schema}.dim_date latest_policy_date
    ON pm.latest_policy_end_date_sk = latest_policy_date.date_sk

WHERE dc.is_current = TRUE;
