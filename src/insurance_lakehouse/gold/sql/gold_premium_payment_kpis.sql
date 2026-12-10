CREATE OR REPLACE VIEW ${catalog}.${gold_schema}.gold_premium_payment_kpis
AS

WITH payment_data AS (

    SELECT
        payment_id,
        amount_due,
        amount_paid,
        payment_status,
        installment_number,
        due_date.full_date AS due_date,
        payment_date.full_date AS payment_date

    FROM ${catalog}.${silver_schema}.fact_premium_payment p

    LEFT JOIN ${catalog}.${silver_schema}.dim_date due_date
        ON p.due_date_sk = due_date.date_sk

    LEFT JOIN ${catalog}.${silver_schema}.dim_date payment_date
        ON p.payment_date_sk = payment_date.date_sk

    WHERE COALESCE(p.is_deleted, false) = false

),

payment_summary AS (

    SELECT

        COUNT(*) AS total_payment_records,

        COUNT(DISTINCT payment_id) AS unique_payments,

        COALESCE(SUM(amount_due), 0)
            AS total_amount_due,

        COALESCE(SUM(amount_paid), 0)
            AS total_amount_collected,

        COALESCE(
            SUM(
                GREATEST(
                    COALESCE(amount_due, 0)
                    - COALESCE(amount_paid, 0),
                    0
                )
            ),
            0
        ) AS total_outstanding_amount,

        SUM(
            CASE
                WHEN LOWER(TRIM(payment_status)) = 'paid'
                THEN 1 ELSE 0
            END
        ) AS paid_payments,

        SUM(
            CASE
                WHEN LOWER(TRIM(payment_status)) = 'pending'
                THEN 1 ELSE 0
            END
        ) AS pending_payments,

        SUM(
            CASE
                WHEN LOWER(TRIM(payment_status)) = 'overdue'
                THEN 1 ELSE 0
            END
        ) AS overdue_payments,

        SUM(
            CASE
                WHEN amount_paid > 0
                     AND amount_paid < amount_due
                THEN 1 ELSE 0
            END
        ) AS partially_paid_payments,

        SUM(
            CASE
                WHEN COALESCE(amount_paid, 0) = 0
                     AND amount_due > 0
                THEN 1 ELSE 0
            END
        ) AS unpaid_payments,

        SUM(
            CASE
                WHEN due_date < CURRENT_DATE()
                     AND GREATEST(
                         COALESCE(amount_due, 0)
                         - COALESCE(amount_paid, 0),
                         0
                     ) > 0
                THEN 1 ELSE 0
            END
        ) AS date_based_overdue_payments,

        SUM(
            CASE
                WHEN payment_date IS NOT NULL
                 AND due_date IS NOT NULL
                 AND payment_date <= due_date
                 AND COALESCE(amount_paid, 0) >= COALESCE(amount_due, 0)
                THEN 1 ELSE 0
            END
        ) AS on_time_payments,

        SUM(
            CASE
                WHEN payment_date IS NOT NULL
                 AND due_date IS NOT NULL
                 AND payment_date > due_date
                THEN 1 ELSE 0
            END
        ) AS late_payments,

        ROUND(
            AVG(
                CASE
                    WHEN payment_date IS NOT NULL
                     AND due_date IS NOT NULL
                     AND payment_date > due_date
                    THEN DATEDIFF(payment_date, due_date)
                END
            ),
            2
        ) AS avg_late_payment_delay_days

    FROM payment_data

)

SELECT

    *,

    ROUND(
        100.0 * total_amount_collected
        / NULLIF(total_amount_due, 0),
        2
    ) AS collection_rate_pct,

    ROUND(
        100.0 * total_outstanding_amount
        / NULLIF(total_amount_due, 0),
        2
    ) AS outstanding_rate_pct,

    ROUND(
        100.0 * on_time_payments
        / NULLIF(on_time_payments + late_payments, 0),
        2
    ) AS on_time_payment_rate_pct

FROM payment_summary;
