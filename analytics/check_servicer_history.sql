-- LP-002: Inspect the observed month-by-month servicer assignments for one sample loan.
-- Read-only diagnostic. Reporting month is not proof of an exact servicing transfer date.
WITH monthly_history AS (
    SELECT
        loan_id,
        monthly_reporting_period,
        TRY_STRPTIME(
            LPAD(CAST(monthly_reporting_period AS VARCHAR), 6, '0'),
            '%m%Y'
        ) AS reporting_month,
        servicer_name
    FROM raw.performance_all
    WHERE loan_id = 100829595540
),
ordered_history AS (
    SELECT
        loan_id,
        reporting_month,
        servicer_name,
        LAG(servicer_name) OVER (
            PARTITION BY loan_id
            ORDER BY reporting_month
        ) AS previous_servicer,
        ROW_NUMBER() OVER (
            PARTITION BY loan_id
            ORDER BY reporting_month
        ) AS month_number
    FROM monthly_history
)
SELECT
    loan_id,
    reporting_month,
    previous_servicer,
    servicer_name AS observed_servicer
FROM ordered_history
WHERE month_number = 1
   OR previous_servicer IS DISTINCT FROM servicer_name
ORDER BY reporting_month;
