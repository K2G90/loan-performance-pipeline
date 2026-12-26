-- LP-002 read-only model-integrity diagnostics.
-- These queries measure potential issues and do not change warehouse data.
-- Interpret results against the intended loan and monthly-performance grains.

-- 1. Is dim_loan one row per loan?
SELECT
    COUNT(*) AS dimension_rows,
    COUNT(DISTINCT loan_id) AS distinct_loan_ids,
    COUNT(*) - COUNT(DISTINCT loan_id) AS extra_dimension_rows
FROM modeled.dim_loan;

-- 2. Which loan IDs have more than one dimension row?
SELECT
    loan_id,
    COUNT(*) AS dimension_rows
FROM modeled.dim_loan
GROUP BY loan_id
HAVING COUNT(*) > 1
ORDER BY dimension_rows DESC, loan_id
LIMIT 20;

-- 3. Does the proposed loan-plus-reporting-period fact grain repeat?
-- Do not assume duplicates are invalid until the source grain is verified.
WITH loan_months AS (
    SELECT
        loan_id,
        reporting_period_key,
        COUNT(*) AS rows_per_loan_month
    FROM modeled.fact_loan_performance
    GROUP BY loan_id, reporting_period_key
)
SELECT
    COALESCE(SUM(rows_per_loan_month), 0) AS fact_rows,
    COUNT(*) AS distinct_loan_months,
    COALESCE(SUM(rows_per_loan_month - 1), 0) AS additional_loan_month_rows
FROM loan_months;

-- 4. How many fact rows and distinct loans have no matching dimension?
WITH unmatched AS (
    SELECT f.loan_id, f.reporting_period_key
    FROM modeled.fact_loan_performance AS f
    LEFT JOIN modeled.dim_loan AS d
        ON f.loan_id = d.loan_id
    WHERE d.loan_id IS NULL
)
SELECT
    COUNT(*) AS unmatched_fact_rows,
    COUNT(DISTINCT loan_id) AS unmatched_distinct_loans
FROM unmatched;

-- 5. Sample affected loans, including how many fact rows are unmatched.
SELECT
    f.loan_id,
    COUNT(*) AS unmatched_fact_rows
FROM modeled.fact_loan_performance AS f
LEFT JOIN modeled.dim_loan AS d
    ON f.loan_id = d.loan_id
WHERE d.loan_id IS NULL
GROUP BY f.loan_id
ORDER BY unmatched_fact_rows DESC, f.loan_id
LIMIT 20;

-- 6. Identify which descriptive columns vary within each loan.
-- COUNT(DISTINCT) ignores NULL, so COALESCE makes NULL its own category.
-- This is diagnostic evidence, not a decision about which attributes to keep.
SELECT
    loan_id,
    COUNT(*) AS source_rows,
    COUNT(DISTINCT COALESCE(CAST(channel AS VARCHAR), '[NULL]')) AS channel_values,
    COUNT(DISTINCT COALESCE(CAST(seller_name AS VARCHAR), '[NULL]')) AS seller_values,
    COUNT(DISTINCT COALESCE(CAST(servicer_name AS VARCHAR), '[NULL]')) AS servicer_values,
    COUNT(DISTINCT COALESCE(CAST(loan_purpose AS VARCHAR), '[NULL]')) AS loan_purpose_values,
    COUNT(DISTINCT COALESCE(CAST(property_type AS VARCHAR), '[NULL]')) AS property_type_values
FROM raw.performance_all
WHERE loan_id IS NOT NULL
GROUP BY loan_id
ORDER BY source_rows DESC, loan_id;

-- 7. Compare the current dim_loan view with the committed SELECT DISTINCT definition.
-- A mismatch can mean the stored view definition is older than modeling/star_schema.sql.
SELECT
    (SELECT COUNT(*) FROM modeled.dim_loan) AS current_dimension_rows,
    (
        SELECT COUNT(*) FROM (
            SELECT DISTINCT
                loan_id, channel, seller_name, servicer_name,
                loan_purpose, property_type
            FROM raw.performance_all
            WHERE loan_id IS NOT NULL
        ) AS distinct_loan_attributes
    ) AS rows_from_current_source_definition;
