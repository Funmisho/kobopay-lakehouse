-- ============================================================
-- 02. BANK PERFORMANCE VALIDATION
-- Source: kobopay.silver_pipeline.transactions
-- ============================================================

-- CHECK 1: Overall payment reliability by bank
SELECT
    bank_name_clean AS bank_name,
    COUNT(*) AS resolved_transactions,
    SUM(CASE WHEN status = 'SUCCESS' THEN 1 ELSE 0 END)
        AS successful_transactions,
    SUM(CASE WHEN status = 'FAILED' THEN 1 ELSE 0 END)
        AS failed_transactions,
    ROUND(
        100.0 * SUM(CASE WHEN status = 'FAILED' THEN 1 ELSE 0 END)
        / NULLIF(COUNT(*), 0),
        2
    ) AS failure_rate_pct
FROM kobopay.silver_pipeline.transactions
WHERE status IN ('SUCCESS', 'FAILED')
  AND bank_name_clean IS NOT NULL
  AND TRIM(bank_name_clean) <> ''
GROUP BY bank_name_clean
ORDER BY failure_rate_pct DESC;


-- CHECK 2: Failure reason distribution by bank
WITH bank_failures AS (
    SELECT
        bank_name_clean,
        failure_reason_code,
        COUNT(*) AS failure_count
    FROM kobopay.silver_pipeline.transactions
    WHERE status = 'FAILED'
      AND bank_name_clean IS NOT NULL
      AND TRIM(bank_name_clean) <> ''
      AND failure_reason_code IS NOT NULL
    GROUP BY bank_name_clean, failure_reason_code
)
SELECT
    bank_name_clean AS bank_name,
    failure_reason_code,
    failure_count,
    SUM(failure_count) OVER (
        PARTITION BY bank_name_clean
    ) AS bank_total_failures,
    ROUND(
        100.0 * failure_count
        / NULLIF(
            SUM(failure_count) OVER (
                PARTITION BY bank_name_clean
            ),
            0
        ),
        2
    ) AS reason_share_pct
FROM bank_failures
ORDER BY bank_name, failure_count DESC;


-- CHECK 3: Overall failure volume and failure rate

SELECT
    COUNT(*) AS resolved_transactions,
    SUM(CASE WHEN status = 'SUCCESS' THEN 1 ELSE 0 END)
        AS successful_transactions,
    SUM(CASE WHEN status = 'FAILED' THEN 1 ELSE 0 END)
        AS failed_transactions,
    ROUND(
        100.0 * SUM(CASE WHEN status = 'FAILED' THEN 1 ELSE 0 END)
        / NULLIF(COUNT(*), 0),
        2
    ) AS overall_failure_rate_pct
FROM kobopay.silver_pipeline.transactions
WHERE status IN ('SUCCESS', 'FAILED');
