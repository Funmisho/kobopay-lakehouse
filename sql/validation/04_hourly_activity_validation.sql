
-- ============================================================
-- 04. HOURLY ACTIVITY VALIDATION
-- Source: kobopay.silver.transactions
-- Reporting timezone: Africa/Lagos
-- ============================================================

-- CHECK 1: Transaction volume by hour
SELECT
    HOUR(
        FROM_UTC_TIMESTAMP(created_at, 'Africa/Lagos')
    ) AS transaction_hour,
    COUNT(*) AS total_transactions
FROM kobopay.silver.transactions
GROUP BY 1
ORDER BY 1;

-- CHECK 2: Success and failure rates by hour
SELECT
    HOUR(
        FROM_UTC_TIMESTAMP(created_at, 'Africa/Lagos')
    ) AS transaction_hour,
    COUNT(*) AS total_transactions,
    SUM(CASE WHEN status = 'SUCCESS' THEN 1 ELSE 0 END)
        AS successful_transactions,
    SUM(CASE WHEN status = 'FAILED' THEN 1 ELSE 0 END)
        AS failed_transactions,
    SUM(CASE WHEN status IN ('SUCCESS', 'FAILED') THEN 1 ELSE 0 END)
        AS resolved_transactions,
    ROUND(
        100.0 * SUM(CASE WHEN status = 'FAILED' THEN 1 ELSE 0 END)
        / NULLIF(
            SUM(CASE WHEN status IN ('SUCCESS', 'FAILED') THEN 1 ELSE 0 END),
            0
        ),
        2
    ) AS failure_rate_pct
FROM kobopay.silver.transactions
GROUP BY 1
ORDER BY 1;

-- CHECK 3: Identify the busiest transaction hour
SELECT
    HOUR(
        FROM_UTC_TIMESTAMP(created_at, 'Africa/Lagos')
    ) AS transaction_hour,
    COUNT(*) AS total_transactions
FROM kobopay.silver.transactions
GROUP BY 1
ORDER BY total_transactions DESC
LIMIT 5;

-- CHECK 4: Evening peak window (19:00–21:59)
SELECT
    COUNT(*) AS evening_transactions,
    ROUND(
        COUNT(*) * 100.0 /
        (SELECT COUNT(*) FROM kobopay.silver.transactions),
        2
    ) AS share_of_all_transactions
FROM kobopay.silver.transactions
WHERE HOUR(
    FROM_UTC_TIMESTAMP(created_at, 'Africa/Lagos')
) BETWEEN 19 AND 21;
