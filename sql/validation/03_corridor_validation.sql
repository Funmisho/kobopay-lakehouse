
-- ============================================================
-- 03. TRANSFER CORRIDOR VALIDATION
-- Source: kobopay.silver.transactions
-- Reporting timezone: Africa/Lagos
-- ============================================================


-- CHECK 1: Monthly successful transfer volume

SELECT
    DATE_FORMAT(
        FROM_UTC_TIMESTAMP(created_at, 'Africa/Lagos'),
        'yyyy-MM'
    ) AS reporting_month,
    COUNT(*) AS successful_transfers
FROM kobopay.silver.transactions
WHERE txn_type = 'TRANSFER'
  AND status = 'SUCCESS'
  AND sender_state_clean IS NOT NULL
  AND dest_state_clean IS NOT NULL
GROUP BY 1
ORDER BY 1;

-- CHECK 2: Top transfer corridors by monthly volume

SELECT
    DATE_FORMAT(
        FROM_UTC_TIMESTAMP(created_at, 'Africa/Lagos'),
        'yyyy-MM'
    ) AS reporting_month,
    sender_state_clean,
    dest_state_clean AS destination_state,
    COUNT(*) AS transfer_count
FROM kobopay.silver.transactions
WHERE txn_type = 'TRANSFER'
  AND status = 'SUCCESS'
  AND sender_state_clean IS NOT NULL
  AND dest_state_clean IS NOT NULL
GROUP BY 1, 2, 3
ORDER BY reporting_month, transfer_count DESC;


-- CHECK 3: November vs December daily-average comparison
WITH corridor_monthly AS (
    SELECT
        sender_state_clean,
        dest_state_clean AS destination_state,
        DATE_FORMAT(
            FROM_UTC_TIMESTAMP(created_at, 'Africa/Lagos'),
            'yyyy-MM'
        ) AS reporting_month,
        COUNT(*) AS monthly_volume
    FROM kobopay.silver.transactions
    WHERE txn_type = 'TRANSFER'
      AND status = 'SUCCESS'
      AND sender_state_clean IS NOT NULL
      AND dest_state_clean IS NOT NULL
      AND FROM_UTC_TIMESTAMP(created_at, 'Africa/Lagos')
          >= TIMESTAMP '2026-11-01 00:00:00'
      AND FROM_UTC_TIMESTAMP(created_at, 'Africa/Lagos')
          < TIMESTAMP '2026-12-19 00:00:00'
    GROUP BY 1, 2, 3
),
corridor_comparison AS (
    SELECT
        sender_state_clean,
        destination_state,
        SUM(
            CASE WHEN reporting_month = '2026-11'
                 THEN monthly_volume ELSE 0 END
        ) AS november_volume,
        SUM(
            CASE WHEN reporting_month = '2026-12'
                 THEN monthly_volume ELSE 0 END
        ) AS december_volume
    FROM corridor_monthly
    GROUP BY 1, 2
)
SELECT
    sender_state_clean,
    destination_state,
    november_volume,
    december_volume,
    ROUND(november_volume / 30.0, 2)
        AS november_daily_average,
    ROUND(december_volume / 18.0, 2)
        AS december_daily_average,
    ROUND(
        (
            (december_volume / 18.0)
            - (november_volume / 30.0)
        ) / NULLIF(november_volume / 30.0, 0) * 100,
        2
    ) AS daily_average_growth_pct,
    ROUND(
        (december_volume / 18.0)
        - (november_volume / 30.0),
        2
    ) AS absolute_daily_change
FROM corridor_comparison
WHERE november_volume > 0
  AND december_volume > 0
ORDER BY daily_average_growth_pct DESC;
