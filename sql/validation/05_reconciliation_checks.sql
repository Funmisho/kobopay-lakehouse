-- ============================================================
-- 05. FINANCIAL RECONCILIATION VALIDATION
-- Source: kobopay.silver_pipeline.transactions
-- ============================================================

-- CHECK 1: Potential duplicate transaction candidates
-- Rule: Same wallet, transaction type and amount,
-- with consecutive transactions occurring within 60 seconds.
WITH ordered_transactions AS (
    SELECT
        txn_id,
        sender_wallet_id,
        sender_user_id,
        txn_type,
        amount_ngn,
        fee_ngn,
        created_at,
        LAG(created_at) OVER (
            PARTITION BY sender_wallet_id, txn_type, amount_ngn
            ORDER BY created_at
        ) AS previous_transaction_time
    FROM kobopay.silver_pipeline.transactions
    WHERE status = 'SUCCESS'
      AND amount_ngn > 0
      AND sender_wallet_id IS NOT NULL
),
duplicate_candidates AS (
    SELECT *
    FROM ordered_transactions
    WHERE previous_transaction_time IS NOT NULL
      AND TIMESTAMPDIFF(
          SECOND,
          previous_transaction_time,
          created_at
      ) BETWEEN 0 AND 60
)
SELECT
    COUNT(*) AS candidate_transactions,
    COUNT(DISTINCT sender_user_id) AS affected_customers,
    COUNT(DISTINCT sender_wallet_id) AS affected_wallets,
    SUM(amount_ngn) AS candidate_amount_ngn,
    SUM(COALESCE(fee_ngn, 0)) AS candidate_fees_ngn
FROM duplicate_candidates;

-- CHECK 2: Failed transactions with wallet debit indicators
SELECT
    COUNT(*) AS flagged_transactions,
    COUNT(DISTINCT sender_user_id) AS affected_customers,
    SUM(
        CASE WHEN amount_ngn > 0
             THEN amount_ngn ELSE 0 END
    ) AS valid_amount_exposure_ngn,
    SUM(
        CASE WHEN amount_ngn > 0
             THEN 1 ELSE 0 END
    ) AS valid_amount_records
FROM kobopay.silver_pipeline.transactions
WHERE status = 'FAILED'
  AND UPPER(TRIM(wallet_debited)) = 'Y';

-- CHECK 3: Pending transactions with wallet debit indicators
SELECT
    COUNT(*) AS flagged_transactions,
    COUNT(DISTINCT sender_user_id) AS affected_customers,
    SUM(
        CASE WHEN amount_ngn > 0
             THEN amount_ngn ELSE 0 END
    ) AS valid_amount_exposure_ngn,
    SUM(
        CASE WHEN amount_ngn > 0
             THEN 1 ELSE 0 END
    ) AS valid_amount_records
FROM kobopay.silver_pipeline.transactions
WHERE status = 'PENDING'
  AND UPPER(TRIM(wallet_debited)) = 'Y';

-- CHECK 4: Combined reconciliation exposure
SELECT
    COUNT(*) AS flagged_transactions,
    COUNT(DISTINCT sender_user_id) AS affected_customers,
    SUM(
        CASE WHEN amount_ngn > 0
             THEN amount_ngn ELSE 0 END
    ) AS valid_amount_exposure_ngn
FROM kobopay.silver_pipeline.transactions
WHERE status IN ('FAILED', 'PENDING')
  AND UPPER(TRIM(wallet_debited)) = 'Y';

-- CHECK 5: Review invalid amounts among flagged transactions
SELECT
    status,
    COUNT(*) AS flagged_transactions,
    SUM(
        CASE WHEN amount_ngn IS NULL
             THEN 1 ELSE 0 END
    ) AS missing_amounts,
    SUM(
        CASE WHEN amount_ngn = 0
             THEN 1 ELSE 0 END
    ) AS zero_amounts,
    SUM(
        CASE WHEN amount_ngn < 0
             THEN 1 ELSE 0 END
    ) AS negative_amounts
FROM kobopay.silver_pipeline.transactions
WHERE status IN ('FAILED', 'PENDING')
  AND UPPER(TRIM(wallet_debited)) = 'Y'
GROUP BY status
ORDER BY status;


SELECT 'Bronze' AS layer, COUNT(*) AS row_count
FROM kobopay.bronze_pipeline.transactions

UNION ALL

SELECT 'Silver', COUNT(*)
FROM kobopay.silver_pipeline.transactions;