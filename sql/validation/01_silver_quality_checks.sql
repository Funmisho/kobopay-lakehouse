-- ============================================================
-- 01. SILVER DATA QUALITY VALIDATION
-- Table: kobopay.silver_pipeline.transactions
-- ============================================================


-- CHECK 1: Core record integrity

SELECT
    COUNT(*) AS total_records,
    COUNT(DISTINCT txn_id) AS unique_transactions,
    SUM(CASE WHEN txn_id IS NULL THEN 1 ELSE 0 END) AS missing_txn_ids,
    SUM(CASE WHEN created_at IS NULL THEN 1 ELSE 0 END) AS missing_timestamps
FROM kobopay.silver_pipeline.transactions;


-- CHECK 2: Duplicate transaction identifiers

SELECT
    txn_id,
    COUNT(*) AS occurrences
FROM kobopay.silver_pipeline.transactions
GROUP BY txn_id
HAVING COUNT(*) > 1
ORDER BY occurrences DESC;


-- CHECK 3: Transaction status validity

SELECT
    status,
    COUNT(*) AS transaction_count
FROM kobopay.silver_pipeline.transactions
GROUP BY status
ORDER BY transaction_count DESC;

SELECT
    COUNT(*) AS invalid_status_records
FROM kobopay.silver_pipeline.transactions
WHERE status IS NULL
   OR status NOT IN ('SUCCESS', 'FAILED', 'PENDING', 'REVERSED');


-- CHECK 4: Amount quality

SELECT
    amount_quality,
    COUNT(*) AS record_count
FROM kobopay.silver_pipeline.transactions
GROUP BY amount_quality
ORDER BY record_count DESC;


-- CHECK 5: Missing standardised bank information

SELECT
    COUNT(*) AS total_records,
    SUM(
        CASE
            WHEN bank_name_clean IS NULL
              OR TRIM(bank_name_clean) = ''
            THEN 1 ELSE 0
        END
    ) AS missing_bank_names
FROM kobopay.silver_pipeline.transactions;


-- CHECK 6: Wallet reference quality

SELECT
    reference_quality,
    COUNT(*) AS transaction_count,
    COUNT(DISTINCT sender_wallet_id) AS distinct_wallets
FROM kobopay.silver_pipeline.transactions
GROUP BY reference_quality
ORDER BY transaction_count DESC;


-- CHECK 7: Wallet ownership integrity

SELECT
    ownership_quality,
    COUNT(*) AS transaction_count,
    COUNT(DISTINCT sender_user_id) AS distinct_sender_users
FROM kobopay.silver_pipeline.transactions
GROUP BY ownership_quality
ORDER BY transaction_count DESC;


-- CHECK 8: Failure reason enrichment

SELECT
    COUNT(*) AS total_transactions,
    SUM(
        CASE
            WHEN failure_reason_code IS NOT NULL THEN 1
            ELSE 0
        END
    ) AS transactions_with_reason_code,
    SUM(
        CASE
            WHEN failure_reason_code IS NOT NULL
             AND failure_reason_description IS NOT NULL
            THEN 1 ELSE 0
        END
    ) AS transactions_with_description,
    SUM(
        CASE
            WHEN failure_reason_code IS NOT NULL
             AND failure_reason_description IS NULL
            THEN 1 ELSE 0
        END
    ) AS unmatched_reason_codes
FROM kobopay.silver_pipeline.transactions;
