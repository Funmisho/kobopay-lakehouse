-- ============================================================
-- 01. SILVER DATA QUALITY VALIDATION
-- Source: kobopay.silver.transactions
-- ============================================================


-- CHECK 1: Record count and transaction ID uniqueness

SELECT
    COUNT(*) AS total_records,
    COUNT(DISTINCT txn_id) AS unique_transactions,
    SUM(CASE WHEN txn_id IS NULL THEN 1 ELSE 0 END) AS missing_txn_ids,
    SUM(CASE WHEN created_at IS NULL THEN 1 ELSE 0 END) AS missing_timestamps
FROM kobopay.silver.transactions;


-- CHECK 2: Duplicate transaction identifiers

SELECT
    txn_id,
    COUNT(*) AS occurrences
FROM kobopay.silver.transactions
GROUP BY txn_id
HAVING COUNT(*) > 1
ORDER BY occurrences DESC;


-- CHECK 3: Transaction status distribution

SELECT
    status,
    COUNT(*) AS transaction_count
FROM kobopay.silver.transactions
GROUP BY status
ORDER BY transaction_count DESC;


-- CHECK 4: Amount quality

SELECT
    CASE
        WHEN amount_ngn IS NULL THEN 'MISSING_AMOUNT'
        WHEN amount_ngn = 0 THEN 'ZERO_AMOUNT'
        WHEN amount_ngn < 0 THEN 'NEGATIVE_AMOUNT'
        ELSE 'VALID'
    END AS amount_quality,
    COUNT(*) AS record_count
FROM kobopay.silver.transactions
GROUP BY 1
ORDER BY record_count DESC;


-- CHECK 5: Missing bank information

SELECT
    COUNT(*) AS total_records,
    SUM(
        CASE
            WHEN bank_name_clean IS NULL OR TRIM(bank_name_clean) = ''
            THEN 1 ELSE 0
        END
    ) AS missing_bank_names
FROM kobopay.silver.transactions;