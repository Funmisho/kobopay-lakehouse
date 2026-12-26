# Decision Log

## Summary

| ID | Area | Layer | Decision |
|---|---|---|---|
| [D001](#d001-separate-ingestion-with-a-unified-bronze-view) | Ingestion | Bronze | Ingest CSV and JSONL separately, then expose a unified view |
| [D002](#d002-preserve-raw-records-in-bronze) | Ingestion | Bronze | Preserve raw records unchanged |
| [D003](#d003-field-standardisation-and-transaction-deduplication) | Data quality | Silver | Standardise fields, then deduplicate |
| [D004](#d004-reference-integrity-and-ownership-validation) | Data quality | Silver | Validate wallet references and ownership |
| [D005](#d005-lagos-local-reporting-time) | Reporting | Silver/Gold | Report in Africa/Lagos local time |
| [D006](#d006-bank-failure-rate-definition) | Metrics | Gold | Define bank failure rate |
| [D007](#d007-corridor-growth-comparison) | Metrics | Gold | Compare corridor growth using daily averages |
| [D008](#d008-account-velocity-screening) | Risk | Gold | Screen accounts by daily transaction velocity |

---

## Bronze Layer

### D001: Separate Ingestion with a Unified Bronze View

**Decision:** Ingest CSV and JSONL transaction batches through separate Auto Loader streaming tables. Expose a unified Bronze materialized view using `unionByName` with `allowMissingColumns=True`.

**Rationale:** The source batches use different file formats and may not share identical schemas. Separate ingestion preserves source-format visibility, while the unified view gives downstream layers a consistent interface.

### D002: Preserve Raw Records in Bronze

**Decision:** Keep original source records unchanged in Bronze, including duplicates and conflicting records.

**Rationale:** This supports traceability and lets Silver logic be revised without re-ingesting.

---

## Silver Layer

### D003: Field Standardisation and Transaction Deduplication

**Decision:** Standardise (canonicalise) transaction fields first, then remove exact duplicates using full-row deduplication on the standardised business columns, rather than relying solely on `txn_id`.

**Evidence:** Initial profiling of batches 1 and 2 found 310 transaction IDs appearing twice. Each had exactly two rows and one distinct full-row version, so they were exact repeats rather than separate payment attempts.

**Rationale:**

- The source contains repeated transactions across batches, and equivalent records can have inconsistent raw representations. Canonicalisation lets equivalent records be identified.
- Deduplicating on the complete row avoids arbitrarily discarding records where the same `txn_id` has conflicting details.

**Follow-up:** Investigate transaction IDs with conflicting records separately.

### D004: Reference Integrity and Ownership Validation

**Decision:** Validate sender wallet references against the wallet reference dataset, and compare the transaction sender ID with the registered wallet owner. Classify missing wallet and user references separately from ownership mismatches.

**Rationale:** A valid wallet reference does not establish that the sender owns the wallet.

**Validation:**

- The wallet reference contains 5,406 rows and 5,406 unique wallet IDs.
- Silver contains 216,087 transactions, including 540 with missing wallet references.

### D005: Lagos-Local Timestamp Interpretation

**Decision:** Interpret all transaction timestamps as Lagos local time (`Africa/Lagos`, UTC+1). Parse timestamps containing explicit timezone offsets according to their supplied offsets, and interpret timestamps without offsets as Lagos local time.

**Evidence:** The source contains four timestamp formats across 217,815 records. All 217,815 records successfully parsed during validation, with no unparsed timestamps. ISO timestamps inspected included explicit `+01:00` offsets.

**Implementation:**
- Configure the Lakeflow pipeline Spark session timezone as `Africa/Lagos`.
- Apply consistent parsing rules in the notebook and pipeline.
- Derive reporting dates, hours and monthly periods directly from the parsed timestamp.
- Avoid additional UTC-to-Lagos conversion after parsing.

**Rationale:** The case study specifies WAT as the reporting timezone. Applying an additional timezone conversion to timestamps already interpreted as Lagos local time can shift reporting hours and dates incorrectly.

---

## Reporting and Analysis

### D006: Bank Failure Rate Definition

**Decision:** Use all bank-associated transactions for the main bank performance analysis, with a separate TRANSFER-only breakdown.

**Metric:**

```text
Failure Rate = FAILED / (SUCCESS + FAILED) × 100
```

| Status / Condition | Treatment | Reason |
|---|---|---|
| SUCCESS | Denominator | Resolved outcome |
| FAILED | Numerator and denominator | Resolved outcome |
| PENDING | Excluded | Outcome unresolved |
| REVERSED | Excluded | A reversal, not a standard failed outcome |
| Missing bank name | Excluded from bank-level comparisons, retained in Silver | Cannot be attributed to a bank |

**Rationale:** This gives a broader view of bank-associated payment performance while keeping transfer-specific performance available for deeper investigation.

### D007: Corridor Growth Comparison

**Decision:** Compare November and December using daily averages rather than raw monthly totals.

**Calculation:** November uses 30 days and December uses 18 days, reflecting the reporting period through 18 December 2026.

**Scope:** Transfer corridor analysis includes successful TRANSFER transactions with valid sender and destination states.

**Rationale:** Monthly totals are not comparable because the periods differ in length.

**Caveat:** Percentage growth from very small November baselines can mislead. Interpret corridor growth alongside transaction volume and absolute daily-average change.

### D008: Account Velocity Screening

**Decision:** Use daily transaction velocity as a heuristic for selecting accounts for review. Flag accounts with more than 16 transactions per day, distinguishing:

- **Sustained activity:** at least three high-velocity days
- **Isolated spikes:** fewer than three high-velocity days

**Caveat:** These are screening indicators, not proof of fraud. Thresholds are analytical assumptions and should be validated against operational outcomes.

---

## Reporting Assumptions

- PENDING and REVERSED transactions are excluded from resolved-payment failure rates.
- All reporting hours, dates and monthly periods use Africa/Lagos local time.
- November and December volumes are compared using daily averages (30 and 18 days).
- Suspicious-activity and duplicate-charge indicators are screening signals, not proof of fraud or confirmed financial loss.
- Failed-but-debited amounts represent reconciliation exposure, not confirmed losses.

---

