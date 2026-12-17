# Decision Log

## D001: Exact Duplicate Transaction Handling

**Decision:** Remove exact duplicate transaction records in the Silver layer using full-row deduplication.

**Evidence:** Initial profiling of transaction batches 1 and 2 identified 310 transaction IDs appearing twice. Every duplicated ID had exactly two rows and one distinct full-row version.

**Rationale:** These are exact repeated source records, not distinct payment attempts. Deduplicating the complete row avoids arbitrarily discarding records where the same transaction ID has conflicting details.

**Bronze preservation:** Original source records remain unchanged in Bronze for traceability.

**Follow-up:** Investigate transaction IDs with conflicting records separately.

## Bank Failure Rate Definition

**Decision:** Use all bank-associated transactions for the main bank performance analysis, with a separate TRANSFER-only breakdown.

**Metric definition:**

Failure Rate = (FAILED / (SUCCESS + FAILED)) × 100

**Inclusion rules:**
- SUCCESS: included in denominator.
- FAILED: included in numerator and denominator.
- PENDING: excluded because the outcome is unresolved.
- REVERSED: excluded because it represents a reversal rather than a standard failed outcome.
- Missing bank names: excluded from bank-level comparisons but retained in Silver.

**Rationale:** This provides a broader view of bank-associated payment performance while keeping transfer-specific performance available for deeper investigation.