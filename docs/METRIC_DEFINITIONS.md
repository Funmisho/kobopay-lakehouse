# KoboPay Metric Definitions

This document defines the business metrics used in the KoboPay Lakehouse analytical outputs. It records their calculation logic, reporting scope and interpretation to ensure consistent reporting and validation.

## 1. Bank Payment Performance

**Objective:** Measure payment reliability across financial institutions.

**Resolved transactions:** Transactions with a status of `SUCCESS` or `FAILED`.

**Formula:**

$$
\text{Failure Rate} =
\frac{\text{Failed Transactions}}
{\text{Successful Transactions} + \text{Failed Transactions}}
\times 100
$$

**Rules:**
- Group transactions by standardised bank name.
- Include only `SUCCESS` and `FAILED` transactions.
- Exclude `PENDING` and `REVERSED` transactions from the denominator.
- Exclude records without a recognised bank name from bank-level comparisons.
- Retain transaction counts alongside percentages to provide context.

**Interpretation:** A high failure rate indicates poorer observed payment reliability. A high failure count indicates a larger operational failure volume. These are different measures and should not be confused.

## 2. Bank Failure Reason Distribution

**Objective:** Identify the most common reasons for failed payments at each bank.

**Formula:**

$$
\text{Reason Share} =
\frac{\text{Failures with a Given Reason at a Bank}}
{\text{All Failures at That Bank}}
\times 100
$$

**Rules:**
- Include failed transactions with an available failure reason.
- Group by standardised bank and failure reason.
- Use the bank's total failed transaction count as the denominator.
- Retain failure reason categories and retryability indicators from the reference dataset.

**Interpretation:** This metric identifies failure patterns associated with individual banks. A high proportion of bank timeout failures may indicate an area for investigation, but does not independently establish that the bank caused the failures.

## 3. Inter-State Transfer Corridors

**Objective:** Understand movement of successful transfers between Nigerian states and identify changes in transaction activity.

**Corridor definition:**

A corridor is a unique combination of:

- Sender state
- Destination state

**Inclusion rules:**
- Transaction type must be `TRANSFER`.
- Transaction status must be `SUCCESS`.
- Both sender and destination states must be available and standardised.

**Monthly volume:**

The number of successful transfers recorded for each corridor during a reporting month.

**Daily average:**

$$
\text{Daily Average} =
\frac{\text{Monthly Transfer Volume}}
{\text{Number of Days in Reporting Period}}
$$

For this analysis:
- November: 30 days.
- December: 18 days, covering 1–18 December.

**Daily average growth:**

$$
\text{Growth Rate} =
\frac{\text{December Daily Average}-\text{November Daily Average}}
{\text{November Daily Average}}
\times 100
$$

**Absolute daily change:**

$$
\text{Daily Change} =
\text{December Daily Average}-\text{November Daily Average}
$$

**Interpretation:** Daily averages provide a more meaningful comparison than raw monthly totals because the reporting periods have different lengths. Growth percentages should be considered alongside absolute daily changes and baseline transaction volumes.

## 4. Hourly Transaction Activity

**Objective:** Identify peak transaction periods and understand changes in payment reliability throughout the day.

**Rules:**
- Convert transaction timestamps to `Africa/Lagos` local time before extracting the hour.
- Group transactions into hourly buckets from 00:00 to 23:00.
- Count all transactions when measuring hourly activity.
- Calculate hourly failure rates using resolved transactions only.

**Peak transaction hour:**

The hour with the highest total transaction count.

**Hourly failure rate:**

$$
\text{Hourly Failure Rate} =
\frac{\text{Failed Transactions in Hour}}
{\text{Successful Transactions}+\text{Failed Transactions}}
\times 100
$$

**Interpretation:** Peak volume identifies periods of greatest transaction activity. Failure rates should be interpreted alongside transaction volume because a high percentage during a low-volume hour may represent relatively few failed transactions.

## 5. Suspicious Account Screening

**Objective:** Identify wallet accounts exhibiting unusual transaction activity for further investigation.

The screening process uses transaction velocity and repeat-pattern indicators.

### Transaction velocity

Measures the number of transactions associated with an account over a day.

The implemented screening threshold is more than 16 transactions per day.

### Sustained velocity

Identifies accounts recording high-velocity activity across at least three high-activity days.

### Velocity spike

Identifies accounts exceeding the daily velocity threshold without meeting the sustained-activity condition.

### Repeat-pattern indicator

Identifies repeated transaction behaviour within a short time interval.

**Interpretation:** These rules produce investigation candidates, not confirmed fraudulent accounts. High transaction activity can also arise from legitimate business or operational behaviour.

The final screening output groups accounts into review categories, including sustained velocity, velocity spikes, repeat patterns and higher review priority.

## 6. Potential Duplicate Charges

**Objective:** Identify potentially repeated successful transactions that may have resulted in duplicate customer charges.

**Screening rules:**
- Consider successful transactions with valid monetary amounts.
- Require a non-null sender wallet identifier.
- Partition transactions by sender wallet, transaction type and transaction amount.
- Compare each transaction timestamp with the preceding transaction in its group.
- Flag subsequent transactions occurring within 60 seconds of the preceding transaction.

**Financial exposure:**

The candidate transaction amounts and associated fees are aggregated to estimate the value requiring investigation.

**Interpretation:** This is a candidate-identification heuristic, not proof of duplicate charging. Legitimate repeated transactions may satisfy the same conditions. Confirmation requires additional payment references, recipient details, idempotency information and settlement records.

## 7. Failed-but-Debited Reconciliation Exposure

**Objective:** Identify failed or pending transactions where the wallet debit indicator suggests that customer funds may have been deducted.

**Screening rules:**
- Transaction status must be `FAILED` or `PENDING`.
- `wallet_debited` must equal `Y`.
- Include valid transaction amounts when calculating monetary exposure.

**Formula:**

$$
\text{Reconciliation Exposure} =
\sum \text{Valid Amounts of Flagged Transactions}
$$

The analysis reports failed and pending transactions separately, as their operational treatment may differ.

**Interpretation:** This represents potential reconciliation exposure, not confirmed financial loss. Confirmation requires checking wallet ledgers, payment settlement records, reversals and transaction finality.

---

## Reporting Conventions

| Convention | Definition |
|---|---|
| Reporting timezone | Africa/Lagos |
| November period | 1–30 November 2026 |
| December period | 1–18 December 2026 |
| Monetary currency | Nigerian Naira (NGN) |
| Resolved payment statuses | SUCCESS and FAILED |
| Transfer corridor population | Successful TRANSFER transactions with both states available |
| Account screening | Heuristic-based investigation signals |
| Financial exposure | Amounts requiring reconciliation, not confirmed losses |
