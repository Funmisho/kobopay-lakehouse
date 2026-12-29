from pyspark.sql import DataFrame
from pyspark.sql import functions as F


BUSINESS_COLUMNS = [
    "txn_id",
    "sender_wallet_id",
    "sender_user_id",
    "txn_type",
    "amount_ngn",
    "fee_ngn",
    "bank_name_clean",
    "dest_state_clean",
    "channel",
    "status",
    "failure_reason_code",
    "wallet_debited",
    "created_at",
]


def deduplicate_transactions(df: DataFrame) -> DataFrame:
    """Remove duplicate transactions using the established business columns."""
    return df.dropDuplicates(BUSINESS_COLUMNS)


def enrich_wallet_reference(
    transactions_df: DataFrame,
    wallets_df: DataFrame
) -> DataFrame:
    """Enrich transactions with wallet reference data."""

    return (
        transactions_df.alias("t")
        .join(
            wallets_df.select(
                "wallet_id",
                "user_id",
                "wallet_type",
                "wallet_status"
            ).alias("w"),
            F.col("t.sender_wallet_id") == F.col("w.wallet_id"),
            "left"
        )
        .select(
            "t.*",
            F.col("w.wallet_id").alias("matched_wallet_id"),
            F.col("w.user_id").alias("wallet_owner_user_id"),
            F.col("w.wallet_type").alias("wallet_type"),
            F.col("w.wallet_status").alias("wallet_status")
        )
        .withColumn(
            "reference_quality",
            F.when(
                F.col("matched_wallet_id").isNull(),
                "MISSING_WALLET"
            ).otherwise("VALID_WALLET")
        )
    )


def enrich_user_reference(
    transactions_df: DataFrame,
    users_df: DataFrame
) -> DataFrame:
    """Enrich transactions with registered wallet owner details."""

    users_df = users_df.dropDuplicates(["user_id"])

    return (
        transactions_df.alias("t")
        .join(
            users_df.alias("u"),
            F.col("t.wallet_owner_user_id") == F.col("u.user_id"),
            "left"
        )
        .select(
            "t.*",
            F.col("u.full_name").alias("wallet_owner_full_name"),
            F.col("u.state").alias("wallet_owner_state"),
            F.col("u.kyc_tier").alias("wallet_owner_kyc_tier"),
            F.col("u.account_status").alias("wallet_owner_account_status")
        )
    )


def classify_ownership_quality(df: DataFrame) -> DataFrame:
    """Classify transaction ownership using wallet and user references."""

    return df.withColumn(
        "ownership_quality",
        F.when(
            F.col("matched_wallet_id").isNull(),
            "MISSING_WALLET"
        )
        .when(
            F.col("sender_user_id").isNull() |
            F.col("wallet_owner_user_id").isNull(),
            "MISSING_USER_ID"
        )
        .when(
            F.col("sender_user_id") != F.col("wallet_owner_user_id"),
            "OWNERSHIP_MISMATCH"
        )
        .otherwise("VALID_OWNERSHIP")
    )

def enrich_failure_reason_reference(
    transactions_df: DataFrame,
    reasons_df: DataFrame
) -> DataFrame:
    """Enrich transactions with failure reason definitions."""

    return (
        transactions_df.alias("t")
        .join(
            F.broadcast(reasons_df).alias("r"),
            F.col("t.failure_reason_code") == F.col("r.reason_code"),
            "left"
        )
        .select(
            "t.*",
            F.col("r.reason_description").alias(
                "failure_reason_description"
            ),
            F.col("r.reason_category").alias("failure_category"),
            F.col("r.is_retryable").alias("is_retryable")
        )
    )

