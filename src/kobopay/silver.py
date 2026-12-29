
from pyspark.sql import DataFrame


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
