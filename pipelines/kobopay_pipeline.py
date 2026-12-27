from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# CONFIGURATION
CATALOG = "kobopay"

SOURCE_PATH = "/Volumes/kobopay/raw/landing/transactions"
REFERENCE_PATH = "/Volumes/kobopay/raw/landing/reference"

# Bronze
BRONZE_CSV = "kobopay.bronze_pipeline.transactions_csv"
BRONZE_JSON = "kobopay.bronze_pipeline.transactions_json"
BRONZE = "kobopay.bronze_pipeline.transactions"

USERS_REFERENCE = "kobopay.bronze_pipeline.users_reference"
WALLETS_REFERENCE = "kobopay.bronze_pipeline.wallets_reference"
FAILURE_REASONS_REFERENCE = "kobopay.bronze_pipeline.failure_reasons_reference"

# Silver
SILVER = "kobopay.silver_pipeline.transactions"

# Gold
GOLD_BANK_PERFORMANCE = "kobopay.gold_pipeline.bank_performance"
GOLD_BANK_FAILURE_REASONS = "kobopay.gold_pipeline.bank_failure_reasons"
GOLD_TRANSFER_BANK_PERFORMANCE = "kobopay.gold_pipeline.transfer_bank_performance"
GOLD_TRANSFER_CORRIDORS = "kobopay.gold_pipeline.transfer_corridors"
GOLD_TRANSFER_CORRIDOR_TRENDS = "kobopay.gold_pipeline.transfer_corridor_trends"
GOLD_HOURLY_ACTIVITY = "kobopay.gold_pipeline.hourly_activity"
GOLD_OVERNIGHT_FAILURE_REASONS = "kobopay.gold_pipeline.overnight_failure_reasons"
GOLD_DAILY_ACCOUNT_ACTIVITY = "kobopay.gold_pipeline.daily_account_activity"
GOLD_ACCOUNT_VELOCITY = "kobopay.gold_pipeline.account_velocity"
GOLD_SUSPICIOUS_ACCOUNTS = "kobopay.gold_pipeline.suspicious_accounts"
GOLD_POTENTIAL_DUPLICATES = "kobopay.gold_pipeline.potential_duplicate_transactions"
GOLD_DEBIT_EXPOSURE = "kobopay.gold_pipeline.debit_exposure"


# mapping dictionaries and helper functions to standardize bank and state names
BANK_MAPPING = {
    "opay": "OPay",
    "opaydigital": "OPay",
    "moniepoint": "Moniepoint",
    "moniepointmfb": "Moniepoint",
    "access": "Access Bank",
    "accessbank": "Access Bank",
    "accessbankplc": "Access Bank",
    "gtbank": "GTBank",
    "gtb": "GTBank",
    "guarantytrust": "GTBank",
    "guarantytrustbank": "GTBank",
    "zenith": "Zenith Bank",
    "zenithbank": "Zenith Bank",
    "zenithbankplc": "Zenith Bank",
    "uba": "UBA",
    "unitedbankforafrica": "UBA",
    "firstbank": "First Bank",
    "firstbankofnigeria": "First Bank",
    "firstbanknigeria": "First Bank",
    "1stbank": "First Bank",
    "fbn": "First Bank",
    "palmpay": "PalmPay",
    "kuda": "Kuda Bank",
    "kudabank": "Kuda Bank",
    "kudamfb": "Kuda Bank",
    "fidelity": "Fidelity Bank",
    "fidelitybank": "Fidelity Bank",
    "wema": "Wema Bank",
    "wemabank": "Wema Bank",
    "alatbywema": "Wema Bank",
    "sterling": "Sterling Bank",
    "sterlingbank": "Sterling Bank",
    "polaris": "Polaris Bank",
    "polarisbank": "Polaris Bank",
    "fcmb": "FCMB",
    "firstcitymonumentbank": "FCMB",
    "stanbic": "Stanbic IBTC",
    "stanbicibtc": "Stanbic IBTC",
    "stanbicibtcbank": "Stanbic IBTC",
    "union": "Union Bank",
    "unionbank": "Union Bank",
    "keystone": "Keystone Bank",
    "keystonebank": "Keystone Bank",
    "ecobank": "Ecobank",
    "ecobanknigeria": "Ecobank"
}

STATE_MAPPING = {
    # Abia
    "abi": "Abia",
    "abia": "Abia",
    "abiastate": "Abia",

    # Akwa Ibom
    "akw": "Akwa Ibom",
    "akwaibom": "Akwa Ibom",
    "akwaibomstate": "Akwa Ibom",

    # Anambra
    "ana": "Anambra",
    "anambra": "Anambra",
    "anambrastate": "Anambra",

    # Delta
    "del": "Delta",
    "delta": "Delta",
    "deltastate": "Delta",

    # Edo
    "edo": "Edo",
    "edostate": "Edo",

    # Enugu
    "enu": "Enugu",
    "enugu": "Enugu",
    "enugustate": "Enugu",

    # Imo
    "imo": "Imo",
    "imostate": "Imo",

    # Kaduna
    "kad": "Kaduna",
    "kaduna": "Kaduna",
    "kadunastate": "Kaduna",

    # Kano
    "kan": "Kano",
    "kano": "Kano",
    "kanostate": "Kano",

    # Kwara
    "kwa": "Kwara",
    "kwara": "Kwara",
    "kwarastate": "Kwara",

    # Lagos
    "lag": "Lagos",
    "lagos": "Lagos",
    "lagosstate": "Lagos",

    # Ogun
    "ogu": "Ogun",
    "ogun": "Ogun",
    "ogunstate": "Ogun",

    # Ondo
    "ond": "Ondo",
    "ondo": "Ondo",
    "ondostate": "Ondo",

    # Osun
    "osu": "Osun",
    "osun": "Osun",
    "osunstate": "Osun",

    # Oyo
    "oyo": "Oyo",
    "oyostate": "Oyo",

    # Plateau
    "pla": "Plateau",
    "plateau": "Plateau",
    "plateaustate": "Plateau",

    # Rivers
    "riv": "Rivers",
    "rivers": "Rivers",
    "riversstate": "Rivers",

    # FCT
    "fct": "FCT",
    "abuja": "FCT",
    "abujafct": "FCT",
    "fctabuja": "FCT",
}


# ============================================================
# 2. REUSABLE TRANSFORMATION HELPERS
# ============================================================
def normalise_status_expression(column):
    raw = F.upper(F.trim(F.col(column)))

    return (
        F.when(raw.isin("SUCCESS", "SUCCESSFUL"), "SUCCESS")
        .when(raw.isin("FAIL", "FAILED"), "FAILED")
        .otherwise(raw)
    )


def parse_timestamp_expression(column):
    raw = F.trim(F.col(column))

    return F.coalesce(
        F.try_to_timestamp(raw, F.lit("yyyy-MM-dd HH:mm:ss")),
        F.try_to_timestamp(raw, F.lit("yyyy-MM-dd'T'HH:mm:ssXXX")),
        F.try_to_timestamp(raw, F.lit("dd/MM/yyyy HH:mm:ss")),
        F.try_to_timestamp(raw, F.lit("dd-MMM-yyyy HH:mm:ss"))
    )

def normalise_key(column):
    """Lowercase and remove non-alphanumeric characters."""
    return F.regexp_replace(
        F.lower(F.trim(F.col(column))),
        "[^a-z0-9]",
        ""
    )

def build_mapping_expression(mapping):
    """Build a Spark map expression from a Python dictionary."""
    mapping_items = [
        item
        for key, value in mapping.items()
        for item in (F.lit(key), F.lit(value))
    ]
    return F.create_map(*mapping_items)

def apply_mapping(df, source_column, output_column, mapping):
    """Standardise values while preserving unmatched source values."""
    mapping_expr = build_mapping_expression(mapping)
    key_column = f"_{output_column}_key"

    return (
        df
        .withColumn(key_column, normalise_key(source_column))
        .withColumn(
            output_column,
            F.coalesce(
                F.element_at(mapping_expr, F.col(key_column)),
                F.trim(F.col(source_column))
            )
        )
        .drop(key_column)
    )

def standardise_transaction_fields(df):
    """Standardise transaction types, channels and statuses."""
    return (
        df
        .withColumn("txn_type", F.upper(F.trim("txn_type")))
        .withColumn("channel", F.upper(F.trim("channel")))
        .withColumn("status", normalise_status_expression("status"))
    )


def parse_transaction_timestamps(df):
    return df.withColumn(
        "created_at",
        parse_timestamp_expression("created_at")
    )

def standardise_amounts(df):
    """Convert monetary columns to decimal values."""
    return (
        df
        .withColumn(
            "amount_ngn",
            F.expr("try_cast(amount_ngn AS DECIMAL(18,2))")
        )
        .withColumn(
            "fee_ngn",
            F.expr("try_cast(fee_ngn AS DECIMAL(18,2))")
        )
    )

def standardise_bank_names(df):
    return apply_mapping(
        df, "bank_name", "bank_name_clean", BANK_MAPPING
    )

def standardise_destination_states(df):
    return apply_mapping(
        df, "dest_state", "dest_state_clean", STATE_MAPPING
    )

def standardise_sender_states(df):
    return apply_mapping(
        df, "state", "sender_state_clean", STATE_MAPPING
    )



# ============================================================
# 3. BRONZE: RAW TRANSACTION INGESTION
# ============================================================

@dp.table(
    name=BRONZE_CSV,
    comment="Raw transaction records ingested from CSV batches using Auto Loader."
)
def bronze_transactions_csv():
    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("cloudFiles.inferColumnTypes", "false")
        .option("pathGlobFilter", "*.csv")
        .load(SOURCE_PATH)
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingested_at", F.current_timestamp())
    )


@dp.table(
    name=BRONZE_JSON,
    comment="Raw transaction records ingested from JSON Lines using Auto Loader."
)
def bronze_transactions_json():
    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("multiLine", "false")
        .option("cloudFiles.inferColumnTypes", "false")
        .option("pathGlobFilter", "*.json")
        .load(SOURCE_PATH)
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingested_at", F.current_timestamp())
    )


@dp.materialized_view(
    name=BRONZE,
    comment="Unified Bronze transaction records from CSV and JSONL sources."
)
def bronze_transactions():
    csv_df = spark.read.table(BRONZE_CSV)
    json_df = spark.read.table(BRONZE_JSON)

    return csv_df.unionByName(
        json_df,
        allowMissingColumns=True
    )


# ============================================================
# 4. BRONZE: REFERENCE DATA
# ============================================================
@dp.materialized_view(
    name=USERS_REFERENCE,
    comment="Deduplicated KoboPay user reference records."
)
def users_reference():
    return (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv(f"{REFERENCE_PATH}/users.csv")
        .dropDuplicates(["user_id"])
    )

@dp.materialized_view(
    name=WALLETS_REFERENCE,
    comment="KoboPay wallet reference records."
)
def wallets_reference():
    return (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv(f"{REFERENCE_PATH}/wallets.csv")
    )

@dp.materialized_view(
    name=FAILURE_REASONS_REFERENCE,
    comment="Reference definitions for KoboPay payment failure codes."
)
def failure_reasons_reference():
    return (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv(f"{REFERENCE_PATH}/failed_payment_reasons.csv")
        .select(
            "reason_code",
            "reason_description",
            "reason_category",
            "is_retryable"
        )
    )

# ============================================================
# . SILVER: INVALID BRONZE TRANSACTIONS QUARANTINED
# ============================================================
@dp.materialized_view(
    name="kobopay.silver_pipeline.transaction_quarantine",
    comment="Invalid Bronze transactions retained for data-quality investigation."
)
def silver_transaction_quarantine():

    df = spark.read.table(BRONZE)

    df = (
        df
        .withColumn(
            "_parsed_created_at",
            parse_timestamp_expression("created_at")
        )
        .withColumn(
            "_normalised_status",
            normalise_status_expression("status")
        )
    )

    df = df.withColumn(
        "quarantine_reason",
        F.concat_ws(
            "; ",
            F.when(
                F.col("txn_id").isNull(),
                F.lit("MISSING_TRANSACTION_ID")
            ),
            F.when(
                F.col("_parsed_created_at").isNull(),
                F.lit("INVALID_TRANSACTION_TIMESTAMP")
            ),
            F.when(
                F.col("_normalised_status").isNull() |
                ~F.col("_normalised_status").isin(
                    "SUCCESS", "FAILED", "PENDING", "REVERSED"
                ),
                F.lit("INVALID_TRANSACTION_STATUS")
            )
        )
    )

    return (
        df
        .filter(F.col("quarantine_reason") != "")
        .drop("_parsed_created_at", "_normalised_status")
    )

# ============================================================
# 5. SILVER: TRANSACTION STANDARDISATION AND ENRICHMENT
# ============================================================

@dp.expect_or_drop(
    "valid_transaction_id",
    "txn_id IS NOT NULL"
)
@dp.expect_or_drop(
    "valid_transaction_timestamp",
    "created_at IS NOT NULL"
)
@dp.expect_or_drop(
    "valid_transaction_status",
    "status IN ('SUCCESS', 'FAILED', 'PENDING', 'REVERSED')"
)
@dp.materialized_view(
    name=SILVER,
    comment="Cleaned, standardised, deduplicated and enriched KoboPay transactions."
)
def silver_transactions():

    # 1. Read unified Bronze transactions
    df = spark.read.table(BRONZE)

    # 2. Standardise transaction fields
    df = standardise_transaction_fields(df)
    df = standardise_amounts(df)
    df = parse_transaction_timestamps(df)

    # 3. Standardise bank and state names
    df = standardise_bank_names(df)
    df = standardise_destination_states(df)

    # 4. Deduplicate equivalent business transactions
    business_columns = [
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
        "created_at"
    ]

    df = df.dropDuplicates(business_columns)

    # 5. Classify transaction amount quality
    df = df.withColumn(
        "amount_quality",
        F.when(F.col("amount_ngn").isNull(), "MISSING_AMOUNT")
        .when(F.col("amount_ngn") == 0, "ZERO_AMOUNT")
        .when(F.col("amount_ngn") < 0, "NEGATIVE_AMOUNT")
        .otherwise("VALID")
    )

    # 6. Identify failed or pending transactions where the wallet was debited
    df = df.withColumn(
        "debit_review_flag",
        F.when(
            F.col("status").isin("FAILED", "PENDING") &
            (F.upper(F.trim(F.col("wallet_debited"))) == "Y"),
            "REVIEW_DEBIT"
        ).otherwise("NO_REVIEW")
    )


    # Step 7: Enrich transactions with wallet reference data

    wallets_df = spark.read.table(WALLETS_REFERENCE)

    df = (
        df.alias("t")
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

    # Step 8: Enrich the registered wallet owner

    users_df = (
        spark.read.table(USERS_REFERENCE)
        .dropDuplicates(["user_id"])
    )

    df = (
        df.alias("t")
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

    # Step 9: Validate transaction sender against registered wallet owner

    df = df.withColumn(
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

   # 10. Standardise sender state
    df = apply_mapping(
        df,
        "wallet_owner_state",
        "sender_state_clean",
        STATE_MAPPING
    )

    # 11. Enrich with failure reason definitions
    reasons_df = spark.read.table(FAILURE_REASONS_REFERENCE)

    df = (
        df.alias("t")
        .join(
            F.broadcast(reasons_df).alias("r"),
            F.col("t.failure_reason_code") == F.col("r.reason_code"),
            "left"
        )
        .select(
            "t.*",
            F.col("r.reason_description").alias("failure_reason_description"),
            F.col("r.reason_category").alias("failure_category"),
            F.col("r.is_retryable").alias("is_retryable")
        )
    )

    return df


# ============================================================
# 6. GOLD: PAYMENT RELIABILITY
# ============================================================

@dp.materialized_view(
    name=GOLD_BANK_PERFORMANCE,
    comment="Resolved payment performance by beneficiary bank."
)
def gold_bank_performance():
    df = spark.read.table(SILVER)

    resolved = df.filter(
        F.col("status").isin("SUCCESS", "FAILED") &
        F.col("bank_name_clean").isNotNull() &
        (F.trim(F.col("bank_name_clean")) != "")
    )

    return (
        resolved
        .groupBy("bank_name_clean")
        .agg(
            F.count("*").alias("total_transactions"),
            F.sum(
                F.when(F.col("status") == "SUCCESS", 1).otherwise(0)
            ).alias("successful_transactions"),
            F.sum(
                F.when(F.col("status") == "FAILED", 1).otherwise(0)
            ).alias("failed_transactions")
        )
        .withColumn(
            "failure_rate_pct",
            F.round(
                F.col("failed_transactions") /
                F.col("total_transactions") * 100,
                2
            )
        )
    )


@dp.materialized_view(
    name=GOLD_BANK_FAILURE_REASONS,
    comment="Distribution of classified payment failure reasons by bank."
)
def gold_bank_failure_reasons():
    df = spark.read.table(SILVER)

    failures = df.filter(
        (F.col("status") == "FAILED") &
        F.col("bank_name_clean").isNotNull() &
        F.col("failure_reason_code").isNotNull()
    )

    result = (
        failures
        .groupBy(
            "bank_name_clean",
            "failure_reason_code",
            "failure_reason_description",
            "failure_category"
        )
        .agg(
            F.count("*").alias("failed_transactions")
        )
    )

    bank_window = Window.partitionBy("bank_name_clean")

    return (
        result
        .withColumn(
            "classified_failures",
            F.sum("failed_transactions").over(bank_window)
        )
        .withColumn(
            "failure_reason_share_pct",
            F.round(
                F.col("failed_transactions") /
                F.col("classified_failures") * 100,
                2
            )
        )
    )


@dp.materialized_view(
    name=GOLD_TRANSFER_BANK_PERFORMANCE,
    comment="Resolved transfer performance by beneficiary bank."
)
def gold_transfer_bank_performance():
    df = spark.read.table(SILVER)

    transfers = df.filter(
        (F.col("txn_type") == "TRANSFER") &
        F.col("status").isin("SUCCESS", "FAILED") &
        F.col("bank_name_clean").isNotNull() &
        (F.trim(F.col("bank_name_clean")) != "")
    )

    return (
        transfers
        .groupBy("bank_name_clean")
        .agg(
            F.count("*").alias("total_transfers"),
            F.sum(
                F.when(F.col("status") == "SUCCESS", 1).otherwise(0)
            ).alias("successful_transfers"),
            F.sum(
                F.when(F.col("status") == "FAILED", 1).otherwise(0)
            ).alias("failed_transfers")
        )
        .withColumn(
            "failure_rate_pct",
            F.round(
                F.col("failed_transfers") /
                F.col("total_transfers") * 100,
                2
            )
        )
    )


@dp.materialized_view(
    name=GOLD_OVERNIGHT_FAILURE_REASONS,
    comment="Failed transactions and classified reasons during Lagos overnight hours (00:00-05:59)."
)
def gold_overnight_failure_reasons():
    df = spark.read.table(SILVER)

    overnight = (
        df.filter(F.col("status") == "FAILED")
        .withColumn(
            "lagos_hour",
            F.hour("created_at")
        )
        .filter(F.col("lagos_hour").between(0, 5))
    )

    return (
        overnight
        .groupBy(
            "lagos_hour",
            "bank_name_clean",
            "failure_reason_code",
            "failure_reason_description",
            "failure_category"
        )
        .agg(
            F.count("*").alias("failed_transactions")
        )
    )


# ============================================================
# 7. GOLD: TRANSFER CORRIDORS
# ============================================================

@dp.materialized_view(
    name=GOLD_TRANSFER_CORRIDORS,
    comment="Monthly successful inter-state and intra-state transfer volumes."
)
def gold_transfer_corridors():
    df = spark.read.table(SILVER)

    transfers = (
        df.filter(
            (F.col("txn_type") == "TRANSFER") &
            (F.col("status") == "SUCCESS") &
            F.col("sender_state_clean").isNotNull() &
            F.col("dest_state_clean").isNotNull()
        )
        .withColumn(
            "period",
            F.date_format("created_at", "yyyy-MM")
        )
    )

    return (
        transfers
        .groupBy(
            "sender_state_clean",
            "dest_state_clean",
            "period"
        )
        .agg(
            F.count("*").alias("successful_transfers")
        )
    )


@dp.materialized_view(
    name=GOLD_TRANSFER_CORRIDOR_TRENDS,
    comment="November versus December daily average transfer corridor changes."
)
def gold_transfer_corridor_trends():
    df = spark.read.table(GOLD_TRANSFER_CORRIDORS)

    monthly = (
        df.groupBy(
            "sender_state_clean",
            "dest_state_clean"
        )
        .agg(
            F.sum(
                F.when(
                    F.col("period") == "2026-11",
                    F.col("successful_transfers")
                ).otherwise(0)
            ).alias("nov_transfers"),
            F.sum(
                F.when(
                    F.col("period") == "2026-12",
                    F.col("successful_transfers")
                ).otherwise(0)
            ).alias("dec_transfers")
        )
    )

    return (
        monthly
        .withColumn(
            "nov_daily_avg",
            F.round(F.col("nov_transfers") / 30, 2)
        )
        .withColumn(
            "dec_daily_avg",
            F.round(F.col("dec_transfers") / 18, 2)
        )
        .withColumn(
            "daily_avg_change",
            F.round(
                F.col("dec_daily_avg") - F.col("nov_daily_avg"),
                2
            )
        )
        .withColumn(
            "growth_pct",
            F.when(
                F.col("nov_daily_avg") > 0,
                F.round(
                    F.col("daily_avg_change") /
                    F.col("nov_daily_avg") * 100,
                    2
                )
            )
        )
    )


# ============================================================
# 8. GOLD: TRANSACTION ACTIVITY
# ============================================================

@dp.materialized_view(
    name=GOLD_HOURLY_ACTIVITY,
    comment="Transaction volumes and resolved failure rates by Lagos local hour."
)
def gold_hourly_activity():
    df = spark.read.table(SILVER)

    hourly = df.withColumn(
        "hour", 
        F.hour("created_at")
    )

    return (
        hourly
        .groupBy("hour")
        .agg(
            F.count("*").alias("total_transactions"),
            F.sum(
                F.when(F.col("status") == "SUCCESS", 1).otherwise(0)
            ).alias("successful_transactions"),
            F.sum(
                F.when(F.col("status") == "FAILED", 1).otherwise(0)
            ).alias("failed_transactions")
        )
        .withColumn(
            "resolved_transactions",
            F.col("successful_transactions") +
            F.col("failed_transactions")
        )
        .withColumn(
            "failure_rate_pct",
            F.when(
                F.col("resolved_transactions") > 0,
                F.round(
                    F.col("failed_transactions") /
                    F.col("resolved_transactions") * 100,
                    2
                )
            )
        )
    )


# ============================================================
# 9. GOLD: ACCOUNT ACTIVITY AND SCREENING
# ============================================================

@dp.materialized_view(
    name=GOLD_DAILY_ACCOUNT_ACTIVITY,
    comment="Daily transaction activity by registered user and wallet."
)
def gold_daily_account_activity():
    df = spark.read.table(SILVER)

    daily = (
        df.filter(
            (F.col("reference_quality") == "VALID_WALLET") &
            F.col("sender_user_id").isNotNull()
        )
        .withColumn(
            "transaction_date",
            F.to_date("created_at")
        )
    )

    return (
        daily
        .groupBy(
            "sender_user_id",
            "sender_wallet_id",
            "transaction_date"
        )
        .agg(
            F.count("*").alias("daily_transactions")
        )
    )


@dp.materialized_view(
    name=GOLD_ACCOUNT_VELOCITY,
    comment="Account-level transaction velocity indicators."
)
def gold_account_velocity():
    df = spark.read.table(GOLD_DAILY_ACCOUNT_ACTIVITY)

    activity = (
        df.groupBy(
            "sender_user_id",
            "sender_wallet_id"
        )
        .agg(
            F.max("daily_transactions").alias("max_daily_transactions"),
            F.round(
                F.avg("daily_transactions"), 2
            ).alias("avg_daily_transactions"),
            F.count("*").alias("active_days"),
            F.sum(
                F.when(
                    F.col("daily_transactions") > 16, 1
                ).otherwise(0)
            ).alias("high_velocity_days")
        )
    )

    return (
        activity
        .withColumn(
            "sustained_velocity_flag",
            F.col("high_velocity_days") >= 3
        )
        .withColumn(
            "velocity_spike_flag",
            (F.col("max_daily_transactions") > 16) &
            (F.col("high_velocity_days") < 3)
        )
        .withColumn(
            "velocity_review_flag",
            F.col("sustained_velocity_flag") |
            F.col("velocity_spike_flag")
        )
    )


@dp.materialized_view(
    name=GOLD_SUSPICIOUS_ACCOUNTS,
    comment="Accounts flagged for unusual transaction velocity. Flags indicate review candidates, not confirmed fraud."
)
def gold_suspicious_accounts():
    df = spark.read.table(GOLD_ACCOUNT_VELOCITY)

    return (
        df.filter(F.col("velocity_review_flag"))
        .withColumn(
            "review_category",
            F.when(
                F.col("sustained_velocity_flag") &
                F.col("velocity_spike_flag"),
                "HIGHER_REVIEW_PRIORITY"
            )
            .when(
                F.col("sustained_velocity_flag"),
                "SUSTAINED_VELOCITY_REVIEW"
            )
            .otherwise("VELOCITY_SPIKE_REVIEW")
        )
    )


# ============================================================
# 10. GOLD: POTENTIAL DUPLICATE TRANSACTIONS
# ============================================================

@dp.materialized_view(
    name=GOLD_POTENTIAL_DUPLICATES,
    comment="Potential duplicate successful transactions within 60 seconds. Candidates require manual reconciliation."
)
def gold_potential_duplicate_transactions():
    df = spark.read.table(SILVER)

    eligible = df.filter(
        (F.col("status") == "SUCCESS") &
        (F.col("amount_quality") == "VALID") &
        F.col("sender_wallet_id").isNotNull() &
        F.col("created_at").isNotNull()
    )

    transaction_window = (
        Window
        .partitionBy(
            "sender_wallet_id",
            "txn_type",
            "amount_ngn"
        )
        .orderBy("created_at", "txn_id")
    )

    compared = (
        eligible
        .withColumn(
            "previous_txn_id",
            F.lag("txn_id").over(transaction_window)
        )
        .withColumn(
            "previous_created_at",
            F.lag("created_at").over(transaction_window)
        )
        .withColumn(
            "previous_amount",
            F.lag("amount_ngn").over(transaction_window)
        )
        .withColumn(
            "time_gap_seconds",
            F.col("created_at").cast("long") -
            F.col("previous_created_at").cast("long")
        )
    )

    return (
        compared
        .filter(
            F.col("previous_txn_id").isNotNull() &
            F.col("time_gap_seconds").between(0, 60)
        )
        .select(
            "txn_id",
            "previous_txn_id",
            "sender_user_id",
            "sender_wallet_id",
            "txn_type",
            "amount_ngn",
            "fee_ngn",
            "created_at",
            "previous_created_at",
            "time_gap_seconds",
            "bank_name_clean"
        )
    )


# ============================================================
# 11. GOLD: FAILED-BUT-DEBITED RECONCILIATION
# ============================================================

@dp.materialized_view(
    name=GOLD_DEBIT_EXPOSURE,
    comment="Failed and pending transactions marked as debited, with valid-amount exposure estimates."
)
def gold_debit_exposure():
    df = spark.read.table(SILVER)

    review = df.filter(
        F.col("status").isin("FAILED", "PENDING") &
        (F.upper(F.trim(F.col("wallet_debited"))) == "Y")
    )

    return (
        review
        .groupBy("status")
        .agg(
            F.count("*").alias("flagged_transactions"),
            F.countDistinct("sender_user_id").alias("affected_customers"),
            F.sum(
                F.when(
                    F.col("amount_quality") == "VALID", 1
                ).otherwise(0)
            ).alias("valid_amount_records"),
            F.sum(
                F.when(
                    F.col("amount_quality") == "VALID",
                    F.col("amount_ngn")
                ).otherwise(F.lit(0))
            ).alias("valid_amount_exposure_ngn"),
            F.sum(
                F.when(
                    F.col("amount_quality") == "VALID",
                    F.col("fee_ngn")
                ).otherwise(F.lit(0))
            ).alias("valid_fee_exposure_ngn")
        )
    )
