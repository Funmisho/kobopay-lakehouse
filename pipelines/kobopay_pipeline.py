from pyspark import pipelines as dp
from pyspark.sql import functions as F
import re

SOURCE_PATH = "/Volumes/kobopay/raw/landing/transactions"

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

def normalise_key(column):
    return F.regexp_replace(
        F.lower(F.trim(F.col(column))),
        "[^a-z0-9]",
        ""
    )

# BRONZE: CSV transaction batches
@dp.table(
    name="bronze_transactions_csv",
    comment="Raw KoboPay transaction records ingested from CSV files using Auto Loader."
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


# BRONZE: JSONL transaction batch
@dp.table(
    name="bronze_transactions_json",
    comment="Raw KoboPay transaction records ingested from JSON Lines using Auto Loader."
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

# Create a unified bronze dataset

@dp.materialized_view(
    name="bronze_transactions",
    comment="Unified Bronze transaction records from CSV and JSONL sources."
)
def bronze_transactions():
    csv_df = spark.read.table("bronze_transactions_csv")
    json_df = spark.read.table("bronze_transactions_json")

    return csv_df.unionByName(
        json_df,
        allowMissingColumns=True
    )


# Reference data: Users
@dp.materialized_view(
    name="users_reference",
    comment="Deduplicated KoboPay user reference records."
)
def users_reference():
    users_df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv("/Volumes/kobopay/raw/landing/reference/users.csv")
    )

    return users_df.dropDuplicates(["user_id"])


# Reference data: Wallets
@dp.materialized_view(
    name="wallets_reference",
    comment="KoboPay wallet reference records."
)
def wallets_reference():
    return (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv("/Volumes/kobopay/raw/landing/reference/wallets.csv")
    )

# Reference data: Failure reasons
@dp.materialized_view(name="failure_reasons_reference")
def failure_reasons_reference():
    return (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv("/Volumes/kobopay/raw/landing/reference/failed_payment_reasons.csv")
        .select(
            "reason_code",
            "reason_description",
            "reason_category",
            "is_retryable"
        )
    )

# add quality expectations
@dp.expect("valid_transaction_id", "txn_id IS NOT NULL")
@dp.expect("valid_transaction_timestamp", "created_at IS NOT NULL")
@dp.expect(
    "valid_transaction_status",
    "status IN ('SUCCESS', 'FAILED', 'PENDING', 'REVERSED')"
)
@dp.materialized_view(
    name="silver_transactions",
    comment="Typed and standardised transaction records from unified Bronze."
)
def silver_transactions():
    bronze_df = spark.read.table("bronze_transactions")

    silver_df = (
        bronze_df
        # Standardise categorical fields
        .withColumn("txn_type", F.upper(F.trim("txn_type")))
        .withColumn("channel", F.upper(F.trim("channel")))
        .withColumn(
            "status",
            F.when(
                F.upper(F.trim("status")).isin("SUCCESS", "SUCCESSFUL"),
                "SUCCESS"
            )
            .when(
                F.upper(F.trim("status")).isin("FAIL", "FAILED"),
                "FAILED"
            )
            .otherwise(F.upper(F.trim("status")))
        )

        # Convert monetary fields
        .withColumn(
            "amount_ngn",
            F.expr("try_cast(amount_ngn AS DECIMAL(18,2))")
        )
        .withColumn(
            "fee_ngn",
            F.expr("try_cast(fee_ngn AS DECIMAL(18,2))")
        )

        # Parse the different timestamp formats
        .withColumn(
            "created_at",
            F.coalesce(
                F.try_to_timestamp(
                    F.trim("created_at"),
                    F.lit("yyyy-MM-dd HH:mm:ss")
                ),
                F.try_to_timestamp(
                    F.trim("created_at"),
                    F.lit("yyyy-MM-dd'T'HH:mm:ssXXX")
                ),
                F.try_to_timestamp(
                    F.trim("created_at"),
                    F.lit("dd/MM/yyyy HH:mm:ss")
                ),
                F.try_to_timestamp(
                    F.trim("created_at"),
                    F.lit("dd-MMM-yyyy HH:mm:ss")
                )
            )
        )
    )

    # Normalise bank names
    bank_map_expr = F.create_map(
        *[
            item
            for key, value in BANK_MAPPING.items()
            for item in (F.lit(key), F.lit(value))
        ]
    )

    silver_df = (
        silver_df
        .withColumn(
            "bank_name_key",
            normalise_key("bank_name")
        )
        .withColumn(
            "bank_name_clean",
            F.coalesce(
                F.element_at(bank_map_expr, F.col("bank_name_key")),
                F.trim(F.col("bank_name"))
            )
        )
    )

    # Normalise destination states
    state_map_expr = F.create_map(
        *[
            item
            for key, value in STATE_MAPPING.items()
            for item in (F.lit(key), F.lit(value))
        ]
    )

    silver_df = (
        silver_df
        .withColumn(
            "dest_state_key",
            normalise_key("dest_state")
        )
        .withColumn(
            "dest_state_clean",
            F.coalesce(
                F.element_at(state_map_expr, F.col("dest_state_key")),
                F.trim(F.col("dest_state"))
            )
        )
    )

    # Deduplicate equivalent business transactions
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

    silver_df = silver_df.dropDuplicates(business_columns)

    # Classify transaction amount quality
    silver_df = silver_df.withColumn(
        "amount_quality",
        F.when(
            F.col("amount_ngn").isNull(), "MISSING_AMOUNT"
        )
        .when(
            F.col("amount_ngn") == 0, "ZERO_AMOUNT"
        )
        .when(
            F.col("amount_ngn") < 0, "NEGATIVE_AMOUNT"
        )
        .otherwise("VALID")
    )

    # Flag failed or pending transactions where wallet was debited
    silver_df = silver_df.withColumn(
        "debit_review_flag",
        F.when(
            (F.col("status").isin("FAILED", "PENDING")) &
            (F.upper(F.trim(F.col("wallet_debited"))) == "Y"),
            "REVIEW_DEBIT"
        )
        .otherwise("NO_REVIEW")
    )

    # Join wallet reference data
    wallets_df = spark.read.table("wallets_reference")

    silver_df = (
        silver_df.alias("t")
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
            F.col("w.user_id").alias("user_id"),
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

    # Join user reference data
    users_df = spark.read.table("users_reference")

    silver_df = (
        silver_df.alias("t")
        .join(
            users_df.select(
                "user_id",
                "full_name",
                "state",
                "kyc_tier",
                "account_status"
            ).alias("u"),
            F.col("t.user_id") == F.col("u.user_id"),
            "left"
        )
        .select(
            "t.*",
            F.col("u.full_name").alias("full_name"),
            F.col("u.state").alias("state"),
            F.col("u.kyc_tier").alias("kyc_tier"),
            F.col("u.account_status").alias("account_status")
        )
    )

    # Validate transaction sender against registered wallet owner
    silver_df = silver_df.withColumn(
        "ownership_quality",
        F.when(
            F.col("matched_wallet_id").isNull(),
            "MISSING_WALLET"
        )
        .when(
            F.col("sender_user_id").isNull() |
            F.col("user_id").isNull(),
            "MISSING_USER_ID"
        )
        .when(
            F.col("sender_user_id") != F.col("user_id"),
            "OWNERSHIP_MISMATCH"
        )
        .otherwise("VALID_OWNERSHIP")
    )
    
    # Standardise sender state
    silver_df = (
        silver_df
        .withColumn(
            "sender_state_key",
            normalise_key("state")
        )
        .withColumn(
            "sender_state_clean",
            F.coalesce(
                F.element_at(state_map_expr, F.col("sender_state_key")),
                F.trim(F.col("state"))
            )
        )
    )

    # Join failure reason reference data
    t = silver_df.alias("t")
    r = spark.read.table("failure_reasons_reference").alias("r")

    silver_df = (
        t.join(
            F.broadcast(r),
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

    return silver_df

# Bank performance gold
@dp.materialized_view(name="gold_bank_performance")
def gold_bank_performance():
    df = spark.read.table("silver_transactions")

    return (
        df.filter(F.col("bank_name_clean").isNotNull())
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
            "resolved_transactions",
            F.col("successful_transactions") + F.col("failed_transactions")
        )
        .withColumn(
            "failure_rate_pct",
            F.round(
                F.col("failed_transactions") /
                F.col("resolved_transactions") * 100,
                2
            )
        )
        .orderBy(F.desc("failure_rate_pct"))
    )

@dp.materialized_view(name="gold_bank_failure_reasons")
def gold_bank_failure_reasons():
    df = spark.read.table("silver_transactions")

    return (
        df.filter(
            (F.col("status") == "FAILED") &
            F.col("bank_name_clean").isNotNull()
        )
        .groupBy(
            "bank_name_clean",
            "failure_reason_code",
            "failure_reason_description",
            "failure_category"
        )
        .agg(
            F.count("*").alias("failed_transactions")
        )
        .orderBy(
            F.col("bank_name_clean"),
            F.desc("failed_transactions")
        )
    )

@dp.materialized_view(name="gold_transfer_corridors")
def gold_transfer_corridors():
    df = spark.read.table("silver_transactions")

    transfers = (
        df.filter(
            (F.col("txn_type") == "TRANSFER") &
            (F.col("status") == "SUCCESS") &
            F.col("sender_state_clean").isNotNull() &
            F.col("dest_state_clean").isNotNull()
        )
        .withColumn(
            "period",
            F.date_format(
                F.from_utc_timestamp(
                    F.col("created_at"),
                    "Africa/Lagos"
                ),
                "yyyy-MM"
            )
        )
    )

    monthly = (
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

    return monthly

@dp.materialized_view(name="gold_transfer_corridor_trends")
def gold_transfer_corridor_trends():
    df = spark.read.table("gold_transfer_corridors")

    monthly = (
        df.groupBy(
            "sender_state_clean",
            "dest_state_clean"
        )
        .agg(
            F.sum(
                F.when(F.col("period") == "2026-11",
                       F.col("successful_transfers")).otherwise(0)
            ).alias("nov_transfers"),
            F.sum(
                F.when(F.col("period") == "2026-12",
                       F.col("successful_transfers")).otherwise(0)
            ).alias("dec_transfers")
        )
    )

    return (
        monthly
        .withColumn("nov_daily_avg", F.round(F.col("nov_transfers") / 30, 2))
        .withColumn("dec_daily_avg", F.round(F.col("dec_transfers") / 18, 2))
        .withColumn(
            "daily_avg_change",
            F.round(F.col("dec_daily_avg") - F.col("nov_daily_avg"), 2)
        )
        .withColumn(
            "growth_pct",
            F.when(
                F.col("nov_transfers") > 0,
                F.round(
                    (F.col("dec_daily_avg") - F.col("nov_daily_avg"))
                    / F.col("nov_daily_avg") * 100,
                    2
                )
            )
        )
    )


# Hourly Transaction activity
@dp.materialized_view(name="gold_hourly_activity")
def gold_hourly_activity():
    df = spark.read.table("silver_transactions")

    return (
        df
        .withColumn(
            "hour",
            F.hour(
                F.from_utc_timestamp(
                 F.col("created_at"),
                "Africa/Lagos"
        )
    )
)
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
            F.col("successful_transactions") + F.col("failed_transactions")
        )
        .withColumn(
            "failure_rate_pct",
            F.round(
                F.col("failed_transactions") /
                F.col("resolved_transactions") * 100,
                2
            )
        )
        .orderBy("hour")
    )

@dp.materialized_view(name="gold_daily_account_activity")
def gold_daily_account_activity():
    df = spark.read.table("silver_transactions")

    return (
        df.filter(
            F.col("reference_quality") == "VALID_WALLET"
        )
        .withColumn(
            "transaction_date",
            F.to_date(
                F.from_utc_timestamp(
                    F.col("created_at"),
                    "Africa/Lagos"
                )
            )
        )
        .groupBy(
            "sender_user_id",
            "sender_wallet_id",
            "transaction_date"
        )
        .agg(
            F.count("*").alias("daily_transactions")
        )
    )
    
# Account velocity screening
@dp.materialized_view(name="gold_account_velocity")
def gold_account_velocity():
    df = spark.read.table("gold_daily_account_activity")

    account_activity = (
        df.groupBy("sender_user_id", "sender_wallet_id")
        .agg(
            F.max("daily_transactions").alias("max_daily_transactions"),
            F.round(F.avg("daily_transactions"), 2).alias("avg_daily_transactions"),
            F.count("*").alias("active_days"),
            F.sum(
                F.when(F.col("daily_transactions") > 16, 1).otherwise(0)
            ).alias("high_velocity_days")
        )
    )

    return (
        account_activity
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