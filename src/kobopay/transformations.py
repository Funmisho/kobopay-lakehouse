from pyspark.sql import functions as F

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

def standardise_sender_states(df, source_column="state"):
    return apply_mapping(
        df,
        source_column,
        "sender_state_clean",
        STATE_MAPPING
    )