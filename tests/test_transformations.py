import unittest

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from kobopay.transformations import (
    normalise_status_expression,
    parse_timestamp_expression,
    standardise_amounts,
    standardise_bank_names,
    standardise_destination_states,
    standardise_sender_states,
)

from kobopay.silver import (
    deduplicate_transactions,
    enrich_wallet_reference,
    enrich_user_reference,
    classify_ownership_quality,
    enrich_failure_reason_reference,
)


class TestStatusNormalisation(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.builder.getOrCreate()

    def test_status_normalisation(self):
        data = [
            ("SUCCESS", "SUCCESS"),
            ("successful", "SUCCESS"),
            (" FAIL ", "FAILED"),
            ("failed", "FAILED"),
            ("pending", "PENDING"),
            ("reversed", "REVERSED"),
        ]

        df = self.spark.createDataFrame(
            data,
            ["raw_status", "expected_status"]
        )

        result = df.withColumn(
            "actual_status",
            normalise_status_expression("raw_status")
        )

        mismatches = result.filter(
            F.col("actual_status") != F.col("expected_status")
        ).count()

        self.assertEqual(mismatches, 0)


class TestTimestampParsing(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.builder.getOrCreate()
        cls.spark.conf.set("spark.sql.session.timeZone", "Africa/Lagos")

    def test_supported_timestamp_formats(self):
        data = [
            ("2026-11-15 14:45:24",),
            ("2026-11-15T14:45:24+01:00",),
            ("15/11/2026 14:45:24",),
            ("15-Nov-2026 14:45:24",),
        ]

        df = self.spark.createDataFrame(data, ["raw_timestamp"])

        result = df.withColumn(
            "parsed_timestamp",
            parse_timestamp_expression("raw_timestamp")
        )

        self.assertEqual(result.filter(
            F.col("parsed_timestamp").isNull()
        ).count(), 0)

        self.assertEqual(result.count(), 4)

    def test_invalid_timestamp_returns_null(self):
        df = self.spark.createDataFrame(
            [("not-a-timestamp",)],
            ["raw_timestamp"]
        )

        result = df.withColumn(
            "parsed_timestamp",
            parse_timestamp_expression("raw_timestamp")
        )

        self.assertEqual(
            result.filter(F.col("parsed_timestamp").isNull()).count(),
            1
        )

    def test_timezone_offset_preserves_lagos_local_hour(self):
        df = self.spark.createDataFrame(
            [("2026-11-15T14:45:24+01:00",)],
            ["raw_timestamp"]
        )

        result = df.withColumn(
            "parsed_timestamp",
            parse_timestamp_expression("raw_timestamp")
        )

        parsed_hour = result.select(
            F.hour("parsed_timestamp").alias("hour")
        ).first()["hour"]

        self.assertEqual(parsed_hour, 14)

    def test_null_timestamp_returns_null(self):
        df = self.spark.createDataFrame(
            [(None,)],
            schema="raw_timestamp STRING"
        )

        result = df.withColumn(
            "parsed_timestamp",
            parse_timestamp_expression("raw_timestamp")
        )

        self.assertEqual(
            result.filter(F.col("parsed_timestamp").isNull()).count(),
            1
        )


class TestAmountStandardisation(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.builder.getOrCreate()

    def test_amount_and_fee_conversion(self):
        data = [
            ("1500.50", "25.00"),
            ("invalid", "10.00"),
            ("0", "0"),
            ("-500.25", "5.00"),
        ]

        df = self.spark.createDataFrame(
            data,
            ["amount_ngn", "fee_ngn"]
        )

        result = standardise_amounts(df)

        rows = result.collect()

        self.assertEqual(str(rows[0]["amount_ngn"]), "1500.50")
        self.assertEqual(str(rows[0]["fee_ngn"]), "25.00")

        self.assertIsNone(rows[1]["amount_ngn"])
        self.assertEqual(str(rows[1]["fee_ngn"]), "10.00")

        self.assertEqual(str(rows[2]["amount_ngn"]), "0.00")
        self.assertEqual(str(rows[3]["amount_ngn"]), "-500.25")


class TestReferenceMappings(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.builder.getOrCreate()

    def test_bank_name_mapping(self):
        data = [
            ("opaydigital", "OPay"),
            ("moniepointmfb", "Moniepoint"),
            ("access", "Access Bank"),
        ]

        df = self.spark.createDataFrame(
            data,
            ["bank_name", "expected"]
        )

        result = standardise_bank_names(df)

        mismatches = result.filter(
            F.col("bank_name_clean") != F.col("expected")
        ).count()

        self.assertEqual(mismatches, 0)

    def test_destination_state_mapping(self):
        data = [
            ("lag", "Lagos"),
            ("abuja", "FCT"),
            ("riv", "Rivers"),
        ]

        df = self.spark.createDataFrame(
            data,
            ["dest_state", "expected"]
        )

        result = standardise_destination_states(df)

        mismatches = result.filter(
            F.col("dest_state_clean") != F.col("expected")
        ).count()

        self.assertEqual(mismatches, 0)

    def test_sender_state_mapping(self):
        data = [
            ("lag", "Lagos"),
            ("abuja", "FCT"),
            ("riv", "Rivers"),
        ]

        df = self.spark.createDataFrame(
            data,
            ["state", "expected"]
        )

        result = standardise_sender_states(df)

        mismatches = result.filter(
            F.col("sender_state_clean") != F.col("expected")
        ).count()

        self.assertEqual(mismatches, 0)

    def test_unmapped_values_are_preserved(self):
        data = [
            ("unknown bank", "unknown bank"),
        ]

        df = self.spark.createDataFrame(
            data,
            ["bank_name", "expected"]
        )

        result = standardise_bank_names(df)

        mismatches = result.filter(
            F.col("bank_name_clean") != F.col("expected")
        ).count()

        self.assertEqual(mismatches, 0)

    def test_unmapped_state_is_preserved(self):
        df = self.spark.createDataFrame(
            [("unknown state", "unknown state")],
            ["dest_state", "expected"]
        )

        result = standardise_destination_states(df)

        mismatches = result.filter(
            F.col("dest_state_clean") != F.col("expected")
        ).count()

        self.assertEqual(mismatches, 0)

    def test_bank_mapping_handles_case_and_whitespace(self):
        df = self.spark.createDataFrame(
            [("  OPAY DIGITAL  ", "OPay")],
            ["bank_name", "expected"]
        )

        result = standardise_bank_names(df)

        mismatches = result.filter(
            F.col("bank_name_clean") != F.col("expected")
        ).count()

        self.assertEqual(mismatches, 0)

    
    def test_sender_state_mapping_uses_configured_source_column(self):
        df = self.spark.createDataFrame(
            [("Lagos State",)],
            ["wallet_owner_state"]
        )

        result = standardise_sender_states(
            df,
            source_column="wallet_owner_state"
        )

        row = result.first()

        self.assertEqual(row["sender_state_clean"], "Lagos")


    def test_sender_state_mapping_preserves_unmapped_configured_value(self):
        df = self.spark.createDataFrame(
            [("Unknown Region",)],
            ["wallet_owner_state"]
        )

        result = standardise_sender_states(
            df,
            source_column="wallet_owner_state"
        )

        row = result.first()

        self.assertEqual(
            row["sender_state_clean"],
            "Unknown Region"
        )



class TestTransactionDeduplication(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.builder.getOrCreate()

    def setUp(self):
        self.columns = [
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

        self.schema = """
            txn_id STRING,
            sender_wallet_id STRING,
            sender_user_id STRING,
            txn_type STRING,
            amount_ngn DOUBLE,
            fee_ngn DOUBLE,
            bank_name_clean STRING,
            dest_state_clean STRING,
            channel STRING,
            status STRING,
            failure_reason_code STRING,
            wallet_debited STRING,
            created_at STRING
        """

    def test_identical_transactions_are_deduplicated(self):
        rows = [
            ("TXN001", "W001", "U001", "TRANSFER", 5000.0, 25.0,
             "WEMA BANK", "LAGOS", "MOBILE", "SUCCESS", None, "Y",
             "2026-12-01 10:00:00"),
            ("TXN001", "W001", "U001", "TRANSFER", 5000.0, 25.0,
             "WEMA BANK", "LAGOS", "MOBILE", "SUCCESS", None, "Y",
             "2026-12-01 10:00:00"),
            ("TXN002", "W002", "U002", "AIRTIME", 1000.0, 10.0,
             "GTBANK", "OGUN", "USSD", "SUCCESS", None, "Y",
             "2026-12-01 11:00:00"),
        ]

        df = self.spark.createDataFrame(rows, schema=self.schema)

        result = deduplicate_transactions(df)

        self.assertEqual(result.count(), 2)
        self.assertEqual(result.select("txn_id").distinct().count(), 2)

    def test_transactions_differing_in_business_columns_are_retained(self):
        rows = [
            ("TXN001", "W001", "U001", "TRANSFER", 5000.0, 25.0,
             "WEMA BANK", "LAGOS", "MOBILE", "SUCCESS", None, "Y",
             "2026-12-01 10:00:00"),
            ("TXN001", "W001", "U001", "TRANSFER", 5000.0, 30.0,
             "WEMA BANK", "LAGOS", "MOBILE", "SUCCESS", None, "Y",
             "2026-12-01 10:00:00"),
        ]

        df = self.spark.createDataFrame(rows, schema=self.schema)

        result = deduplicate_transactions(df)

        self.assertEqual(result.count(), 2)

    
class TestWalletReferenceEnrichment(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.builder.getOrCreate()

    def setUp(self):
        self.transactions_df = self.spark.createDataFrame(
            [
                ("TXN001", "W001", "U001"),
                ("TXN002", "W002", "U002"),
                ("TXN003", "W999", "U999"),
            ],
            schema="""
                txn_id STRING,
                sender_wallet_id STRING,
                sender_user_id STRING
            """
        )

        self.wallets_df = self.spark.createDataFrame(
            [
                ("W001", "U001", "PERSONAL", "ACTIVE"),
                ("W002", "U002", "BUSINESS", "ACTIVE"),
            ],
            schema="""
                wallet_id STRING,
                user_id STRING,
                wallet_type STRING,
                wallet_status STRING
            """
        )

    def test_matching_wallet_is_enriched(self):
        result = enrich_wallet_reference(
            self.transactions_df,
            self.wallets_df
        )

        row = result.filter(
            F.col("txn_id") == "TXN001"
        ).first()

        self.assertEqual(row["matched_wallet_id"], "W001")
        self.assertEqual(row["wallet_owner_user_id"], "U001")
        self.assertEqual(row["wallet_type"], "PERSONAL")
        self.assertEqual(row["wallet_status"], "ACTIVE")
        self.assertEqual(row["reference_quality"], "VALID_WALLET")

    def test_missing_wallet_is_classified(self):
        result = enrich_wallet_reference(
            self.transactions_df,
            self.wallets_df
        )

        row = result.filter(
            F.col("txn_id") == "TXN003"
        ).first()

        self.assertIsNone(row["matched_wallet_id"])
        self.assertIsNone(row["wallet_owner_user_id"])
        self.assertIsNone(row["wallet_type"])
        self.assertIsNone(row["wallet_status"])
        self.assertEqual(row["reference_quality"], "MISSING_WALLET")

    def test_left_join_preserves_all_transactions(self):
        result = enrich_wallet_reference(
            self.transactions_df,
            self.wallets_df
        )

        self.assertEqual(result.count(), 3)
        self.assertEqual(
            result.select("txn_id").distinct().count(),
            3
        )


class TestUserReferenceEnrichment(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.builder.getOrCreate()

    def setUp(self):
        self.transactions_df = self.spark.createDataFrame(
            [
                ("TXN001", "U001"),
                ("TXN002", "U002"),
                ("TXN003", "U999"),
            ],
            schema="""
                txn_id STRING,
                wallet_owner_user_id STRING
            """
        )

        self.users_df = self.spark.createDataFrame(
            [
                ("U001", "Ada Okafor", "Lagos", "TIER_2", "ACTIVE"),
                ("U002", "Tunde Bello", "Ogun", "TIER_1", "ACTIVE"),
            ],
            schema="""
                user_id STRING,
                full_name STRING,
                state STRING,
                kyc_tier STRING,
                account_status STRING
            """
        )

    def test_matching_user_is_enriched(self):
        result = enrich_user_reference(
            self.transactions_df,
            self.users_df
        )

        row = result.filter(
            F.col("txn_id") == "TXN001"
        ).first()

        self.assertEqual(row["wallet_owner_full_name"], "Ada Okafor")
        self.assertEqual(row["wallet_owner_state"], "Lagos")
        self.assertEqual(row["wallet_owner_kyc_tier"], "TIER_2")
        self.assertEqual(
            row["wallet_owner_account_status"],
            "ACTIVE"
        )

    def test_unmatched_user_is_retained(self):
        result = enrich_user_reference(
            self.transactions_df,
            self.users_df
        )

        row = result.filter(
            F.col("txn_id") == "TXN003"
        ).first()

        self.assertIsNone(row["wallet_owner_full_name"])
        self.assertIsNone(row["wallet_owner_state"])
        self.assertIsNone(row["wallet_owner_kyc_tier"])
        self.assertIsNone(row["wallet_owner_account_status"])

    def test_duplicate_user_ids_do_not_multiply_transactions(self):
        duplicate_users_df = self.spark.createDataFrame(
            [
                ("U001", "Ada Okafor", "Lagos", "TIER_2", "ACTIVE"),
                ("U001", "Ada Okafor", "Lagos", "TIER_2", "ACTIVE"),
                ("U002", "Tunde Bello", "Ogun", "TIER_1", "ACTIVE"),
            ],
            schema=self.users_df.schema
        )

        result = enrich_user_reference(
            self.transactions_df,
            duplicate_users_df
        )

        self.assertEqual(result.count(), 3)
        self.assertEqual(
            result.select("txn_id").distinct().count(),
            3
        )


class TestOwnershipQualityClassification(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.builder.getOrCreate()

    def setUp(self):
        self.df = self.spark.createDataFrame(
            [
                ("TXN001", "W001", "U001", "U001"),
                ("TXN002", None, "U002", None),
                ("TXN003", "W003", None, "U003"),
                ("TXN004", "W004", "U004", None),
                ("TXN005", "W005", "U005", "U006"),
            ],
            schema="""
                txn_id STRING,
                matched_wallet_id STRING,
                sender_user_id STRING,
                wallet_owner_user_id STRING
            """
        )

    def test_valid_ownership(self):
        result = classify_ownership_quality(self.df)

        row = result.filter(
            F.col("txn_id") == "TXN001"
        ).first()

        self.assertEqual(
            row["ownership_quality"],
            "VALID_OWNERSHIP"
        )

    def test_missing_wallet_takes_precedence(self):
        result = classify_ownership_quality(self.df)

        row = result.filter(
            F.col("txn_id") == "TXN002"
        ).first()

        self.assertEqual(
            row["ownership_quality"],
            "MISSING_WALLET"
        )

    def test_missing_sender_user_id(self):
        result = classify_ownership_quality(self.df)

        row = result.filter(
            F.col("txn_id") == "TXN003"
        ).first()

        self.assertEqual(
            row["ownership_quality"],
            "MISSING_USER_ID"
        )

    def test_missing_wallet_owner_user_id(self):
        result = classify_ownership_quality(self.df)

        row = result.filter(
            F.col("txn_id") == "TXN004"
        ).first()

        self.assertEqual(
            row["ownership_quality"],
            "MISSING_USER_ID"
        )

    def test_ownership_mismatch(self):
        result = classify_ownership_quality(self.df)

        row = result.filter(
            F.col("txn_id") == "TXN005"
        ).first()

        self.assertEqual(
            row["ownership_quality"],
            "OWNERSHIP_MISMATCH"
        )

class TestFailureReasonEnrichment(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.builder.getOrCreate()
        
    def setUp(self):

        transactions_schema = """
            transaction_id STRING,
            failure_reason_code STRING,
            status STRING
        """

        reasons_schema = """
            reason_code STRING,
            reason_description STRING,
            reason_category STRING,
            is_retryable BOOLEAN
        """

        self.transactions = self.spark.createDataFrame(
            [
                ("TXN001", "R001", "FAILED"),
                ("TXN002", "R999", "FAILED"),
                ("TXN003", None, "SUCCESS"),
            ],
            transactions_schema
        )
        

        self.reasons = self.spark.createDataFrame(
            [
                ("R001", "Insufficient funds", "ACCOUNT", True),
            ],
            reasons_schema
        )

    def test_matching_reason_code_adds_reference_details(self):
        result = enrich_failure_reason_reference(
            self.transactions,
            self.reasons
        )

        row = (
            result
            .filter("transaction_id = 'TXN001'")
            .first()
        )

        self.assertEqual(row.failure_reason_description, "Insufficient funds")
        self.assertEqual(row.failure_category, "ACCOUNT")
        self.assertTrue(row.is_retryable)

    def test_unmatched_and_null_reason_codes_are_preserved(self):
        result = enrich_failure_reason_reference(
            self.transactions,
            self.reasons
        )

        rows = {
            row.transaction_id: row
            for row in result.collect()
        }

        self.assertIsNone(rows["TXN002"].failure_reason_description)
        self.assertIsNone(rows["TXN003"].failure_reason_description)

    def test_left_join_preserves_transaction_count(self):
        result = enrich_failure_reason_reference(
            self.transactions,
            self.reasons
        )

        self.assertEqual(
            result.count(),
            self.transactions.count()
        )

if __name__ == "__main__":
    unittest.main(argv=[""], exit=False)