from pyspark import pipelines as dp
from pyspark.sql import functions as F


SOURCE_PATH = "/Volumes/kobopay/raw/landing/transactions"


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

