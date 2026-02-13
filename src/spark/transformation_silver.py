import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_timestamp, current_timestamp
from pyspark.sql.types import StructType, StructField, StringType, DoubleType


def process_silver():
    """
    Process Bronze data, clean, enrich, and save to Silver layer (Parquet).
    """
    # Configuration from Environment Variables
    minio_endpoint = os.environ.get("MINIO_HOST", "http://minio:9000")
    minio_access_key = os.environ.get("MINIO_ROOT_USER", "admin")
    minio_secret_key = os.environ.get("MINIO_ROOT_PASSWORD", "password123")

    # 1. Initialize Spark Session with MinIO (S3) Configuration
    spark = SparkSession.builder \
        .appName("Retail360-Silver-Transformation") \
        .config("spark.hadoop.fs.s3a.endpoint", minio_endpoint) \
        .config("spark.hadoop.fs.s3a.access.key", minio_access_key) \
        .config("spark.hadoop.fs.s3a.secret.key", minio_secret_key) \
        .config("spark.hadoop.fs.s3a.path.style.access", "true") \
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false") \
        .getOrCreate()

    print("🚀 Spark Session Created Successfully!")

    # 2. Read Data from Bronze Layer
    trans_schema = StructType([
        StructField("transaction_id", StringType(), True),
        StructField("user_id", StringType(), True),
        StructField("product_id", StringType(), True),
        StructField("amount", DoubleType(), True),
        StructField("timestamp", StringType(), True),
        StructField("payment_method", StringType(), True)
    ])

    print("📖 Reading Bronze Data...")
    df_trans = spark.read.schema(trans_schema).json("s3a://lake/bronze/transactions/transactions.json")
    df_cust = spark.read.option("header", "true").csv("s3a://lake/bronze/customers/customers.csv")

    print(f"   Raw Transactions: {df_trans.count()} rows")

    # 3. Data Cleansing (Cleaning Dirty Data)
    # Filter: Amount must be > 0, User ID must not be Null
    df_clean = df_trans.filter(
        (col("amount") > 0) &
        (col("user_id").isNotNull())
    )

    # Convert Timestamp string to pure Timestamp format
    df_clean = df_clean.withColumn("timestamp", to_timestamp(col("timestamp")))

    # Filter Future Dates (Remove future data)
    df_clean = df_clean.filter(col("timestamp") <= current_timestamp())

    print(f"   Cleaned Transactions: {df_clean.count()} rows")

    # 4. Enrichment (Join with Customer)
    # Use LEFT join to keep all transactions,
    # fill NULL (user_id not found in customers.csv) with default values.
    df_enriched = df_clean.join(df_cust, "user_id", "left") \
        .select(
            df_clean["transaction_id"],
            df_clean["user_id"],
            df_cust["name"].alias("customer_name"),
            df_cust["city"],
            df_cust["country"],
            df_clean["product_id"],
            df_clean["amount"],
            df_clean["timestamp"],
            df_clean["payment_method"]
        ) \
        .fillna({
            "customer_name": "Unknown Customer",
            "city": "Unknown City",
            "country": "Unknown Country"
        })

    # 5. Write to Silver Layer (Parquet Format)
    # Parquet is chosen because it supports columnar storage, efficient compression,
    # and schema preservation — ideal for analytic workloads.
    # Overwrite mode is used because this pipeline is a daily full-refresh batch.
    output_path = "s3a://lake/silver/enriched_sales/"

    print(f"💾 Writing to Silver Layer: {output_path}")

    df_enriched.write.mode("overwrite").parquet(output_path)

    print("✅ Silver Transformation Complete!")
    spark.stop()


if __name__ == "__main__":
    process_silver()