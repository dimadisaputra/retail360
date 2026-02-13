import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum, count, desc, hour, lpad, concat, lit
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType

def process_gold():
    """
    Aggregate Silver data and load to Data Mart (PostgreSQL) as Gold layer.
    """
    # Configuration from Environment Variables
    minio_endpoint = os.environ.get("MINIO_HOST", "http://minio:9000")
    minio_access_key = os.environ.get("MINIO_ROOT_USER", "admin")
    minio_secret_key = os.environ.get("MINIO_ROOT_PASSWORD", "password123")

    # Ensure this hostname matches the service name in your docker-compose
    datamart_host = os.environ.get("DATAMART_HOST", "postgres") 
    datamart_port = os.environ.get("DATAMART_PORT", "5432")
    datamart_db = os.environ.get("DATAMART_DB", "airflow")
    db_user = os.environ.get("POSTGRES_USER", "admin")
    db_password = os.environ.get("POSTGRES_PASSWORD", "password123")

    # 1. Initialize Spark Session
    spark = SparkSession.builder \
        .appName("Retail360-Gold-Aggregation") \
        .config("spark.hadoop.fs.s3a.endpoint", minio_endpoint) \
        .config("spark.hadoop.fs.s3a.access.key", minio_access_key) \
        .config("spark.hadoop.fs.s3a.secret.key", minio_secret_key) \
        .config("spark.hadoop.fs.s3a.path.style.access", "true") \
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false") \
        .getOrCreate()

    print("🚀 Spark Session Created!")

    # ==========================================
    # 2. Define Explicit Schema (FIX UNABLE_TO_INFER_SCHEMA)
    # ==========================================
    silver_schema = StructType([
        StructField("transaction_id", StringType(), True),
        StructField("user_id", StringType(), True),
        StructField("customer_name", StringType(), True),
        StructField("city", StringType(), True),
        StructField("country", StringType(), True),
        StructField("product_id", StringType(), True),
        StructField("amount", DoubleType(), True),
        StructField("timestamp", TimestampType(), True),
        StructField("payment_method", StringType(), True)
    ])

    print("📖 Reading Silver Data (Parquet) with explicit schema...")
    # Using .schema() avoids errors if the folder is empty
    df = spark.read.schema(silver_schema).parquet("s3a://lake/silver/enriched_sales/")
    
    # Check row count for debugging in logs
    row_count = df.count()
    print(f"   Silver Data Count: {row_count} rows")
    
    if row_count == 0:
        print("⚠️ WARNING: Silver layer is empty. Check transformation_silver.py logs!")
    
    df.printSchema()

    # ==========================================
    # 3. Aggregation Logic (Business Metrics)
    # ==========================================

    # A. Total Sales per City
    print("📊 Calculating: Total Sales per City")
    df_city_sales = df.groupBy("city", "country") \
        .agg(sum("amount").alias("total_sales"), count("transaction_id").alias("transaction_count")) \
        .orderBy(desc("total_sales"))

    # B. Top 5 Spenders
    print("📊 Calculating: Top 5 Spenders")
    df_top_spenders = df.groupBy("user_id", "customer_name") \
        .agg(sum("amount").alias("total_spent")) \
        .orderBy(desc("total_spent")) \
        .limit(5)

    # C. Sales Trends by Hour
    print("📊 Calculating: Sales Trends by Hour")
    df_hourly_trend = df.withColumn("hour_num", hour("timestamp")) \
        .withColumn("hour", concat(lpad(col("hour_num").cast("string"), 2, "0"), lit(":00"))) \
        .groupBy("hour") \
        .agg(sum("amount").alias("total_sales")) \
        .orderBy("hour")

    # ==========================================
    # 4. Load to Data Mart (PostgreSQL)
    # ==========================================
    db_url = f"jdbc:postgresql://{datamart_host}:{datamart_port}/{datamart_db}"
    db_props = {
        "user": db_user,
        "password": db_password,
        "driver": "org.postgresql.Driver"
    }

    print(f"💾 Writing to Data Mart ({datamart_host}:{datamart_port}/{datamart_db})...")

    # Using 'overwrite' mode to reset the table on every run (Idempotent)
    df_city_sales.write.jdbc(db_url, "mart_sales_by_city", mode="overwrite", properties=db_props)
    df_top_spenders.write.jdbc(db_url, "mart_top_spenders", mode="overwrite", properties=db_props)
    df_hourly_trend.write.jdbc(db_url, "mart_sales_by_hour", mode="overwrite", properties=db_props)

    print("🎉 Gold Aggregation Complete!")
    spark.stop()

if __name__ == "__main__":
    process_gold()