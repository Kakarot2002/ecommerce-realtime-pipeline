import os
import sys

os.environ['JAVA_HOME']             = 'C:\\Program Files\\OpenLogic\\jdk-11.0.21.9-hotspot'
os.environ['HADOOP_HOME']           = 'C:\\hadoop'
os.environ['PYSPARK_PYTHON']        = sys.executable
os.environ['PYSPARK_DRIVER_PYTHON'] = sys.executable
os.environ['PATH'] = (
    'C:\\Program Files\\OpenLogic\\jdk-11.0.21.9-hotspot\\bin;'
    'C:\\hadoop\\bin;'
    + os.environ.get('PATH', '')
)

os.makedirs('C:/tmp/spark-temp', exist_ok=True)

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, upper, lower, trim, when, regexp_replace,
    to_timestamp, round as spark_round,
    current_timestamp, lit, row_number
)
from pyspark.sql.window import Window

PROJECT_ROOT = "C:/Users/prabh/DataEngineer_projects/ecommerce-pipeline"
BRONZE_PATH  = f"{PROJECT_ROOT}/data/bronze"
SILVER_PATH  = f"{PROJECT_ROOT}/data/silver"
CHECKPOINT   = f"{PROJECT_ROOT}/checkpoints/silver"

spark = SparkSession.builder \
    .appName("Silver_Transform") \
    .master("local[*]") \
    .config("spark.driver.extraJavaOptions",
            "-Djava.io.tmpdir=C:\\tmp\\spark-temp") \
    .config("spark.sql.shuffle.partitions", "2") \
    .config("spark.ui.enabled",             "false") \
    .config("spark.eventLog.enabled",       "false") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

# ── Silver: Orders ───────────────────────────────────────────────────
print("Processing Silver Orders...")
orders_bronze = spark.read.parquet(f"{BRONZE_PATH}/orders")

orders_silver = orders_bronze \
    .filter(col("order_id").isNotNull()) \
    .filter(col("total_amount") > 0) \
    .withColumn("product_name", trim(col("product_name"))) \
    .withColumn("category",     upper(trim(col("category")))) \
    .withColumn("status",       upper(trim(col("status")))) \
    .withColumn("total_amount", spark_round(col("total_amount"), 2)) \
    .withColumn("event_ts",     to_timestamp(col("timestamp"))) \
    .withColumn("processed_at", current_timestamp()) \
    .dropDuplicates(["order_id"]) \
    .select(
        "order_id", "user_id", "product_id",
        "product_name", "category", "quantity",
        "price", "total_amount", "status",
        "event_ts", "processed_at"
    )

orders_silver.write.mode("overwrite").parquet(f"{SILVER_PATH}/orders")
print(f"  Orders silver rows: {orders_silver.count()}")

# ── Silver: Clicks ───────────────────────────────────────────────────
print("Processing Silver Clicks...")
clicks_bronze = spark.read.parquet(f"{BRONZE_PATH}/clicks")

clicks_silver = clicks_bronze \
    .filter(col("user_id").isNotNull()) \
    .filter(col("product_id").isNotNull()) \
    .withColumn("category",  upper(trim(col("category")))) \
    .withColumn("event_ts",  to_timestamp(col("timestamp"))) \
    .withColumn("processed_at", current_timestamp()) \
    .dropDuplicates(["user_id", "timestamp"]) \
    .select(
        "user_id", "product_id", "product_name",
        "category", "event_ts", "processed_at"
    )

clicks_silver.write.mode("overwrite").parquet(f"{SILVER_PATH}/clicks")
print(f"  Clicks silver rows: {clicks_silver.count()}")

# ── Silver: Cart Events ──────────────────────────────────────────────
print("Processing Silver Cart Events...")
cart_bronze = spark.read.parquet(f"{BRONZE_PATH}/cart_events")

cart_silver = cart_bronze \
    .filter(col("user_id").isNotNull()) \
    .filter(col("quantity") > 0) \
    .withColumn("total_value", spark_round(col("price") * col("quantity"), 2)) \
    .withColumn("event_ts",    to_timestamp(col("timestamp"))) \
    .withColumn("processed_at", current_timestamp()) \
    .dropDuplicates(["user_id", "timestamp"]) \
    .select(
        "user_id", "product_id", "product_name",
        "quantity", "price", "total_value",
        "event_ts", "processed_at"
    )

cart_silver.write.mode("overwrite").parquet(f"{SILVER_PATH}/cart_events")
print(f"  Cart silver rows: {cart_silver.count()}")

# ── Silver: Users (SCD Type 2) ───────────────────────────────────────
print("Processing Silver Users (SCD Type 2)...")
users_bronze = spark.read.parquet(f"{BRONZE_PATH}/users")

# SCD Type 2 — keep latest record per user_id as current
window_spec = Window.partitionBy("user_id").orderBy(col("timestamp").desc())

users_silver = users_bronze \
    .filter(col("user_id").isNotNull()) \
    .filter(col("email").isNotNull()) \
    .withColumn("email",      lower(trim(col("email")))) \
    .withColumn("name",       trim(col("name"))) \
    .withColumn("city",       trim(col("city"))) \
    .withColumn("country",    trim(col("country"))) \
    .withColumn("event_ts",   to_timestamp(col("timestamp"))) \
    .withColumn("row_num",    row_number().over(window_spec)) \
    .withColumn("is_current", when(col("row_num") == 1, lit(True)).otherwise(lit(False))) \
    .withColumn("processed_at", current_timestamp()) \
    .select(
        "user_id", "name", "email",
        "city", "country", "event_ts",
        "is_current", "processed_at"
    )

users_silver.write.mode("overwrite").parquet(f"{SILVER_PATH}/users")
print(f"  Users silver rows: {users_silver.count()}")
print(f"  Current users: {users_silver.filter(col('is_current')).count()}")

print("\nSilver layer complete!")
spark.stop()