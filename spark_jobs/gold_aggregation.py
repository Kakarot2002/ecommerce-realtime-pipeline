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
    col, count, sum as spark_sum,
    avg, round as spark_round,
    countDistinct, max as spark_max,
    current_timestamp, date_trunc,
    when, lit
)

PROJECT_ROOT = "C:/Users/prabh/DataEngineer_projects/ecommerce-pipeline"
SILVER_PATH  = f"{PROJECT_ROOT}/data/silver"
GOLD_PATH    = f"{PROJECT_ROOT}/data/gold"

spark = SparkSession.builder \
    .appName("Gold_Aggregation") \
    .master("local[*]") \
    .config("spark.driver.extraJavaOptions",
            "-Djava.io.tmpdir=C:\\tmp\\spark-temp") \
    .config("spark.sql.shuffle.partitions", "2") \
    .config("spark.ui.enabled",             "false") \
    .config("spark.eventLog.enabled",       "false") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

orders  = spark.read.parquet(f"{SILVER_PATH}/orders")
clicks  = spark.read.parquet(f"{SILVER_PATH}/clicks")
cart    = spark.read.parquet(f"{SILVER_PATH}/cart_events")
users   = spark.read.parquet(f"{SILVER_PATH}/users")

# ── Gold 1: Revenue by Category ──────────────────────────────────────
print("Building Gold: Revenue by Category...")
revenue_by_category = orders \
    .groupBy("category") \
    .agg(
        count("order_id")                          .alias("total_orders"),
        spark_sum("total_amount")                  .alias("total_revenue"),
        spark_round(avg("total_amount"), 2)        .alias("avg_order_value"),
        spark_sum("quantity")                      .alias("total_units_sold"),
        countDistinct("user_id")                   .alias("unique_customers")
    ) \
    .withColumn("processed_at", current_timestamp())

revenue_by_category.write.mode("overwrite").parquet(f"{GOLD_PATH}/revenue_by_category")
print("  Revenue by category:")
revenue_by_category.show()

# ── Gold 2: Top Products ─────────────────────────────────────────────
print("Building Gold: Top Products...")
top_products = orders \
    .groupBy("product_id", "product_name", "category") \
    .agg(
        count("order_id")                          .alias("total_orders"),
        spark_sum("total_amount")                  .alias("total_revenue"),
        spark_sum("quantity")                      .alias("total_units_sold"),
        spark_round(avg("total_amount"), 2)        .alias("avg_order_value")
    ) \
    .orderBy(col("total_revenue").desc()) \
    .withColumn("processed_at", current_timestamp())

top_products.write.mode("overwrite").parquet(f"{GOLD_PATH}/top_products")
print("  Top products:")
top_products.show()

# ── Gold 3: Conversion Funnel ────────────────────────────────────────
print("Building Gold: Conversion Funnel...")
total_clicks  = clicks.select("user_id").distinct().count()
total_carts   = cart.select("user_id").distinct().count()
total_orders  = orders.select("user_id").distinct().count()

funnel_data = [
    ("1_clicks",    "Clicks",         total_clicks),
    ("2_cart_adds", "Cart Adds",      total_carts),
    ("3_orders",    "Orders Placed",  total_orders),
]

funnel_df = spark.createDataFrame(funnel_data, ["stage_id", "stage_name", "user_count"]) \
    .withColumn("conversion_rate",
        spark_round(col("user_count") / total_clicks * 100, 2)) \
    .withColumn("processed_at", current_timestamp())

funnel_df.write.mode("overwrite").parquet(f"{GOLD_PATH}/conversion_funnel")
print("  Conversion funnel:")
funnel_df.show()

# ── Gold 4: User Summary ─────────────────────────────────────────────
print("Building Gold: User Summary...")
user_orders = orders \
    .groupBy("user_id") \
    .agg(
        count("order_id")                          .alias("total_orders"),
        spark_sum("total_amount")                  .alias("total_spent"),
        spark_round(avg("total_amount"), 2)        .alias("avg_order_value"),
        spark_max("event_ts")                      .alias("last_order_ts")
    )

user_summary = users \
    .filter(col("is_current")) \
    .join(user_orders, "user_id", "left") \
    .fillna(0, subset=["total_orders", "total_spent", "avg_order_value"]) \
    .withColumn("customer_segment",
        when(col("total_spent") > 200,  "VIP")
       .when(col("total_spent") > 100,  "Regular")
       .when(col("total_spent") > 0,    "New")
       .otherwise("Visitor")
    ) \
    .withColumn("processed_at", current_timestamp())

user_summary.write.mode("overwrite").parquet(f"{GOLD_PATH}/user_summary")
print("  User segments:")
user_summary.groupBy("customer_segment").count().show()

print("\nGold layer complete!")
spark.stop()