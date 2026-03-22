import os
import sys

# Fix all env vars before anything else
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
from pyspark.sql.functions import col, from_json, current_timestamp
from pyspark.sql.types import *

# ── Absolute paths ───────────────────────────────────────────────────
PROJECT_ROOT = "C:/Users/prabh/DataEngineer_projects/ecommerce-pipeline"
BRONZE_PATH  = f"{PROJECT_ROOT}/data/bronze"
CHECKPOINT   = f"{PROJECT_ROOT}/checkpoints/bronze"
KAFKA_BROKER = "localhost:9092"

# ── Schemas ──────────────────────────────────────────────────────────
order_schema = StructType([
    StructField("event_type",   StringType()),
    StructField("order_id",     StringType()),
    StructField("user_id",      StringType()),
    StructField("product_id",   StringType()),
    StructField("product_name", StringType()),
    StructField("category",     StringType()),
    StructField("quantity",     IntegerType()),
    StructField("price",        DoubleType()),
    StructField("total_amount", DoubleType()),
    StructField("status",       StringType()),
    StructField("timestamp",    StringType()),
])

click_schema = StructType([
    StructField("event_type",   StringType()),
    StructField("user_id",      StringType()),
    StructField("product_id",   StringType()),
    StructField("product_name", StringType()),
    StructField("category",     StringType()),
    StructField("timestamp",    StringType()),
])

cart_schema = StructType([
    StructField("event_type",   StringType()),
    StructField("user_id",      StringType()),
    StructField("product_id",   StringType()),
    StructField("product_name", StringType()),
    StructField("quantity",     IntegerType()),
    StructField("price",        DoubleType()),
    StructField("timestamp",    StringType()),
])

user_schema = StructType([
    StructField("event_type", StringType()),
    StructField("user_id",    StringType()),
    StructField("name",       StringType()),
    StructField("email",      StringType()),
    StructField("city",       StringType()),
    StructField("country",    StringType()),
    StructField("timestamp",  StringType()),
])

# ── Spark Session ────────────────────────────────────────────────────
spark = SparkSession.builder \
    .appName("Bronze_Ingestion") \
    .master("local[*]") \
    .config("spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.0") \
    .config("spark.driver.extraJavaOptions",
            "-Djava.io.tmpdir=C:\\tmp\\spark-temp") \
    .config("spark.executor.extraJavaOptions",
            "-Djava.io.tmpdir=C:\\tmp\\spark-temp") \
    .config("spark.sql.shuffle.partitions", "2") \
    .config("spark.ui.enabled",             "false") \
    .config("spark.eventLog.enabled",       "false") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# ── Helper: read one Kafka topic ─────────────────────────────────────
def read_topic(topic):
    return (
        spark.readStream
             .format("kafka")
             .option("kafka.bootstrap.servers", KAFKA_BROKER)
             .option("subscribe", topic)
             .option("startingOffsets", "earliest")
             .load()
             .selectExpr("CAST(value AS STRING) as raw_value",
                         "timestamp as kafka_timestamp")
    )

# ── Helper: parse + write to bronze ──────────────────────────────────
def write_bronze(df, schema, topic_name):
    parsed = (
        df.withColumn("data", from_json(col("raw_value"), schema))
          .select("data.*", "kafka_timestamp")
          .withColumn("ingested_at", current_timestamp())
    )
    return (
        parsed.writeStream
              .format("parquet")
              .option("path",               f"{BRONZE_PATH}/{topic_name}")
              .option("checkpointLocation", f"{CHECKPOINT}/{topic_name}")
              .outputMode("append")
              .trigger(processingTime="10 seconds")
              .start()
    )

# ── Start all 4 streams ───────────────────────────────────────────────
print("Starting Bronze ingestion streams...")
print(f"Writing to: {BRONZE_PATH}")

q1 = write_bronze(read_topic("orders"),      order_schema, "orders")
q2 = write_bronze(read_topic("clicks"),      click_schema, "clicks")
q3 = write_bronze(read_topic("cart-events"), cart_schema,  "cart_events")
q4 = write_bronze(read_topic("users"),       user_schema,  "users")

print("All 4 streams running!")
print("Press Ctrl+C to stop.")

spark.streams.awaitAnyTermination()