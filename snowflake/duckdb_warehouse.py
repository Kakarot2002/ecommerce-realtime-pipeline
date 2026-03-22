import os
import duckdb

PROJECT_ROOT = "C:/Users/prabh/DataEngineer_projects/ecommerce-pipeline"
GOLD_PATH    = f"{PROJECT_ROOT}/data/gold"
DB_PATH      = f"{PROJECT_ROOT}/data/warehouse.duckdb"

# Connect to DuckDB (creates file if not exists)
conn = duckdb.connect(DB_PATH)

print("Loading Gold tables into DuckDB warehouse...")

# ── Load all 4 gold tables ───────────────────────────────────────────
conn.execute(f"""
    CREATE OR REPLACE TABLE revenue_by_category AS
    SELECT * FROM read_parquet('{GOLD_PATH}/revenue_by_category/*.parquet')
""")
print("  Loaded: revenue_by_category")

conn.execute(f"""
    CREATE OR REPLACE TABLE top_products AS
    SELECT * FROM read_parquet('{GOLD_PATH}/top_products/*.parquet')
""")
print("  Loaded: top_products")

conn.execute(f"""
    CREATE OR REPLACE TABLE conversion_funnel AS
    SELECT * FROM read_parquet('{GOLD_PATH}/conversion_funnel/*.parquet')
""")
print("  Loaded: conversion_funnel")

conn.execute(f"""
    CREATE OR REPLACE TABLE user_summary AS
    SELECT * FROM read_parquet('{GOLD_PATH}/user_summary/*.parquet')
""")
print("  Loaded: user_summary")

# ── Run test queries ─────────────────────────────────────────────────
print("\n=== Revenue by Category ===")
print(conn.execute("""
    SELECT category, total_orders, total_revenue, avg_order_value
    FROM revenue_by_category
    ORDER BY total_revenue DESC
""").df().to_string(index=False))

print("\n=== Top Products ===")
print(conn.execute("""
    SELECT product_name, total_orders, total_revenue
    FROM top_products
    ORDER BY total_revenue DESC
    LIMIT 5
""").df().to_string(index=False))

print("\n=== Conversion Funnel ===")
print(conn.execute("""
    SELECT stage_name, user_count, conversion_rate
    FROM conversion_funnel
    ORDER BY stage_id
""").df().to_string(index=False))

print("\n=== User Segments ===")
print(conn.execute("""
    SELECT customer_segment, COUNT(*) as total_users
    FROM user_summary
    GROUP BY customer_segment
    ORDER BY total_users DESC
""").df().to_string(index=False))

print("\nDuckDB warehouse ready!")
conn.close()