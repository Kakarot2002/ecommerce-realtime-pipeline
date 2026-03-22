# Real-Time E-Commerce Analytics Pipeline 🛒

A production-grade, end-to-end real-time data engineering pipeline built
with Apache Kafka, PySpark, Medallion Architecture, DuckDB, and Streamlit.

## Architecture
```
Python Producer → Apache Kafka → PySpark Streaming → Bronze Layer (Parquet)
→ Silver Layer (Cleaned) → Gold Layer (Aggregated) → DuckDB → Streamlit Dashboard
```

## Tech Stack

| Layer | Technology |
|---|---|
| Event Streaming | Apache Kafka (Docker) |
| Stream Processing | Apache Spark (PySpark 3.4.0) |
| Storage | Parquet files (Medallion Architecture) |
| Warehouse | DuckDB |
| Dashboard | Streamlit + Plotly |
| Language | Python 3.11 |

## Key Features

- **Real-time streaming** — Kafka ingests 4 event types simultaneously
- **Medallion Architecture** — Bronze → Silver → Gold data layers
- **SCD Type 2** — Full user history tracking with is_current flag
- **Star Schema** — Optimized Gold layer for analytics queries
- **Conversion Funnel** — Click → Cart → Order drop-off analysis
- **Customer Segmentation** — VIP / Regular / New / Visitor classification
- **Live Dashboard** — Interactive charts with Plotly and Streamlit

## Project Structure
```
ecommerce-pipeline/
├── producer/
│   └── event_producer.py        # Kafka event producer (Faker)
├── spark_jobs/
│   ├── bronze_ingestion.py      # Kafka → Bronze (streaming)
│   ├── silver_transform.py      # Bronze → Silver (cleaning + SCD2)
│   └── gold_aggregation.py      # Silver → Gold (business metrics)
├── snowflake/
│   └── duckdb_warehouse.py      # Gold → DuckDB warehouse
├── dashboard/
│   └── app.py                   # Streamlit dashboard
├── docker-compose.yml           # Kafka + Zookeeper setup
└── requirements.txt             # Python dependencies
```

## Setup and Run

### Prerequisites
- Python 3.11
- Java 11
- Docker Desktop
- Hadoop winutils (Windows only)

### Installation
```bash
git clone https://github.com/YOUR_USERNAME/ecommerce-realtime-pipeline.git
cd ecommerce-realtime-pipeline
python -m venv venv
venv\Scripts\activate        # Windows
pip install -r requirements.txt
```

### Run the Pipeline

**1. Start Kafka:**
```bash
docker-compose up -d
```

**2. Start event producer (Terminal 1):**
```bash
python producer/event_producer.py
```

**3. Start Bronze ingestion (Terminal 2):**
```bash
python spark_jobs/bronze_ingestion.py
```

**4. Run Silver + Gold transforms (Terminal 3):**
```bash
python spark_jobs/silver_transform.py
python spark_jobs/gold_aggregation.py
```

**5. Load DuckDB warehouse:**
```bash
python snowflake/duckdb_warehouse.py
```

**6. Launch dashboard:**
```bash
streamlit run dashboard/app.py
```

Open `http://localhost:8501` in your browser.

## Dashboard Preview

- **KPI Cards** — Total Revenue, Orders, Customers, Conversion Rate
- **Revenue by Category** — Bar chart across all product categories
- **Top Products** — Pie chart of best sellers by revenue
- **Conversion Funnel** — Click → Cart → Order drop-off
- **Customer Segments** — VIP / Regular / New / Visitor breakdown

## Data Pipeline Details

### Bronze Layer
Raw events ingested from Kafka as-is into Parquet files every 10 seconds.

### Silver Layer
- Null removal and deduplication
- Text standardization (trim, upper/lower case)
- Timestamp parsing
- SCD Type 2 for user dimension

### Gold Layer
- Revenue aggregations by category
- Top products ranked by revenue
- Conversion funnel metrics
- User segmentation by spend

## Certifications
- Microsoft Certified: Azure Data Engineer Associate
- AWS Certified Data Engineer Associate
- Databricks Certified Data Engineer Associate
- SnowPro Core Certification
- Microsoft Certified: Power BI Data Analyst Associate