# Real-Time E-Commerce Analytics Pipeline 🛒

A production-grade, end-to-end real-time data engineering pipeline built
with Apache Kafka, PySpark, Medallion Architecture, DuckDB, and Streamlit.

## Architecture
```
Python Producer → Apache Kafka → PySpark Streaming → Bronze Layer (Parquet)
→ Silver Layer (Cleaned) → Gold Layer (Aggregated) → DuckDB → Streamlit Dashboard
```

## Dashboard Preview

### KPI Metrics
![KPI Cards](screenshots/01_kpi_cards.png)

### Revenue by Category & Top Products and Conversion Funnel & Customer Segments
![Revenue and Products & Funnel and Segments ](screenshots/02_funnel_segments.png)

### Detailed Data Tables
![Data Tables](screenshots/03_data_tables.png)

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
├── screenshots/                 # Dashboard previews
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
git clone https://github.com/Kakarot2002/ecommerce-realtime-pipeline.git
cd ecommerce-realtime-pipeline
python -m venv venv
venv\Scripts\activate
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