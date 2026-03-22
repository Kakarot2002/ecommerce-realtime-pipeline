import os
import duckdb
import pandas as pd
import streamlit as st
import plotly.express as px
import plotly.graph_objects as go

# ── Page config ──────────────────────────────────────────────────────
st.set_page_config(
    page_title="E-Commerce Analytics",
    page_icon="🛒",
    layout="wide"
)

PROJECT_ROOT = "C:/Users/prabh/DataEngineer_projects/ecommerce-pipeline"
DB_PATH      = f"{PROJECT_ROOT}/data/warehouse.duckdb"

# ── Load data ────────────────────────────────────────────────────────
@st.cache_data
def load_data():
    conn = duckdb.connect(DB_PATH, read_only=True)
    revenue     = conn.execute("SELECT * FROM revenue_by_category ORDER BY total_revenue DESC").df()
    products    = conn.execute("SELECT * FROM top_products ORDER BY total_revenue DESC").df()
    funnel      = conn.execute("SELECT * FROM conversion_funnel ORDER BY stage_id").df()
    segments    = conn.execute("""
                    SELECT customer_segment, COUNT(*) as total_users
                    FROM user_summary
                    GROUP BY customer_segment
                    ORDER BY total_users DESC
                  """).df()
    conn.close()
    return revenue, products, funnel, segments

revenue, products, funnel, segments = load_data()

# ── Header ───────────────────────────────────────────────────────────
st.title("🛒 Real-Time E-Commerce Analytics Pipeline")
st.markdown("**Stack:** Kafka → PySpark → Medallion Architecture → DuckDB → Streamlit")
st.divider()

# ── KPI Cards ────────────────────────────────────────────────────────
st.subheader("Key Metrics")
k1, k2, k3, k4 = st.columns(4)

total_revenue = revenue["total_revenue"].sum()
total_orders  = revenue["total_orders"].sum()
total_users   = segments["total_users"].sum()
conv_rate     = funnel[funnel["stage_name"] == "Orders Placed"]["conversion_rate"].values[0]

k1.metric("Total Revenue",    f"₹{total_revenue:,.2f}")
k2.metric("Total Orders",     f"{total_orders:,}")
k3.metric("Total Customers",  f"{total_users:,}")
k4.metric("Conversion Rate",  f"{conv_rate}%")

st.divider()

# ── Row 1: Revenue + Products ────────────────────────────────────────
col1, col2 = st.columns(2)

with col1:
    st.subheader("Revenue by Category")
    fig = px.bar(
        revenue,
        x="category",
        y="total_revenue",
        color="category",
        text="total_revenue",
        color_discrete_sequence=px.colors.qualitative.Set2
    )
    fig.update_traces(texttemplate="₹%{text:,.0f}", textposition="outside")
    fig.update_layout(
        showlegend=False,
        xaxis_title="Category",
        yaxis_title="Revenue (₹)",
        plot_bgcolor="rgba(0,0,0,0)",
        paper_bgcolor="rgba(0,0,0,0)"
    )
    st.plotly_chart(fig, use_container_width=True)

with col2:
    st.subheader("Top Products by Revenue")
    fig2 = px.pie(
        products.head(5),
        names="product_name",
        values="total_revenue",
        hole=0.4,
        color_discrete_sequence=px.colors.qualitative.Set2
    )
    fig2.update_layout(
        plot_bgcolor="rgba(0,0,0,0)",
        paper_bgcolor="rgba(0,0,0,0)"
    )
    st.plotly_chart(fig2, use_container_width=True)

st.divider()

# ── Row 2: Funnel + Segments ─────────────────────────────────────────
col3, col4 = st.columns(2)

with col3:
    st.subheader("Conversion Funnel")
    fig3 = go.Figure(go.Funnel(
        y=funnel["stage_name"],
        x=funnel["user_count"],
        textinfo="value+percent initial",
        marker=dict(color=["#636EFA", "#EF553B", "#00CC96"])
    ))
    fig3.update_layout(
        plot_bgcolor="rgba(0,0,0,0)",
        paper_bgcolor="rgba(0,0,0,0)"
    )
    st.plotly_chart(fig3, use_container_width=True)

with col4:
    st.subheader("Customer Segments")
    fig4 = px.pie(
        segments,
        names="customer_segment",
        values="total_users",
        hole=0.4,
        color_discrete_sequence=["#FFD700", "#C0C0C0", "#4CAF50", "#2196F3"]
    )
    fig4.update_layout(
        plot_bgcolor="rgba(0,0,0,0)",
        paper_bgcolor="rgba(0,0,0,0)"
    )
    st.plotly_chart(fig4, use_container_width=True)

st.divider()

# ── Row 3: Detailed Tables ───────────────────────────────────────────
st.subheader("Revenue Details by Category")
st.dataframe(
    revenue.style.format({
        "total_revenue":    "₹{:,.2f}",
        "avg_order_value":  "₹{:,.2f}",
        "total_orders":     "{:,}",
        "total_units_sold": "{:,}",
        "unique_customers": "{:,}"
    }),
    use_container_width=True
)

st.subheader("Top Products Detail")
st.dataframe(
    products.style.format({
        "total_revenue":   "₹{:,.2f}",
        "avg_order_value": "₹{:,.2f}",
        "total_orders":    "{:,}",
        "total_units_sold":"{:,}"
    }),
    use_container_width=True
)

# ── Footer ───────────────────────────────────────────────────────────
st.divider()
st.markdown("""
**Pipeline Architecture:**
`Python Producer` → `Apache Kafka` → `PySpark Streaming` → `Bronze (Parquet)`
→ `Silver (Cleaned)` → `Gold (Aggregated)` → `DuckDB` → `Streamlit`

*Built with Medallion Architecture | SCD Type 2 | Star Schema Design*
""")