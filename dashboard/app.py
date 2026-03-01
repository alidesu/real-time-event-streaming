"""
Streamlit Dashboard: Live-updating transaction monitoring dashboard.
Run with: streamlit run dashboard/app.py
"""

import sys
from pathlib import Path

# Ensure the project root is on the Python path
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import streamlit as st
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from datetime import datetime, timedelta, timezone
import time

from database.db_utils import get_connection


# ── Page Config ──────────────────────────────────────────────
st.set_page_config(
    page_title="🔴 Live Transaction Monitor",
    page_icon="🔴",
    layout="wide",
    initial_sidebar_state="expanded",
)

st.title("🔴 Real-Time Transaction Monitor")
st.caption("Live fraud detection & transaction analytics dashboard")


# ── Helper Functions ─────────────────────────────────────────
@st.cache_resource
def get_db_connection():
    """Cache the DB connection across reruns."""
    return get_connection()


def run_query(query: str, params: tuple = None) -> pd.DataFrame:
    """Execute a query and return a DataFrame."""
    conn = get_db_connection()
    try:
        return pd.read_sql_query(query, conn, params=params)
    except Exception:
        # Reconnect if connection was lost
        st.cache_resource.clear()
        conn = get_db_connection()
        return pd.read_sql_query(query, conn, params=params)


# ── Sidebar Controls ─────────────────────────────────────────
with st.sidebar:
    st.header("⚙️ Controls")
    refresh_rate = st.slider("Refresh interval (seconds)", 2, 30, 5)
    time_window = st.selectbox(
        "Time window",
        options=[5, 15, 30, 60],
        index=1,
        format_func=lambda x: f"Last {x} minutes",
    )
    st.divider()
    st.info("💡 The dashboard auto-refreshes every few seconds to show live data.")


# ── KPI Metrics Row ──────────────────────────────────────────
cutoff = datetime.now(timezone.utc) - timedelta(minutes=time_window)

total_df = run_query(
    "SELECT COUNT(*) as total, "
    "COALESCE(SUM(amount), 0) as volume, "
    "COALESCE(AVG(amount), 0) as avg_amount "
    "FROM transactions WHERE event_timestamp >= %s",
    (cutoff,),
)

fraud_df = run_query(
    "SELECT COUNT(*) as fraud_count FROM transactions "
    "WHERE is_fraud = true AND event_timestamp >= %s",
    (cutoff,),
)

col1, col2, col3, col4 = st.columns(4)
col1.metric("📊 Total Transactions", f"{total_df['total'].iloc[0]:,}")
col2.metric("💰 Total Volume", f"${total_df['volume'].iloc[0]:,.2f}")
col3.metric("📈 Avg Amount", f"${total_df['avg_amount'].iloc[0]:,.2f}")
col4.metric(
    "🚨 Fraud Alerts",
    f"{fraud_df['fraud_count'].iloc[0]:,}",
    delta=None,
    delta_color="inverse",
)

st.divider()

# ── Charts Row ───────────────────────────────────────────────
chart_col1, chart_col2 = st.columns(2)

# Chart 1: Transactions per minute (time series)
with chart_col1:
    st.subheader("📈 Transactions Per Minute")
    tpm_df = run_query(
        """
        SELECT
            date_trunc('minute', event_timestamp) as minute,
            COUNT(*) as txn_count,
            SUM(CASE WHEN is_fraud THEN 1 ELSE 0 END) as fraud_count
        FROM transactions
        WHERE event_timestamp >= %s
        GROUP BY minute
        ORDER BY minute
        """,
        (cutoff,),
    )

    if not tpm_df.empty:
        fig = go.Figure()
        fig.add_trace(go.Scatter(
            x=tpm_df["minute"], y=tpm_df["txn_count"],
            mode="lines+markers", name="Total",
            line=dict(color="#636EFA", width=2),
        ))
        fig.add_trace(go.Bar(
            x=tpm_df["minute"], y=tpm_df["fraud_count"],
            name="Fraud", marker_color="#EF553B", opacity=0.6,
        ))
        fig.update_layout(height=350, margin=dict(l=20, r=20, t=20, b=20))
        st.plotly_chart(fig, width="stretch")
    else:
        st.info("Waiting for data...")

# Chart 2: Transactions by category
with chart_col2:
    st.subheader("🏷️ By Category")
    cat_df = run_query(
        """
        SELECT category, COUNT(*) as count, SUM(amount) as total_amount
        FROM transactions
        WHERE event_timestamp >= %s
        GROUP BY category
        ORDER BY count DESC
        """,
        (cutoff,),
    )

    if not cat_df.empty:
        fig = px.pie(
            cat_df, values="count", names="category",
            color_discrete_sequence=px.colors.qualitative.Set2,
        )
        fig.update_layout(height=350, margin=dict(l=20, r=20, t=20, b=20))
        st.plotly_chart(fig, width="stretch")
    else:
        st.info("Waiting for data...")

st.divider()

# ── Recent Fraud Alerts Table ────────────────────────────────
st.subheader("🚨 Recent Fraud Alerts")
fraud_table = run_query(
    """
    SELECT event_timestamp, user_id, amount, merchant, city, fraud_reason
    FROM transactions
    WHERE is_fraud = true AND event_timestamp >= %s
    ORDER BY event_timestamp DESC
    LIMIT 20
    """,
    (cutoff,),
)

if not fraud_table.empty:
    st.dataframe(
        fraud_table,
        width="stretch",
        column_config={
            "amount": st.column_config.NumberColumn("Amount", format="$%.2f"),
            "event_timestamp": st.column_config.DatetimeColumn("Time", format="HH:mm:ss"),
        },
    )
else:
    st.success("✅ No fraud alerts in this time window.")

# ── Auto-refresh ─────────────────────────────────────────────
time.sleep(refresh_rate)
st.rerun()
