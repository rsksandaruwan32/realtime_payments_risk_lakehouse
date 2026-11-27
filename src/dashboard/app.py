import sys
import time
from datetime import datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import pandas as pd
import plotly.express as px
import streamlit as st

from src.config import settings
from src.streaming.lakehouse_writer import (
    get_duckdb_connection,
    read_delta_transactions,
)

REFRESH_SECONDS = 5

st.set_page_config(
    page_title="Real-Time Payments Risk Lakehouse",
    page_icon="⚡",
    layout="wide",
)

st.title("⚡ Real-Time Payments Risk Lakehouse")
st.caption(
    "Kafka streaming, Delta Lake bronze storage, DuckDB analytics, "
    "dbt transformations, and real-time fraud alerts."
)


def refresh_later() -> None:
    time.sleep(REFRESH_SECONDS)
    st.rerun()


@st.cache_data(ttl=REFRESH_SECONDS)
def load_transactions() -> pd.DataFrame:
    try:
        records = read_delta_transactions(limit=5000)
    except Exception:
        return pd.DataFrame()

    if not records:
        return pd.DataFrame()

    return pd.DataFrame(records)


@st.cache_data(ttl=REFRESH_SECONDS)
def load_alerts() -> pd.DataFrame:
    if not settings.duckdb_path.exists():
        return pd.DataFrame()

    try:
        connection = get_duckdb_connection(read_only=True)
    except Exception:
        return pd.DataFrame()

    try:
        return connection.execute(
            """
            SELECT
                alert_id,
                account_id,
                transaction_id,
                rule,
                severity,
                detected_at,
                alert_details
            FROM bronze_risk_alerts
            ORDER BY detected_at DESC
            LIMIT 500
            """
        ).fetchdf()
    except Exception:
        return pd.DataFrame()
    finally:
        connection.close()


transactions = load_transactions()
alerts = load_alerts()

if transactions.empty:
    st.warning(
        "No transactions yet. Start the producer and consumer. "
        f"This page refreshes every {REFRESH_SECONDS} seconds."
    )
    refresh_later()
    st.stop()

transactions["occurred_at"] = pd.to_datetime(transactions["occurred_at"])
transactions["amount"] = pd.to_numeric(transactions["amount"])
transactions = transactions.sort_values("occurred_at").reset_index(drop=True)

latest_time = transactions["occurred_at"].max()
last_5_minutes = latest_time - timedelta(minutes=5)

recent = transactions[transactions["occurred_at"] >= last_5_minutes].copy()

col1, col2, col3, col4 = st.columns(4)

col1.metric("Transactions stored", value=len(transactions))
col2.metric("Transactions last 5 min", value=len(recent))
col3.metric(
    "Total amount last 5 min",
    value=f"€{recent['amount'].sum():,.2f}",
)
col4.metric("Active risk alerts", value=len(alerts))

st.subheader("Live transaction volume")

if not recent.empty:
    recent["minute"] = recent["occurred_at"].dt.floor("min")
    volume = (
        recent.groupby("minute")
        .agg(
            transactions=("event_id", "count"),
            total_amount=("amount", "sum"),
        )
        .reset_index()
    )

    fig = px.bar(
        volume,
        x="minute",
        y="transactions",
        title="Transactions per minute",
        labels={"minute": "Minute", "transactions": "Transactions"},
    )

    st.plotly_chart(fig, use_container_width=True)
else:
    st.info("No transactions in the last 5 minutes.")

st.subheader("Risk alerts")

if alerts.empty:
    st.info("No risk alerts detected yet.")
else:
    alert_counts = alerts["rule"].value_counts().reset_index()
    alert_counts.columns = ["rule", "alerts"]

    fig_alerts = px.bar(
        alert_counts,
        x="rule",
        y="alerts",
        color="rule",
        title="Alerts by rule",
    )

    st.plotly_chart(fig_alerts, use_container_width=True)

    st.dataframe(
        alerts[
            [
                "detected_at",
                "account_id",
                "transaction_id",
                "rule",
                "severity",
            ]
        ],
        use_container_width=True,
        hide_index=True,
    )

st.subheader("Top accounts by spend")

if not recent.empty:
    account_spend = (
        recent.groupby("account_id")
        .agg(
            transactions=("event_id", "count"),
            total_amount=("amount", "sum"),
        )
        .sort_values("total_amount", ascending=False)
        .head(10)
        .reset_index()
    )

    st.dataframe(account_spend, use_container_width=True, hide_index=True)
else:
    st.info("No account activity in the last 5 minutes.")

st.subheader("Bronze Delta Lake preview")

st.dataframe(
    transactions.tail(20).iloc[::-1][
        [
            "occurred_at",
            "account_id",
            "merchant_category",
            "amount",
            "currency",
            "country",
            "status",
        ]
    ],
    use_container_width=True,
    hide_index=True,
)

st.caption(
    f"Auto-refreshing every {REFRESH_SECONDS} seconds. "
    f"Last updated: {datetime.now():%H:%M:%S}"
)

refresh_later()