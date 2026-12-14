"""Streamhouse retail dashboard (Streamlit). Run it with scripts/start.sh or:

    streamlit run streamhouse_retail/dashboard/app.py --server.port 8501

Page 1, Lightning Tables, is the centrepiece. All data access lives in `dashboard/data.py` (unit tested).
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import pandas as pd  # noqa: E402
import streamlit as st  # noqa: E402

from streamhouse_retail.config import load_settings  # noqa: E402
from streamhouse_retail.dashboard import data  # noqa: E402
from streamhouse_retail.errors import StreamhouseError  # noqa: E402
from streamhouse_retail.lightning.client import LightningClient  # noqa: E402
from streamhouse_retail.lightning.store import load_config  # noqa: E402

PAGES = ["Lightning Tables", "At-risk orders", "SKU stock health", "Alerts feed", "Iceberg history",
         "Component health"]


def show(result: data.Loaded, empty: str = "No rows yet.") -> None:
    """Render a Loaded: a table, an info box when empty, or a warning explaining what is down."""
    if not result.ok:
        st.warning(result.error)
    elif not result.rows:
        st.info(empty)
    else:
        st.dataframe(pd.DataFrame(result.rows), use_container_width=True, hide_index=True)


def lightning_page(settings, client) -> None:
    st.header("Lightning Tables")
    st.caption("A Kafka topic is an append-only log of versions. A Lightning Table serves the latest row per key "
               "with a point lookup, straight from the topic. Locally this is an emulation of Confluent Lightning "
               "Tables (config/lightning.yaml); with STREAMHOUSE_PROFILE=cloud the same calls go to Confluent.")
    overview = data.lightning_overview(settings, client)
    st.subheader("Enabled topics")
    show(overview, "No Lightning tables are enabled.")
    if not overview.ok:
        return

    tables = data.table_names()
    table = st.selectbox("Lightning table", tables, key="lt_table")
    cfg = load_config().tables[table]
    st.markdown(f"**Kafka topic** `{cfg.topic}`  |  **key** `{', '.join(cfg.key)}`  |  "
                f"**mode** `{cfg.mode}`" + (f"  |  **version column** `{cfg.version}`" if cfg.version else ""))

    left, right = st.columns(2)
    with left:
        st.subheader("Kafka topic: newest messages")
        st.caption("Raw log. The same key appears once per version.")
        if st.button("Read newest messages", key="lt_tail"):
            st.session_state["lt_tail_result"] = data.topic_tail(settings, table, 20)
        show(st.session_state.get("lt_tail_result", data.Loaded()), "Press the button to read the topic.")
    with right:
        st.subheader("Lightning Table: latest rows")
        st.caption("What a query returns: one row per key." if cfg.mode == "latest"
                   else "A history table keeps every version, like Lightning's raw output.")
        show(data.latest_rows(client, table, 20))

    st.subheader("Follow one key")
    st.caption("All Kafka versions of a key next to the row Lightning serves for it.")
    sample = data.sample_key(client, table)
    values = {col: st.text_input(col, value=sample.get(col, ""), key=f"lt_key_{table}_{col}") for col in cfg.key}
    if st.button("Look up", key="lt_lookup") and all(values.values()):
        with st.spinner("Scanning the topic..."):
            kafka_rows, lightning_rows = data.key_side_by_side(settings, client, table, values)
        a, b = st.columns(2)
        with a:
            st.markdown(f"**Kafka versions ({len(kafka_rows.rows)})**")
            show(kafka_rows, "No message with this key.")
        with b:
            st.markdown(f"**Lightning rows ({len(lightning_rows.rows)})**")
            show(lightning_rows, "No row with this key.")

    st.subheader("Query a Lightning table")
    sql = st.text_area("Read-only SELECT", value=f"SELECT * FROM {table} LIMIT 5", key="lt_sql", height=80)
    if st.button("Run query", key="lt_run"):
        try:
            show(data.Loaded(rows=client.query(sql)), "The query returned no rows.")
        except StreamhouseError as exc:
            st.warning(str(exc))
        except Exception as exc:  # noqa: BLE001 - never crash the page
            st.warning(f"query failed ({exc.__class__.__name__})")


def risk_page(client) -> None:
    st.header("At-risk orders")
    st.caption("Orders Flink currently rates HIGH or BREACHED against their delivery promise (Lightning table order_state).")
    counts = data.risk_counts(client)
    if counts.ok:
        cols = st.columns(len(counts.rows) or 1)
        for col, row in zip(cols, counts.rows):
            col.metric(row["sla_risk"], row["orders"])
    else:
        st.warning(counts.error)
    show(data.at_risk_orders(client), "No order is at risk.")


def sku_page(client) -> None:
    st.header("SKU stock health")
    st.caption("Stock against reservations per SKU, computed by Flink (Lightning table sku_stock_health).")
    show(data.sku_health(client))


def alerts_page(client) -> None:
    st.header("Alerts feed")
    st.caption("One alert when an order first reaches HIGH and one when it first reaches BREACHED.")
    show(data.alerts_feed(client), "No alerts yet.")


def iceberg_page(settings) -> None:
    st.header("Iceberg history")
    st.caption("Tableflow keeps the topics as Apache Iceberg tables. Lightning answers 'now'; Iceberg answers 'over the last days'.")
    st.subheader("Tables")
    show(data.iceberg_status(settings), "No Iceberg tables yet; start Tableflow.")
    days = st.slider("Window (days of data)", 1, 30, 7)
    if st.button("Run analytics"):
        report = data.iceberg_report(settings, days)
        if not report.ok:
            st.warning(report.error)
            return
        result = report.rows[0]
        for key, title in (("sla_summary", "SLA breach rate"), ("order_to_ship_hours", "Order-to-ship hours by warehouse"),
                           ("alert_drivers_by_sku", "SKUs behind the most alerts"),
                           ("alert_drivers_by_warehouse", "Warehouses and carriers behind the most alerts"),
                           ("warehouse_kpis", "Warehouse KPIs")):
            st.subheader(title)
            show(data.Loaded(rows=result[key]))


def health_page(settings) -> None:
    st.header("Component health")
    for row in data.component_health(settings):
        (st.success if row["up"] else st.error)(f"{row['component']}: {row['detail']}")
    st.caption("Flink UI http://localhost:8081  |  Lightning API http://localhost:8090/docs")


def main() -> None:
    st.set_page_config(page_title="Streamhouse retail", layout="wide")
    st.title("Northwind Outfitters: order fulfilment on Streamhouse")
    settings = load_settings()
    client = LightningClient(settings)
    page = st.sidebar.radio("Page", PAGES)
    st.sidebar.caption(f"profile: {settings.profile}")
    if st.sidebar.button("Refresh"):
        st.rerun()
    {"Lightning Tables": lambda: lightning_page(settings, client),
     "At-risk orders": lambda: risk_page(client),
     "SKU stock health": lambda: sku_page(client),
     "Alerts feed": lambda: alerts_page(client),
     "Iceberg history": lambda: iceberg_page(settings),
     "Component health": lambda: health_page(settings)}[page]()


if __name__ == "__main__":
    main()
