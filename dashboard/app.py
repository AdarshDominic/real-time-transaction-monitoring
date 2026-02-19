import time
from datetime import datetime, timezone, timedelta

import pandas as pd
import psycopg
import streamlit as st

from services.config import PG_HOST, PG_PORT, PG_DB, PG_USER, PG_PASSWORD

st.set_page_config(page_title="RT Transaction Monitoring Demo", layout="wide")
st.title("Real-Time Transaction Monitoring (Demo)")


def conninfo():
    return f"host={PG_HOST} port={PG_PORT} dbname={PG_DB} user={PG_USER} password={PG_PASSWORD}"


@st.cache_data(ttl=1.5)
def load_alerts(limit=200):
    with psycopg.connect(conninfo()) as conn:
        df = pd.read_sql_query(
            f"""
            SELECT created_at, severity, rule_name, customer_id, event_id, case_id, reason
            FROM alerts
            ORDER BY created_at DESC
            LIMIT {int(limit)}
            """,
            conn,
        )
    return df


@st.cache_data(ttl=1.5)
def load_txns(limit=200):
    with psycopg.connect(conninfo()) as conn:
        df = pd.read_sql_query(
            f"""
            SELECT created_at, customer_id, counterparty_id, merchant_id, amount, currency, channel, country, event_id
            FROM transactions
            ORDER BY created_at DESC
            LIMIT {int(limit)}
            """,
            conn,
        )
    return df


@st.cache_data(ttl=1.5)
def load_cases(limit=200, status=None):
    where = ""
    params = []
    if status:
        where = "WHERE status = %s"
        params = [status]

    q = f"""
      SELECT case_id, created_at, updated_at, status, severity, customer_id, title, summary
      FROM cases
      {where}
      ORDER BY created_at DESC
      LIMIT {int(limit)}
    """
    with psycopg.connect(conninfo()) as conn:
        df = pd.read_sql_query(q, conn, params=params)
    return df


def close_case(case_id: str):
    with psycopg.connect(conninfo()) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "UPDATE cases SET status='CLOSED', updated_at=NOW() WHERE case_id=%s",
                (case_id,),
            )
        conn.commit()


def reopen_case(case_id: str):
    with psycopg.connect(conninfo()) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "UPDATE cases SET status='OPEN', updated_at=NOW() WHERE case_id=%s",
                (case_id,),
            )
        conn.commit()


def case_details(case_id: str):
    with psycopg.connect(conninfo()) as conn:
        df = pd.read_sql_query(
            """
            SELECT a.created_at, a.severity, a.rule_name, a.customer_id, a.event_id, a.reason
            FROM alerts a
            WHERE a.case_id = %s
            ORDER BY a.created_at DESC
            LIMIT 200
            """,
            conn,
            params=(case_id,),
        )
    return df


# ---- Controls ----
colA, colB, colC = st.columns([1, 1, 1])
limit = colA.slider("Rows", 50, 1000, 200, 50)
auto = colB.toggle("Auto-refresh", value=True)
refresh = colC.number_input("Refresh seconds", min_value=1, max_value=10, value=2, step=1)

tabs = st.tabs(["Live Alerts", "Recent Transactions", "Cases", "Metrics"])

# ---- Alerts tab ----
with tabs[0]:
    st.subheader("Alerts (latest first)")
    df = load_alerts(limit)
    st.dataframe(df, use_container_width=True, height=520)

# ---- Transactions tab ----
with tabs[1]:
    st.subheader("Transactions (latest first)")
    df2 = load_txns(limit)
    st.dataframe(df2, use_container_width=True, height=520)

# ---- Cases tab ----
with tabs[2]:
    st.subheader("Case Management")

    c1, c2, c3 = st.columns([1.5, 1, 1])
    status_filter = c2.selectbox("Status", ["OPEN", "CLOSED"], index=0)
    show_details = c3.toggle("Show selected case alerts", value=True)

    cases_df = load_cases(limit=limit, status=status_filter)
    c1.metric("Cases (filtered)", int(len(cases_df)))

    st.dataframe(cases_df, use_container_width=True, height=360)

    st.divider()

    if cases_df.empty:
        st.info("No cases found for the selected status.")
    else:
        st.markdown("### Update a case")
        selected_case = st.selectbox("Select case_id", cases_df["case_id"].tolist())

        b1, b2 = st.columns(2)
        if status_filter == "OPEN":
            if b1.button("Close case", type="primary"):
                close_case(selected_case)
                st.cache_data.clear()
                st.success(f"Closed case {selected_case}")
                st.rerun()
        else:
            if b1.button("Re-open case", type="primary"):
                reopen_case(selected_case)
                st.cache_data.clear()
                st.success(f"Re-opened case {selected_case}")
                st.rerun()

        if show_details:
            st.markdown("### Alerts inside selected case (latest first)")
            details_df = case_details(selected_case)
            st.dataframe(details_df, use_container_width=True, height=280)

# ---- Metrics tab ----
with tabs[3]:
    st.subheader("Quick metrics (last 15 minutes)")
    with psycopg.connect(conninfo()) as conn:
        since = datetime.now(timezone.utc) - timedelta(minutes=15)

        a = pd.read_sql_query(
            "SELECT severity, COUNT(*) AS cnt FROM alerts WHERE created_at >= %s GROUP BY severity ORDER BY cnt DESC",
            conn,
            params=(since,),
        )
        r = pd.read_sql_query(
            "SELECT rule_name, COUNT(*) AS cnt FROM alerts WHERE created_at >= %s GROUP BY rule_name ORDER BY cnt DESC",
            conn,
            params=(since,),
        )
        cs = pd.read_sql_query(
            "SELECT status, COUNT(*) AS cnt FROM cases WHERE created_at >= %s GROUP BY status ORDER BY cnt DESC",
            conn,
            params=(since,),
        )

    x1, x2, x3 = st.columns(3)
    x1.write("Alerts by severity")
    x1.dataframe(a, use_container_width=True, height=220)

    x2.write("Alerts by rule")
    x2.dataframe(r, use_container_width=True, height=220)

    x3.write("Cases by status")
    x3.dataframe(cs, use_container_width=True, height=220)


if auto:
    time.sleep(float(refresh))
    st.rerun()
