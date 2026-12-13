"""WikiPulse dashboard: live alerts from MongoDB.

Run: streamlit run dashboard/app.py
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))  # repo root, for `common`

import streamlit as st
from pymongo import MongoClient
from pymongo.errors import PyMongoError

from common.config import load_config
from dashboard.data import (
    fetch_alerts,
    filter_frame,
    list_runs,
    summarize_topics,
    to_frame,
    topic_series,
)

st.set_page_config(page_title="WikiPulse", page_icon="📈", layout="wide")


@st.cache_resource
def get_collection():
    cfg = load_config()
    client = MongoClient(cfg["mongo"]["uri"], serverSelectionTimeoutMS=3000)
    return client[cfg["mongo"]["database"]][cfg["mongo"]["alerts_collection"]]


st.title("WikiPulse")
st.caption("Breaking events detected from Wikipedia's live edit stream. Times are UTC.")

try:
    coll = get_collection()
    runs = list_runs(coll)
except PyMongoError as exc:  # Mongo down: say so instead of a stack trace
    st.error(f"Cannot reach MongoDB ({type(exc).__name__}). Is `docker compose up -d` running?")
    st.stop()

with st.sidebar:
    st.header("Filters")
    if not runs:
        st.info("No alerts yet.")
        st.stop()
    run_id = st.selectbox("Run", runs, index=runs.index("live") if "live" in runs else 0)
    all_langs = sorted(coll.distinct("lang", {"run_id": run_id}))
    langs = st.multiselect("Languages", all_langs, default=all_langs)
    min_score = st.slider("Minimum score", 0.0, 50.0, 0.0, 0.5)
    auto = st.toggle("Auto-refresh (10 s)", value=(run_id == "live"))


@st.fragment(run_every="10s" if auto else None)
def panel() -> None:
    df = filter_frame(to_frame(fetch_alerts(coll, run_id)), langs, min_score)
    topics = summarize_topics(df)

    c1, c2, c3 = st.columns(3)
    c1.metric("Topics alerted", len(topics))
    c2.metric("Alert windows", len(df))
    c3.metric("Top score", f"{topics['peak_score'].max():.1f}" if len(topics) else "–")

    st.subheader("Newest alerts")
    if topics.empty:
        st.info("No alerts match the filters.")
        return
    st.dataframe(
        topics,
        hide_index=True,
        width="stretch",
        column_config={
            "url": st.column_config.LinkColumn("article", display_text="open"),
            "first_seen": st.column_config.DatetimeColumn("first seen", format="MMM D, HH:mm"),
            "last_alert": st.column_config.DatetimeColumn("last alert", format="MMM D, HH:mm"),
            "peak_score": st.column_config.NumberColumn("peak score", format="%.1f"),
            "peak_events": "peak edits",
            "peak_users": "peak editors",
        },
    )

    st.subheader("Activity per topic")
    labels = [f"{r.lang} · {r.topic}" for r in topics.itertuples()]
    choice = st.selectbox("Topic", range(len(labels)), format_func=lambda i: labels[i])
    row = topics.iloc[choice]
    st.line_chart(topic_series(df, row["lang"], row["topic"]))
    st.caption("Each point is one 15-minute window (sliding every 5 minutes).")


panel()
