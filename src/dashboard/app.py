import pandas as pd
import streamlit as st
from sqlalchemy import create_engine, text
from src.storage.db import init_db, source_stats

DATABASE_URL = "sqlite:///./dashboard.db"

st.set_page_config(page_title="Multi-Source Dashboard", layout="wide")


@st.cache_resource
def get_engine():
    init_db()
    return create_engine(DATABASE_URL, connect_args={"check_same_thread": False})


@st.cache_data(ttl=30)
def load_records(source_filter: str | None = None) -> pd.DataFrame:
    engine = get_engine()
    query = "SELECT source, ingested_at, id, title, category, tags, timestamp FROM records"
    params = {}
    if source_filter and source_filter != "All":
        query += " WHERE source = :src"
        params["src"] = source_filter
    query += " ORDER BY ingested_at DESC LIMIT 1000"
    with engine.connect() as conn:
        return pd.read_sql(text(query), conn, params=params)


def main():
    st.title("Multi-Source Ingest Dashboard")

    stats = source_stats()

    # --- KPI row ---
    cols = st.columns(max(len(stats), 1))
    for col, (source, info) in zip(cols, stats.items()):
        col.metric(
            label=source,
            value=f"{info['count']:,} records",
            delta=str(info["last_ingested"])[:19] if info["last_ingested"] else "never",
        )

    st.divider()

    # --- Filters ---
    sources = ["All"] + list(stats.keys())
    selected_source = st.selectbox("Filter by source", sources)
    df = load_records(selected_source if selected_source != "All" else None)

    # --- Bar chart ---
    if not df.empty:
        st.subheader("Records per source")
        chart_data = df.groupby("source").size().reset_index(name="count")
        st.bar_chart(chart_data.set_index("source"))

    st.subheader(f"Records ({len(df):,})")
    st.dataframe(df, use_container_width=True, hide_index=True)


if __name__ == "__main__":
    main()
