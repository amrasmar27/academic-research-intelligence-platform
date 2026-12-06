import pandas as pd
import requests
import streamlit as st

from lib import es, style

style.setup("Research Trends")

hll = pd.read_parquet("data/results/hll_vs_exact")
estimate = hll[hll["rsd"] == 0.02]["distinct_authors"].iloc[0]


def streamed_count():
    body = {
        "size": 0,
        "query": {"term": {"query.keyword": "stream-papers"}},
        "aggs": {"rows": {"sum": {"field": "num_input_rows"}}},
    }
    reply = requests.post("http://localhost:9200/pipeline_metrics/_search", json=body, timeout=15)
    return int(reply.json()["aggregations"]["rows"]["value"])


col1, col2, col3, col4 = st.columns(4)

with col1:
    info = es.health()
    st.metric("Papers in Elasticsearch", f"{info['papers']:,}")
with col2:
    st.metric("Categories", 162)
with col3:
    st.metric("Distinct authors (HLL)", f"{estimate:,}")
with col4:
    st.metric("Papers streamed", f"{streamed_count():,}")

st.subheader("Activity over time")
granularity = st.radio("Granularity", ["Weekly", "Monthly"], horizontal=True)

if granularity == "Weekly":
    df = pd.read_parquet("data/results/category_weekly")
    df["date"] = pd.to_datetime(df["week_start"])
else:
    df = pd.read_parquet("data/results/category_monthly")
    df["date"] = pd.to_datetime(df["month_start"])

first_year = int(df["date"].dt.year.min())
last_year = int(df["date"].dt.year.max())
years = st.slider("Years", first_year, last_year, (first_year, last_year))

df = df[df["date"].dt.year.between(years[0], years[1])]
activity = df.groupby("date")["paper_count"].sum()
st.line_chart(activity)
st.caption("A paper with several categories is counted once per category.")