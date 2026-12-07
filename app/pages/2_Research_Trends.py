import pandas as pd
import requests
import streamlit as st

from lib import es, style

style.setup("Research Trends")

hll = pd.read_parquet("data/results/hll_vs_exact")
estimate = hll[hll["rsd"] == 0.02]["distinct_authors"].iloc[0]
category_count = pd.read_parquet("data/results/weekly_baseline")["category"].nunique()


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
    st.metric("Categories", category_count)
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

st.subheader("Top 10 fastest-growing weeks")
growth = pd.read_parquet("data/results/growth_top10")
st.dataframe(growth, hide_index=True)
st.caption(
    "Top 10 weekly jumps in our dataset. "
    "growth % = (paper_count - previous_week_count) / previous_week_count x 100. "
    "Only weeks with at least 20 papers the week before."
)

st.subheader("Compare categories")
monthly = pd.read_parquet("data/results/category_monthly")
monthly["date"] = pd.to_datetime(monthly["month_start"])
top5 = monthly.groupby("category")["paper_count"].sum().nlargest(5).index.tolist()
chosen = st.multiselect(
    "Categories", sorted(monthly["category"].unique()), default=top5
)
picked = monthly[monthly["category"].isin(chosen)]
lines = picked.pivot_table(
    index="date", columns="category", values="paper_count", aggfunc="sum"
)
st.line_chart(lines)

st.subheader("Alerts")


def load_alerts():
    body = {"size": 200, "sort": [{"count": "desc"}]}
    reply = requests.post("http://localhost:9200/alerts/_search", json=body, timeout=15)
    hits = reply.json()["hits"]["hits"]
    return pd.DataFrame([hit["_source"] for hit in hits])


alerts = load_alerts()
baseline = pd.read_parquet("data/results/weekly_baseline")
alerts = alerts.merge(baseline, on="category")
alerts["times_normal"] = (alerts["count"] / alerts["average_weekly_papers"]).round(1)
alerts["average_weekly_papers"] = alerts["average_weekly_papers"].round(1)
st.dataframe(
    alerts[["week_start", "category", "count", "average_weekly_papers", "times_normal"]],
    hide_index=True,
)
st.caption(
    "A weekly alert fires when a category has at least 20 papers and more than "
    "2x its usual weekly average."
)

st.subheader("Streaming activity")


def load_batches():
    body = {"size": 50, "sort": [{"timestamp": "desc"}]}
    reply = requests.post("http://localhost:9200/pipeline_metrics/_search", json=body, timeout=15)
    hits = reply.json()["hits"]["hits"]
    return pd.DataFrame([hit["_source"] for hit in hits])


batches = load_batches()
batches["timestamp"] = pd.to_datetime(batches["timestamp"])
st.bar_chart(batches.set_index("timestamp")["num_input_rows"])
st.dataframe(
    batches[["timestamp", "query", "batch_id", "num_input_rows", "processed_rows_per_sec", "batch_duration_ms"]].head(10),
    hide_index=True,
)
st.caption("Last 50 micro-batches of the Spark streaming jobs, from the pipeline_metrics index.")
