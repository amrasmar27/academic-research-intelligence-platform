# Research Trends page (`app/pages/2_Research_Trends.py`)

## What it shows
- **Four cards**
  - Papers in Elasticsearch: `es.health()` (SearchServer).
  - Categories: fixed at 162 for now.
  - Distinct authors (HLL): `data/results/hll_vs_exact`, row with rsd 0.02.
  - Papers streamed: sum of `num_input_rows` in the ES index `pipeline_metrics` for the query `stream-papers` (queried directly on ES, not through SearchServer).
- **Activity over time**: line chart of papers per week or month, from `data/results/category_weekly` / `category_monthly`. Weekly/Monthly radio and a year range slider. A paper with several categories is counted once per category, so the total is larger than the paper count.
- **Top 10 fastest-growing weeks**: table from `data/results/growth_top10` (batch job). growth % = (paper_count - previous_week_count) / previous_week_count x 100, only when the previous week had at least 20 papers. Computed on the data loaded locally (one shard of 11).
- **Compare categories**: multiselect (default: the 5 biggest categories) and one line per category, from `data/results/category_monthly`.
- **Alerts**: list from the ES index `alerts` (written by `StreamWindows`), joined with `weekly_baseline` to show the usual weekly average and how many times above normal. Rule: at least 20 papers and more than 2x the average.
- **Streaming activity**: last 50 micro-batches from the ES index `pipeline_metrics` (written by `PipelineMetrics`): bar chart of rows per batch and a table of the latest 10. The `query` column tells the two jobs apart: `stream-papers` (StreamToElastic) and `stream-windows` (StreamWindows).

## Needs
- `data/results/` generated locally (CleanDataset, then BatchAnalytics, then HyperLogLogAuthors).
- Elasticsearch on localhost:9200 and SearchServer on localhost:8080.
- The cards for streaming and the alerts list query Elasticsearch directly (requests to localhost:9200), not through SearchServer.
- Run: `py -m streamlit run app/Home.py`

## Known limits
- The streamed count includes test reruns (the same papers counted more than once).
- Only one dataset shard (293,148 papers) is loaded locally.
