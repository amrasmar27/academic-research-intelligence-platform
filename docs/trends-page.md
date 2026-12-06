# Research Trends page (`app/pages/2_Research_Trends.py`)

## What it shows
- **Four cards**
  - Papers in Elasticsearch: `es.health()` (SearchServer).
  - Categories: fixed at 162 for now.
  - Distinct authors (HLL): `data/results/hll_vs_exact`, row with rsd 0.02.
  - Papers streamed: sum of `num_input_rows` in the ES index `pipeline_metrics` for the query `stream-papers` (queried directly on ES, not through SearchServer).
- **Activity over time**: line chart of papers per week or month, from `data/results/category_weekly` / `category_monthly`. Weekly/Monthly radio and a year range slider. A paper with several categories is counted once per category, so the total is larger than the paper count.

## Needs
- `data/results/` generated locally (CleanDataset, then BatchAnalytics, then HyperLogLogAuthors).
- Elasticsearch on localhost:9200 and SearchServer on localhost:8080.
- Run: `py -m streamlit run app/Home.py`

## Known limits
- The streamed count includes test reruns (the same papers counted more than once).
- Only one dataset shard (293,148 papers) is loaded locally.
