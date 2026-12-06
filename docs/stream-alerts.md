# Stream alerts (Structured Streaming)

Job: `src/main/scala/streaming/StreamWindows.scala`

## What it does
Reads `papers.raw` from Kafka, counts papers per **week** and **primary_category**
(7-day windows starting on Monday, 2-day watermark, update mode), and raises an
alert when a category's weekly count is above `Factor * baseline` and at least `MinCount`.

- `Factor = 2.0`
- `MinCount = 20` (so tiny categories with a baseline of ~0.5 papers/week do not alert on 2 papers)
- `baseline` = average weekly papers per category, read at start-up from
  `data/results/weekly_baseline` (parquet, columns `category`, `average_weekly_papers`),
  which is produced by `BatchAnalytics`. A category that is not in the table never alerts.

## Where alerts go
1. **Elasticsearch** index `alerts`, `PUT /alerts/_doc/<id>` with
   `id = <category>_<week_start>` (spaces replaced by `_`).
   Because the count grows inside the same week (update mode), the same id is
   overwritten, so there is one document per category and week.
2. **Kafka** topic `papers.alerts`, key = same id, value = same JSON.
   Each id is sent once per run (in-memory set `alerted`), because Kafka has no upsert.

Alert JSON:

```json
{"category":"cs.LG","week_start":"2026-11-30 00:00:00","count":201}
```

## Metrics
The job registers `PipelineMetrics("stream-windows")`, so every micro-batch also writes
a document to `pipeline_metrics` (see `docs/pipeline-metrics.md`) with `query = "stream-windows"`.

## Run
1. Start Kafka and Elasticsearch (`docker`).
2. Run `CleanDataset`, then `BatchAnalytics` (creates `data/results/weekly_baseline`; `data/` is not in git, so every machine must run it once).
3. Run `streaming.StreamWindows`.
4. Run `PapersProducer` to feed `papers.raw`.
5. Check: `GET http://localhost:9200/alerts/_search`.

## Known limits
- The baseline is read once at start-up; re-run `BatchAnalytics` and restart the job to refresh it.
- The baseline counts every category of a paper, while the stream counts only `primary_category`.
- The `alerted` set is in memory, so after a restart an alert can be sent to Kafka again
  (Elasticsearch stays correct because of the upsert).
