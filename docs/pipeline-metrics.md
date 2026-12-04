# pipeline_metrics: format of the streaming metrics

Owner: Saif (writes it). Reader: Amr (System Status page, Spark panel).

## What it is

After every micro-batch, the streaming jobs write one small document into the
Elasticsearch index `pipeline_metrics`. The numbers come from Spark's own
progress report (`lastProgress` / `StreamingQueryListener`). The System Status
page reads the newest documents to show how healthy the Spark side is.

## One document per batch

```json
{
  "query": "stream-papers",
  "batch_id": 12,
  "timestamp": "2026-12-04T14:55:00.000Z",
  "num_input_rows": 488,
  "input_rows_per_sec": 120.5,
  "processed_rows_per_sec": 340.2,
  "batch_duration_ms": 1430
}
```

| Field | Type | Meaning |
|---|---|---|
| `query` | text | Which streaming job wrote it (`stream-papers`, later `stream-windows`). Filter with `query.keyword`. |
| `batch_id` | long | Spark's batch number. Goes up by one per batch. |
| `timestamp` | date (UTC, ISO string) | When Spark finished reporting this batch. |
| `num_input_rows` | long | Messages read from Kafka in this batch. |
| `input_rows_per_sec` | double | How fast messages arrive. |
| `processed_rows_per_sec` | double | How fast Spark handles them. If this stays below the input rate, the job is falling behind. |
| `batch_duration_ms` | long | Total time of the batch. |
| `num_dropped_by_watermark` | long | **Only in the windows job (added later).** Late events dropped by the watermark. The `stream-papers` documents do not have this field. |

## Reading it (for the Status page)

Newest first, per job:

```
GET pipeline_metrics/_search
{ "size": 1, "sort": [{ "timestamp": "desc" }],
  "query": { "term": { "query.keyword": "stream-papers" } } }
```

## Rules

- Times are UTC.
- A field may be missing if Spark had nothing to report for that batch. Treat missing as 0 or "n/a".
- New fields can be added later. Existing names and types will not change without telling Amr.
