# Stream to Elasticsearch

## 1. Overview

`StreamToElastic.scala` is the Structured Streaming job that moves papers from Kafka into Elasticsearch.

```
Kafka (test.papers) -> Spark Structured Streaming -> Elasticsearch (papers_sample)
```

It reads and parses the messages exactly like `Day1StreamTest`, but instead of printing to the console it stores every paper in Elasticsearch. A paper is stored under its own `id`, so a paper that arrives again replaces the old copy instead of creating a duplicate (upsert).

For now the job uses the test topic `test.papers` and the test index `papers_sample`. They will be switched to `papers.raw` and `papers` when the real producer is ready.

## 2. How It Works

### 2.1 Read and parse

The first part is the same as in `docs/streaming.md`: read from Kafka, cast `value` to a string, apply the schema, and parse with `from_json`.

### 2.2 foreachBatch

```scala
parsed.writeStream
  .foreachBatch { (batchDF: DataFrame, batchId: Long) => sendToElastic(batchDF, batchId) }
  .option("checkpointLocation", "checkpoints/stream-to-elastic")
  .start()
```

Spark groups the incoming messages into micro-batches. For every batch it calls `sendToElastic` with the batch as a normal DataFrame (`batchDF`) and the batch number (`batchId`). The checkpoint folder remembers which Kafka offsets were already processed.

### 2.3 sendToElastic

1. Drop rows without an `id`.
2. Select two columns: `id` and `doc` (the whole row as a JSON string, built with `to_json(struct(col("*")))`).
3. `collect()` the rows to the driver (a micro-batch is small).
4. Build the request body for the Elasticsearch `_bulk` API. Each paper takes two lines:
   - an action line: `{"index":{"_index":"papers_sample","_id":"<paper id>"}}`
   - the document line: the paper as JSON
5. Send one `POST /_bulk?refresh=true` request. `refresh=true` makes the new documents searchable immediately.
6. Check the response. If the status is not 200 or the body contains `"errors":true`, the job stops with an exception.

The `_id` is the paper `id`. Elasticsearch creates the document if the id is new and replaces it if the id already exists. This is the upsert.

The response contains `"result":"created"` or `"result":"updated"` for every paper. The job counts both and prints them, for example:

```
Batch 0: sent 4 rows to papers_sample (created=0, updated=4)
```

The HTTP calls use the plain Java `HttpClient`, the same approach as `LoadPapers.scala`, so there is no dependency on a Spark-Elasticsearch connector.

## 3. Test Result

The topic `test.papers` contains four messages (Paper A twice, Paper B, Paper C). The job was run twice against the Elasticsearch index `papers_sample`.

The second run, with a fresh checkpoint, sent all four messages again. Elasticsearch reported `created=0, updated=4`: every paper already existed, so nothing new was added and the existing documents were replaced.

This confirms that sending the same `id` again does not create a new document.

## 4. How to Run

1. Start Kafka and Elasticsearch with Docker (see the main README).
2. Publish test JSON messages to the `test.papers` topic.
3. Run `streaming.StreamToElastic` from IntelliJ (same VM options as the other streaming runs).

To process the topic from the beginning again, delete the folder `checkpoints/stream-to-elastic` first. Checkpoints are not tracked in Git.

## 5. Next Steps

- Convert `submitted_at` from string to timestamp.
- Extend the schema to the full record contract and switch to `papers.raw` and the `papers` index.
- Weekly event-time windows per `primary_category` with a watermark.
- Alerts to `papers.alerts` and the Elasticsearch `alerts` index, metrics to `pipeline_metrics`.
