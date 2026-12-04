# Stream to Elasticsearch

## 1. Overview

`StreamToElastic.scala` is the Structured Streaming job that moves papers from Kafka into Elasticsearch.

```
Producer -> Kafka (papers.raw) -> Spark Structured Streaming -> Elasticsearch (papers)
```

It reads the papers published by `PapersProducer`, parses them with the full record contract and stores every paper in Elasticsearch. A paper is stored under its own `id`, so a paper that arrives again replaces the old copy instead of creating a duplicate (upsert). The producer marks every message with `source = "stream"`.

This is the "walking skeleton" of the pipeline: producer -> Kafka -> streaming -> Elasticsearch.

## 2. How It Works

### 2.1 Read and parse

1. Read the topic `papers.raw` from Kafka (`startingOffsets = earliest`).
2. Cast the binary `value` to a string (`CAST(value AS STRING)`).
3. Parse the JSON with `from_json` and the schema below.

The schema is the contract with the producer. A field that is missing in a message becomes `null`, and a field that is not in the schema is ignored.

| Field | Type |
|---|---|
| id, title, abstract, authors, primary_category, archive, update_date, doi, source | String |
| submitted_at | String (ISO timestamp; Elasticsearch converts it to `date` through the mapping) |
| year | Integer |
| authors_list, categories | Array of String |
| versions | Array of struct (`version`, `created`) |

### 2.2 foreachBatch

```scala
parsed.writeStream
  .foreachBatch { (batchDF: DataFrame, batchId: Long) => sendToElastic(batchDF, batchId) }
  .option("checkpointLocation", "checkpoints/stream-papers")
  .start()
```

Spark groups the incoming messages into micro-batches. For every batch it calls `sendToElastic` with the batch as a normal DataFrame (`batchDF`) and the batch number (`batchId`). The checkpoint folder remembers which Kafka offsets were already processed.

### 2.3 sendToElastic

1. Drop rows without an `id`.
2. Select two columns: `id` and `doc` (the whole row as a JSON string, built with `to_json(struct(col("*")))`).
3. `collect()` the rows to the driver (a micro-batch is small).
4. Build the request body for the Elasticsearch `_bulk` API. Each paper takes two lines:
   - an action line: `{"index":{"_index":"papers","_id":"<paper id>"}}`
   - the document line: the paper as JSON
5. Send one `POST /_bulk?refresh=true` request. `refresh=true` makes the new documents searchable immediately.
6. Check the response. If the status is not 200 or the body contains `"errors":true`, the job stops with an exception.

The `_id` is the paper `id`. Elasticsearch creates the document if the id is new and replaces it if the id already exists. This is the upsert.

The response contains `"result":"created"` or `"result":"updated"` for every paper. The job counts both and prints them, for example:

```
Batch 0: sent 488 rows to papers (created=0, updated=488)
```

The HTTP calls use the plain Java `HttpClient`, the same approach as `LoadPapers.scala`, so there is no dependency on a Spark-Elasticsearch connector.

## 3. Test Result

Steps of the test on the one-shard sample:

1. `CleanDataset` produced `data/clean_data`.
2. `LoadPapers data/clean_data` created the index `papers` from `papers_mapping.json` and loaded 293,148 papers (count confirmed by Elasticsearch).
3. `PapersProducer` was run for about a minute and sent the first papers of its replay window (up to 2008-11-04) to `papers.raw`.
4. `StreamToElastic` was started and processed everything in one batch:

```
Batch 0: sent 488 rows to papers (created=0, updated=488)
```

No error was reported, so Elasticsearch accepted the full records. `created=0` because these papers were already loaded by `LoadPapers`: the upsert replaced them (and set `source` to `stream`) instead of adding duplicates. The sample shard has no papers after the batch cutoff, so the replayed papers are existing ones.

Not checked yet: that the Streamlit search page shows a replayed paper, and a test with papers that are new to the index.

## 4. How to Run

1. Start Kafka and Elasticsearch with Docker (see the main README).
2. Make sure the index `papers` exists (`LoadPapers`).
3. Run `streaming.PapersProducer` (see `docs/papers-producer.md`), then `streaming.StreamToElastic` from IntelliJ (same VM options as the other streaming runs).

To process the topic from the beginning again, delete the folder `checkpoints/stream-papers` first. Checkpoints are not tracked in Git.

## 5. Next Steps

- Convert `submitted_at` from string to timestamp inside Spark (needed for windows).
- Weekly event-time windows per `primary_category` with a watermark on the real topic.
- Alerts to `papers.alerts` and the Elasticsearch `alerts` index, metrics to `pipeline_metrics`.
