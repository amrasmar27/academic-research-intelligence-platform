# Streaming Skeleton: Reading Papers from Kafka with Spark Structured Streaming

## 1. Overview

This document describes the first version of the streaming job. It reads paper records from a Kafka topic with Spark Structured Streaming, parses the JSON messages into typed columns, and prints the result to the console.

This is a skeleton. It proves that the path **Producer -> Kafka -> Spark** works end to end. The later steps (Elasticsearch upsert, weekly windows with a watermark, alerts, and metrics) will be added on top of it.

For now it is tested with a small hand-made test topic, `test.papers`. When the real producer is ready, only the topic name changes to `papers.raw`.

## 2. How It Works

The job is in `src/main/scala/streaming/Day1StreamTest.scala`.

### 2.1. Reading from Kafka

```scala
val raw = spark.readStream
  .format("kafka")
  .option("kafka.bootstrap.servers", "localhost:9092")
  .option("subscribe", "test.papers")
  .option("startingOffsets", "earliest")
  .load()
```

- `readStream` keeps reading new messages as they arrive, unlike `read`, which reads once.
- `subscribe` is the topic to listen to.
- `startingOffsets = earliest` starts from the first message stored in the topic.

Kafka returns each message as columns (`key`, `value`, `topic`, `offset`, ...). The `value` column holds the paper as bytes.

### 2.2. Converting the Value to Text

```scala
val text = raw.selectExpr("CAST(value AS STRING) AS json")
```

This keeps only `value` and turns the bytes into a JSON string.

### 2.3. Defining the Schema

```scala
val schema = new StructType()
  .add("id", StringType)
  .add("title", StringType)
  .add("primary_category", StringType)
  .add("submitted_at", StringType)
```

Spark only sees a plain string per message, so the expected fields are declared explicitly. The schema is the contract with the producer. A field that is missing in the message becomes `null`, and a field that is not in the schema is ignored.

### 2.4. Parsing the JSON

```scala
val parsed = text
  .select(from_json(col("json"), schema).as("data"))
  .select("data.*")
```

`from_json` applies the schema to each JSON string, and `data.*` expands the fields into separate columns.

### 2.5. Writing to the Console

```scala
val query = parsed.writeStream
  .format("console")
  .option("checkpointLocation", "checkpoints/day1-stream-test")
  .start()

query.awaitTermination()
```

Spark is lazy: nothing runs until `start()`. The checkpoint folder stores how far the job has read, so a restart does not read everything again. The `checkpoints/` folder is not tracked by Git.

## 3. Test Result

Three test papers were published to `test.papers` (one of them twice during testing, so four messages are stored). The job read all four messages in the first batch:

| id | title | primary_category | submitted_at |
|---|---|---|---|
| 2411.00001 | Paper A | cs.LG | 2024-11-01T10:00:00 |
| 2411.00001 | Paper A | cs.LG | 2024-11-01T10:00:00 |
| 2411.00002 | Paper B | cs.CL | 2024-11-02T11:00:00 |
| 2411.00003 | Paper C | math.NT | 2024-11-03T12:00:00 |

Paper A appears twice because Kafka keeps every message and does not remove or replace duplicates. Handling duplicates is the job of the upsert by `id` in the Elasticsearch step.

## 4. How to Run

1. Start Kafka and Elasticsearch with Docker (see the main README).
2. Publish test JSON messages to the `test.papers` topic.
3. Run `streaming.Day1StreamTest` from IntelliJ.

## 5. Next Steps

- Convert `submitted_at` from string to timestamp.
- Extend the schema to the full record contract (abstract, authors_list, categories, versions, and so on).
- Upsert the records into the Elasticsearch `papers` index by `id`.
- Weekly event-time windows per `primary_category` with a watermark.
- Alerts to `papers.alerts` and metrics to `pipeline_metrics`.
