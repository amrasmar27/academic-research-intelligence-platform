# Kafka Papers Producer

## 1. Overview

The Kafka Producer is implemented in Scala using Apache Spark and the Apache Kafka Producer API.

Its main purpose is to simulate the streaming of academic papers by reading the cleaned arXiv dataset and publishing paper records as JSON messages to the Kafka topic `papers.raw`.

The Producer also supports configurable sending rates and checkpoint-based recovery, allowing it to resume from where it stopped instead of restarting from the beginning.

**Source file:** `src/main/scala/streaming/PapersProducer.scala`

## 2. Input Data

The Producer reads the cleaned Parquet dataset from:

```text
data/clean_data
```

The cleaned dataset is prepared by the project's Spark cleaning process.

Only papers within the most recent 12 months of the dataset's latest `submitted_at` date are selected for streaming.

The selected records are sorted by:

1. `submitted_at` in ascending order.
2. `id` in ascending order.

This ensures that papers are sent in a consistent chronological order.

## 3. Data Preparation

Before sending records, the Producer prepares additional fields required by the project:

- `archive`: Extracted from the primary category (for example, `cs` from `cs.AI`).
- `year`: Taken from `first_submission_year`.
- `source`: Set to `"stream"` to identify records coming from the streaming pipeline.

The Producer then selects the required paper fields and converts them into a JSON message using Spark's `to_json()` and `struct()` functions.

## 4. Kafka Configuration

The Producer connects to the Kafka broker using:

| Setting | Value |
|---|---|
| Bootstrap server | `localhost:9092` |
| Topic | `papers.raw` |
| Key serializer | StringSerializer |
| Value serializer | StringSerializer |
| Acknowledgment | `all` |
| Idempotence | Enabled |

Each Kafka message contains:

- **Key:** The paper's unique `id`.
- **Value:** The paper's JSON representation.

The Producer waits for the broker acknowledgment using `producer.send(record).get()` before saving the checkpoint.

## 5. Sending Rate Control

The Producer supports a configurable sending rate through the `--rate` command-line argument.

The default rate is **10 papers per second**.

For example:

```text
--rate 20
```

sets the target sending rate to 20 papers per second.

The sending interval is calculated in nanoseconds:

```scala
val intervalNanos = 1000000000L / rate
```

The Producer uses `System.nanoTime()` and `Thread.sleep()` to control the time between sending records.

## 6. Checkpoint and Recovery

To avoid restarting the streaming process from the beginning after interruption, the Producer uses a checkpoint file:

```text
data/stream_checkpoint.txt
```

The checkpoint stores two values:

1. The `submitted_at` timestamp of the last successfully acknowledged paper.
2. The `id` of that paper.

After each successful Kafka acknowledgment, the Producer updates the checkpoint file with these values.

### Resume Logic

When the Producer starts:

1. It checks whether the checkpoint file exists.
2. If a valid checkpoint is available, it reads the saved timestamp and paper ID.
3. It filters out papers that were already processed.
4. It continues sending from the next paper according to the chronological ordering.

If no checkpoint exists, the Producer starts from the beginning of the selected streaming dataset.

The checkpoint file is updated automatically during execution.

**Important:** Do not delete `stream_checkpoint.txt` if you want to resume from the previous position. Deleting it causes the Producer to start from the beginning of the selected dataset.

## 7. Running the Producer

Make sure Docker and the Kafka broker are running, and that the cleaned dataset exists at `data/clean_data`.

From the project root, run:

```powershell
sbt "runMain streaming.PapersProducer"
```

To specify a custom sending rate:

```powershell
sbt "runMain streaming.PapersProducer --rate 20"
```

## 8. Testing

The Producer was tested by:

1. Running the Producer and allowing it to send messages to Kafka.
2. Stopping the application after several seconds.
3. Checking that `data/stream_checkpoint.txt` was created and contained the last processed timestamp and paper ID.
4. Running the Producer again.
5. Confirming that the checkpoint values advanced, demonstrating that the Producer resumed from the saved position instead of restarting from the beginning.

## 9. Reliability Note

The Producer waits for Kafka acknowledgment before updating the checkpoint.

However, checkpoint updates and Kafka message delivery are not one atomic transaction. If the application stops after Kafka acknowledges a message but before the checkpoint is updated, that message may be sent again after restarting.

Therefore, the current implementation supports practical recovery and resumption, but does not guarantee exactly-once delivery across application restarts.

## 10. Summary

The Scala Kafka Producer provides the streaming input for the ArXivPulse project.

It reads cleaned academic paper metadata, prepares JSON messages, publishes them to Kafka at a configurable rate, and uses checkpoint-based recovery to continue processing after interruptions.