# Replay Benchmark: One Year of Papers Through the Streaming Pipeline

## 1. Goal

Measure how long the streaming path (Producer -> Kafka -> Spark Structured Streaming -> Elasticsearch) takes to process the last 12 months of the dataset when the papers are sent at maximum speed, as if a whole year of new papers arrived at once.

All numbers come from the `pipeline_metrics` index (written by the `PipelineMetrics` listener of both streaming jobs) and from the Producer log.

## 2. Setup

| Item | Value |
|---|---|
| Data | Local shard only (`train-00010-of-00011`), 293,148 cleaned papers |
| Replay window | Last 12 months of that shard: 2008-10-29 21:32:05 to 2009-10-29 |
| Papers in the window | 26,059 |
| Producer rate | `--rate 100000` (no artificial throttling) |
| Kafka topic | `papers.raw`, 1 partition, deleted and re-created empty before the run |
| Producer checkpoint | `data/stream_checkpoint.txt` removed before the run |
| Spark checkpoints | `checkpoints/stream-papers` and `checkpoints/stream-windows-alerts` removed before the run |
| Jobs | `stream-papers` (StreamToElastic) and `stream-windows` (StreamWindows) started before the Producer |
| Machine | Laptop, Spark in local mode, single-node Elasticsearch 8.15.1 and Kafka 3.8.0 in Docker |

Steps:

1. Delete and re-create the topic, remove the three checkpoints.
2. Start `stream-papers` and `stream-windows`.
3. Run `sbt "runMain streaming.PapersProducer --rate 100000"`.
4. Read the batches from `pipeline_metrics` with a timestamp after the start of the run.

## 3. Results

Time zone: UTC (the Producer started at 15:16:19 local time, which is 13:16:19 UTC).

### End to end

| Measure | Value |
|---|---|
| Papers processed by each job | 26,059 (both jobs read all of them) |
| First data batch starts | 13:16:22 UTC |
| `stream-papers` finishes its last batch | about 13:18:21 UTC |
| `stream-windows` finishes its last batch | about 13:18:39 UTC |
| Total time, first data to last batch | about 137 s (2 min 17 s) |
| Overall throughput | about 190 papers per second |

### `stream-papers` (writes papers to Elasticsearch)

| Measure | Value |
|---|---|
| Micro-batches with data | 41 |
| Sum of batch durations | 118.8 s |
| Typical batch | 600 to 850 rows in about 3 s |
| Per-batch throughput | 127 to 520 rows per second, typically about 230 |

### `stream-windows` (7-day windows and alerts)

| Batch | Rows | Duration |
|---|---|---|
| 0 | 0 | 20.3 s |
| 1 | 1 | 24.6 s |
| 2 | 4,761 | 24.2 s |
| 3 | 5,553 | 25.0 s |
| 4 | 5,660 | 22.3 s |
| 5 | 5,577 | 23.4 s |
| 6 | 4,507 | 17.9 s |

### State of Elasticsearch after the run

| Index | Documents | Comment |
|---|---|---|
| `papers` | 293,148 | Unchanged. The replayed papers already existed, and `stream-papers` writes with `_id`, so they were updated in place. |
| `alerts` | 75 | Unchanged. The same windows produced the same alerts. |

## 4. What the numbers show

- A full year (26,059 papers) goes through the whole pipeline in about 2 minutes 17 seconds.
- `stream-papers` keeps up with the Producer: it receives about 700 papers per micro-batch and finishes each one in about 3 s.
- `stream-windows` is the slower job. It processes about 5,000 papers per batch and each batch takes 18 to 25 s. It finishes about 18 s after `stream-papers`.
- The empty batch 0 of `stream-windows` also took 20.3 s, so each batch seems to have a fixed cost of roughly 20 s, whatever its size. This is an interpretation of the numbers and was not tested separately.
- An earlier test where the topic was already full and `stream-windows` read everything in one batch (26,246 papers) took 22.9 s, about 1,146 papers per second. Big batches are therefore much more efficient than small ones for this job.

## 5. Known limits

- The data is a replay of old papers from one shard, not new papers. The run measures speed, not new data.
- The Producer sends one message at a time and waits for the broker acknowledgment and a checkpoint write for each, so it is also a limit on the speed. The numbers describe the pipeline as a whole, not Spark alone.
- Everything runs on one laptop in local mode, so the numbers will differ on other hardware.
- The first-batch timing includes the Spark start-up of each job.
- The 26,059 papers are those from the cutoff date to the newest paper in the local shard. With the full 11 shards the window would be much larger.

## 6. How to reproduce

```text
docker exec arxivpulse-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic papers.raw
docker exec arxivpulse-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic papers.raw --partitions 1 --replication-factor 1
Remove-Item data\stream_checkpoint.txt, checkpoints\stream-papers, checkpoints\stream-windows-alerts -Recurse -Force -ErrorAction SilentlyContinue
```

Start `StreamToElastic` and `StreamWindows`, then:

```text
sbt "runMain streaming.PapersProducer --rate 100000"
```

Read the batches:

```text
http://localhost:9200/pipeline_metrics/_search?size=100&sort=timestamp:desc
```
