# Weekly windows + watermark (`StreamWindows.scala`)

## Overview

`StreamWindows` reads papers from Kafka (`test.papers`) and counts how many papers
were submitted per **weekly event-time window** and per **`primary_category`**.
It uses a **2-day watermark** so Spark can drop the state of old windows and ignore
papers that arrive too late. For now the result is printed to the console; sending it
to Elasticsearch (trends index) comes in a later task.

```
Kafka (test.papers) -> Spark Structured Streaming -> weekly counts -> console
```

File: `src/main/scala/streaming/StreamWindows.scala`
Checkpoint: `checkpoints/stream-windows` (not tracked by git)

## How it works, step by step

1. **Read from Kafka.** `readStream` with format `kafka`, topic `test.papers`,
   `startingOffsets = earliest` (read everything from the beginning on the first run).
2. **Value to string.** Kafka gives bytes; `CAST(value AS STRING)` turns the message into JSON text.
3. **Parse JSON.** `from_json` with a `StructType` schema (`id`, `title`,
   `primary_category`, `submitted_at`). A wrong field name gives a silent `null`;
   extra fields in the JSON are ignored.
4. **Event time.** `to_timestamp(submitted_at)` creates the column `submitted`
   (when the paper was submitted, not when Spark saw it).
5. **Watermark.** `withWatermark("submitted", "2 days")`.
   Watermark = latest event time seen so far - 2 days.
   A paper older than the watermark is ignored, and windows that end before it are
   finalized and their state is dropped from memory.
6. **Weekly window + group.**
   `window(col("submitted"), "7 days", "7 days", "4 days")` then `.count()` per `primary_category`.
   - `7 days` = window length
   - `7 days` = slide (equal to the length, so windows do not overlap)
   - `4 days` = start offset. Windows are aligned to 1970-01-01, which was a Thursday;
     +4 days moves the start to **Monday**.
7. **Output.** `outputMode("update")` prints only the rows that changed in each batch,
   to the console (`truncate=false`). The query starts with `.start()`; nothing runs
   before it (Spark is lazy), and `awaitTermination()` keeps the program alive.

## Test data

The temporary producer (`Day1TestProducer`, not committed) sent 7 papers plus the
earlier ones to `test.papers`:

| Paper | Category | submitted_at |
|---|---|---|
| A (sent twice) | cs.LG | 2024-10 (first week) |
| B | cs.CL | 2024-10 (first week) |
| C | math.NT | 2024-10 (first week) |
| D | cs.LG | 2024-11-05 |
| E | cs.LG | 2024-11-06 |
| F | cs.CL | 2024-11-08 |
| G | cs.LG | 2024-11-12 |
| H | cs.LG | 2024-11-14 |
| I | cs.LG | 2024-11-15 |
| J | cs.CL | 2024-11-16 |

## Test result (Batch 0)

| Window (starts Monday) | cs.LG | cs.CL | math.NT |
|---|---|---|---|
| 28 Oct - 4 Nov | 2 | 1 | 1 |
| 4 Nov - 11 Nov | 2 | 1 | - |
| 11 Nov - 18 Nov | 3 | 1 | - |

Batch 1 was empty because no new messages arrived.

## Notes and known limitations

- **Duplicates are counted.** Paper A exists twice in Kafka (it was sent twice for the
  upsert test), so cs.LG shows 2 in the first week. `count()` counts messages, not unique
  papers. The Elasticsearch upsert (`_id` = paper id) does not have this problem, but this job
  does not go through Elasticsearch. A fix would be `dropDuplicates("id")` before the
  aggregation, together with the watermark. Not added yet.
- **Time zone.** Window boundaries show `02:00` instead of `00:00` because Spark uses the
  machine time zone (UTC+2). Setting `spark.sql.session.timeZone` to `UTC` would fix it.
  Not changed yet.
- **Late data.** The watermark behavior with a late paper (e.g. a paper dated 10 Nov arriving after
  16 Nov) is explained above but has not been tested yet.

## How to run

1. Start Docker (Kafka on `localhost:9092`).
2. Make sure `test.papers` has data.
3. Run `streaming.StreamWindows` (IntelliJ run configuration `Day2 StreamWindows`).
4. To reprocess from the beginning, delete the folder `checkpoints/stream-windows`.

## Next steps

- Send the window counts to Elasticsearch (trends index) for the Research Trends page.
- Switch `test.papers` to `papers.raw` when Amr's producer is ready.
