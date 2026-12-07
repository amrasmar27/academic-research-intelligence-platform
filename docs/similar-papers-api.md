# Similar Papers API (`SimilarPapersLookup.scala` + `/similar` in `SearchServer.scala`)

## Overview

Goal: let the UI ask the search service **"which papers are similar to this one?"** and get the precomputed Task 2 answer back as JSON.

`SimilarPapers` (Task 2) already wrote the top 5 neighbors of each paper to Parquet. This task does **not** compute similarity again. It reads that Parquet once when the service starts, keeps it in memory, and answers each request with a map lookup.

```
start:   data/results/similar_papers (Parquet) -> readNeighbors (Spark, one collect) -> groupByPaper -> Map in memory -> spark.stop()
request: GET /similar?id=<paper_id> -> trim id -> Map lookup -> JSON (neighbors in rank order)
```

- Files (on branch `fathi/task-04-similar-papers-api`):
  - `src/main/scala/SimilarPapersLookup.scala`: loading and lookup
  - `src/main/scala/SearchServer.scala`: the `/similar` route, the `Unavailable` error (503), the `Json.dbl` helper, the fourth start argument
- Default results path: `data/results/similar_papers`
- Results used: the verified 50,000-paper Task 2 run. 145,488 rows, 38,719 papers with at least one neighbor (see `docs/similar-papers.md`).
- The endpoint is also listed in `docs/search-api.md`.

## Step by step

### 1. Reading the Parquet: `readNeighbors`

```scala
spark.read
  .parquet(resultsPath)
  .as[Neighbor]
  .collect()
```

- `Neighbor` is a case class with the Parquet columns: `paper_id: String, neighbor_id: String, rank: Int, similarity: Double`.
- One action (`collect`). No join, `groupBy` or `orderBy` in Spark, so there is no shuffle. Spark itself may run a small job to read the Parquet footers.
- If the folder does not have these columns, `.as[Neighbor]` fails. The loader treats that like an unreadable path (see step 3).

### 2. Building the lookup: `groupByPaper`

```scala
neighbors
  .groupBy(_.paper_id)
  .map { case (paperId, paperNeighbors) => paperId -> paperNeighbors.sortBy(_.rank).toSeq }
```

- Plain Scala on the driver, not Spark.
- The result is an immutable `Map[String, Seq[Neighbor]]`: one entry per paper, neighbors sorted by `rank` (1 first).
- A lookup is one hash map access. The map is never changed, so the 8 server threads can read it safely.

### 3. Loading once at start: `load`

- `SearchServer.main` calls `SimilarPapersLookup.load(similarPath)` **before** the server starts listening.
- `load` builds a local SparkSession (`local[*]`, `spark.ui.enabled=false`), reads and groups the results, then calls `spark.stop()` in `finally`. No Spark runs while the server answers requests.
- On success it prints: `Similar papers: loaded neighbors for 38719 papers from data/results/similar_papers`.
- On any exception (missing path, corrupt file, wrong columns) it prints `Similar papers: cannot load <path> (<reason>)`. The server **still starts**, and `/similar` answers 503. The other endpoints work as before.
- The results are read only once. After a new `SimilarPapers` run, restart the service to see them.

### 4. Answering a request: the `/similar` route and `similarTo`

```scala
case "/similar" =>
  val id = params.getOrElse("id", "")
  if (id.trim.isEmpty) throw new BadRequest("'id' is required")
  similar.similarTo(id.trim)
```

- Missing or blank `id` gives 400, the same rule as `/paper`.
- The id is trimmed. It is **not** otherwise changed, so a version suffix is not removed: `0704.2653v2` returns an empty list.
- `similarTo`:
  - throws `Unavailable` (503) if the results could not be loaded
  - otherwise returns the paper's neighbors, or an empty list if the map has no entry for it

## The endpoint

| Method | Path | Parameters |
|---|---|---|
| `GET` | `/similar` | `id` (required): the arXiv id as stored in the dataset, new style (`0704.2653`) or old style (`hep-th/0003126`, the `/` may be URL-encoded or not) |

### Response fields

| Field | Type | Meaning |
|---|---|---|
| `paper_id` | string | the requested id, trimmed |
| `neighbors` | array | up to 5 precomputed neighbors, sorted by `rank` ascending |
| `neighbors[].neighbor_id` | string | id of the similar paper |
| `neighbors[].rank` | number | 1 to 5, from the Parquet (1 = most similar) |
| `neighbors[].similarity` | number | Exact Jaccard on two-word shingles, from the Parquet without rounding |

- Field names are the Parquet column names, so a response can be compared with the Parquet directly.
- Ranking is the Task 2 ranking, not recomputed: `similarity` descending, ties broken by `neighbor_id` ascending.
- Neighbors are always from the same archive as the paper (a Task 2 rule).

### Status codes

They follow the conventions in `docs/search-api.md`. Errors are `{"error": "..."}`.

| Situation | Status | Body |
|---|---|---|
| Paper with precomputed neighbors | 200 | `paper_id` and 1 to 5 `neighbors` |
| No rows for this id | 200 | `paper_id` and `"neighbors": []` |
| `id` missing, empty or only spaces | 400 | `{"error":"'id' is required"}` |
| Method other than GET | 400 | `{"error":"Only GET is supported"}` |
| Results could not be loaded at start | 503 | `{"error":"Similar papers results are not available at <path>"}` |

**An empty list does not mean the paper does not exist.** The Task 2 results cover only the 50,000-paper sample, and only papers that had at least one match. An empty list can mean:

- the paper is outside the sample, or
- it is inside the sample but LSH found no match, or
- the id is not a paper at all.

Use `/paper` to check whether a paper exists.

`/similar` never calls Elasticsearch, so a 503 from `/similar` always means the results file, not Elasticsearch.

## Examples (real responses)

Recorded from the running service on port 8090 (see "Verified results").

**Successful lookup, 5 neighbors:**

```
GET /similar?id=1206.6074   -> 200
{"paper_id":"1206.6074","neighbors":[
  {"neighbor_id":"1708.00212","rank":1,"similarity":0.0845771144278607},
  {"neighbor_id":"1802.03388","rank":2,"similarity":0.07936507936507936},
  {"neighbor_id":"1407.4222","rank":3,"similarity":0.07692307692307693},
  {"neighbor_id":"1011.1931","rank":4,"similarity":0.07096774193548387},
  {"neighbor_id":"1903.10052","rank":5,"similarity":0.06914893617021277}]}
```

**Successful lookup, fewer than 5 neighbors:**

```
GET /similar?id=0704.2653   -> 200
{"paper_id":"0704.2653","neighbors":[
  {"neighbor_id":"nucl-th/0610100","rank":1,"similarity":0.9154929577464789},
  {"neighbor_id":"nucl-th/9807075","rank":2,"similarity":0.0070921985815602835}]}
```

**No precomputed neighbors:**

```
GET /similar?id=0704.0071   -> 200   (inside the 50k sample, no match)
{"paper_id":"0704.0071","neighbors":[]}

GET /similar?id=0704.0001   -> 200   (outside the 50k sample)
{"paper_id":"0704.0001","neighbors":[]}
```

**Invalid input:**

```
GET /similar                -> 400   {"error":"'id' is required"}
GET /similar?id=            -> 400   {"error":"'id' is required"}
GET /similar?id=%20%20      -> 400   {"error":"'id' is required"}
```

**Results unavailable** (the service was started with a path that does not exist, or with a corrupt Parquet file):

```
GET /similar?id=0704.2653   -> 503
{"error":"Similar papers results are not available at C:/.../no_such_results"}
```

## How to run

From the repository root, in its own terminal:

```
sbt "runMain SearchServer"
```

Arguments: `SearchServer [port] [esUrl] [index] [similarPath]`. Defaults: `8080`, `http://localhost:9200`, `papers`, `data/results/similar_papers`.

- To use another results folder, give all four arguments:

```
sbt "runMain SearchServer 8080 http://localhost:9200 papers data/results/similar_papers"
```

- A relative path is relative to the folder where `sbt` is started.

Sample request:

```
curl "http://127.0.0.1:8080/similar?id=1206.6074"
```

```python
import requests

reply = requests.get("http://127.0.0.1:8080/similar", params={"id": "1206.6074"}, timeout=15)
data = reply.json()
```

- The service listens on the IPv4 loopback address only. On Windows, `localhost` may try IPv6 first and add a delay to each request (about 2 s from Python, about 0.2 s from `curl` on the test machine). `127.0.0.1` avoids it.
- Elasticsearch is not needed for `/similar`.

## Memory and start time

Measured with `jcmd GC.class_histogram` on the running service with the 50k results:

| Objects | Count | Size |
|---|---:|---:|
| `SimilarPapersLookup$Neighbor` | 145,488 | 4.66 MB |
| arrays of neighbors (one per paper) | 38,719 | 1.33 MB |
| `ArraySeq` wrappers | 38,758 | 0.62 MB |

- The id strings (two per row) come on top. The histogram does not separate them from the other strings in the JVM.
- The whole JVM heap (sbt and the service) was 120.7 MB after a full GC.
- The Parquet folder is 2.0 MB on disk. The data is much larger in memory than on disk, but small at this size. It grows about linearly with the number of rows.
- **Start time:** the service now starts a short local Spark session before it listens, so it starts later than before. The exact delay was not measured.

## Verified results

Tested on 2026-12-07 against the real service (`sbt "runMain SearchServer 8090"`). Port 8090 was used because another program held port 8080 on the test machine.

- **Full comparison with the Parquet:**
  - All 38,719 papers that have rows were requested: all 200.
  - 145,488 neighbor rows compared against an independent read of the Parquet (Spark Java API in `jshell`).
  - **0 mismatches** in `neighbor_id`, `rank` and `similarity` (exact equality of the doubles). Ranks were ascending in every response.
- **Empty results:** `0704.0071` (inside the sample, no match), `0704.0001` (outside the sample) and `not-a-paper` all gave 200 with `[]`.
- **Old-style ids:** `hep-th/0003126` matched with and without encoding the `/`.
- **Invalid input:** missing, empty and whitespace `id` gave 400. `POST` gave 400.
- **Unavailable results:**
  - A missing path (`[PATH_NOT_FOUND]`) and a folder with a corrupt Parquet file (`CANNOT_READ_FILE_FOOTER`) both gave 503 on `/similar`.
  - In both cases the service started, `/health` answered 200, and `/paper` without id answered 400.
- **Existing routes** (with Elasticsearch not running):
  - `/health` gave 200 `{"status":"ok","elasticsearch":"down"}`.
  - `/paper` without id and `/search?sort=x` gave 400.
  - `/search?q=graph` and `/categories` gave 503 `Cannot reach Elasticsearch`.
  - An unknown path gave 404.
- The verified Parquet was not changed (sha256 of all 24 files identical before and after).

## Not finished or not verified

- **Not verified:** `/search`, `/paper`, `/recent`, `/categories` and `/years` returning real results. Elasticsearch was not running during the test, so only their error paths were checked.
- **Not finished:** the Streamlit Similar Papers page and the "Find similar papers" button do not call `/similar` yet (a separate task).
- **Not available:** results for the 200k run. The 200k `SimilarPapers` run did not finish (see `docs/similar-papers.md`).
- **Not done:** `/health` does not report whether the similar papers results were loaded.
- **Not done:** no reload while the service runs. A restart is needed after new results.
- **Not done:** version suffixes (`v2`) are not removed from `id`.

## Decisions and reasons

- **Precomputed results, loaded once:** a request must not start Spark, rescan Parquet or compute similarity. A map lookup is enough for 50k results.
- **Spark only at start, then stopped:**
  - It reads Parquet with simple DataFrame code, like the rest of the project.
  - Keeping a SparkSession alive would hold memory and threads for nothing.
- **Grouping in Scala, not Spark:** the data is already on the driver after `collect`. A Spark `groupBy` or `orderBy` would add a shuffle.
- **Server starts even if the results are missing:** search must not break because the similarity output is not there. `/similar` reports the problem with 503.
- **200 with an empty list, not 404:**
  - The results cannot tell "paper does not exist" from "paper has no precomputed neighbors".
  - 404 would claim something the data does not know.
- **Parquet column names in the JSON:** no renaming. The output is easy to check against the Parquet and matches `docs/similar-papers.md`.
- **The path is the fourth start argument:** the same style as the other `SearchServer` arguments and the other jobs.

## Expected discussion questions

1. **Does `/similar` compute similarity?**
   No. It returns the Task 2 results as stored. All the work (MinHash LSH, Exact Jaccard, ranking) happened in `SimilarPapers`.

2. **Why does a real paper sometimes return an empty list?**
   The results cover only the 50,000-paper sample, and only papers with at least one LSH match (38,719 papers). Use `/paper` to check that a paper exists.

3. **What does a 503 mean on `/similar`?**
   The results could not be read when the service started (missing path, corrupt file or wrong columns). The reason is printed in the service console.

4. **What does the in-memory map cost?**
   About 6.6 MB for the neighbor objects and their arrays (measured), plus the id strings. In exchange, every request is a single map lookup.
