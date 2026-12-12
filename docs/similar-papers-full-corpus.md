# Similar Papers on the Full Corpus (`SimilarPapersIndex` + `full_corpus` mode)

## Overview

The verified Similar Papers results (`docs/similar-papers.md`) cover a 50,000-paper sample. This task makes `GET /similar` work for every paper in `data/clean_data` without a corpus-wide pairwise join:

```
build (Spark, once):  clean_data -> shingleSets -> MinHash signatures -> LSH buckets (archive, hash table, bucket)
                      -> Elasticsearch: <name>_papers (signature + shingles) and <name>_buckets (bucket -> paper ids)
request (no Spark):   GET /similar?id=X -> paper X's signature -> its 5 buckets -> bucket members
                      -> candidateIds (same archive, no self, deduplicated) -> exact Jaccard on the original shingles -> top 5
```

- **Two modes in `SearchServer`:**
  - `precomputed` (default, unchanged): the verified 50k Parquet.
  - `full_corpus`: the Elasticsearch LSH index.
- **What `full_corpus` is:** approximate retrieval (MinHash LSH chooses the candidates), then exact scoring (Exact Jaccard on the candidates only).
- **What it is not:** an exhaustive Exact Jaccard search over all papers. A paper that never shares a bucket with the query is never scored.

Files:

| File | Role |
|---|---|
| `src/main/scala/SimilarPapersIndex.scala` | Spark batch job: signatures, exclusions, buckets, skew stats, Elasticsearch load |
| `src/main/scala/FullCorpusSimilarPapers.scala` | Server side: `EsLshIndex` (Elasticsearch reads), `FullCorpusSimilarPapers` (lookup and scoring) |
| `src/main/scala/SimilarPapersIndexEvaluation.scala` | Measurements: latency, candidates, cap effect, Recall@5, comparison with a reference |
| `src/main/scala/SimilarPapers.scala` | `minHashSignatures` and `signatureEntries` split out of `lshBucketEntries` (same results, see "Verified results") |
| `src/main/scala/SimilarPapersLookup.scala` | `SimilarPapersSource` trait; the precomputed lookup adds `mode` to its answer |
| `src/main/scala/SearchServer.scala` | mode arguments, `similar_papers` in `/health` |
| `src/main/resources/elasticsearch/similar_papers_lsh_*_mapping.json` | index mappings |
| `src/test/scala/FullCorpusSimilarPapersSpec.scala` | fixture tests (`sbt test`) |
| `scripts/similar_papers_fixture.jsonl` | 10-paper fixture for an end-to-end build |
| `app/pages/3_Similar_Papers.py` | coverage messages per mode (presentation only) |

## How it works

### Build stages (`SimilarPapersIndex`)

Every stage reuses the Task 2 code: `paperTexts` (archive = `substring_index(primary_category, '.', 1)`), `buildShingleSets` (two-word shingles after stop words), binary `HashingTF` (2^20 features), `MinHashLSH` (5 tables, seed 42).

| Stage | Output | What it does |
|---|---|---|
| `signatures` | `<staging>/signatures` | `minHashSignatures`: one row per paper: `paper_id`, `archive`, `shingles`, `signature` (5 bucket values) |
| `excluded_papers` | `<staging>/excluded_papers` | papers without a signature, with the reason (`no usable shingles`, `no archive`, `no paper id`) |
| `buckets` | `<staging>/buckets` | `signatureEntries` grouped by `archive, hash_table, bucket`: `size` and sorted `paper_ids` |
| `skew_stats` | `bucket_skew`, `largest_buckets`, `candidate_load` | bucket sizes, and bucket hits per paper for caps 0, 200, 500, 1000, 2000, 5000 |
| `es_papers`, `es_buckets` | Elasticsearch | bulk load in bounded batches (`batchSize` documents or 8 MB, whichever comes first) |

- The Parquet staging folder is written once and read back. The Spark stages do not recompute shingles, and no stage collects the corpus to the driver.
- Shuffles: one group by bucket, one join of bucket sizes back to the entries (skew stats only), and one anti join for exclusions.

### Elasticsearch layout

Both indices are separate from the team's `papers` index (default name prefix `similar_papers_lsh`):

| Index | `_id` | Fields |
|---|---|---|
| `<name>_papers` | paper id | `paper_id`, `archive`, `signature` (5 longs), `shingles` (stored only, not searchable) |
| `<name>_buckets` | `archive\|hash_table\|bucket`, for example `cs\|2\|1244801` | `archive`, `hash_table`, `bucket`, `size`, `paper_ids` |

- Only buckets with 2 or more papers are stored. A bucket that has no document holds only the query paper.
- `_meta` on both indices holds:
  - `status`: `building` until the counts are checked, then `complete`
  - `build_config`: source path, sample size, and `hash_config`
  - `counts`
- **`hash_config`:** feature count, hash tables, seed, binary flag, token pattern, minimum token length, stop words, shingle size, archive rule and Spark version.
- **Signatures are never recomputed by the server.** A query paper's signature is read from the index, so query and corpus signatures always come from the same build. The server refuses an index whose `hash_config` differs from the code.

### A request in `full_corpus` mode (`findNeighbors`)

1. Read the query paper (`_mget` on `<name>_papers`). If it is not indexed, return `indexed: false` and no neighbors.
2. Build its 5 bucket keys. `archive` is part of the key, so only same-archive papers can be candidates.
3. Read the bucket sizes (`_mget`, `size` only). Buckets larger than `maxBucketSize` are skipped and counted in `skipped_buckets`.
4. Read the members of the remaining buckets, drop the query paper, and deduplicate: `candidateIds`. A paper in 3 shared buckets is scored once.
5. Read the candidates' shingles in batches of 1,000 and compute `intersectionSize / unionSize` (Exact Jaccard). This gives the same numbers as the Spark `jaccardSimilarity`.
6. Keep scores > 0 and sort by score descending, then `neighbor_id` ascending. Take 5 and assign ranks 1 to 5.

Per request: at most `5 × maxBucketSize` bucket hits are scored, with 3 + ⌈candidates / 1000⌉ Elasticsearch calls. No Spark and no Parquet are involved.

## Build the index

From the repository root (Java 21). `sampleSize` is `all` or a number (the same `xxhash64` sample as Task 2):

```
sbt "runMain SimilarPapersIndex data/clean_data http://localhost:9200 similar_papers_lsh all"
```

Arguments: `SimilarPapersIndex [input] [esUrl] [indexName] [sampleSize] [stagingPath] [batchSize] [parallelism]`.
Defaults: `data/clean_data`, `http://localhost:9200`, `similar_papers_lsh`, `all`, `data/results/similar_papers_index/<indexName>`, `1000`, `4`. The input can also be a `.jsonl` file (used for the fixture).

### Rebuilding safely

- The job creates `<name>_papers` and `<name>_buckets`. If they already exist:
  - With `status: building` and the same `build_config`, it resumes. Documents with the same id are overwritten, so a failed run can be rerun.
  - Otherwise (`complete`, or other settings) it stops with a message. Indices from two builds are never mixed.
- The server only uses an index with `status: complete` on both parts and the same `build_config`. A half-built index answers 503.
- **To rebuild after the data changes:**
  1. Build under a new name, for example `similar_papers_lsh_v2`.
  2. Check the printed counts.
  3. Restart SearchServer with the new name.
  4. Delete the old indices: `curl -X DELETE http://localhost:9200/similar_papers_lsh_papers,similar_papers_lsh_buckets`.

## Run the server

```
sbt "runMain SearchServer 8080 http://localhost:9200 papers data/results/similar_papers full_corpus similar_papers_lsh 2000"
```

Arguments: `SearchServer [port] [esUrl] [index] [similarPath] [similarMode] [similarIndex] [maxBucketSize]`.

- `similarMode`:
  - `precomputed` (default): the 50k Parquet, exactly as before.
  - `full_corpus`: the Elasticsearch index.
- `maxBucketSize`: default `2000`. `0` means no cap.
- **Which mode is active:**
  - The start line prints it, for example: `Similar papers: full_corpus mode, index similar_papers_lsh with 3224542 papers, max bucket size 2000`.
  - `/health` has `similar_papers.mode`.
  - Every `/similar` answer has `mode`.
- **Unavailable index:** the service still starts and prints `... is NOT available: <reason>`. `/similar` then answers 503 with the reason, and the other endpoints keep working. The service tries to open the index again on the next request, so it recovers once the index is complete.

### `/similar` response

The existing fields are unchanged: `paper_id`, `neighbors[].neighbor_id`, `neighbors[].rank`, `neighbors[].similarity`. Added fields:

| Field | Modes | Meaning |
|---|---|---|
| `mode` | both | `precomputed` or `full_corpus` |
| `indexed` | full_corpus | the paper is in the index (false: not in `clean_data`, or no usable shingles) |
| `indexed_papers` | full_corpus | papers in the index |
| `lookup.bucket_hits` | full_corpus | bucket members scanned (duplicates across tables included, query excluded) |
| `lookup.candidates` | full_corpus | distinct candidates scored with Exact Jaccard |
| `lookup.skipped_buckets` | full_corpus | buckets skipped by the cap |
| `lookup.max_bucket_size` | full_corpus | the cap in use |

A successful lookup can return zero neighbors.

## Demo steps

1. Start Elasticsearch: `docker compose -f docker/docker-compose.yml up -d`.
2. Start SearchServer in `full_corpus` mode (command above). On a machine where port 8080 is taken, use `8090`.
3. Start Streamlit. In PowerShell:

```
$env:SEARCH_SERVICE_URL = "http://127.0.0.1:8090"
streamlit run app/Home.py
```

4. Search `1206.6074` in Discover and Search, then click **Details** and **Find similar papers**.
   - The caption says "Full-corpus index: 3,224,542 papers" and that LSH is approximate.
   - The neighbors now come from the whole corpus, not the 50k sample.
5. Try a paper outside the 50k sample, for example `0704.0001`. In `precomputed` mode it had no neighbors.
6. The precomputed demo is unchanged: start SearchServer without the last three arguments.

Titles on the cards come from `/paper` (the `papers` index). A neighbor missing from that index is shown by its id.

## Coverage

| Build | Input papers | Indexed | Excluded |
|---|---:|---:|---:|
| fixture (`scripts/similar_papers_fixture.jsonl`) | 10 | 9 | 1 (`fix.0005`, only stop words: no usable shingles) |
| 50k test (`similar_papers_lsh_50k`) | 50,000 | 50,000 | 0 |
| 500k pilot (`similar_papers_lsh_500k`) | 500,000 | 500,000 | 0 |
| **full (`similar_papers_lsh`)** | **3,224,542** | **3,224,542** | **0** |

Every paper in `data/clean_data` has at least one two-word shingle, so the full index has no exclusions. `excluded_papers` is written anyway (empty).

## Measurements

Test setup:
- Date: 2026-12-12. Windows 11, 12 logical cores, 16 GB RAM.
- Java 21, Spark 4.0.1 `local[*]`.
- Elasticsearch 8.15.1: single node, 2 GB heap, in Docker.

Queries: the 500 papers with the smallest `xxhash64(paper_id)`. They are the same 500 papers in every build, and the same ones Task 3 used.

### Build

| Build | signatures | exclusions | buckets | skew stats | ES papers | ES buckets | Total (wall) | `_papers` | `_buckets` | signatures Parquet |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 50k | 13.4 s | 2.9 s | 5.7 s | 5.1 s | 35.7 s | 11.7 s | 94.5 s | 25.7 MB | 2.4 MB | |
| 500k pilot | 47.9 s | 14.8 s | 32.2 s | 30.1 s | 139.2 s | 15.9 s | 301 s | 253.4 MB | 17.0 MB | 456 MB |
| full | 334.1 s | 13.7 s | 73.0 s | 176.5 s | 989.0 s | 67.1 s | 1,722 s (28.7 min) | 1,632.6 MB | 156.0 MB | 2,899 MB |

- The indexed count was checked with `_count` before each index was marked `complete`:
  - full: 3,224,542 papers and 1,417,015 bucket documents
  - 500k: 500,000 and 376,225
  - 50k: 50,000 and 30,747
- **Disk:** Docker's virtual disk on `C:` grew to 17.9 GB during the session. It does not shrink by itself.

### Bucket skew

| | 50k | 500k | full |
|---|---:|---:|---:|
| buckets | 182,409 | 966,095 | 2,580,013 |
| shared buckets (2+ papers, stored) | 30,747 | 376,225 | 1,417,015 |
| largest bucket | 350 | 3,393 | 21,890 |
| shared bucket size p50 / p90 / p99 / p99.9 | 2 / 5 / 17 / 59 | 3 / 9 / 35 / 137 | 4 / 20 / 97 / 409 |
| bucket hits per paper, no cap: mean | 22.6 | 228.9 | 1,489.9 |
| bucket hits per paper, no cap: p50 / p90 / p99 | 5 / 50 / 329 | 49 / 502 / 3,380 | 315 / 3,240 / 21,796 |
| bucket hits per paper, no cap: max | 798 | 9,322 | 65,292 |

- **The largest buckets are the same keys in every build.** For example `cs|2|1244801` holds 350, then 3,393, then 21,890 papers.
- Their size grows linearly with the corpus. These are papers whose minimum hash in one table comes from the same very common shingle, so the collision says little about similarity.
- Skew in the full build, for every paper (`candidate_load`):

| `maxBucketSize` | bucket hits mean | p50 / p90 / p99 | max | papers with a skipped bucket | papers with no bucket hit |
|---:|---:|---:|---:|---:|---:|
| 0 (no cap) | 1,489.9 | 315 / 3,240 / 21,796 | 65,292 | 0 | 5,218 |
| 1000 | 346.4 | 223 / 862 / 1,519 | 3,595 | 635,380 (19.7%) | 5,337 |
| 2000 | 481.8 | 257 / 1,289 / 2,548 | 6,366 | 396,039 (12.3%) | 5,250 |
| 5000 | 715.4 | 289 / 1,974 / 5,142 | 13,686 | 187,362 (5.8%) | 5,219 |

### Query latency and candidates

Latency is measured in-process with `findNeighbors` (the code behind `/similar`). It includes every Elasticsearch call and excludes HTTP.

Full index, 500 queries (`similar_papers_lsh/evaluation_500_lookups`):

| `maxBucketSize` | candidates mean / p99 / max | latency p50 / p90 / p99 / max |
|---:|---:|---:|
| 0 (no cap) | 1,553 / 21,489 / 37,632 | 97 / 934 / 6,214 / 10,495 ms |
| 1000 | 343 / 1,605 / 1,895 | 68 / 227 / 430 / 513 ms |
| 2000 | 509 / 2,773 / 3,302 | 119 / 611 / 1,309 / 3,396 ms |
| 5000 | 729 / 4,837 / 5,812 | 88 / 573 / 1,367 / 1,603 ms |

- The caps ran in the order 2000, 0, 1000, 5000 against the same Elasticsearch cache. Cap 2000 ran cold and the later caps warmer, so compare latencies with care.
- **HTTP** (curl, full index, cap 2000, 20 ids): cold p50 237 ms, max 2.2 s. Warm p50 69 ms, max 556 ms.
- **500k pilot:** no cap 24 / 139 / 852 ms (p50 / p90 / p99). Cap 2000: 22 / 112 / 446 ms.
- **50k, all 50,000 papers, no cap:** 7.8 / 20 / 91 ms.

### What the cap omits

- **What is omitted:** the cap skips whole buckets larger than `maxBucketSize`. A paper is omitted only if **every** bucket it shares with the query is skipped. A paper that also shares a smaller bucket is still a candidate.
- **Scores do not change:** the scores of the remaining candidates are the same Exact Jaccard values.
- **Rare loss of all candidates:** papers whose shared buckets are all too large lose every candidate. On the full index at cap 2000 this is 32 more papers than with no cap (5,250 against 5,218).
- **Measured effect** (Recall@5 of the capped top 5 against the uncapped top 5, same index, same 500 queries):

| Index | cap | kept |
|---|---:|---:|
| 50k | 100 / 200 | 95.0% / 96.9% |
| 500k | 500 / 1000 / 2000 | 93.1% / 95.6% / 97.6% |
| full | 1000 / 2000 / 5000 | 85.1% / 91.5% / 95.8% |

- **Default `2000`:** a request scans at most 5 × 1,999 bucket hits and keeps 91.5% of the uncapped top 5 on the full index. `1000` is faster and keeps 85.1%.

### Exact Jaccard comparison (Recall@5)

The Exact Jaccard baseline compares each query with every paper of its archive. It is only run on indices built from a bounded sample, where it compares the index with Exact Jaccard over the **same** corpus.

| Index | Exact baseline | Queries | Recall@5, no cap | Recall@5 with cap | Identical ranked lists | Score mismatches |
|---|---|---:|---:|---|---:|---:|
| 50k | Task 3 file `similarity_evaluation/exact_top_matches` | 500 | 8.96% | 8.32% (100), 8.56% (200) | 1 | 0 |
| 50k | recomputed (`compute`, 41.9 s) | 500 | 8.96% | same | 1 | 0 |
| 500k | recomputed (`compute`, 363.8 s) | 500 | 13.40% | 11.64% (500), 12.64% (1000), 12.88% (2000) | 2 | 0 |

- **Score mismatches 0:** every neighbor that the index and the exact baseline both return has exactly the same score. Index scoring equals the Spark Exact Jaccard.
- **Same result as Task 3:** the 50k index with no cap gives 8.96%, the Task 3 value for 5 tables.
- **Full corpus: no Exact benchmark.**
  - A first evaluation ran `compute` on the full index: 500 queries × 3,195,022 same-archive papers = 223,852,805 exact pairs.
  - It was stopped in its exact stage after about 12 minutes (Spark stage 34, 0 of about 33 tasks finished).
  - `SimilarPapersIndexEvaluation` now refuses `compute` on an index with more than 500,000 papers.
  - The lookups of the stopped run are kept in `similar_papers_lsh/evaluation_500` (no comparison files).
- **Spot check outside the benchmark** (4 queries, exact over their whole archive): `1206.6074` 4 of 5, `0704.2653` 3 of 5, `0704.0001` 0 of 5, `2510.26810` 0 of 5. The shared neighbors had identical scores.

### Verified results

| Check | Result |
|---|---|
| `sbt compile` | PASS |
| `sbt test` | 11 fixture tests PASS: same archive only, duplicate bucket hits scored once, no self-match, exact Jaccard values, rank by score then id, at most 5, empty result, cap, not indexed, unavailable index and recovery |
| Fixture index through the real job and SearchServer | `fix.0001`: `fix.0002` 1.0 then `fix.0004` 0.4286 (7 bucket hits, 2 candidates), `fix.0003` (math) never matched. Tie at 1.0: `fix.0007` before `fix.0009`. `fix.0005` excluded and `indexed: false`. `hep-th/0000001` with or without `%2F`. Against Spark Exact Jaccard: Recall@5 1.0, 9 of 9 ranked lists identical, 0 score mismatches |
| 50k index against the verified precomputed output, all 50,000 papers, no cap | 50,000 identical ranked lists, 38,719 papers with neighbors, 145,488 rows, 0 score mismatches |
| Unavailable index | missing index: 503 `Elasticsearch index 'no_such_index_papers' not found`. `building` status: 503 `not complete`. `/health`: `available: false`. Other routes still work. The page shows the error |
| Precomputed mode (branch code) | `1206.6074`, `0704.2653`, `0704.0071`, `0704.0001` give the documented answers plus `mode: precomputed`. The page caption and the 50k message are unchanged |
| Rebuild safety | building into an existing `complete` index is refused in 7.2 s, with no writes. A new name builds normally |
| Verified 50k Parquet | sha256 of all 24 files identical before and after |

### Required queries in `full_corpus` mode (HTTP, cap 2000)

| id | in 50k sample | Result |
|---|---|---|
| `0704.2653` (known match) | yes | rank 1 `nucl-th/0610100` 0.9154929577464789, the same id and score as the precomputed output. Ranks 2 to 5 are new papers from the full corpus |
| `1206.6074` | yes | `1109.3615` 0.4118, `1110.2265` 0.2963, `1112.2577` 0.2290, `1205.6744` 0.1477, `0906.5613` 0.1286 (1,168 candidates). In the 50k output the best score was 0.0846 |
| `0704.0001` | **no** | `hep-ph/9606421` 0.0479, `hep-ph/9706206` 0.0458, `2407.08264` 0.0441, `1102.3163` 0.0355, `1612.08168` 0.0347. One bucket was skipped by the cap. In precomputed mode this paper had no neighbors |
| `2510.26810` | **no** | indexed: true. `2509.01629` 0.0101, `2608.13629` 0.0086, `2609.38916` 0.0071, `2201.11208` 0.0070, `2509.11070` 0.0069 (30 candidates) |

- **About `2510.26810`:**
  - It is in `clean_data`: stat.AP, submitted 2025-10-23 14:04:32 UTC.
  - That is after the `LoadPapers` batch cutoff, so the team's `papers` index treats it as a streaming paper. Its card title depends on that index.
  - The exact spot check found none of its 5 exact neighbors (best 0.0181) among its 30 LSH candidates.
- **Papers outside the 50k sample appear as neighbors:** all 10 neighbors of `1206.6074` and `0704.0001` in the table were checked against the 50k index, and none is in the 50k sample.

## Limits and not done

- **Recall is low**, as in Task 3: 5 tables with one MinHash each, and very low Jaccard values. More tables would raise recall and the bucket hits. This was not changed.
- **Titles need the team's `papers` index.**
  - On the test machine only `papers_fathi_qa` (the 50k sample) was loaded, so most full-corpus neighbors show their id.
  - This QA did not load the full `papers` index.
- **No incremental updates:** papers that arrive later through Kafka are not added. Rebuild under a new name.
- **Restart after a rebuild:** the server reads the index metadata once it opens the index. After a rebuild under the same name, restart it.
- **Cold-cache latency:** the first requests after a start are slower (see above).
- **Full-corpus Recall@5 against Exact Jaccard was not measured**, by design (see above).

## Decisions and reasons

- **Elasticsearch, two separate indices:**
  - The project already runs Elasticsearch.
  - A bucket lookup is an `_mget` by `archive|table|bucket`.
  - Nothing large stays in the SearchServer heap.
  - The team's `papers` index is not touched.
- **Shingles stored in `_source`, not indexed:** exact scoring needs the original shingles. Storing them makes a request independent of Parquet and Spark, and keeps the index small (`best_compression`, no inverted index on shingles).
- **Signatures stored, never recomputed:** query and corpus signatures come from one build by construction. `hash_config` in `_meta` records the settings, and the server rejects a mismatch.
- **Singleton buckets not stored:** 1,162,998 of the 2,580,013 full buckets hold one paper and can never give a candidate.
- **Skip oversize buckets rather than truncate them:**
  - Truncation would keep an arbitrary part of a bucket.
  - Skipping is deterministic, and the omitted candidates are exactly the papers that share only very common buckets.
- **Parquet staging between stages:** each stage is computed once and read back, the skew statistics come from files, and a failed Elasticsearch load can be resumed without recomputing shingles.
- **Exact benchmark kept separate from the full-corpus index:** an exact all-archive comparison grows with the corpus (223.9 million pairs on the full corpus). It is run only on the 50k and 500k indices, and the evaluation job enforces a 500,000-paper limit.
