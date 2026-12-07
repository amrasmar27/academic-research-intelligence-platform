# Evaluating MinHash LSH with Recall@5 (`SimilarityEvaluation.scala`)

## Overview

Goal: measure **how many of the true nearest neighbors** MinHash LSH finds.

`SimilarPapers` (Task 2) gives each paper up to 5 neighbors. LSH is approximate: it only picks candidate pairs, so it can miss a real neighbor.
To know how much it misses, we need the correct answer: the top 5 neighbors by **Exact Jaccard** against every paper in the same archive, without LSH.

Doing this for all 50,000 papers is expensive, so the job picks **500 query papers** and evaluates only those:

1. **Exact baseline:** each query is compared with every corpus paper in its archive.
2. **LSH:** the same queries, but compared only with their LSH candidates. We read the existing Task 2 output (5 hash tables) and also generate LSH results with 5, 10 and 20 hash tables.
3. **Recall@5:** for each query, the share of its exact neighbors that LSH also returned.

```
data/clean_data -> paperTexts -> samplePapers(50000) -> buildShingleSets (cache) = corpus
  -> samplePapers(corpus, 500)                              = query papers
  -> exactPairs -> rankNeighbors                            -> exact_top_matches
  -> data/results/similar_papers, keep query rows           -> lsh_top_matches/existing_tables_5
  -> lshPairs(N tables) -> rankNeighbors, for N = 5, 10, 20 -> lsh_top_matches/generated_tables_N
  -> paperRecall                                            -> recall_by_paper
  -> summarizeRecall                                        -> summary
```

- File: `src/main/scala/SimilarityEvaluation.scala` (on branch `fathi/task-03-similarity-evaluation`)
- It reuses the functions of `SimilarPapers.scala`. The same commit made them reusable:
  - `lshBucketEntries` takes the number of hash tables.
  - `jaccardSimilarity` and `rankNeighbors` are separate functions.
  - `MaxNeighbors` and `HashTables` are public.
- Default input: `data/clean_data`
- Default LSH output to evaluate: `data/results/similar_papers` (the Task 2 result)
- Default evaluation output: `data/results/similarity_evaluation`
- Defaults: corpus `50000`, queries `500` (at most `1000`), generated hash tables `5,10`

## Step by step

### 1. The corpus: `samplePapers` and `buildShingleSets`

- The corpus uses the same rule as Task 2: the 50,000 papers with the **smallest `xxhash64(paper_id)`**. So it is the same 50,000 papers that `data/results/similar_papers` was built from.
- `buildShingleSets` makes the two-word shingles (same tokenizer, stop words and `NGram(2)` as Task 2).
- The result is cached with `MEMORY_AND_DISK`, and `count()` fills the cache. It is used by the query sampling, the exact baseline and every LSH run.
- `unpersist()` runs in `finally`.

### 2. Picking the 500 queries: `samplePapers(corpus, 500)`

The same hash rule, applied to the cached corpus: the 500 papers with the smallest `xxhash64(paper_id)`.

- **Reproducible:** the hash depends only on the id, not on file order or the number of cores.
- **Inside the corpus:** every query is one of the 50,000 papers and has usable shingles.
- **Not chosen by hand and not balanced per archive.** In this run the 500 queries come from 19 archives.

### 3. The exact baseline: `exactPairs`

```scala
candidates
  .join(broadcast(queries), "archive")
  .filter(col("paper_id") =!= col("neighbor_id"))
  .select(..., SimilarPapers.jaccardSimilarity(col("query_shingles"), col("neighbor_shingles")).alias("similarity"))
  .filter(col("similarity") > 0)
```

- Each query is joined with **every** corpus paper in the same archive. No LSH.
- The 500 queries are small, so they are broadcast and the corpus is not shuffled for this join.
- The self-match is removed, and pairs with `similarity = 0` are dropped (as in Task 2).
- `rankNeighbors` keeps the top 5 with the same order as Task 2: `similarity` descending, then `neighbor_id` ascending.

### 4. The LSH results: `writeLshRuns` and `lshPairs`

There are two kinds of LSH results:

| `lsh_source` | What it does | Computes LSH? |
|---|---|---|
| `existing_output` | Reads the Task 2 Parquet (`data/results/similar_papers`, 5 tables), keeps the rows of the 500 queries (`left_semi` join), writes them | No, it only reads precomputed results |
| `generated` | For each table count `N`, runs `lshBucketEntries(corpus, N)` on the whole corpus, joins the query bucket entries with the corpus bucket entries on `archive, hash_table, bucket`, removes self-pairs, `distinct()`, scores the candidates, keeps the top 5 | Yes |

- Generated runs score candidates with `SimilarPapers.scoreCandidatePairs`, which is Exact Jaccard on the original shingles.
- So the **scores** of LSH neighbors are exact too. LSH only changes **which papers get compared**.
- The seed is fixed (`42`), so `generated` with 5 tables should match the Task 2 output for the query rows. The run confirms it: same number of rows (1,441), same queries without neighbors (117) and same Recall@5 (8.96%).

### 5. Recall per query: `paperRecall`

- The exact and LSH neighbors of each query are collected as sets (`collect_set`).
- They are joined to the 500 query ids with `left` joins, so every query stays, even with no neighbors. A missing list becomes an empty array (`coalesce`).
- Output: one row per query and per LSH run (`exact_neighbors`, `lsh_neighbors`, `shared_neighbors`, `recall_at_5`).

### 6. The summary: `summarizeRecall`

One row per LSH run (`lsh_source`, `hash_tables`) with:

- the number of queries
- evaluated and excluded queries
- the mean Recall@5
- the queries without LSH neighbors
- the totals of shared and exact neighbors

The LSH and exact runtimes are added to each row.

## How Recall@5 is calculated

For one query `q`:

```
Recall@5(q) = |exact(q) ∩ lsh(q)| / |exact(q)|
```

- `exact(q)`: the top 5 neighbors from the exact baseline (fewer if the archive has fewer matches).
- `lsh(q)`: the top 5 neighbors from one LSH run.
- Neighbors are compared by `neighbor_id` only. The rank inside the top 5 does not matter.
- The reported value is the **mean over evaluated queries** (each query counts the same).

### Worked example from the run

Query `0709.2695` (`cond-mat`), generated LSH with 5 tables:

| rank | exact neighbor | exact similarity | LSH neighbor | LSH similarity |
|---:|---|---:|---|---:|
| 1 | `1411.5352` | 0.0172 | `1411.5352` | 0.0172 |
| 2 | `1210.6316` | 0.0167 | `1210.6316` | 0.0167 |
| 3 | `cond-mat/9710316` | 0.0141 | `cond-mat/0204336` | 0.0093 |
| 4 | `1907.12326` | 0.0109 | `1304.5071` | 0.0092 |
| 5 | `2107.14680` | 0.0104 | `cond-mat/0403012` | 0.0081 |

```
exact(q)          = {1411.5352, 1210.6316, cond-mat/9710316, 1907.12326, 2107.14680}
lsh(q)            = {1411.5352, 1210.6316, cond-mat/0204336, 1304.5071, cond-mat/0403012}
shared            = {1411.5352, 1210.6316}  -> 2
Recall@5(q)       = 2 / 5 = 0.4
```

LSH found the first two. The other three exact neighbors never shared a bucket with the query, so LSH filled ranks 3 to 5 with weaker papers that it did compare.

### Special cases

| Case | What the code does | In this run |
|---|---|---|
| Fewer than 5 exact neighbors | The denominator is the number of exact neighbors, not 5. With 3 exact neighbors and 2 found, recall is `2 / 3`. | 1 query: `1707.00947` (`econ`) has 3 exact neighbors. With 5 tables LSH found none, so its recall is `0 / 3 = 0`. |
| No LSH match | `lsh_ids` becomes an empty array, recall is `0`, and the query **counts** in the mean (`evaluated_without_lsh_neighbors`). | 117 queries with 5 tables, 41 with 10, 12 with 20 |
| No exact match | `recall_at_5` is `null` (no correct answer, and no division by zero). The query is **excluded** from the mean and counted in `excluded_no_exact_neighbors`. | 0 queries: all 500 have at least one exact neighbor |

## Verified results (corpus 50,000, queries 500)

Read from `summary`, `recall_by_paper` and `stage_timings` of the run written on 2026-12-07.

| `lsh_source` | hash tables | queries evaluated | queries without LSH neighbors | shared / exact neighbors | **Recall@5** | LSH runtime |
|---|---:|---:|---:|---:|---:|---:|
| `existing_output` | 5 | 500 | 117 | 224 / 2,498 | **8.96%** | 0.9 s (read only) |
| `generated` | 5 | 500 | 117 | 224 / 2,498 | **8.96%** | 25.7 s |
| `generated` | 10 | 500 | 41 | 441 / 2,498 | **17.64%** | 25.8 s |
| `generated` | 20 | 500 | 12 | 870 / 2,498 | **34.88%** | 30.5 s |

- Exact baseline: 2,498 neighbor rows for the 500 queries (499 queries with 5 neighbors, 1 with 3), in **38.1 s**.
- LSH rows written for the queries:

| LSH run | rows | queries with at least one neighbor |
|---|---:|---:|
| 5 tables | 1,441 | 383 |
| 10 tables | 1,993 | 459 |
| 20 tables | 2,307 | 488 |

- No query was excluded (`excluded_no_exact_neighbors = 0` in every run).

### Stage timings

| Stage | Covers | Time |
|---|---|---:|
| `corpus_sampling` | hash cutoff over all paper ids | 5,245 ms |
| `corpus_shingles_cache` | read sampled papers, tokenize, shingle, fill cache | 7,824 ms |
| `query_sampling` | hash cutoff over the cached corpus | 369 ms |
| `exact_baseline` | query x same-archive corpus join, exact Jaccard, top 5, write | 38,096 ms |
| `lsh_existing_output_tables_5` | read existing LSH Parquet, keep query rows, write | 933 ms |
| `lsh_generated_tables_5` | MinHash signatures for the corpus, query bucket join, exact scoring, top 5, write | 25,678 ms |
| `lsh_generated_tables_10` | same, 10 tables | 25,826 ms |
| `lsh_generated_tables_20` | same, 20 tables | 30,535 ms |
| `recall` | per-query Recall@5 for every LSH run, write | 3,244 ms |

### Reading precomputed Parquet vs. generating LSH

- `existing_output` (0.9 s) **only reads** `data/results/similar_papers`, keeps 1,441 rows and writes them. It does not include the cost of producing that Parquet. That was the Task 2 run: 103.2 s for top 5 of all 50,000 papers (see `docs/similar-papers.md`).
- `generated` (25.7 to 30.5 s) **computes** LSH: MinHash signatures for all 50,000 corpus papers, candidate pairs for the 500 queries, exact scoring and top 5.
- Each time includes writing its Parquet. Spark is lazy, so each stage time contains all the work its write triggered (except the cached corpus).

## Recall vs. runtime

- **Recall roughly doubles when the tables double:** 8.96%, then 17.64%, then 34.88%.
  - The chance that a pair becomes a candidate is about `1 - (1 - J)^b` for `b` tables.
  - For small Jaccard `J` this is close to `b x J`.
  - The exact neighbors here have very low Jaccard (about 0.01 to 0.02 in the example above), so each table rarely catches them. Every extra table adds about the same small chance.
- **Runtime grew much less in this run:** from 25.7 s (5 tables) to 30.5 s (20 tables), about 19% more, while recall almost quadrupled.
- **The cost is in the candidates.** More tables give more candidate pairs and more rows to score: 1,441, then 1,993, then 2,307 written rows. In Task 2 the 200k run stopped in exactly this scoring step. More tables on the whole corpus (every paper as a query) were **not measured** here.
- **Exact is not slow at this size.** With 500 broadcast queries, the exact baseline took 38.1 s, close to LSH. The exact cost grows with the number of queries times the archive size. LSH is meant for the case where every paper is a query, and that case was not timed here.
- Even with 20 tables, LSH misses about 65% of the exact neighbors at these similarity levels.

## Limits of the sample

- **500 queries** (1% of the corpus), from one hash sample. No confidence interval or repeat with another sample was computed.
- **The corpus is 50,000 of 3,224,542 papers.** "Exact" means the best match inside the same 50,000 papers and the same archive, not inside the whole dataset.
- **Recall measures agreement with Exact Jaccard on shingles**, not whether a human would find the papers related.
- **Very low similarity values.** Many neighbors are close in score, so small changes in the candidates change the top 5.
- **One run on one local machine** (`local[*]`). Timings were not repeated, so there is no variance.
- **Edge cases are only partly covered by the data:** only one query has fewer than 5 exact neighbors, and no query has zero exact neighbors. The "no exact match" path is checked from the code, not from this run.
- **No 200k evaluation.** There is no verified 200k LSH output (see `docs/similar-papers.md`).

## How to run

The run that produced the results above (corpus 50,000, 500 queries, generated tables 5, 10 and 20):

```
sbt "runMain SimilarityEvaluation data/clean_data data/results/similar_papers data/results/similarity_evaluation 50000 500 5,10,20"
```

Arguments: `inputPath lshOutputPath evaluationPath corpusSize querySize comparedTables`. All are optional.

- The default for `comparedTables` is `5,10`. The 20-table run needs the sixth argument.
- `querySize` must be between 1 and 1000.
- `lshOutputPath` must already contain the Task 2 output, because `existing_output` reads it.

The output folder on disk contains `generated_tables_20`, so this is the argument list that produced it. No log of the original command line was kept.

**Output paths** (under `data/results/similarity_evaluation`):

| Path | Content |
|---|---|
| `exact_top_matches` | exact top 5 per query: `paper_id, neighbor_id, rank, similarity` |
| `lsh_top_matches/existing_tables_5` | Task 2 rows of the 500 queries |
| `lsh_top_matches/generated_tables_N` | generated LSH top 5 per query, `N` = 5, 10, 20 |
| `recall_by_paper` | one row per query and LSH run: `paper_id, archive, exact_neighbors, lsh_neighbors, shared_neighbors, recall_at_5, lsh_source, hash_tables` |
| `summary` | one row per LSH run: `queries, evaluated_queries, excluded_no_exact_neighbors, mean_recall_at_5, evaluated_without_lsh_neighbors, shared_neighbors, exact_neighbors, lsh_runtime_ms, exact_runtime_ms` |
| `stage_timings` | `stage, covers, runtime_ms` |

The job also prints both tables (`RECALL@5: LSH VS EXACT JACCARD` and `STAGE TIMINGS (ms)`) and the plans with `explain()`.

## Decisions and reasons

- **500 queries, not all papers:** the exact baseline compares each query with its whole archive. That is affordable for 500 queries, not for 50,000.
- **Same hash sampling rule as Task 2:**
  - The corpus is exactly the Task 2 corpus, so `existing_output` can be evaluated.
  - The queries are reproducible.
- **Same scoring and ranking for exact and LSH:** both use `jaccardSimilarity` and `rankNeighbors`, so the only difference is candidate selection.
- **Denominator = number of exact neighbors:** a query with only 3 true neighbors can still reach recall 1.0.
- **No exact neighbors means excluded, no LSH neighbors means 0:**
  - Without exact neighbors there is no correct answer to compare with.
  - An empty LSH answer is a real miss, so it counts.
- **Evaluating `existing_output` as well as `generated`:** this measures the result we actually deliver (Task 2). It also checks that regenerating 5 tables gives the same answer.
- **`coalesce(1)` only for small outputs** (`recall_by_paper`, `summary`, `stage_timings`).

## Expected discussion questions

1. **Why is Recall@5 so low with 5 tables?**
   The exact neighbors have very low Jaccard (around 0.01 to 0.02). With `b` tables, the chance of becoming a candidate is about `1 - (1 - J)^b`, which is small for small `J`.

2. **Why not always use 20 tables?**
   Recall rises to 34.88%, but candidates and scoring grow with the tables. Scoring candidates is the step that failed at 200k in Task 2. For 500 queries it cost 30.5 s instead of 25.7 s. The full-corpus cost was not measured.

3. **What is the difference between `existing_output` and `generated` with 5 tables?**
   `existing_output` only reads the Task 2 Parquet. `generated` computes LSH again with the same seed. Both gave 1,441 rows and 8.96%.

4. **Why is a query without exact neighbors excluded, but a query without LSH neighbors counted as 0?**
   Without exact neighbors, recall has no denominator and no correct answer. Without LSH neighbors, LSH missed every true neighbor, which is a real failure.
