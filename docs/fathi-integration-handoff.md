# Fathi's Deliverables: Integration QA and Handoff

## Overview

This document hands over Fathi's part of ArXivPulse and records the integration check of the full similar-papers flow:

```
Paper Details (Discover and Search) -> "Find similar papers" -> Similar Papers page
  -> SearchServer GET /similar -> in-memory map loaded once from data/results/similar_papers (Parquet)
  -> up to 5 neighbors in rank order, titles from GET /paper
```

| Task | What | Code | Doc | Branch / status |
|---|---|---|---|---|
| 1 | Distinct authors: exact vs HyperLogLog | `HyperLogLogAuthors.scala` | `docs/hyperloglog-authors.md` | in `main` |
| 2 | Top 5 similar papers with MinHash LSH + Exact Jaccard (50k sample) | `SimilarPapers.scala` | `docs/similar-papers.md` | in `main` |
| 3 | Recall@5 of LSH vs Exact Jaccard (500 queries) | `SimilarityEvaluation.scala` | `docs/similarity-evaluation.md` | code in `main`, doc on `fathi/task-03-similarity-evaluation` |
| 4 | `GET /similar` in SearchServer | `SimilarPapersLookup.scala`, `SearchServer.scala` | `docs/similar-papers-api.md` | code in `main`, doc on `fathi/task-04-similar-papers-api` |
| 5 | Similar Papers page in Streamlit | `app/pages/3_Similar_Papers.py`, `app/lib/es.py` | this file | `fathi/task-05-similar-papers-ui` (commit `02ecfeb`, pushed, not merged) |
| 6 | Integration QA and handoff | none | this file | `fathi/task-06-integration-handoff` (local) |

All Spark and similarity work is in Scala. Python only shows the results in Streamlit.

**Scope:** the similar-papers results cover a **50,000-paper sample**. The 200k run **did not complete** (see "Scope and the 200k bottleneck").

## How to run the demo

Run each step in its own terminal, from the repository root.

### 1. Elasticsearch

```
docker compose -f docker/docker-compose.yml up -d
```

`/paper` and `/search` need the `papers` index. If it is empty, load it with `LoadPapers` (see `docs/stream-to-elastic.md`):

```
sbt "runMain LoadPapers data/clean_data"
```

### 2. Search service (loads the similar papers once at start)

```
sbt "runMain SearchServer"
```

Arguments: `[port] [esUrl] [index] [similarPath]`. Defaults: `8080`, `http://localhost:9200`, `papers`, `data/results/similar_papers`.

The console should print:

```
Similar papers: loaded neighbors for 38719 papers from data/results/similar_papers
Search service running on http://localhost:8080 (Elasticsearch: http://localhost:9200, index: papers)
```

### 3. Streamlit

```
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
streamlit run app/Home.py
```

If SearchServer is not on `http://localhost:8080` (for example, the port is taken), set `SEARCH_SERVICE_URL` before starting Streamlit:

```
set SEARCH_SERVICE_URL=http://127.0.0.1:8090
streamlit run app/Home.py
```

### 4. Demo script

1. Open **Discover and Search** and search `1206.6074`.
2. Click **Details**, then **Find similar papers**.
3. The **Similar Papers** page shows 5 ATLAS Higgs papers, rank 1 to 5:

| rank | neighbor | similarity |
|---:|---|---:|
| 1 | `1708.00212` | 0.0846 |
| 2 | `1802.03388` | 0.0794 |
| 3 | `1407.4222` | 0.0769 |
| 4 | `1011.1931` | 0.0710 |
| 5 | `1903.10052` | 0.0691 |

4. Click **Details** on a neighbor to open it, or **< Back to paper details** to return.
5. For an empty result, use `0704.0071`. It is in the 50k sample but LSH found no match.
6. Check the API directly:

```
curl "http://127.0.0.1:8080/similar?id=1206.6074"
```

For the Recall@5 example (same paper as in `docs/similarity-evaluation.md`), use `0709.2695`.

## How the Similar Papers page works (Task 5)

- **Selecting a paper:** the Details view of Discover and Search already stores the paper id in `st.session_state["selected_paper_id"]` (`es.SELECTED_PAPER_KEY`) and switches to the Similar Papers page.
- **Loading the neighbors:** the page calls `es.similar(id)`, which is `GET /similar`, cached for 5 minutes like `get_paper`.
- **Showing them:**
  - Neighbors appear in the order the API returns (rank 1 first), with `Similarity` rounded to 4 decimals.
  - The title, authors, year and categories come from `es.get_paper` (`GET /paper`).
  - If `/paper` fails for a neighbor, the card shows the neighbor id instead of the title.
- **Navigation:**
  - **< Back to paper details** sets `details_id` and switches to Discover and Search.
  - **Details** on a neighbor opens that neighbor.
  - **arXiv abstract** links to arxiv.org.
- **States:**

| State | What the page shows |
|---|---|
| Loading | spinner "Loading similar papers..." |
| No selected paper | info message and a **Go to Discover and Search** button |
| No precomputed matches (200 with `[]`) | info: no precomputed similar papers. The results cover a 50,000-paper sample, so this does not mean the paper is missing |
| Search service down, or `/similar` answers 503 | error "Similar papers are not available right now." plus the service message |

- **`app/lib/es.py` changes:**
  - `similar()` was added.
  - `reply.json()` moved inside the `try`, so a non-JSON answer (for example, another web server on port 8080) becomes `SearchServiceError` instead of a crash.
  - `BASE_URL` can be overridden with `SEARCH_SERVICE_URL`. The default is still `http://localhost:8080`.

## QA setup used for this check

- **Date:** 2026-12-07, Windows 11, Java 21, sbt 1.10.7, Python 3.12 venv with `requirements.txt` (Streamlit 1.39.0), Chrome driven by Playwright.
- **SearchServer on port 8090:** port 8080 is held by an Apache `httpd` service on the test machine. Streamlit used `SEARCH_SERVICE_URL=http://127.0.0.1:8090`.
- **A separate QA index:** the local Elasticsearch had **no indices**. The QA used `papers_fathi_qa`, filled with the 50,000 papers of the similar-papers sample (same `xxhash64` rule) by `LoadPapers ... papers_fathi_qa 2000 4 none`. The `papers` index was not touched. One document (`1903.10052`) was deleted from `papers_fathi_qa` to test the title fallback.
- **Fresh start for the flow checks:** SearchServer and Streamlit were restarted. The commands were:

```
sbt "runMain SearchServer 8090 http://localhost:9200 papers_fathi_qa"
sbt "runMain SearchServer 8090 http://localhost:9200 papers_fathi_qa <missing folder>"
set SEARCH_SERVICE_URL=http://127.0.0.1:8090
streamlit run app/Home.py --server.port 8501
```

- **New QA output:**
  - `data/results/qa_task06/deliverables_check.json`.
  - The existing results under `data/results/` were only read. The sha256 of all 24 files in `similar_papers` was the same before and after.

## Check results

### Similar papers flow (Tasks 4 and 5)

| # | Check | Result | Evidence |
|---|---|---|---|
| 1 | SearchServer loads the Task 2 Parquet at a fresh start | PASS | `loaded neighbors for 38719 papers` |
| 2 | API matches the Parquet for every paper | PASS | 38,719 requests, all 200, 145,488 neighbor rows, 0 mismatches in id, rank and exact similarity |
| 3 | Full flow in the browser: Details, Find similar papers, ranked results | PASS | `0709.2695`, `1206.6074`, `1802.03388`: on-screen ids and ranks equal the API, scores equal the API rounded to 4 decimals, the API equals the Parquet |
| 4 | Titles from `/paper` | PASS | every card title equals `/paper` title (whitespace normalized) |
| 5 | Neighbor id fallback when `/paper` fails | PASS | `1903.10052` deleted from the QA index: the rank 5 card shows the id, order and score unchanged |
| 6 | Back to Paper Details | PASS | returns to the same paper |
| 7 | Details on a neighbor | PASS | opens the rank 1 neighbor |
| 8 | No precomputed matches | PASS | `0704.0071`: API 200 `[]`, page shows the 50k-sample info message |
| 9 | No selected paper | PASS | info message, **Go to Discover and Search** works |
| 10 | Search service down | PASS | error message, no Streamlit exception |
| 11 | Results unavailable (missing Parquet path) | PASS | API 503, page shows the service message, `/search` still 200 |
| 12 | Default address `http://localhost:8080` on the test machine | BLOCKED | port 8080 held by `httpd`. Tested with `SEARCH_SERVICE_URL` |

### Existing routes (regression)

| # | Check | Result | Evidence |
|---|---|---|---|
| 13 | `/health`, `/search`, `/paper`, `/recent`, `/categories`, `/years` | PASS | all 200 on the QA index, `/search?q=higgs boson` returned 1,158 hits |
| 14 | Error codes | PASS | `/search?sort=x` 400, unknown path 404 |
| 15 | Search in the Discover UI | PASS | used by every flow check (search by arXiv id, Details) |
| 16 | Research Trends page | BLOCKED | crashes with `FileNotFoundError: data/results/weekly_baseline`. The BatchAnalytics outputs are not on this machine (see "Findings") |

### Earlier deliverables (Tasks 1 to 3)

Recomputed from the Parquet outputs by an independent Python script (`pyarrow`). Saved in `data/results/qa_task06/deliverables_check.json`.

| # | Check | Result | Evidence |
|---|---|---|---|
| 17 | HLL `hll_vs_exact` and `hll_final_check` | PASS | 3 rows each. exact 2,091,233; rsd 0.05: 2,011,788 (3.7990%); rsd 0.02: 2,039,423 (2.4775%). `abs_error_pct` recomputed |
| 18 | Estimate used by Research Trends | PASS | `hll_vs_exact`, row `rsd = 0.02`: **2,039,423** |
| 19 | 50k similar papers: counts | PASS | 145,488 rows, 38,719 papers. Neighbors per paper: 1: 6,603, 2: 4,411, 3: 3,060, 4: 2,342, 5: 22,303 |
| 20 | 50k similar papers: integrity | PASS | 0 self-matches, 0 duplicate (paper, rank) or (paper, neighbor), 0 rank or tie-break violations |
| 21 | 50k similar papers: same archive | PASS | all 38,719 ids found in `clean_data`, 0 cross-archive rows |
| 22 | 50k similar papers: similarity | PASS | min 0.0025, max 0.9620, mean 0.0136, 10 rows ≥ 0.5 |
| 23 | Recall@5 per query | PASS | 2,000 rows of `recall_by_paper` recomputed from `exact_top_matches` and `lsh_top_matches`: 0 mismatches |
| 24 | Recall@5 summary vs per-query | PASS | existing 5: 8.96%, generated 5: 8.96%, 10: 17.64%, 20: 34.88%. Counts and totals match `summary` |
| 25 | Verified Parquet unchanged | PASS | sha256 of the 24 files in `similar_papers` identical |

### Build and test commands

| Command | Result |
|---|---|
| `sbt compile` | PASS |
| `sbt test` | ran **zero tests**. Reports success, but the repository has no `src/test` |
| `python -m py_compile` on the 7 files under `app/` | PASS (syntax only) |
| Python tests | none exist in the repository |

## Findings

| # | Finding | Reproduce | Impact | Status |
|---|---|---|---|---|
| F1 | `_get` crashed on a non-JSON answer | Stop SearchServer while another web server answers on port 8080, then open any page | `JSONDecodeError` traceback instead of the "service is not running" message | Fixed in Task 5 (`es.py`) |
| F2 | Research Trends crashes when a batch output is missing | Start Streamlit without `data/results/weekly_baseline` (or the other BatchAnalytics outputs) and open Research Trends | The whole page fails, including the HLL card | Not changed (not Fathi's code) |
| F3 | `localhost` is slow from Python on Windows | Call `requests.get("http://localhost:<port>/health")` | About 2 s extra per request, because SearchServer binds IPv4 only and `localhost` tries `::1` first. `curl` showed about 0.2 s | Not changed. Workaround: `SEARCH_SERVICE_URL=http://127.0.0.1:<port>` |
| F4 | `.venv` is not in `.gitignore` | Follow README step 4 in the repository root, then `git status` | `.venv/` shows as untracked and could be committed by mistake | Not changed |
| F5 | Port 8080 taken on Fathi's machine | `netstat -ano` shows `httpd.exe` on `0.0.0.0:8080` | Default SearchServer port cannot bind (`BindException`) | Machine setup. Use another port and `SEARCH_SERVICE_URL` |
| F6 | Local Elasticsearch had no `papers` index | `curl localhost:9200/_cat/indices` | `/search` and `/paper` cannot work until `LoadPapers` runs | Machine setup |

## Scope and the 200k bottleneck

- **Verified:** Task 2 on a 50,000-paper sample (smallest `xxhash64(paper_id)`), out of 3,224,542 papers:
  - 145,488 rows and 38,719 papers with at least one neighbor.
  - Runtime 103.2 s.
- **Not completed:** the 200,000-paper run (`data/results/similar_papers_200k`). There is no 200k output and no 200k result is used anywhere.
  - **What finished:** sampling, shingling and LSH. The largest bucket had 1,355 papers, and there were 8,931,985 candidate pairs.
  - **Where it stopped:** the run was stopped in the scoring step, at the join with `shingles_a` and then the shuffle by `paper_b`. Every candidate pair carries the full shingle arrays of both papers. The disk was saturated and the CPU almost idle.
  - **Possible fixes (not implemented):**
    - replace each shingle with an integer id before scoring
    - cap the bucket size (loses some pairs)
- **What this means for the UI:** a paper outside the 50k sample, or with no LSH match, gets an empty list. The page says this, and does not claim the paper is missing.
- **Recall of the 50k output:** 8.96% Recall@5 with 5 hash tables, against Exact Jaccard on 500 queries. 20 tables give 34.88%, at higher candidate cost.

## What Saif and Omar need

Based on the git history, both work on the Research Trends page (`saif/*` branches): Omar wrote the page, and Saif owns the streaming metrics. Please confirm with them.

- **HLL card:**
  - The page reads `data/results/hll_vs_exact` and uses the row with `rsd = 0.02`: **2,039,423** distinct authors.
  - That is 2.4775% under the exact 2,091,233.
  - `data/` is not on GitHub, so each machine must produce it with `sbt "runMain HyperLogLogAuthors"` (default output `hll_vs_exact`).
- **Research Trends on a fresh machine:** the page needs all of its batch outputs (`category_weekly`, `category_monthly`, `growth_top10`, `weekly_baseline`). Otherwise the page crashes (F2). A check for missing files, with a message, would let the other cards still render.
- **Similar Papers in the shared app:**
  - SearchServer needs `data/results/similar_papers` (Task 2, 50k) on the machine where it runs. Without it, `/similar` answers 503 and the rest of the app still works.
  - The page depends on the session keys `selected_paper_id` and `details_id` of Discover and Search. Please keep those names.
- **Service address:** keep `http://localhost:8080` as the default. Set `SEARCH_SERVICE_URL` only when the service runs elsewhere.

## Outline for Fathi's report section

1. **Problem:** finding similar papers in 3.2M abstracts. All-pairs is too expensive (50k papers already give more than a billion pairs).
2. **Method:**
   - shingles (two-word, after stop words)
   - MinHash LSH for candidates, only inside the same archive
   - Exact Jaccard for the score
   - top 5 with a fixed tie-break
3. **Evaluation:**
   - Recall@5 against Exact Jaccard on 500 queries: 8.96% / 17.64% / 34.88% for 5 / 10 / 20 tables
   - LSH runtime 25.7 s / 25.8 s / 30.5 s, exact baseline 38.1 s
   - Why recall is low: very low Jaccard values
4. **Serving:**
   - precomputed Parquet loaded once into SearchServer
   - `GET /similar` with status codes
   - Streamlit page with empty and error states
   - verified against the Parquet for all 38,719 papers
5. **HyperLogLog:** 2,039,423 vs 2,091,233 exact (2.48%), and why HLL avoids the big shuffle.
6. **Limits:**
   - 50k scope
   - 200k stopped in scoring
   - sample-based recall
   - no automated tests in the repository

## Outline for the slides

1. Similar papers: the user flow (screenshot of the Similar Papers page for `1206.6074`)
2. Pipeline: shingles, MinHash LSH, Exact Jaccard, top 5
3. Recall@5 vs hash tables (bar chart 8.96 / 17.64 / 34.88) with runtimes
4. Serving: Parquet, SearchServer, `/similar`, Streamlit (one diagram), 0 mismatches over 38,719 papers
5. HyperLogLog vs exact count (one table)
6. Limits and next steps: 200k scoring bottleneck, integer shingles, bucket cap

## Decisions and reasons

- **QA on a separate index (`papers_fathi_qa`):** the flow could be tested without changing the shared `papers` index.
- **`SEARCH_SERVICE_URL` instead of changing the default:** teammates keep `localhost:8080`, and the code that was tested is the code that was committed.
- **Titles from `/paper`, not from the Parquet:** the similar-papers output only has ids. Reusing the existing metadata lookup avoids a new endpoint. The id is the fallback.
- **200 with `[]` shown as "no precomputed matches":** the 50k output cannot tell a missing paper from a paper without matches.
