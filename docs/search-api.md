# Search service (the bridge)

The search service is a small Scala program that sits between Elasticsearch and the Streamlit pages.
The pages do not talk to Elasticsearch directly. They call this service and get JSON back.

It is split into two files:

- `SearchServer.scala` is the shared part: the web server, the list of endpoints (`route`), the JSON helpers and `EsClient` (sends requests to Elasticsearch). Everyone who needs a new endpoint adds one line to `route` here.
- `PaperSearch.scala` is the paper search logic (queries, filters, sorting, highlighting). Other parts of the project put their own logic in their own file, for example one for the trend tables and one for similar papers, and call it from `route`.

## Run

Elasticsearch must be running first, then in its own terminal:

```
sbt "runMain SearchServer"
```

Optional arguments: `SearchServer [port] [esUrl] [index] [similarPath] [similarMode] [similarIndex] [maxBucketSize]` (defaults: `8080`, `http://localhost:9200`, `papers`, `data/results/similar_papers`, `precomputed`, `similar_papers_lsh`, `2000`). The last three select the full-corpus similar papers mode, see `docs/similar-papers-full-corpus.md`.
The service only listens on this computer (`http://localhost:8080`). Stop it with Ctrl+C.

In the default `precomputed` mode the service reads the similar papers results (`similarPath`, the Parquet written by `SimilarPapers`) once with a short local Spark job, keeps them in memory, and stops Spark before it starts answering.
If the results cannot be read, the service still starts, prints the reason, and `/similar` answers 503. The other endpoints are not affected.

## Endpoints

All endpoints use GET and return JSON. Errors look like `{"error": "..."}` with status 400 (bad parameter),
404 (paper or path not found) or 503 (Elasticsearch is not reachable, or the similar papers results could not be read).

| Endpoint | Parameters | Returns |
|---|---|---|
| `/health` | none | `{"status", "elasticsearch": "up" or "down", "papers", "similar_papers": {"mode", "available", ...}}` |
| `/search` | `q`, `field` (`all`, `title`, `abstract`, `author`, `id`; default `all`), `categories` (comma separated), `year_from`, `year_to`, `sort` (`relevance`, `newest`, `oldest`), `page`, `size` (max 50) | `{"total", "took_ms", "page", "size", "results": [paper, ...]}` |
| `/paper` | `id` | the full paper, including `versions` |
| `/recent` | `limit` (default 10), `category` | same shape as `/search`, newest first |
| `/categories` | `limit` (default 12) | `{"categories": [{"category", "count"}, ...]}` |
| `/years` | none | `{"min", "max"}` |
| `/similar` | `id` | `{"paper_id", "mode", "neighbors": [{"neighbor_id", "rank", "similarity"}, ...]}`, up to 5 neighbors, rank 1 first. `full_corpus` mode adds `indexed`, `indexed_papers` and `lookup` |

Each paper in `results` has: `id`, `title`, `abstract`, `authors`, `authors_list`, `categories`, `primary_category`,
`archive`, `year`, `submitted_at`, `update_date`, `doi` (when the paper has one), `score`,
and two ready-to-show fields with `<mark>` around the matched words: `title_html` and `snippet_html`.

`field` limits the text search to one part of the paper: `title`, `abstract`, `author`, or `id` for an exact arXiv id. With `all` the search covers title, authors and abstract together (title counts the most).

If `field` is `all` and `q` looks like an arXiv id (for example `0704.0006` or `hep-th/9901001`) the service looks for that exact paper.
An empty `q` returns all papers (use it with the filters or `sort=newest`).

In `precomputed` mode, `/similar` returns the neighbors from `SimilarPapers` (see `docs/similar-papers.md`) as they are in the Parquet: the same `rank` and the same `similarity` (exact Jaccard).
It does not run Spark or compute anything per request. In `full_corpus` mode it looks up LSH buckets in a separate Elasticsearch index and scores the candidates with exact Jaccard (see `docs/similar-papers-full-corpus.md`).
An empty `neighbors` list (status 200) means the results have no rows for this id: the paper may be outside the sampled corpus, or it had no match.
It does not mean that the paper does not exist. Use `/paper` for that.
A missing or blank `id` gives 400, and results that could not be read give 503.

## Use it from a Streamlit page

```python
import requests

reply = requests.get("http://localhost:8080/search",
                     params={"q": "quantum computing", "year_from": 2020, "sort": "newest"}, timeout=15)
data = reply.json()
```

`requests` is already installed with Streamlit.
