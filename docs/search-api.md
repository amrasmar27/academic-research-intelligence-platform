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

Optional arguments: `SearchServer [port] [esUrl] [index]` (defaults: `8080`, `http://localhost:9200`, `papers`).
The service only listens on this computer (`http://localhost:8080`). Stop it with Ctrl+C.

## Endpoints

All endpoints use GET and return JSON. Errors look like `{"error": "..."}` with status 400 (bad parameter),
404 (paper or path not found) or 503 (Elasticsearch is not reachable).

| Endpoint | Parameters | Returns |
|---|---|---|
| `/health` | none | `{"status", "elasticsearch": "up" or "down", "papers"}` |
| `/search` | `q`, `field` (`all`, `title`, `abstract`, `author`, `id`; default `all`), `categories` (comma separated), `year_from`, `year_to`, `sort` (`relevance`, `newest`, `oldest`), `page`, `size` (max 50) | `{"total", "took_ms", "page", "size", "results": [paper, ...]}` |
| `/paper` | `id` | the full paper, including `versions` |
| `/recent` | `limit` (default 10), `category` | same shape as `/search`, newest first |
| `/categories` | `limit` (default 12) | `{"categories": [{"category", "count"}, ...]}` |
| `/years` | none | `{"min", "max"}` |

Each paper in `results` has: `id`, `title`, `abstract`, `authors`, `authors_list`, `categories`, `primary_category`,
`archive`, `year`, `submitted_at`, `update_date`, `doi` (when the paper has one), `score`,
and two ready-to-show fields with `<mark>` around the matched words: `title_html` and `snippet_html`.

`field` limits the text search to one part of the paper: `title`, `abstract`, `author`, or `id` for an exact arXiv id. With `all` the search covers title, authors and abstract together (title counts the most).

If `field` is `all` and `q` looks like an arXiv id (for example `0704.0006` or `hep-th/9901001`) the service looks for that exact paper.
An empty `q` returns all papers (use it with the filters or `sort=newest`).

## Use it from a Streamlit page

```python
import requests

reply = requests.get("http://localhost:8080/search",
                     params={"q": "quantum computing", "year_from": 2020, "sort": "newest"}, timeout=15)
data = reply.json()
```

`requests` is already installed with Streamlit.
