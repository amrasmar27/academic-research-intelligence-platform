# ArXivPulse — Academic Research Intelligence Platform

An integrated **Big Data and Information Retrieval (IR)** platform for searching, discovering, and analyzing millions of academic research papers. ArXivPulse combines distributed data processing, real-time streaming, information retrieval, and document similarity techniques in one interactive platform.

## Overview

ArXivPulse provides an intelligent environment for exploring academic research metadata collected from [arXiv](https://arxiv.org/).

The platform processes a large-scale academic dataset using Apache Spark, supports data ingestion through Apache Kafka, indexes research papers in Elasticsearch, and provides an interactive Streamlit dashboard.

It combines batch analytics and streaming analytics with information retrieval techniques to help users:

- Search academic papers using full-text search and BM25 ranking.
- Discover similar research papers.
- Explore research activity and emerging scientific categories.
- Monitor streaming activity and research alerts.

## Project Objectives

- Build an academic search engine using Elasticsearch and BM25.
- Process and analyze millions of research papers using Apache Spark.
- Implement a Kafka-based data ingestion pipeline.
- Perform stream processing using Spark Structured Streaming.
- Discover similar papers using MinHash and Locality-Sensitive Hashing (LSH).
- Estimate distinct author counts using HyperLogLog.
- Analyze research trends across scientific categories and time periods.
- Provide an interactive dashboard using Streamlit.

## Dataset

**Dataset:** [arXiv Metadata Snapshot](https://huggingface.co/datasets/librarian-bots/arxiv-metadata-snapshot)

The project uses academic paper metadata collected from arXiv. The dataset contains structured information about research publications, rather than their full PDF documents.

| Property | Description |
|---|---|
| Raw Records | 3,224,635 |
| Clean Records | 3,224,542 |
| Storage Format | Parquet |
| Number of Source Files | 11 |
| Dataset Size | Approximately 2.70 GB |
| Time Coverage | 1986–2026 |
| Scientific Categories | 176 |

### Data Preparation

The original dataset is inspected, cleaned, and prepared for downstream processing.

- Duplicate records are removed during cleaning (93 duplicate records across 81 duplicate ID groups).
- Cleaned data is stored in Parquet format.
- A data profile is generated to summarize dataset characteristics.
- The dataset is divided into batch and streaming portions.

The streaming portion is the **last 12 months** of papers, counted back from the newest paper in the dataset. Older papers form the batch portion and are loaded into Elasticsearch in bulk. The streaming papers are replayed through Kafka to simulate new papers arriving.

| Data Split | Records |
|---|---:|
| Batch Dataset | 2,866,268 |
| Streaming Dataset | 358,274 |
| Total Clean Records | 3,224,542 |

### Main Data Fields

| Field | Description |
|---|---|
| `id` | Unique arXiv paper identifier |
| `title` | Research paper title |
| `abstract` | Paper abstract |
| `authors` | Original authors field |
| `authors_list` | Structured list of authors |
| `categories` | Scientific research categories |
| `primary_category` | Main research category |
| `archive` | arXiv archive |
| `submitted_at` | Paper submission timestamp |
| `year` | Publication submission year |
| `update_date` | Last metadata update date |
| `doi` | Digital Object Identifier, when available |
| `versions` | Paper versions and submission dates |
| `source` | Data source identifier (batch or stream) |

**Note:** The dataset contains paper metadata, not the full research PDF documents.

## System Architecture

ArXivPulse integrates two main processing workflows: batch processing and streaming processing.

### 1. Batch Processing

The batch workflow prepares and analyzes the academic dataset.

1. **Data Source:** Loads the original arXiv metadata Parquet files.
2. **Data Inspection:** Examines dataset structure, quality, and statistics.
3. **Data Cleaning:** Removes duplicate records and prepares clean Parquet data.
4. **Batch Analytics:** Uses Spark SQL to analyze research activity across categories and time periods. Results are written as Parquet files under `data/results/`.
5. **Elasticsearch Indexing:** Loads the batch portion of the papers into the Elasticsearch `papers` index.

### 2. Streaming Processing

The streaming workflow simulates continuous ingestion of academic research papers.

1. **Papers Producer:** Reads streaming records and publishes JSON messages to the Kafka topic `papers.raw`.
2. **Apache Kafka:** Receives and distributes messages through Kafka topics.
3. **Spark Structured Streaming:** Two independent jobs read messages from `papers.raw`: `StreamToElastic` writes papers to Elasticsearch, while `StreamWindows` counts papers per week and category and raises alerts.
4. **Elasticsearch:** Updates the searchable papers index and stores alerts in `alerts` and pipeline metrics in `pipeline_metrics`. Each paper is written with its arXiv ID as the document ID, preventing duplicate documents for the same paper.
5. **Streamlit Dashboard:** Displays streaming activity and research alerts.

### 3. Information Retrieval and Similarity

- **BM25:** Ranks search results according to their relevance to the user's query.
- **MinHash + LSH:** Identifies potentially similar papers using their textual content, then scores them with exact Jaccard similarity.
- **HyperLogLog:** Estimates the number of distinct authors efficiently and compares the estimate with the exact count.

## Technology Stack

| Technology | Purpose |
|---|---|
| Scala | Main programming language |
| Python | Streamlit application and user interface |
| Apache Spark | Distributed data processing |
| Spark SQL | Batch analytics |
| Spark Structured Streaming | Stream processing |
| Apache Kafka | Data ingestion and message streaming |
| Elasticsearch | Search engine and document indexing |
| BM25 | Information retrieval ranking |
| MinHash + LSH | Similarity detection |
| HyperLogLog | Approximate distinct counting |
| Streamlit | Interactive dashboard |
| Docker | Running Kafka and Elasticsearch |
| Git & GitHub | Version control and collaboration |

## Application Features

The Streamlit application has a home page and four main pages. The pages get their data from a Scala search service, Elasticsearch, and files written by the Spark jobs.

### Discover & Search

- Search academic research papers by all fields, title, abstract, author, or arXiv ID.
- Retrieve and rank relevant documents using Elasticsearch and BM25, with category and year filters, sorting, and highlighted matches.
- Explore paper details and metadata, with links to the arXiv abstract and PDF.

### Research Trends

- Analyze weekly and monthly research activity.
- Explore scientific category distributions.
- Identify growing research categories.
- View streaming alerts and pipeline activity.

### Similar Papers

- Discover potentially similar research papers.
- Explore document similarity results generated using MinHash and LSH.
- View similarity-related information.

### System Status

- Check search service availability.
- Monitor Elasticsearch connectivity.
- View the number of indexed papers.
- View a dataset overview, the batch/streaming split, analytics charts, and data-quality checks.

## Repository Structure

```text
academic-research-intelligence-platform/
│
├── app/
│   ├── Home.py
│   ├── lib/
│   │   ├── es.py
│   │   ├── style.py
│   │   └── __init__.py
│   └── pages/
│       ├── 1_Discover_and_Search.py
│       ├── 2_Research_Trends.py
│       ├── 3_Similar_Papers.py
│       └── 4_System_Status.py
│
├── data/                              # Local only, not tracked by Git
│   ├── train-00000-of-00011.parquet
│   ├── ...
│   ├── clean_data/
│   ├── output/
│   │   └── data_profile.json
│   ├── results/
│   └── stream_checkpoint.txt
│
├── src/
│   ├── main/
│   │   ├── resources/
│   │   │   └── elasticsearch/         # Index mappings
│   │   └── scala/
│   │       ├── InspectDataset.scala
│   │       ├── CleanDataset.scala
│   │       ├── DataProfile.scala
│   │       ├── CheckDataSplit.scala
│   │       ├── BatchAnalytics.scala
│   │       ├── LoadPapers.scala
│   │       ├── PaperSearch.scala
│   │       ├── SearchServer.scala
│   │       ├── SimilarPapers.scala
│   │       ├── SimilarityEvaluation.scala
│   │       ├── SimilarPapersLookup.scala
│   │       ├── SimilarPapersIndex.scala
│   │       ├── FullCorpusSimilarPapers.scala
│   │       ├── SimilarPapersIndexEvaluation.scala
│   │       ├── HyperLogLogAuthors.scala
│   │       └── streaming/
│   │           ├── PapersProducer.scala
│   │           ├── PipelineMetrics.scala
│   │           ├── StreamToElastic.scala
│   │           └── StreamWindows.scala
│   └── test/
│
├── docker/
│   └── docker-compose.yml             # Kafka + Elasticsearch
│
├── docs/                              # Documentation of each component
├── scripts/                           # Environment checks and test fixtures
├── deliverables/                      # Report, presentation, and demo
│
├── .env.example
├── .gitignore
├── build.sbt
├── requirements.txt
└── README.md
```

**Note:** Generated datasets, analytical results, and streaming checkpoints are stored locally and are not necessarily tracked by Git.

## Agreed Software Versions

| Component | Version |
|---|---|
| Java | 21 |
| Scala | 2.13.16 |
| Apache Spark | 4.0.1 |
| SBT | 1.10.7 |
| Apache Kafka | 3.8.0 |
| Elasticsearch | 8.15.1 |
| Python | 3.12.10 |
| Streamlit | 1.39.0 |

These are the project development versions.

## Setup and Installation (Windows)

### Prerequisites

Install the following tools:

- Java JDK 21
- Scala 2.13.16
- SBT 1.10.7
- Python 3.12.10
- Docker Desktop
- IntelliJ IDEA with the Scala plugin

Make sure Docker Desktop is running before starting the infrastructure.

To check that Java and Docker are ready, run from PowerShell:

```powershell
powershell -ExecutionPolicy Bypass -File scripts/1-setup-windows.ps1
```

### 1. Clone the Repository

```powershell
git clone https://github.com/amrasmar27/academic-research-intelligence-platform.git

cd academic-research-intelligence-platform
```

### 2. Start Kafka and Elasticsearch

```powershell
docker compose -f docker/docker-compose.yml up -d
```

Check the running containers:

```powershell
docker compose -f docker/docker-compose.yml ps
```

Elasticsearch should respond at:

[http://localhost:9200](http://localhost:9200)

To stop the infrastructure:

```powershell
docker compose -f docker/docker-compose.yml down
```

This command does not remove named Docker volumes.

### 3. Build the Scala Project

Open the project in IntelliJ IDEA and allow SBT to import the project dependencies.

Alternatively, use PowerShell:

```powershell
sbt compile
```

Run a Scala main class using:

```powershell
sbt "runMain MainClassName"
```

Replace `MainClassName` with the required class.

### 4. Prepare the Data and Run the Pipeline

The dataset files and generated results are not in Git, so each team member must run the preparation jobs once on their own machine. Put the downloaded Parquet files in `data/`, then run the jobs in this order:

| Step | Command | Result |
|---|---|---|
| 1 | `sbt "runMain CleanDataset"` | `data/clean_data` |
| 2 | `sbt "runMain BatchAnalytics"` | `data/results/` (including `weekly_baseline`) |
| 3 | `sbt "runMain LoadPapers data/clean_data"` | Batch papers in the Elasticsearch `papers` index |
| 4 | `sbt "runMain streaming.StreamToElastic"` | Streaming job running (leave it open) |
| 5 | `sbt "runMain streaming.StreamWindows"` | Alerts job running (leave it open) |
| 6 | `sbt "runMain streaming.PapersProducer"` | Streaming papers replayed into Kafka (`--rate N` sets papers per second) |

**Optional jobs:**

| Command | Purpose |
|---|---|
| `sbt "runMain InspectDataset"` | Inspection report on the raw data |
| `sbt "runMain DataProfile"` | Writes `data/output/data_profile.json` for the System Status page |
| `sbt "runMain CheckDataSplit"` | Prints the batch/streaming split |
| `sbt "runMain HyperLogLogAuthors"` | Exact vs HyperLogLog distinct authors, written to `data/results/hll_vs_exact` |
| `sbt "runMain SimilarPapers data/clean_data data/results/similar_papers 50000"` | Precomputed similar papers for a 50,000-paper sample |

Each component is described in more detail in the `docs/` folder.

### 5. Start the Search Service

With Elasticsearch running, start the Scala search service:

```powershell
sbt "runMain SearchServer"
```

The service exposes its health endpoint at:

[http://localhost:8080/health](http://localhost:8080/health)

### 6. Run the Streamlit Application

Create and activate a Python virtual environment:

```powershell
python -m venv .venv

.venv\Scripts\activate
```

Install the UI dependencies:

```powershell
pip install -r requirements.txt
```

Start the application:

```powershell
streamlit run app/Home.py
```

The application will be available at:

[http://localhost:8501](http://localhost:8501)

## Data and Generated Results

The original dataset and generated data files are stored locally under `data/`.

Important directories include:

| Directory | Purpose |
|---|---|
| `data/clean_data/` | Cleaned Parquet dataset |
| `data/output/` | Dataset profiling output |
| `data/results/` | Batch analytics and similarity results |
| `data/` | Local streaming checkpoint and source data |

Dataset files and generated outputs are not included in the Git repository where excluded by `.gitignore`. Each team member must prepare the required local data before running the corresponding processing jobs.

## Project Status

**Completed — December 2026**

The platform integrates large-scale academic data processing, Kafka-based streaming, Elasticsearch search, document similarity techniques, and an interactive dashboard.

The completed implementation brings together the Big Data and Information Retrieval components in one integrated academic research platform.

## Team

Developed as a university project at **An-Najah National University**.

| Member | Responsibilities |
|---|---|
| Amr Asmar | Data inspection, cleaning, profiling and batch analytics; Kafka papers producer; System Status page |
| Saif Abuzaror | Spark Structured Streaming (Elasticsearch upsert, weekly windows and alerts), pipeline metrics; Research Trends page |
| Fathi Al Helo | HyperLogLog author counts; MinHash + LSH similar papers, its evaluation and full-corpus mode; Similar Papers page |
| Mahmoud Al Adham | Elasticsearch mapping and batch loader, search logic and search service; Streamlit app shell; Discover & Search page |

## Acknowledgements

- [arXiv](https://arxiv.org/) for providing access to academic research metadata.
- [Hugging Face](https://huggingface.co/) for hosting the [arXiv Metadata Snapshot](https://huggingface.co/datasets/librarian-bots/arxiv-metadata-snapshot) dataset.
