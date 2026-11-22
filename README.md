# Academic Research Intelligence Platform

An integrated **Big Data and Information Retrieval** platform designed to search, discover, and analyze millions of academic research papers using distributed data processing and advanced information retrieval techniques.

## Overview

The Academic Research Intelligence Platform aims to provide an intelligent environment for exploring academic research papers using metadata from [arXiv](https://arxiv.org/).

The platform combines Big Data technologies with Information Retrieval techniques to enable efficient academic paper search, similarity discovery, and research trend analysis.

The project processes large-scale academic metadata, simulates real-time data ingestion, and provides an interactive interface for exploring research information.

## Project Objectives

- Build an efficient academic search engine using Elasticsearch and BM25 ranking.
- Process and analyze millions of research papers using Apache Spark.
- Implement a Kafka-based data ingestion pipeline.
- Perform real-time stream processing using Spark Structured Streaming.
- Discover similar research papers using MinHash and Locality-Sensitive Hashing (LSH).
- Analyze research trends across scientific categories and time periods.
- Provide an interactive dashboard using Streamlit.

## Dataset

**Dataset:** [arXiv Metadata Snapshot](https://huggingface.co/datasets/librarian-bots/arxiv-metadata-snapshot)

The project uses academic paper metadata collected from arXiv.

| Property | Description |
|---|---|
| Total Records | Approximately 3.22 million |
| Storage Format | Parquet |
| Number of Files | 11 |
| Dataset Size | Approximately 2.70 GB |
| Time Coverage | 1986–2026 |
| Data Type | Structured and Textual Metadata |

### Main Data Fields

- `id` – Unique paper identifier.
- `title` – Research paper title.
- `abstract` – Paper abstract.
- `authors` – Authors of the paper.
- `categories` – Scientific research categories.
- `versions` – Paper versions and submission dates.
- `update_date` – Last metadata update date.
- `doi` – Digital Object Identifier, when available.

**Note:** The dataset contains paper metadata, not the full PDF documents.

## System Architecture

The planned architecture integrates the following components:

1. **Data Source:** arXiv metadata dataset.
2. **Data Producer:** Reads records and publishes them as JSON messages.
3. **Apache Kafka:** Handles data ingestion and message streaming.
4. **Apache Spark:** Performs batch processing, data cleaning, analytical queries, and stream processing.
5. **MinHash + LSH:** Identifies potentially similar academic papers efficiently.
6. **Elasticsearch:** Indexes academic metadata and provides full-text search using BM25.
7. **Streamlit:** Provides an interactive interface for searching papers and exploring research trends.

## Technology Stack

| Technology | Purpose |
|---|---|
| Python | Main programming language |
| Apache Kafka | Data streaming and ingestion |
| Apache Spark | Distributed data processing |
| Spark SQL | Batch analytics |
| Spark Structured Streaming | Real-time stream processing |
| MinHash + LSH | Similarity detection |
| Elasticsearch | Information retrieval and BM25 search |
| Streamlit | Interactive dashboard |
| Jupyter Notebook | Data exploration and experimentation |
| Git & GitHub | Version control and collaboration |

## Repository Structure

```text
academic-research-intelligence-platform/
│
├── data/                  # Local datasets (not tracked by Git)
│
├── notebooks/             # Data exploration and experiments
│
├── app/                   # Streamlit application
│
├── src/                   # Main project source code
│
├── scripts/               # Setup and execution scripts
│
├── deliverables/
│   ├── report/            # Final project report
│   ├── presentation/      # Presentation slides
│   └── demo/              # Demo materials
│
├── .gitignore
├── requirements.txt
└── README.md
```

## Project Status

<ins>Currently in development.</ins>

The repository structure and initial project configuration have been established. Dataset preparation, pipeline implementation, information retrieval, and dashboard development are planned next.

## Team

Developed as a university project at **An-Najah National University**.

## Acknowledgements

- [arXiv](https://arxiv.org/) for providing open access to scientific research metadata.
- [Hugging Face](https://huggingface.co/) for hosting the dataset snapshot.
