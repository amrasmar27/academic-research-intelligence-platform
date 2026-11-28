# ArXivPulse

Big Data Engineering course project (Fall 2026): arXiv paper search and intelligence platform.

Kafka -> Spark (batch + Structured Streaming) -> Elasticsearch -> Streamlit, with MinHash/LSH and HyperLogLog.

## Stack

- **Processing: Scala + Apache Spark.** Cleaning, batch analytics, Structured Streaming, MinHash/LSH and HyperLogLog are all written in Scala.
- **Messaging:** Apache Kafka (single KRaft broker, Docker).
- **Search:** Elasticsearch (single node, Docker).
- **UI:** Streamlit. **Python is used only for the Streamlit UI**, never for processing.
- **Platform:** Windows, developed in IntelliJ IDEA with SBT.

## Agreed versions

| Component | Version |
| --- | --- |
| Java | 21 |
| Scala | 2.13.16 |
| Spark | 4.0.1 |
| SBT | 1.10.7 |
| Kafka | 3.8.0 |
| Elasticsearch | 8.15.1 |
| Python (UI only) | 3.12.10 |
| Streamlit | 1.39.0 |
| Plotly | 5.24.1 |

Do not upgrade any of these in the middle of the project.

## Layout

```
docker/       docker-compose.yml (Kafka + Elasticsearch)
producer/     Kafka producer
batch/        Spark batch jobs
streaming/    Spark Structured Streaming jobs
search/       Elasticsearch index and search
similarity/   MinHash + LSH, HyperLogLog
app/          Streamlit UI (pages in app/pages)
scripts/      Environment check script
docs/         Reports and notes
data/         Local data only (not tracked by Git)
```

## Setup (Windows)

1. Install Java 21, SBT, Docker Desktop, Python 3.12.10 and IntelliJ IDEA with the Scala plugin.
2. Check Java and Docker from PowerShell:

```
powershell -ExecutionPolicy Bypass -File scripts/1-setup-windows.ps1
```

## Run

### 1. Start Kafka and Elasticsearch

Open Docker Desktop and wait until the engine is running, then:

```
docker compose -f docker/docker-compose.yml up -d
```

Check: `docker ps --filter name=arxivpulse` shows `arxivpulse-kafka` and `arxivpulse-es`, and http://localhost:9200 responds.

Stop: `docker compose -f docker/docker-compose.yml down` (data stays in Docker volumes).

### 2. Run the Scala / Spark project

From IntelliJ: open the project folder, let it import the SBT build, then run the main class you need with the Run button.

From the terminal with SBT:

```
sbt compile
sbt "runMain <MainClassName>"
```

### 3. Run the Streamlit UI

```
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
streamlit run app/Home.py
```

## Data

The arXiv Parquet files are downloaded locally into `data/raw/` and are **not uploaded to GitHub** (`data/` content is in `.gitignore`). Each member downloads them on their own machine.
