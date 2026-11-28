# ArXivPulse

Big Data Engineering course project (Fall 2026): arXiv paper search and intelligence platform.
Kafka -> Spark (batch + Structured Streaming) -> Elasticsearch -> Streamlit. MinHash/LSH + HyperLogLog.

## Layout
docker/ producer/ batch/ streaming/ search/ similarity/ app/ (Streamlit, pages in app/pages) docs/ data/

## Setup (Windows)
1. Docker Desktop (WSL2 backend) + WSL2 Ubuntu.
2. Python 3.11 venv inside WSL2: `python3.11 -m venv .venv && source .venv/bin/activate && pip install -r requirements.txt`
3. Java 17 in WSL2 (needed by PySpark): `sudo apt install openjdk-17-jre-headless`
4. `docker compose -f docker/docker-compose.yml up -d`
5. Streamlit: `streamlit run app/Home.py`
