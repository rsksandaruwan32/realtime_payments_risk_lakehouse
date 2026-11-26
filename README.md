# Real-Time Payments Risk Lakehouse

A local, production-style real-time data-engineering project that ingests
simulated card transactions through Kafka, applies sliding-window fraud rules,
writes immutable events to Delta Lake, and publishes risk analytics with dbt.

## Stack

- Python 3.10
- Apache Kafka
- Confluent Kafka Python client
- Pydantic
- Delta Lake
- DuckDB
- dbt Core
- Streamlit
- Plotly
- Docker
- Terraform-ready architecture
- Optional Apache Airflow

## Architecture

Payment simulator -> Kafka -> Python real-time risk engine -> Delta Lake + DuckDB
                                                                  |
                                                                  +--> Kafka risk alerts
                                                                  |
                                                                  +--> Streamlit dashboard
                                                                  |
                                                                  +--> dbt analytics models

## Setup

1. Install Python 3.10.
2. Open the folder in VS Code.
3. Create a virtual environment:

```powershell
python -m venv .venv
.venv\Scripts\activate
```

4. Install dependencies:

```powershell
pip install -r requirements.txt
```

5. Start Kafka:

```powershell
docker compose up -d
```

6. Start the producer:

```powershell
python -m src.producers.transaction_producer
```

7. In a second terminal, start the real-time consumer:

```powershell
python -m src.streaming.consumer
```

8. In a third terminal, start the dashboard:

```powershell
streamlit run src/dashboard/app.py
```

9. Open:

```text
http://localhost:8501
```

## Run dbt

```powershell
cd dbt
dbt debug
dbt build
```

## Run tests

```powershell
pytest -v
```

## Stop services

```powershell
docker compose down
```

## What it demonstrates

- Event-driven architecture
- Real-time fraud detection
- Kafka partitioning and consumer groups
- Manual offset commits
- Dead-letter queue handling
- Delta Lake bronze storage
- DuckDB warehouse analytics
- dbt transformations
- Streamlit operational dashboard
- Unit-tested streaming business logic