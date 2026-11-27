# Real Time Payments Risk Lakehouse

This is a local, production style real time data engineering project that I built to improve my data engineering and streaming skills. 

The project simulates card payment transactions, streams them through Apache Kafka, applies real time fraud and risk rules, stores the raw events in Delta Lake, and presents operational analytics through a Streamlit dashboard. It also includes dbt models for warehouse analytics and unit tests for the core risk logic.

All feedback is welcome. If you find an issue, error, or something that could be improved, please let me know. When reporting a problem, please include your Python version, operating system, and the relevant error message or terminal output.

## What this project does

The application follows a simple event driven flow:

1. A Python producer generates simulated payment transactions.
2. The transactions are published to a Kafka topic.
3. A Python consumer reads the events and applies sliding window risk rules.
4. Valid transactions are written to a Delta Lake bronze table.
5. Risk alerts are published to a separate Kafka topic.
6. Data quality failures are sent to a dead letter style Kafka topic.
7. DuckDB is used for local warehouse analytics.
8. dbt builds analytical models on top of the stored data.
9. Streamlit displays live transaction and risk metrics.

## Technology stack

Python 3.10  
Apache Kafka  
Confluent Kafka Python client  
Pydantic  
Delta Lake  
DuckDB  
dbt Core  
Streamlit  
Plotly  
Docker  
pytest  

The project is designed to be run locally on a Windows machine, although the core Python and Kafka components should also work on Linux and macOS with minor setup changes.

## Project structure

```text
realtime_payments_risk_lakehouse
├── src
│   ├── producers
│   ├── streaming
│   ├── models
│   ├── storage
│   ├── analytics
│   └── dashboard
├── dbt
├── tests
├── data
├── docker-compose.yml
├── requirements.txt
└── README.md
```

The main source code is organised into producers, streaming logic, data models, storage, analytics and dashboard components. The `dbt` folder contains the analytics models, while `tests` contains unit tests for the risk engine.

## How to run the project

### 1. Install Python

Install Python 3.10 or a compatible version. This project was developed and tested with Python 3.11.9 on Windows 10.

### 2. Open the project

Open the project folder in Visual Studio Code.

```powershell
cd realtime_payments_risk_lakehouse
code .
```

### 3. Create and activate a virtual environment

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
```

Make sure your terminal prompt shows `(.venv)` before running any Python command.

### 4. Install dependencies

```powershell
pip install -r requirements.txt
```

### 5. Start Kafka with Docker

Make sure Docker Desktop is running, then start Kafka:

```powershell
docker compose up -d
```

### 6. Create the Kafka topics

Run these commands one at a time:

```powershell
docker exec realtime-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic transactions.raw --partitions 1 --replication-factor 1
```

```powershell
docker exec realtime-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic risk.alerts --partitions 1 --replication-factor 1
```

```powershell
docker exec realtime-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic data_quality.failures --partitions 1 --replication-factor 1
```

You can confirm the topics were created with:

```powershell
docker exec realtime-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
```

### 7. Start the consumer

Open a terminal, activate the virtual environment, and run:

```powershell
.\.venv\Scripts\Activate.ps1
python -m src.streaming.consumer
```

You should see a message confirming that the real time risk engine has started.

### 8. Start the producer

Open a second terminal, activate the virtual environment, and run:

```powershell
cd realtime_payments_risk_lakehouse
.\.venv\Scripts\Activate.ps1
python -m src.producers.transaction_producer
```

The producer will begin generating simulated transactions and publishing them to Kafka.

### 9. Start the dashboard

Open a third terminal, activate the virtual environment, and run:

```powershell
cd realtime_payments_risk_lakehouse
.\.venv\Scripts\Activate.ps1
streamlit run src/dashboard/app.py
```

Then open:

```text
http://localhost:8501
```

The dashboard should show live transaction activity, risk alerts, top accounts and a preview of the stored Delta Lake data.

## Run dbt models

After the producer and consumer have been running for a few minutes, run:

```powershell
cd dbt
dbt build --profiles-dir .
cd ..
```

This builds the dbt models and creates the analytical tables used by the dashboard and DuckDB queries.

## Run the tests

From the project root, run:

```powershell
python -m pytest -v
```

The tests cover the main risk rules, including high velocity spending, impossible travel, device velocity, sliding window expiry and alert cooldown behaviour.

## Stop the services

Press `Ctrl+C` in the producer, consumer and dashboard terminals, then run:

```powershell
docker compose down
```

This stops the Kafka container while preserving your code, virtual environment and Docker images.

## Risk rules implemented

The real time risk engine applies several rules within a sliding time window:

High velocity spending, which detects unusually high transaction value within a short period.

Impossible travel, which detects transactions from multiple countries within the same time window.

Device velocity, which detects an unusually high number of distinct devices used by the same account.

Alert cooldown, which prevents the same account and rule from generating repeated alerts within a short cooldown period.

## What I learned

This project helped me practise several important data engineering concepts, including event driven architecture, Kafka producers and consumers, real time risk detection, Delta Lake storage, DuckDB analytics, dbt modelling, Streamlit dashboards and unit testing.

It also gave me practical experience with debugging streaming systems, managing Kafka topics, handling time zones, and designing alert logic that avoids excessive noise.

## Disclaimer, Feedback and contributions

This is a learning project. I used AI assistance while learning and building it, and I am sharing it as a learning project. I would genuinely appreciate any feedback, suggestions, or improvements. If you notice a bug, an error, or a better way to structure part of the project, please feel free to open an issue or reach out.

When reporting an issue, please include:

Python version  
Operating system  
Docker version, if relevant  
The exact error message or terminal output  
The step where the issue occurred  

Thank you for taking the time to look at this project.