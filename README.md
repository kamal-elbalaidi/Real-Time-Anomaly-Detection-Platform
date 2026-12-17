# Real-Time Air Quality Anomaly Detection Platform

A DataOps/MLOps project that simulates air-quality sensor readings, processes them as a real-time stream, detects unusual measurements, and stores the results for further analysis.

## Project Overview

The platform currently uses simulated IoT sensor data. Three sensors generate measurements such as PM2.5, PM10, NO2, O3, temperature, and humidity.

### Data Pipeline

`Python Simulator → Kafka → Spark Structured Streaming → PostgreSQL`

1. **Python** generates readings for three simulated sensors.
2. **Kafka** receives and distributes the raw readings through the `raw_data` topic.
3. **Spark Structured Streaming** parses, validates, and cleans the readings, removes duplicates, detects anomalies using business rules, and calculates time-window metrics.
4. **PostgreSQL** stores cleaned measurements, detected anomalies, and aggregated metrics.
5. **Daily Batch** calculates daily metrics from the stored measurements and saves them in PostgreSQL.

## Technologies

- Python
- Apache Kafka
- Apache Spark Structured Streaming
- PostgreSQL
- Docker and Docker Compose
- Apache Airflow (Phase 2 — planned)
- MLflow, Scikit-learn/XGBoost, and FastAPI (Phase 3 — planned)
- Data Catalog and Dashboard (Phase 4 — planned)

## Repository Structure

```text
Real-Time-Anomaly-Detection-Platform/
├── .gitignore
├── LICENSE
├── README.md
└── phase1_starter/
    ├── data/
    │   ├── .gitkeep
    │   └── simulated_readings.jsonl
    ├── docker-compose.kafka.yml
    ├── docker-compose.postgres.yml
    ├── docker-compose.spark.yml
    ├── postgres/
    │   └── init.sql
    ├── requirements.txt
    ├── run_daily_batch.ps1
    └── src/
        ├── batch/
        │   └── daily_batch.py
        ├── data_generator/
        │   └── sensor_simulator.py
        └── streaming/
            ├── kafka_producer.py
            └── spark_consumer.py
```

## Phase 1 — Ingestion and Streaming ETL

**Status: Completed according to the team's integration tests.**

| Task | Description | Status |
|---|---|---|
| Task 1 | Python sensor simulator | Completed |
| Task 2 | Kafka setup and topics | Completed |
| Task 3 | Spark streaming, data validation, deduplication, anomaly detection, and window aggregation | Completed |
| Task 4 | PostgreSQL storage and daily batch processing | Completed |

### Kafka Topics

The local Kafka setup uses three topics:

- `raw_data`: incoming sensor readings.
- `processed_data`: reserved for processed readings.
- `anomalies`: reserved for anomaly events.

The current Spark consumer reads from `raw_data` and writes the processed measurements, anomalies, and aggregations directly to PostgreSQL.

### PostgreSQL Tables

The database initialization script creates four tables:

| Table | Purpose |
|---|---|
| `sensor_measurements` | Cleaned sensor readings and anomaly detection results |
| `anomalies` | Readings classified as anomalous |
| `aggregated_metrics` | Time-window metrics per sensor |
| `daily_metrics` | Daily metrics per sensor |

### Run the Phase 1 Services

Run commands from inside the `phase1_starter` directory. Keep each service in its own Compose file so it can be started and stopped independently.

Create a local `.env` file in `phase1_starter` with a database password (do not commit this file):

```env
POSTGRES_PASSWORD=replace_with_a_local_password
```

Start Kafka first. It creates the shared Docker network used by PostgreSQL and Spark:

```bash
docker compose -f docker-compose.kafka.yml up -d
```

Create the topics:

```bash
docker exec air-quality-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic raw_data --partitions 3 --replication-factor 1

docker exec air-quality-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic processed_data --partitions 3 --replication-factor 1

docker exec air-quality-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic anomalies --partitions 3 --replication-factor 1
```

Start PostgreSQL separately:

```bash
docker compose -f docker-compose.postgres.yml up -d
```

Start the Spark streaming consumer separately:

```bash
docker compose -f docker-compose.spark.yml up -d
```

The Spark consumer is configured to start reading new Kafka messages from the latest offset. Start Spark before running the Kafka producer when performing a fresh streaming test.

### Daily Batch

The daily batch job reads measurements from PostgreSQL, calculates daily metrics, and writes them to `daily_metrics`.

On Windows PowerShell, with the Spark container running, execute:

```powershell
.\run_daily_batch.ps1
```

The script processes the previous UTC day by default. The `BATCH_DATE` environment variable can be used by the batch program to select a specific date.

> PostgreSQL initialization scripts run automatically only when the database volume is initialized for the first time. If the volume already exists, check the tables before considering any database reset. Do not remove the PostgreSQL volume unless its data can be safely discarded.

## Phase 2 — Orchestration with Apache Airflow

**Status: Next phase — not implemented yet.**

The goal is to orchestrate the existing Phase 1 pipeline using Airflow and Docker.

Planned tasks:

1. Create a daily DAG to coordinate the daily data pipeline.
2. Add Airflow Sensors to check for new data and wait for the streaming processing completion signal.
3. Create a backfill DAG to reprocess historical dates.
4. Configure email or Slack alerts when tasks fail.

The Airflow DAGs and Airflow Docker Compose configuration will be added in this phase.

## Phase 3 — Machine Learning Lifecycle

**Status: Planned.**

- Experiment with classification and prediction models using Scikit-learn or XGBoost.
- Track parameters, metrics, and artifacts with MLflow Tracking.
- Manage model versions and stages with MLflow Model Registry.
- Integrate MLflow workflows with Airflow.
- Build a FastAPI prediction service using the production model.

## Phase 4 — Data Catalog and Visualization

**Status: Planned.**

- Build a data catalog using Amundsen or a simpler alternative.
- Capture source metadata, data lineage, and data-quality metrics.
- Create dashboards for air quality, model performance, and DataOps pipeline metrics.

## Team

- **Kamal El Balaidi:** Data Engineering.
- **Rida Aouini:** Machine Learning and Application.
- **Both:** Integration, testing, and documentation.

## Project Management

We use Jira to organize and track project tasks:

- [Jira Project](https://kamalelbalaidi.atlassian.net/)
- [Data Engineering — KAN-15](https://kamalelbalaidi.atlassian.net/browse/KAN-15)
- [AI & Application — KAN-16](https://kamalelbalaidi.atlassian.net/browse/KAN-16)
