# Real-Time Air Quality Anomaly Detection Platform

Three simulated sensors publish air quality readings every second by default. Spark checks each reading for anomalies using rules and stores the results in PostgreSQL. Airflow runs a daily Spark job to summarize readings by sensor and can recompute historical dates.

## Project progress

| Phase | Status | Scope |
| --- | --- | --- |
| 1 · Streaming | Complete | Sensor simulation, Kafka ingestion, Spark processing and PostgreSQL storage |
| 2 · Orchestration | Complete | Daily scheduling, data readiness checks, historical backfills and failure alerts |
| 3 · Machine learning | Complete | Dataset preparation, anomaly model training, MLflow and FastAPI |
| 4 · Visualization | Complete | Dashboard and French data catalog |

**Dashboard** — [Run AirScope locally](#kan-51--airscope-dashboard).

## How readings become daily metrics

Each reading includes PM2.5, PM10, NO₂, O₃, temperature and humidity. Spark validates and deduplicates incoming readings before applying anomaly rules.

```mermaid
flowchart LR
    S[Python simulator] --> P[Kafka producer] --> K[Kafka raw_data]
    K --> E[Spark Structured Streaming]
    E --> D[(PostgreSQL)]
    D -->|Sensor readings| B[Spark daily batch]
    A[Airflow] -->|Daily run or backfill| B
    B -->|daily_metrics| D
```

## Running the Data Services

Install Docker with Docker Compose and Python 3. From the repository root, run the following in a Python virtual environment.

```bash
cd phase1_starter
python -m pip install -r requirements.txt
```

Keep this working directory for the commands below. Kafka creates the shared Docker network, so start it first.

Create a local `.env` file in `phase1_starter` with a database password. Do not commit this file:

```env
POSTGRES_PASSWORD=replace_with_a_local_password
```

Start Kafka first:

```bash
docker compose -f docker-compose.kafka.yml up -d
```

Create the topics:

```bash
docker exec air-quality-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic raw_data --partitions 3 --replication-factor 1

docker exec air-quality-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic processed_data --partitions 3 --replication-factor 1

docker exec air-quality-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic anomalies --partitions 3 --replication-factor 1
```

Start PostgreSQL and Spark separately:

```bash
docker compose -f docker-compose.postgres.yml up -d
docker compose -f docker-compose.spark.yml up -d
```

The Spark consumer is configured to read new Kafka messages from the latest offset. Start Spark before running the Kafka producer when performing a fresh streaming test.

### Send a sample and check the results

Once the Spark streaming query is running, publish three batches of simulated data.

```bash
python src/streaming/kafka_producer.py --max-batches 3 --seed 42
```

Allow Spark to finish processing, then inspect the latest readings.

```bash
docker exec air-quality-postgres psql -U admin -d air_quality -c "SELECT sensor_id, timestamp, pm2_5, detected_anomaly FROM sensor_measurements ORDER BY timestamp DESC LIMIT 9;"
```

Look for recent timestamps from all three sensors. If the table is empty, check `docker logs air-quality-spark` and send another sample once the consumer is ready. Omit `--max-batches 3` to stream continuously until you press Ctrl+C.

### Run Daily Batch Manually

The daily batch job can also be launched independently of Airflow.

On Windows PowerShell, with the Spark container running:

```powershell
.\run_daily_batch.ps1
```

The script processes the previous UTC day by default. The batch program also supports the `BATCH_DATE` environment variable to select a specific date.

> PostgreSQL initialization scripts run automatically only when the database volume is initialized for the first time. If the volume already exists, check the tables before considering any database reset. Do not remove the PostgreSQL volume unless its data can be safely discarded.

### Start Airflow

Start Airflow after the data services. Use a UTC date with source readings when triggering the DAG.

Build and start the Airflow service independently:

```bash
docker compose -f docker-compose.airflow.yml up -d --build
```

Open the Airflow UI at:

```text
http://localhost:8080
```

List the available DAGs:

```bash
docker exec air-quality-airflow airflow dags list
```

Trigger the daily DAG for a specific date:

```bash
docker exec air-quality-airflow airflow dags trigger air_quality_daily_pipeline --conf '{"batch_date":"YYYY-MM-DD"}'
```

The Airflow service uses the Docker socket to invoke the Spark batch job in the existing Spark container. This setup is intended for the local development environment; access to the Docker socket grants significant control over the Docker host.

## Phase 1 — Ingestion and Streaming ETL

**Status: Completed.**

| Jira task | Work | Status |
|---|---|---|
| [KAN-30](https://kamalelbalaidi.atlassian.net/browse/KAN-30) | Python sensor simulator | Done |
| [KAN-31](https://kamalelbalaidi.atlassian.net/browse/KAN-31) | Kafka topics and streaming setup | Done |
| [KAN-33](https://kamalelbalaidi.atlassian.net/browse/KAN-33) | Spark streaming and data processing | Done |
| [KAN-34](https://kamalelbalaidi.atlassian.net/browse/KAN-34) | PostgreSQL storage | Done |
 
The Phase 1 integration path was tested: generated readings were delivered to Kafka, processed by Spark, and stored in PostgreSQL.

### Kafka Topics

The local Kafka setup uses three topics:

- `raw_data`: incoming sensor readings consumed by Spark.
- `processed_data`: topic created for processed readings.
- `anomalies`: topic created for anomaly events.

The current Spark consumer reads from `raw_data` and writes processed measurements, detected anomalies, and aggregations directly to PostgreSQL.

### PostgreSQL Tables

The database initialization script creates four tables:

| Table | Purpose |
|---|---|
| `sensor_measurements` | Cleaned sensor readings and anomaly detection results |
| `anomalies` | Readings classified as anomalous |
| `aggregated_metrics` | Time-window metrics per sensor |
| `daily_metrics` | Daily metrics per sensor |

## Phase 2 — Orchestration with Apache Airflow

**Status: Completed.**

The daily orchestration DAG and its data-readiness sensors have been implemented and validated. The [integration run](https://github.com/kamal-elbalaidi/Real-Time-Anomaly-Detection-Platform/actions/runs/52192007117) verified both sensors, the daily batch and a two-day backfill against PostgreSQL. It also verified that replay updates existing metrics. External email and Slack delivery require local configuration.

| Jira task | Work | Status |
|---|---|---|
| [KAN-41](https://kamalelbalaidi.atlassian.net/browse/KAN-41) | Daily DAG | Done |
| [KAN-39](https://kamalelbalaidi.atlassian.net/browse/KAN-39) | Airflow Sensors | Done |
| [KAN-40](https://kamalelbalaidi.atlassian.net/browse/KAN-40) | Backfill DAG | Done |
| [KAN-38](https://kamalelbalaidi.atlassian.net/browse/KAN-38) | Failure alerts (email/Slack) | Done |

### Daily DAG

The DAG is defined in `airflow/dags/daily_pipeline.py`:

- DAG ID: `air_quality_daily_pipeline`
- Schedule: daily at 01:00 UTC (`0 1 * * *`)
- Runs the existing `daily_batch.py` Spark job inside the Spark container.
- Supports a manually supplied `batch_date` in DAG run configuration.
- Configures task retries and a maximum of one active DAG run.

**Verification:** On 22 December 2026, both a manual run and a scheduled run completed successfully. The manual test processed nine source readings for that date and produced three per-sensor rows in `daily_metrics`.

### Airflow Sensors

Two sensors are implemented in `airflow/dags/daily_pipeline.py` and run before the daily batch:

1. `wait_for_new_data` checks PostgreSQL for newly processed sensor readings. It uses `reschedule` mode while waiting.
2. `wait_for_streaming_completion` waits until the processed-reading count remains unchanged for a 30-second quiet period. It uses `poke` mode so its quiet-period state persists between checks.

The task dependency is:

`wait_for_new_data → wait_for_streaming_completion → run_daily_batch`

**Verification:** The scheduled DAG run `scheduled__2026-12-23T01:00:00+00:00` completed with all three tasks in `success`. The batch processed `2026-12-22`; PostgreSQL contains three rows in `daily_metrics` (one per sensor: `CAP_001`, `CAP_002`, and `CAP_003`), each with 3 readings and 0 anomalies (9 readings total).

### Historical backfill and failure notifications

From `phase1_starter`, start the existing PostgreSQL and Spark services and ensure the source measurements are loaded. Configure either or both channels in the ignored local `.env` file before recreating Airflow.

- Slack uses `SLACK_WEBHOOK_URL` from a Slack incoming webhook.
- Email uses `ALERT_TO`, `ALERT_SMTP_HOST`, `ALERT_SMTP_USER`, `ALERT_SMTP_PASSWORD` and optionally `ALERT_FROM` (defaults to the username). SMTP uses STARTTLS on port 587.

```powershell
docker compose -f docker-compose.airflow.yml up -d --force-recreate
docker exec air-quality-airflow airflow dags list-import-errors
```

In Airflow, enable and trigger `air_quality_backfill` manually with this JSON configuration.

```json
{"start_date": "2026-12-22", "end_date": "2026-12-23"}
```

Both UTC dates are included. Split longer periods into runs of at most 366 days. Each mapped task runs the existing Spark batch for one date, one task at a time, with two retries. Days without readings produce no new rows. Repeat the run and check that the following query returns no duplicates.

```sql
SELECT sensor_id, batch_date, COUNT(*) FROM daily_metrics
GROUP BY sensor_id, batch_date HAVING COUNT(*) > 1;
```

Both DAGs log final task failures and notify configured channels after retries are exhausted. Without channel settings only logs are available. To test delivery in a development environment, trigger a reversed date range. Validation should fail before Spark starts. Check the configured inbox or Slack channel for the run ID.

Run local unit tests with `python -m unittest discover -s tests` from `phase1_starter`.

## Phase 3 — Machine Learning Lifecycle

**Status: Completed.**

### KAN-43 — Prepare the ML dataset

The first Phase 3 task now provides a reproducible dataset builder in
`phase1_starter/src/ml`. It reads the cleaned `sensor_measurements` table and:

- validates timestamps, numeric values and binary anomaly labels;
- derives `hour` and `day_of_week` features;
- keeps `detected_anomaly` only as the `anomaly` target, avoiding label leakage;
- sorts records by time and creates chronological `train`, `validation` and
  `test` CSV files (70%/15%/15%);
- writes `metadata.json` with feature names, row counts, excluded rows and
  anomaly counts.

Install the requirements and run it from `phase1_starter` after PostgreSQL has
been populated:

```bash
export POSTGRES_PASSWORD=replace_with_a_local_password
python -m src.ml.prepare_ml_dataset --output-dir data/ml_dataset
```

The generated dataset is intentionally ignored by Git because it is derived
from the database. The metadata and split files are ready to be consumed by
the model-training task (KAN-44).

### KAN-44 — Train the anomaly classifier

See the [training guide](phase1_starter/src/ml/README.md) for the scikit-learn
pipeline, saved model contract and offline simulation. The [integration run](https://github.com/kamal-elbalaidi/Real-Time-Anomaly-Detection-Platform/actions/runs/52419582230)
processed 3,000 simulated readings through PostgreSQL 16 and the KAN-43
extractor. Both classifiers achieved 1.0 validation F1. Logistic regression
won the tie and detected 17 of 18 rule-labelled anomalies in 450 held-out
readings, with no false alarms (F1 0.9714). Reloading the Joblib pipeline
reproduced the same metrics. This evaluates agreement with Spark rules on
synthetic data. Field performance remains unknown.

### KAN-45 — PM2.5 forecasting (optional)

The optional forecasting task is implemented in
`phase1_starter/src/ml/forecast_pm25.py`. It builds one-step-ahead examples
per sensor from the chronological KAN-43 splits, using the current PM2.5
reading, two lagged readings, a three-reading rolling mean and the current
weather measurements. A ridge linear regression is evaluated against a
persistence baseline using validation and held-out test MAE/RMSE.

Run it after preparing the dataset:

```bash
python -m src.ml.forecast_pm25 \
  --dataset-dir data/ml_dataset \
  --output-dir artifacts/pm25_forecast
```

The command writes `model.json` and `metrics.json`. Forecast artifacts are
ignored because they are generated from the database. This task forecasts the
next available sensor reading; it does not claim an hourly forecast when the
sensor sampling interval changes.

### KAN-46 — MLflow tracking and model registry

From `phase1_starter`, install the optional dependencies and try a local run
with simulated readings. Use a clean shell without remote MLflow URI overrides.

```bash
python -m pip install -r requirements-tracking.txt
python -m src.ml.demo_dataset
python -m src.ml.train_anomaly --dataset-dir artifacts/demo/dataset --output-dir artifacts/demo/run --mlflow
mlflow ui --backend-store-uri sqlite:///mlflow.db --host 127.0.0.1 --port 5000
```

Open [MLflow](http://127.0.0.1:5000) and select **air-quality-anomaly**.
Each run records the seed, split sizes, estimator parameters, validation
metrics for both candidates, test metrics for the winner and a JSON report.
The registry stores a new version of the winning classifier with a tensor
signature and feature order. Demo and real runs share this registry by default.
Use the exact URI in the output report to reload a specific version.

```python
import json
from pathlib import Path
import mlflow.sklearn

report = json.loads(Path("artifacts/demo/run/metrics.json").read_text())
model = mlflow.sklearn.load_model(report["mlflow"]["model_uri"])
```

For the prepared PostgreSQL dataset, run `python -m src.ml.train_anomaly --mlflow`.
Keep the local SQLite database and artifact directory together. Set
`MLFLOW_TRACKING_URI` before training to use a shared server. Omit
`--mlflow` for the original local-only workflow. Run
`python -m unittest discover -s ml_tests` with tracking dependencies installed
to verify versioning and prediction parity in an isolated temporary registry.

### KAN-47 — MLflow–Airflow integration

Airflow now provides the `air_quality_mlflow_training` DAG and a custom
`MLflowTrainingOperator`. The operator prepares the PostgreSQL dataset, trains
the selected classifier with `--mlflow`, and pushes the run ID and registered
model URI to XCom. The Airflow image installs the tracking dependencies,
mounts the project source, and persists the SQLite MLflow registry and model
artifacts under `phase1_starter/ml_runs/`.

Rebuild Airflow and trigger the DAG manually:

```bash
docker compose -f docker-compose.airflow.yml up -d --build
docker exec air-quality-airflow airflow dags trigger air_quality_mlflow_training
```

The task requires PostgreSQL to be running and populated. Inspect the run in
the Airflow UI at `http://localhost:8080`; the persisted MLflow database and
artifacts remain local and ignored by Git.

### KAN-48 — FastAPI anomaly predictions

Run from `phase1_starter` with Python 3.12. For a local demo, use a clean
shell with no MLflow URI overrides. Train on simulated data and select the
exact version returned by that run.

```bash
python -m pip install -r requirements-api.txt
python -m src.ml.demo_dataset
python -m src.ml.train_anomaly --dataset-dir artifacts/demo/dataset --output-dir artifacts/demo/run --mlflow
export MODEL_URI=$(python -c 'import json; print(json.load(open("artifacts/demo/run/metrics.json"))["mlflow"]["model_uri"])')
python -m uvicorn src.api:app --host 127.0.0.1 --port 8000
```

Open [Swagger UI](http://127.0.0.1:8000/docs) or use another terminal.

```bash
curl http://127.0.0.1:8000/health
curl -X POST http://127.0.0.1:8000/predict -H 'Content-Type: application/json' \
  -d '{"sensor_id":"CAP_001","timestamp":"2026-01-09T20:30:00Z","latitude":33.8938,"longitude":-5.5473,"pm2_5":23.73,"pm10":53.26,"no2":46.66,"o3":88.19,"temperature":17.64,"humidity":44}'
```

The response includes the sensor ID, `detected_anomaly` (0 normal, 1 anomalous),
the classifier's positive-class probability and the model URI. Send only the
fields shown. The service derives hour and weekday in the supplied time zone
as in training. Invalid readings return HTTP 422.

For an existing registry, skip demo training. Set `MLFLOW_TRACKING_URI` and
`MODEL_URI` (for example `models:/air-quality-anomaly/2`) before startup.
For the Airflow DAG, use the version from XCom and ensure the API can access
the same database and artifacts at their container paths. The default host
demo registry is separate. Restart to change versions. Startup fails if the
model is missing or incompatible. Keep this unauthenticated service local.

Run `python -m unittest discover -s ml_tests -v` to check predictions against
the trained classifier, input validation and registry loading.

Phase 3 tasks

| Jira task | Work | Status |
|---|---|---|
| [KAN-43](https://kamalelbalaidi.atlassian.net/browse/KAN-43) | Prepare the ML dataset | Done |
| [KAN-44](https://kamalelbalaidi.atlassian.net/browse/KAN-44) | Train an anomaly detection model | Done |
| [KAN-45](https://kamalelbalaidi.atlassian.net/browse/KAN-45) | PM2.5 forecasting (optional) | Done |
| [KAN-46](https://kamalelbalaidi.atlassian.net/browse/KAN-46) | MLflow Tracking and Model Registry | Done |
| [KAN-47](https://kamalelbalaidi.atlassian.net/browse/KAN-47) | MLflow–Airflow integration | Done |
| [KAN-48](https://kamalelbalaidi.atlassian.net/browse/KAN-48) | FastAPI prediction service | Done |

## Phase 4 — Data Catalog and Visualization

**Status: Completed.**

- [KAN-50](https://kamalelbalaidi.atlassian.net/browse/KAN-50) — [Data Catalog](phase1_starter/src/dashboard/web/catalogue.html) (implemented).
- [KAN-51](https://kamalelbalaidi.atlassian.net/browse/KAN-51) — Dashboard (implemented).

### KAN-50 — Data catalog

Open **Catalogue** from AirScope or visit [Catalogue de données](http://127.0.0.1:3000/catalogue.html).
The searchable French reference covers the four PostgreSQL tables, units,
primary keys, data flow and Spark validation rules. It works without a database.
From `phase1_starter`, update the descriptions in `src/dashboard/catalogue.py`
when changing the schema, then run `python src/dashboard/catalogue.py` and
`python -m unittest discover -s dashboard_tests`. Commit the refreshed HTML.

### KAN-51 — AirScope dashboard

From `phase1_starter`, run the following with Python 3.12 in Bash.

```bash
python -m pip install -r requirements-dashboard.txt
DASHBOARD_DEMO=1 python -m uvicorn src.dashboard:app --port 3000
```

Open [AirScope](http://127.0.0.1:3000). Demo mode generates illustrative
readings for three stations. To show stored readings instead, stop the demo,
set `DATABASE_URL` to your PostgreSQL 16 connection string in the shell and
run `python -m uvicorn src.dashboard:app --port 3000` without the demo flag.
Use a read-only account with access to `sensor_measurements`. Keep credentials
out of Git. Database failures are displayed explicitly.

Select a station or UTC date, compare averages and export the latest readings
as CSV. The coordinate plot shows relative positions. Orange markers flag
intervals with any rule-based anomaly across the selection, regardless of
which pollutant is displayed. The last 1, 6 or 24 hours refresh every 30 seconds.

Start the optional KAN-48 server on localhost port 8000 to use **Predict**
on a station's latest reading. The dashboard works independently without it.
Run `python -m unittest discover -s dashboard_tests` to test the dashboard.
The intended outcome is a catalog or metadata layer for data sources, lineage, and data-quality metrics, together with dashboards for air quality, model performance, and DataOps pipeline metrics.

## Team

- Kamal El Balaidi
- Rida Aouini

Both contributors participate in implementation, integration, testing, and documentation.

## Project Management

Project progress is tracked in Jira using the phase epics:

- [Phase 1 — Ingestion and ETL Streaming (KAN-29)](https://kamalelbalaidi.atlassian.net/browse/KAN-29)
- [Phase 2 — Airflow Orchestration (KAN-32)](https://kamalelbalaidi.atlassian.net/browse/KAN-32)
- [Phase 3 — ML Lifecycle (KAN-42)](https://kamalelbalaidi.atlassian.net/browse/KAN-42)
- [Phase 4 — Data Catalog and Visualization (KAN-49)](https://kamalelbalaidi.atlassian.net/browse/KAN-49)

*Jira.csv preserves the original export. Phase 2 above reflects implementation progress since that export.*
