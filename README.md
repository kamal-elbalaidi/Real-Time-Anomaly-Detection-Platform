# Air Quality Anomaly Detection

A simple project to monitor air quality and find unusual sensor readings.

We use Python to create fake sensor data. Kafka sends the data. Spark processes it. PostgreSQL will store the results.

## Team

- **Kamal:** Data Engineering (Python, Kafka, Spark, and PostgreSQL).
- **Rida:** Machine Learning and Application.
- **Both:** Testing and project documentation.

## Project Structure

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
    ├── requirements.txt
    └── src/
        ├── data_generator/
        │   └── sensor_simulator.py
        └── streaming/
            ├── kafka_producer.py
            └── spark_consumer.py
```

## How It Works

1. Python creates readings for three sensors.
2. The Kafka Producer sends readings to `raw_data`.
3. Spark reads and cleans the data.
4. Spark checks for unusual readings and calculates simple metrics.
5. The results will be stored in PostgreSQL.

Kafka has three topics:

- `raw_data`: original sensor readings.
- `processed_data`: processed readings.
- `anomalies`: unusual readings.

## Current Progress

**Phase 1 – In Progress**

- **Task 1 – Python Sensor Simulator: Done.** It creates data for three sensors.
- **Task 2 – Kafka: Done.** The three topics were created. We tested the Producer and Consumer, and six messages were received.
- **Task 3 – Spark: In Progress.** The Spark code is in the project. It reads data, checks it, detects anomalies, and calculates metrics. It still needs a full test and setup.
- **Task 4 – PostgreSQL: In Progress.** PostgreSQL writing code is in the Spark file, but the database service and tables still need to be set up and tested.

**Where we are now:** We are working on Task 3 (Spark Data Processing). Phase 1 is not complete yet.

## Run Kafka

Open a terminal inside `phase1_starter`:

```bash
docker compose -f docker-compose.kafka.yml up -d
```

Create the three topics:

```bash
docker exec air-quality-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic raw_data --partitions 3 --replication-factor 1

docker exec air-quality-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic processed_data --partitions 3 --replication-factor 1

docker exec air-quality-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic anomalies --partitions 3 --replication-factor 1
```

Check the topics:

```bash
docker exec air-quality-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
```

## Jira

We use Jira to create tasks, assign work, and follow project progress.

- [Jira Project](https://kamalelbalaidi.atlassian.net/)
- [Data Engineering – KAN-15](https://kamalelbalaidi.atlassian.net/browse/KAN-15)
- [AI & Application – KAN-16](https://kamalelbalaidi.atlassian.net/browse/KAN-16)

## Project Phases

- **Phase 1:** Python, Kafka, Spark, and PostgreSQL.
- **Phase 2:** Airflow.
- **Phase 3:** Machine Learning, MLflow, and FastAPI.
- **Phase 4:** Data Catalog and Dashboard.
