# Air Quality Anomaly Detection

A simple project that uses sensor data to monitor air quality and find unusual readings.

We use Python to create simulated sensor data. Kafka moves the data between parts of the project. Spark processes the data. PostgreSQL will store the results.

## Team

- **Kamal:** Python Sensor Simulator, Kafka, and data engineering.
- **Rida:** Machine learning and application development.
- **Both:** Testing, connecting the parts, and documentation.

## Project Structure

```text
Real-Time-Anomaly-Detection-Platform/
├── LICENSE
├── README.md
├── .gitignore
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
2. The Kafka Producer sends the readings to Kafka.
3. Kafka has three topics:
   - `raw_data`: original sensor readings.
   - `processed_data`: clean readings and results.
   - `anomalies`: unusual readings.
4. Spark reads and processes the readings.
5. PostgreSQL will store the processed data.

## Run Kafka

Open a terminal in `phase1_starter` and run:

```bash
docker compose -f docker-compose.kafka.yml up -d
```

Create the topics:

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

We use Jira to create tasks, assign work, and track progress.

- [Jira Project](https://kamalelbalaidi.atlassian.net/)
- [Data Engineering – KAN-15](https://kamalelbalaidi.atlassian.net/browse/KAN-15)
- [AI & Application – KAN-16](https://kamalelbalaidi.atlassian.net/browse/KAN-16)

## Project Phases

- **Phase 1:** Python data, Kafka, Spark, and PostgreSQL.
- **Phase 2:** Airflow pipelines.
- **Phase 3:** Machine learning, MLflow, and FastAPI.
- **Phase 4:** Data catalog and dashboard.

## Current Progress

### Phase 1 – In Progress

- **Task 1 – Python Sensor Simulator: Done.** The simulator creates data for three sensors.
- **Task 2 – Kafka: Done.** We created the three topics and tested the Producer and Consumer. Six test messages were sent and received successfully.
- **Task 3 – Spark Processing: In progress.** The Spark consumer file is in the project. It still needs to be tested and completed.
- **Task 4 – PostgreSQL Storage: Not started.** We still need to store the data in PostgreSQL.

**Where we are now:** We have finished Task 1 and Task 2. We are now at Task 3: Spark Data Processing. Phase 1 is not complete until Task 3 and Task 4 are finished and tested.
