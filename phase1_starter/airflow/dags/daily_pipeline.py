from datetime import date, datetime, timedelta, timezone
import subprocess

import pendulum

from airflow.sdk import dag, task, get_current_context
from airflow.providers.standard.sensors.python import PythonSensor


# Sensor configuration
SENSOR_POKE_INTERVAL = 10
SENSOR_TIMEOUT = 6 * 60 * 60
STREAM_QUIET_SECONDS = 30


def get_batch_date(context):
    """
    Resolve the date consistently for both sensors and the batch task.

    Manual run:
        dag_run.conf = {"batch_date": "YYYY-MM-DD"}

    Scheduled run:
        process the UTC date before the DAG logical date.
    """
    dag_run = context["dag_run"]
    run_conf = dag_run.conf or {}
    requested_date = run_conf.get("batch_date")

    if requested_date:
        try:
            return date.fromisoformat(requested_date).isoformat()
        except (ValueError, TypeError):
            raise ValueError("batch_date must use YYYY-MM-DD format")

    logical_date = context.get("logical_date")
    if logical_date is None:
        raise ValueError(
            "Cannot determine batch_date: provide it in DAG run configuration."
        )

    return (logical_date - timedelta(days=1)).date().isoformat()


def get_processed_readings_count(batch_date):
    """
    Count processed readings for one UTC date in PostgreSQL.

    The date is validated by get_batch_date() before it is interpolated
    into this SQL statement.
    """
    query = (
        "SELECT COUNT(*) "
        "FROM sensor_measurements "
        f"WHERE (timestamp AT TIME ZONE 'UTC')::date = DATE '{batch_date}';"
    )

    command = [
        "docker",
        "exec",
        "air-quality-postgres",
        "psql",
        "-X",
        "-q",
        "-t",
        "-A",
        "-v",
        "ON_ERROR_STOP=1",
        "-U",
        "admin",
        "-d",
        "air_quality",
        "-c",
        query,
    ]

    result = subprocess.run(
        command,
        capture_output=True,
        text=True,
        timeout=30,
        check=True,
    )

    output = result.stdout.strip()
    if not output:
        raise RuntimeError("PostgreSQL returned an empty reading count.")

    return int(output)


def wait_for_new_data(**context):
    """
    Sensor 1: wait until PostgreSQL contains processed readings
    for the batch date.
    """
    batch_date = get_batch_date(context)
    count = get_processed_readings_count(batch_date)

    print(f"Checking processed data for UTC date: {batch_date}")
    print(f"Processed readings found: {count}")

    return count > 0


def wait_for_streaming_completion(**context):
    """
    Sensor 2: consider the streaming output stable when the processed
    reading count does not change for STREAM_QUIET_SECONDS.

    This is a quiet-period check against PostgreSQL, not a direct
    Kafka consumer-lag measurement.
    """
    batch_date = get_batch_date(context)
    count = get_processed_readings_count(batch_date)

    task_instance = context["ti"]
    task_id = task_instance.task_id

    previous_count = task_instance.xcom_pull(
        task_ids=task_id,
        key="last_count",
    )
    stable_since = task_instance.xcom_pull(
        task_ids=task_id,
        key="stable_since",
    )

    now = datetime.now(timezone.utc)

    if count == 0:
        print("No processed readings are available yet.")
        return False

    if previous_count != count or stable_since is None:
        task_instance.xcom_push(
            key="last_count",
            value=count,
        )
        task_instance.xcom_push(
            key="stable_since",
            value=now.isoformat(),
        )

        print(f"Processed reading count is now {count}.")
        print("Starting a new streaming quiet-period measurement.")
        return False

    previous_time = datetime.fromisoformat(stable_since)
    elapsed_seconds = (now - previous_time).total_seconds()

    print(f"Processed reading count: {count}")
    print(f"Count has been stable for {elapsed_seconds:.1f} seconds.")
    print(f"Required quiet period: {STREAM_QUIET_SECONDS} seconds.")

    return elapsed_seconds >= STREAM_QUIET_SECONDS


@dag(
    dag_id="air_quality_daily_pipeline",
    description=(
        "Daily air quality pipeline: wait for processed data, "
        "wait for streaming output to stabilize, then run the daily batch."
    ),
    schedule="0 1 * * *",
    start_date=pendulum.datetime(2026, 12, 22, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "kamal",
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
    },
    tags=["air-quality", "phase-2", "daily"],
)
def air_quality_daily_pipeline():

    # Sensor 1: wait for at least one processed reading in PostgreSQL.
    new_data_sensor = PythonSensor(
        task_id="wait_for_new_data",
        python_callable=wait_for_new_data,
        poke_interval=SENSOR_POKE_INTERVAL,
        timeout=SENSOR_TIMEOUT,
        mode="reschedule",
    )

    # Sensor 2: wait until the processed reading count stays unchanged.
    streaming_sensor = PythonSensor(
        task_id="wait_for_streaming_completion",
        python_callable=wait_for_streaming_completion,
        poke_interval=SENSOR_POKE_INTERVAL,
        timeout=SENSOR_TIMEOUT,
        mode="reschedule",
    )

    @task(
        task_id="run_daily_batch",
        execution_timeout=timedelta(hours=1),
    )
    def run_daily_batch():
        context = get_current_context()
        batch_date = get_batch_date(context)

        print(f"Starting Daily Batch for: {batch_date}")

        command = [
            "docker",
            "exec",
            "-e",
            f"BATCH_DATE={batch_date}",
            "air-quality-spark",
            "/opt/spark/bin/spark-submit",
            "--master",
            "local[2]",
            "--conf",
            "spark.jars.ivy=/tmp/.ivy2",
            "--packages",
            "org.postgresql:postgresql:42.7.5",
            "/app/src/batch/daily_batch.py",
        ]

        result = subprocess.run(
            command,
            capture_output=True,
            text=True,
            timeout=3600,
            check=False,
        )

        if result.stdout:
            print(result.stdout)

        if result.stderr:
            print(result.stderr)

        if result.returncode != 0:
            raise RuntimeError(
                f"Daily Batch failed with exit code {result.returncode}"
            )

        print(f"Daily Batch completed successfully for {batch_date}")
        return batch_date

    batch_task = run_daily_batch()

    # Enforce the required execution order.
    new_data_sensor >> streaming_sensor >> batch_task


air_quality_daily_pipeline()
