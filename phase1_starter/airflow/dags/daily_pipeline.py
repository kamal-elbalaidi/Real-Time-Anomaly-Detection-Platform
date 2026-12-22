from datetime import date, timedelta
import subprocess

import pendulum

from airflow.sdk import dag, task, get_current_context


@dag(
    dag_id="air_quality_daily_pipeline",
    description="Daily air quality data processing pipeline",

    schedule="0 1 * * *",

    start_date=pendulum.datetime(
        2026, 12, 22, tz="UTC"
    ),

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

    @task(
        task_id="run_daily_batch",
        execution_timeout=timedelta(hours=1),
    )
    def run_daily_batch():

        # Get the current Airflow execution context
        context = get_current_context()

        # Allow a specific date when manually triggering the DAG
        dag_run = context["dag_run"]
        run_conf = dag_run.conf or {}

        requested_date = run_conf.get("batch_date")

        if requested_date:
            try:
                batch_date = date.fromisoformat(
                    requested_date
                ).isoformat()
            except (ValueError, TypeError):
                raise ValueError(
                    "batch_date must use YYYY-MM-DD format"
                )
        else:
            # Scheduled run: process the previous UTC day
            batch_date = (
                context["logical_date"]
                - timedelta(days=1)
            ).date().isoformat()

        print(f"Starting Daily Batch for: {batch_date}")

        # Run the existing Spark batch job inside its container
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
                f"Daily Batch failed with exit code "
                f"{result.returncode}"
            )

        print(
            f"Daily Batch completed successfully for "
            f"{batch_date}"
        )

        return batch_date

    run_daily_batch()


air_quality_daily_pipeline()
