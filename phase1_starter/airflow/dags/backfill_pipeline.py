from datetime import timedelta

import pendulum
from airflow.sdk import dag, get_current_context, task

from air_quality_alerts import notify_failure
from air_quality_batch import batch_dates, submit_batch


@dag(
    dag_id="air_quality_backfill",
    schedule=None,
    start_date=pendulum.datetime(2026, 12, 22, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    default_args={"on_failure_callback": notify_failure},
    tags=["air-quality", "phase-2", "backfill"],
)
def air_quality_backfill():
    @task
    def validate_range():
        return batch_dates(get_current_context()["dag_run"].conf or {})

    @task(retries=2, retry_delay=timedelta(minutes=5),
          execution_timeout=timedelta(hours=1))
    def reprocess_day(batch_date):
        return submit_batch(batch_date)

    reprocess_day.expand(batch_date=validate_range())


air_quality_backfill()
