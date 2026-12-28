from datetime import date, timedelta
import subprocess


def submit_batch(batch_date):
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



def batch_dates(conf):
    """Return a bounded list for Airflow dynamic task mapping."""
    try:
        start, end = (date.fromisoformat(conf[key]) for key in ("start_date", "end_date"))
        if start.isoformat() != conf["start_date"] or end.isoformat() != conf["end_date"]:
            raise ValueError
    except (KeyError, TypeError, ValueError):
        raise ValueError("Provide start_date and end_date in YYYY-MM-DD format") from None

    days = (end - start).days + 1
    if not 1 <= days <= 366:
        raise ValueError("Select 1 to 366 days in chronological order")
    return [(start + timedelta(days=i)).isoformat() for i in range(days)]
