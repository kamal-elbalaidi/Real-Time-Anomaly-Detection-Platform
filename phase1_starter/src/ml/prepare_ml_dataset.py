"""Extract sensor measurements from PostgreSQL and prepare the Phase 3 dataset."""

from __future__ import annotations

import argparse
import os

from .dataset import write_dataset


QUERY = """
SELECT sensor_id, timestamp, latitude, longitude, pm2_5, pm10, no2, o3,
       temperature, humidity, detected_anomaly
FROM sensor_measurements
WHERE timestamp IS NOT NULL
ORDER BY timestamp
"""


def load_measurements() -> list[dict]:
    try:
        import psycopg2
    except ImportError as error:
        raise RuntimeError(
            "Install project requirements before loading PostgreSQL data."
        ) from error

    connection = psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=os.getenv("POSTGRES_PORT", "5432"),
        dbname=os.getenv("POSTGRES_DB", "air_quality"),
        user=os.getenv("POSTGRES_USER", "admin"),
        password=os.environ["POSTGRES_PASSWORD"],
    )
    try:
        with connection.cursor() as cursor:
            cursor.execute(QUERY)
            columns = [description[0] for description in cursor.description]
            return [dict(zip(columns, row)) for row in cursor.fetchall()]
    finally:
        connection.close()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--output-dir",
        default="data/ml_dataset",
        help="Directory for split CSV files and metadata.json",
    )
    args = parser.parse_args()
    metadata = write_dataset(load_measurements(), args.output_dir)
    print(
        f"Prepared {sum(metadata['row_counts'].values())} rows "
        f"({metadata['rows_excluded']} excluded) in {args.output_dir}"
    )


if __name__ == "__main__":
    main()
