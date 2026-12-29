"""Create a separate reproducible training fixture without a running database."""

from __future__ import annotations

import json
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path

from ..data_generator.sensor_simulator import SENSORS, generate_reading
from .dataset import write_dataset


def simulated_rows(batches=1000):
    rng = random.Random(42)
    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    for index in range(batches):
        for sensor in SENSORS:
            row = generate_reading(rng, sensor, anomaly_rate=0.05)
            values = row["measurements"]
            # Mirror spark_consumer.py, including the exclusion of humidity spikes.
            detected = (values["pm2_5"] > 100 or values["pm10"] > 150
                        or values["no2"] > 100 or values["o3"] > 120)
            yield {
                **values,
                "sensor_id": row["sensor_id"],
                "latitude": row["location"]["lat"],
                "longitude": row["location"]["lon"],
                "timestamp": start + timedelta(minutes=15 * index),
                "detected_anomaly": int(detected),
            }


def build_demo(directory: Path):
    metadata = write_dataset(simulated_rows(), directory)
    metadata["source"] = "simulator_with_spark_rules"
    (directory / "metadata.json").write_text(
        json.dumps(metadata, indent=2) + "\n", encoding="utf-8"
    )


if __name__ == "__main__":
    build_demo(Path("artifacts/demo/dataset"))
