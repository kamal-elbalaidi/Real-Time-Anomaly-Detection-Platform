from __future__ import annotations

import argparse
import json
import logging
import random
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, TextIO


SENSORS: tuple[dict[str, Any], ...] = (
    {"sensor_id": "CAP_001", "location": {"lat": 33.8938, "lon": -5.5473}},
    {"sensor_id": "CAP_002", "location": {"lat": 33.9000, "lon": -5.5300}},
    {"sensor_id": "CAP_003", "location": {"lat": 33.8800, "lon": -5.5600}},
)

ANOMALY_TYPES = ("pm2_5_spike", "pm10_spike", "no2_spike", "o3_spike", "humidity_outlier")


def make_measurements(rng: random.Random) -> dict[str, float | int]:
    """Create one normal synthetic measurement set."""
    return {
        "pm2_5": round(rng.uniform(5.0, 35.0), 2),
        "pm10": round(rng.uniform(10.0, 70.0), 2),
        "no2": round(rng.uniform(5.0, 50.0), 2),
        "o3": round(rng.uniform(10.0, 90.0), 2),
        "temperature": round(rng.uniform(14.0, 32.0), 2),
        "humidity": rng.randint(25, 85),
    }


def inject_anomaly(
    measurements: dict[str, float | int], rng: random.Random
) -> str:
    """Modify one measurement and return the synthetic anomaly label."""
    anomaly_type = rng.choice(ANOMALY_TYPES)

    if anomaly_type == "pm2_5_spike":
        measurements["pm2_5"] = round(rng.uniform(180.0, 350.0), 2)
    elif anomaly_type == "pm10_spike":
        measurements["pm10"] = round(rng.uniform(160.0, 300.0), 2)
    elif anomaly_type == "no2_spike":
        measurements["no2"] = round(rng.uniform(180.0, 350.0), 2)
    elif anomaly_type == "o3_spike":
        measurements["o3"] = round(rng.uniform(180.0, 300.0), 2)
    else:  # humidity_outlier; kept in the numeric 0–100 range
        measurements["humidity"] = rng.choice((2, 4, 6, 8, 96, 98, 99))

    return anomaly_type


def generate_reading(rng: random.Random, sensor: dict[str, Any], anomaly_rate: float) -> dict[str, Any]:
    """Build one reading using the professor's JSON structure plus ML labels."""
    measurements = make_measurements(rng)
    is_anomaly = rng.random() < anomaly_rate
    anomaly_type: str | None = None

    if is_anomaly:
        anomaly_type = inject_anomaly(measurements, rng)

    reading: dict[str, Any] = {
        "sensor_id": sensor["sensor_id"],
        "timestamp": datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z"),
        "location": sensor["location"],
        "measurements": measurements,
        "status": "active",
        # Extra simulation ground-truth fields for later supervised ML training.
        "is_anomaly": int(is_anomaly),
        "anomaly_type": anomaly_type,
    }
    return reading


def write_json_line(record: dict[str, Any], stdout: TextIO, output_file: TextIO | None) -> None:
    line = json.dumps(record, ensure_ascii=False, separators=(",", ":"))
    print(line, file=stdout, flush=True)
    if output_file is not None:
        output_file.write(line + "\n")
        output_file.flush()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Generate simulated air-quality readings in JSON Lines format."
    )
    parser.add_argument(
        "--interval",
        type=float,
        default=1.0,
        help="Seconds between batches of readings (one reading per sensor). Default: 1.0.",
    )
    parser.add_argument(
        "--max-batches",
        type=int,
        default=0,
        help="Number of batches to generate; 0 means run until Ctrl+C. Default: 0.",
    )
    parser.add_argument(
        "--anomaly-rate",
        type=float,
        default=0.05,
        help="Probability that each reading contains a synthetic anomaly (0 to 1). Default: 0.05.",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=None,
        help="Optional JSONL file path. The same records are also printed to stdout.",
    )
    parser.add_argument("--seed", type=int, default=None, help="Optional random seed for repeatable tests.")
    args = parser.parse_args()

    if args.interval < 0:
        parser.error("--interval must be greater than or equal to 0")
    if args.max_batches < 0:
        parser.error("--max-batches must be greater than or equal to 0")
    if not 0.0 <= args.anomaly_rate <= 1.0:
        parser.error("--anomaly-rate must be between 0 and 1")

    return args


def main() -> int:
    args = parse_args()
    rng = random.Random(args.seed)
    output_file: TextIO | None = None

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", stream=sys.stderr)

    try:
        if args.output is not None:
            args.output.parent.mkdir(parents=True, exist_ok=True)
            output_file = args.output.open("a", encoding="utf-8")

        logging.info(
            "Starting simulator: sensors=%d interval=%ss anomaly_rate=%.2f%%",
            len(SENSORS),
            args.interval,
            args.anomaly_rate * 100,
        )
        batch_number = 0

        while args.max_batches == 0 or batch_number < args.max_batches:
            for sensor in SENSORS:
                record = generate_reading(rng, sensor, args.anomaly_rate)
                write_json_line(record, sys.stdout, output_file)

            batch_number += 1
            if args.max_batches == 0 or batch_number < args.max_batches:
                time.sleep(args.interval)

        logging.info("Finished after %d batch(es).", batch_number)
        return 0

    except KeyboardInterrupt:
        logging.info("Simulator stopped by user.")
        return 0
    except OSError as exc:
        logging.error("File operation failed: %s", exc)
        return 1
    finally:
        if output_file is not None:
            output_file.close()


if __name__ == "__main__":
    raise SystemExit(main())
