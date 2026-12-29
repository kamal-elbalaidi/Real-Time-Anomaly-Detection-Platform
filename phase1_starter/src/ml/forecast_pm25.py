"""Forecast the next PM2.5 reading with a chronological ridge model.

The implementation uses only the Python standard library so the optional
forecasting task can run independently of the classifier dependencies.  Each
example uses the current reading and the previous two readings from the same
sensor to predict the next reading.
"""

from __future__ import annotations

import argparse
import csv
import json
import math
from collections import defaultdict
from datetime import datetime
from pathlib import Path


FORECAST_FEATURES = [
    "pm2_5_current",
    "pm2_5_lag_1",
    "pm2_5_lag_2",
    "pm2_5_rolling_mean_3",
    "pm10",
    "no2",
    "o3",
    "temperature",
    "humidity",
    "hour",
    "day_of_week",
]


def _timestamp(value: str) -> datetime:
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise ValueError("timestamps must include a timezone")
    return parsed


def build_forecast_rows(rows: list[dict]) -> list[dict]:
    """Create one-step-ahead examples without mixing sensors or future data."""
    by_sensor: dict[str, list[dict]] = defaultdict(list)
    for row in rows:
        row = dict(row)
        row["_timestamp"] = _timestamp(row["timestamp"])
        by_sensor[row["sensor_id"]].append(row)

    examples = []
    for sensor_rows in by_sensor.values():
        sensor_rows.sort(key=lambda row: row["_timestamp"])
        for index in range(2, len(sensor_rows) - 1):
            current = sensor_rows[index]
            previous_1 = sensor_rows[index - 1]
            previous_2 = sensor_rows[index - 2]
            examples.append(
                {
                    "sensor_id": current["sensor_id"],
                    "timestamp": current["timestamp"],
                    "features": [
                        float(current["pm2_5"]),
                        float(previous_1["pm2_5"]),
                        float(previous_2["pm2_5"]),
                        (
                            float(current["pm2_5"])
                            + float(previous_1["pm2_5"])
                            + float(previous_2["pm2_5"])
                        )
                        / 3,
                        float(current["pm10"]),
                        float(current["no2"]),
                        float(current["o3"]),
                        float(current["temperature"]),
                        float(current["humidity"]),
                        current["_timestamp"].hour,
                        current["_timestamp"].weekday(),
                    ],
                    "target": float(sensor_rows[index + 1]["pm2_5"]),
                }
            )
    return sorted(examples, key=lambda example: _timestamp(example["timestamp"]))


def _solve(matrix: list[list[float]], vector: list[float]) -> list[float]:
    """Solve a positive-definite linear system using Gaussian elimination."""
    size = len(vector)
    augmented = [row[:] + [vector[index]] for index, row in enumerate(matrix)]
    for column in range(size):
        pivot = max(range(column, size), key=lambda row: abs(augmented[row][column]))
        if abs(augmented[pivot][column]) < 1e-12:
            raise ValueError("cannot fit forecast model: singular feature matrix")
        augmented[column], augmented[pivot] = augmented[pivot], augmented[column]
        divisor = augmented[column][column]
        augmented[column] = [value / divisor for value in augmented[column]]
        for row in range(size):
            if row == column:
                continue
            multiplier = augmented[row][column]
            augmented[row] = [
                value - multiplier * pivot_value
                for value, pivot_value in zip(augmented[row], augmented[column])
            ]
    return [augmented[index][-1] for index in range(size)]


def fit(examples: list[dict], ridge: float = 1e-6) -> list[float]:
    """Fit an intercept plus ridge-regularized linear model."""
    if not examples:
        raise ValueError("no forecast examples available")
    width = len(FORECAST_FEATURES) + 1
    normal = [[0.0] * width for _ in range(width)]
    target = [0.0] * width
    for example in examples:
        values = [1.0, *example["features"]]
        for row in range(width):
            target[row] += values[row] * example["target"]
            for column in range(width):
                normal[row][column] += values[row] * values[column]
    for index in range(1, width):
        normal[index][index] += ridge
    return _solve(normal, target)


def predict(coefficients: list[float], examples: list[dict]) -> list[float]:
    return [
        coefficients[0]
        + sum(coefficient * value for coefficient, value in zip(coefficients[1:], example["features"]))
        for example in examples
    ]


def evaluate(predictions: list[float], examples: list[dict]) -> dict:
    errors = [prediction - example["target"] for prediction, example in zip(predictions, examples)]
    return {
        "count": len(errors),
        "mae": sum(abs(error) for error in errors) / len(errors),
        "rmse": math.sqrt(sum(error * error for error in errors) / len(errors)),
    }


def _read_split(path: Path) -> list[dict]:
    with path.open(encoding="utf-8", newline="") as stream:
        return list(csv.DictReader(stream))


def train(dataset_dir: Path, output_dir: Path, ridge: float = 1e-6) -> dict:
    splits = {
        name: build_forecast_rows(_read_split(dataset_dir / f"{name}.csv"))
        for name in ("train", "validation", "test")
    }
    if any(not examples for examples in splits.values()):
        raise ValueError("each dataset split needs at least four readings per sensor")

    coefficients = fit(splits["train"], ridge)
    validation_model = evaluate(predict(coefficients, splits["validation"]), splits["validation"])
    validation_baseline = evaluate(
        [example["features"][0] for example in splits["validation"]], splits["validation"]
    )
    test_model = evaluate(predict(coefficients, splits["test"]), splits["test"])
    test_baseline = evaluate(
        [example["features"][0] for example in splits["test"]], splits["test"]
    )
    report = {
        "task": "KAN-45",
        "target": "next_pm2_5",
        "horizon": "one reading ahead",
        "model": "ridge_linear_regression",
        "features": FORECAST_FEATURES,
        "ridge": ridge,
        "split_strategy": "KAN-43 chronological splits",
        "rows": {name: len(examples) for name, examples in splits.items()},
        "validation": {"model": validation_model, "persistence_baseline": validation_baseline},
        "test": {"model": test_model, "persistence_baseline": test_baseline},
    }
    output_dir.mkdir(exist_ok=True, parents=True)
    (output_dir / "model.json").write_text(
        json.dumps({"features": FORECAST_FEATURES, "coefficients": coefficients}, indent=2) + "\n",
        encoding="utf-8",
    )
    (output_dir / "metrics.json").write_text(
        json.dumps(report, indent=2) + "\n", encoding="utf-8"
    )
    return report


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset-dir", type=Path, default=Path("data/ml_dataset"))
    parser.add_argument("--output-dir", type=Path, default=Path("artifacts/pm25_forecast"))
    args = parser.parse_args()
    try:
        print(json.dumps(train(args.dataset_dir, args.output_dir), indent=2))
    except (OSError, ValueError, KeyError) as error:
        parser.error(str(error))


if __name__ == "__main__":
    main()
