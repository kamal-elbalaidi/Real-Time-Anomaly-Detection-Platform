"""Build a reproducible, leakage-free dataset from sensor measurements.

The anomaly label is produced by the Phase 1 rule-based detector.  It is kept
as the target, but detector columns are deliberately not used as features so
that a future model is not trained on its own label.
"""

from __future__ import annotations

import csv
import json
from datetime import datetime
from pathlib import Path
from typing import Iterable, Mapping


FEATURE_COLUMNS = [
    "latitude",
    "longitude",
    "pm2_5",
    "pm10",
    "no2",
    "o3",
    "temperature",
    "humidity",
    "hour",
    "day_of_week",
]
TARGET_COLUMN = "anomaly"
OUTPUT_COLUMNS = ["sensor_id", "timestamp", *FEATURE_COLUMNS, TARGET_COLUMN]
MEASUREMENT_COLUMNS = [
    "latitude",
    "longitude",
    "pm2_5",
    "pm10",
    "no2",
    "o3",
    "temperature",
    "humidity",
]


def _number(value: object) -> float:
    """Convert a database/CSV value to a finite float."""
    number = float(value)
    if number != number or number in (float("inf"), float("-inf")):
        raise ValueError("non-finite number")
    return number


def _timestamp(value: object) -> datetime:
    text = str(value).replace("Z", "+00:00")
    parsed = datetime.fromisoformat(text)
    if parsed.tzinfo is None:
        raise ValueError("timestamp must include a timezone")
    return parsed


def prepare_rows(rows: Iterable[Mapping[str, object]]) -> tuple[list[dict], int]:
    """Validate and enrich database rows.

    Invalid or incomplete records are excluded and returned in the second
    value, making data-quality decisions visible in metadata.
    """
    prepared: list[dict] = []
    excluded = 0
    for row in rows:
        try:
            timestamp = _timestamp(row["timestamp"])
            values = {column: _number(row[column]) for column in MEASUREMENT_COLUMNS}
            label = int(row.get("detected_anomaly", 0) or 0)
            if label not in (0, 1):
                raise ValueError("label must be 0 or 1")
            prepared.append(
                {
                    "sensor_id": str(row["sensor_id"]),
                    "timestamp": timestamp.isoformat(),
                    **values,
                    "hour": timestamp.hour,
                    "day_of_week": timestamp.weekday(),
                    TARGET_COLUMN: label,
                    "_sort_timestamp": timestamp,
                }
            )
        except (KeyError, TypeError, ValueError):
            excluded += 1

    prepared.sort(key=lambda row: row["_sort_timestamp"])
    for row in prepared:
        del row["_sort_timestamp"]
    return prepared, excluded


def split_chronologically(
    rows: list[dict], train_ratio: float = 0.7, validation_ratio: float = 0.15
) -> dict[str, list[dict]]:
    """Split in time order to prevent future readings leaking into training."""
    if not rows:
        return {"train": [], "validation": [], "test": []}
    if not 0 < train_ratio < 1 or not 0 <= validation_ratio < 1:
        raise ValueError("split ratios must be between 0 and 1")
    if train_ratio + validation_ratio >= 1:
        raise ValueError("train and validation ratios must leave test data")

    train_end = max(1, int(len(rows) * train_ratio))
    validation_end = max(train_end, int(len(rows) * (train_ratio + validation_ratio)))
    validation_end = min(len(rows) - 1, validation_end) if len(rows) > 1 else len(rows)
    return {
        "train": rows[:train_end],
        "validation": rows[train_end:validation_end],
        "test": rows[validation_end:],
    }


def _write_csv(path: Path, rows: list[dict]) -> None:
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=OUTPUT_COLUMNS)
        writer.writeheader()
        writer.writerows({column: row[column] for column in OUTPUT_COLUMNS} for row in rows)


def write_dataset(
    rows: Iterable[Mapping[str, object]], output_dir: str | Path
) -> dict:
    """Prepare rows and write train/validation/test CSVs plus metadata."""
    prepared, excluded = prepare_rows(rows)
    splits = split_chronologically(prepared)
    destination = Path(output_dir)
    destination.mkdir(parents=True, exist_ok=True)
    for name, split_rows in splits.items():
        _write_csv(destination / f"{name}.csv", split_rows)

    metadata = {
        "source": "sensor_measurements",
        "target": TARGET_COLUMN,
        "features": FEATURE_COLUMNS,
        "split_strategy": "chronological",
        "split_ratios": {"train": 0.7, "validation": 0.15, "test": 0.15},
        "row_counts": {name: len(split_rows) for name, split_rows in splits.items()},
        "rows_loaded": len(prepared) + excluded,
        "rows_excluded": excluded,
        "anomaly_counts": {
            name: sum(row[TARGET_COLUMN] for row in split_rows)
            for name, split_rows in splits.items()
        },
    }
    (destination / "metadata.json").write_text(
        json.dumps(metadata, indent=2) + "\n", encoding="utf-8"
    )
    return metadata
