"""Train two binary classifiers on the chronological KAN-43 splits."""

from __future__ import annotations

import argparse
import csv
import json
from datetime import datetime
from pathlib import Path

import joblib
import numpy as np
import sklearn
from sklearn.ensemble import RandomForestClassifier
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import (
    average_precision_score, confusion_matrix, f1_score, precision_score,
    recall_score, roc_auc_score,
)
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

from .dataset import FEATURE_COLUMNS, TARGET_COLUMN


def load_splits(directory: Path):
    metadata = json.loads((directory / "metadata.json").read_text(encoding="utf-8"))
    if (metadata["features"] != FEATURE_COLUMNS or metadata["target"] != TARGET_COLUMN
            or metadata["split_strategy"] != "chronological"):
        raise ValueError("Expected KAN-43 features, target and chronological splits")

    splits = {}
    previous = None
    seen = set()
    for name in ("train", "validation", "test"):
        features, labels = [], []
        with (directory / f"{name}.csv").open(encoding="utf-8", newline="") as stream:
            for row in csv.DictReader(stream):
                timestamp = datetime.fromisoformat(row["timestamp"].replace("Z", "+00:00"))
                if timestamp.tzinfo is None or (previous and timestamp < previous):
                    raise ValueError(f"{name}: expected chronological timezone-aware timestamps")
                previous = timestamp
                key = (row["sensor_id"], timestamp)
                if key in seen:
                    raise ValueError(f"{name}: duplicate sensor reading")
                seen.add(key)
                features.append([float(row[col]) for col in FEATURE_COLUMNS])
                labels.append(int(row[TARGET_COLUMN]))

        if set(labels) != {0, 1}:
            raise ValueError(f"{name}: need both normal and anomalous readings (0 and 1)")
        if (len(labels) != metadata["row_counts"][name]
                or sum(labels) != metadata["anomaly_counts"][name]):
            raise ValueError(f"{name}: counts disagree with metadata.json")
        x = np.asarray(features)
        if not np.isfinite(x).all():
            raise ValueError(f"{name}: non-finite feature")
        splits[name] = (x, np.asarray(labels))
    return splits, metadata


def evaluate(model, x, y):
    predicted = model.predict(x)
    scores = model.predict_proba(x)[:, 1]
    return {
        "precision": float(precision_score(y, predicted, zero_division=0)),
        "recall": float(recall_score(y, predicted)),
        "f1": float(f1_score(y, predicted)),
        "average_precision": float(average_precision_score(y, scores)),
        "roc_auc": float(roc_auc_score(y, scores)),
        "confusion_matrix": confusion_matrix(y, predicted, labels=[0, 1]).tolist(),
    }


def train(dataset_dir: Path, output_dir: Path, seed: int = 42, *, tracking=False):
    splits, metadata = load_splits(dataset_dir)
    candidates = {
        "logistic_regression": make_pipeline(
            StandardScaler(),
            LogisticRegression(class_weight="balanced", max_iter=1000, random_state=seed),
        ),
        "random_forest": RandomForestClassifier(
            n_estimators=150, class_weight="balanced", random_state=seed, n_jobs=1,
        ),
    }
    validation = {}
    for name, model in candidates.items():
        model.fit(*splits["train"])
        validation[name] = evaluate(model, *splits["validation"])

    # Prefer the simpler logistic model on exact ties. Never rank using the test set.
    winner = max(validation, key=lambda name: validation[name]["f1"])
    best = candidates[winner]
    report = {
        "selected_model": winner,
        "selection_metric": "validation_f1",
        "seed": seed,
        "sklearn_version": sklearn.__version__,
        "dataset": metadata,
        "validation": validation,
        "test": evaluate(best, *splits["test"]),
    }
    output_dir.mkdir(exist_ok=True, parents=True)
    if tracking:
        from .tracking import track

        report["mlflow"] = track(best, report, splits["train"][0][:5])
    joblib.dump(best, output_dir / "model.joblib", compress=3)
    (output_dir / "metrics.json").write_text(
        json.dumps(report, indent=2, allow_nan=False) + "\n", encoding="utf-8"
    )
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset-dir", type=Path, default=Path("data/ml_dataset"))
    parser.add_argument("--output-dir", type=Path, default=Path("artifacts/anomaly"))
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--mlflow", action="store_true", help="Track and register the winner")
    args = parser.parse_args()
    try:
        report = train(args.dataset_dir, args.output_dir, args.seed, tracking=args.mlflow)
    except (OSError, ValueError, KeyError) as error:
        parser.error(str(error))
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
