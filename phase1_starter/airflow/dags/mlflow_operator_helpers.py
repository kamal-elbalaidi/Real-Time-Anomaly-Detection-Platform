"""Pure helpers shared by the MLflow Airflow operator and its tests."""

from __future__ import annotations

import sys


def build_training_commands(dataset_dir: str, output_dir: str) -> list[list[str]]:
    """Return the reproducible dataset and tracked-training commands."""
    return [
        [
            sys.executable,
            "-m",
            "src.ml.prepare_ml_dataset",
            "--output-dir",
            dataset_dir,
        ],
        [
            sys.executable,
            "-m",
            "src.ml.train_anomaly",
            "--dataset-dir",
            dataset_dir,
            "--output-dir",
            output_dir,
            "--mlflow",
        ],
    ]
