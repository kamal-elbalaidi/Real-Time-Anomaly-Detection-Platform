"""Airflow DAG and custom operator for tracked anomaly-model training."""

from __future__ import annotations

import json
import os
import subprocess
from pathlib import Path

import pendulum
from airflow.sdk import BaseOperator, dag

from mlflow_operator_helpers import build_training_commands


class MLflowTrainingOperator(BaseOperator):
    """Prepare PostgreSQL data, train the winner and register it in MLflow."""

    template_fields = ("dataset_dir", "output_dir")

    def __init__(
        self,
        *,
        dataset_dir: str = "/opt/project/runs/data/ml_dataset",
        output_dir: str = "/opt/project/runs/artifacts/anomaly",
        **kwargs,
    ):
        super().__init__(**kwargs)
        self.dataset_dir = dataset_dir
        self.output_dir = output_dir

    def execute(self, context):
        environment = os.environ.copy()
        environment.setdefault(
            "MLFLOW_TRACKING_URI", "sqlite:////opt/project/runs/mlflow.db"
        )
        Path(self.output_dir).parent.mkdir(parents=True, exist_ok=True)

        for command in build_training_commands(self.dataset_dir, self.output_dir):
            result = subprocess.run(
                command,
                cwd="/opt/project",
                env=environment,
                capture_output=True,
                text=True,
                timeout=3600,
                check=False,
            )
            if result.stdout:
                self.log.info("%s", result.stdout)
            if result.stderr:
                self.log.warning("%s", result.stderr)
            if result.returncode:
                raise RuntimeError(
                    f"MLflow training command failed ({result.returncode}): "
                    f"{' '.join(command)}"
                )

        report_path = Path(self.output_dir) / "metrics.json"
        report = json.loads(report_path.read_text(encoding="utf-8"))
        if not report.get("mlflow", {}).get("run_id"):
            raise RuntimeError("Training completed without an MLflow run_id")
        self.log.info("Registered model: %s", report["mlflow"]["model_uri"])
        return report["mlflow"]


@dag(
    dag_id="air_quality_mlflow_training",
    description="Prepare readings and train/register the anomaly model in MLflow",
    schedule=None,
    start_date=pendulum.datetime(2026, 12, 30, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    tags=["air-quality", "phase-3", "mlflow"],
)
def air_quality_mlflow_training():
    MLflowTrainingOperator(task_id="prepare_train_and_register")


air_quality_mlflow_training()
