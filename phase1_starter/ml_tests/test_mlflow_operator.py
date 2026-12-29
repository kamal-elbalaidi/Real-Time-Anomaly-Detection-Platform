import unittest
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parents[1] / "airflow" / "dags"))

from mlflow_operator_helpers import build_training_commands


class MLflowOperatorTests(unittest.TestCase):
    def test_operator_runs_dataset_preparation_then_tracked_training(self):
        commands = build_training_commands("/dataset", "/model")

        self.assertEqual(commands[0][-2:], ["--output-dir", "/dataset"])
        self.assertEqual(
            commands[1][3:],
            [
                "--dataset-dir",
                "/dataset",
                "--output-dir",
                "/model",
                "--mlflow",
            ],
        )


if __name__ == "__main__":
    unittest.main()
