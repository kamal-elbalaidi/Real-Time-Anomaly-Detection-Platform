import os
import tempfile
import unittest
from importlib.util import find_spec
from pathlib import Path
from unittest.mock import patch

import joblib
import numpy as np

from src.ml.demo_dataset import build_demo
from src.ml.train_anomaly import load_splits, train


@unittest.skipUnless(find_spec("mlflow"), "Install requirements-tracking.txt")
class TrackingTest(unittest.TestCase):
    def test_registered_versions_reproduce_predictions(self):
        import mlflow
        import mlflow.sklearn

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data = root / "dataset"
            build_demo(data)
            x = load_splits(data)[0]["test"][0]
            uri = f"sqlite:///{root.as_posix()}/test.db"
            with patch.dict(os.environ, {"MLFLOW_TRACKING_URI": uri, "MLFLOW_REGISTRY_URI": uri}):
                client = mlflow.MlflowClient()
                client.create_experiment("air-quality-anomaly", (root / "store").as_uri())
                for number in (1, 2):
                    report = train(data, root, tracking=True)
                    ref = report["mlflow"]
                    self.assertEqual(ref["model_uri"], f"models:/air-quality-anomaly/{number}")
                    run = client.get_run(ref["run_id"])
                    self.assertEqual(run.info.status, "FINISHED")
                    self.assertEqual(run.data.metrics["test_f1"], report["test"]["f1"])
                    for name, scores in report["validation"].items():
                        self.assertEqual(run.data.metrics[f"validation_{name}_f1"], scores["f1"])
                    restored = mlflow.sklearn.load_model(ref["model_uri"])
                    np.testing.assert_array_equal(restored.predict(x),
                                                  joblib.load(root / "model.joblib").predict(x))
