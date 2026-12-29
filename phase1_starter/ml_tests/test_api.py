from importlib.util import find_spec
import csv
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import joblib

from src.ml.demo_dataset import build_demo
from src.ml.train_anomaly import load_splits, train


@unittest.skipUnless(all(find_spec(m) for m in ("fastapi", "httpx", "mlflow")), "Install requirements-api.txt")
class ApiTests(unittest.TestCase):
    def test_registered_classifier(self):
        import mlflow
        from fastapi.testclient import TestClient
        from src.api import app

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            uri = f"sqlite:///{root.as_posix()}/test.db"
            with patch.dict(os.environ, MLFLOW_TRACKING_URI=uri, MLFLOW_REGISTRY_URI=uri):
                mlflow.MlflowClient().create_experiment("air-quality-anomaly", (root / "store").as_uri())
                build_demo(root)
                report = train(root, root, tracking=True)
                os.environ["MODEL_URI"] = report["mlflow"]["model_uri"]
                model = joblib.load(root / "model.joblib")
                x, labels = load_splits(root)[0]["test"]
                with (root / "test.csv").open() as stream:
                    rows = list(csv.DictReader(stream))
                with TestClient(app) as client:
                    self.assertEqual(client.get("/health").json()["model_uri"], os.environ["MODEL_URI"])
                    for label in (0, 1):
                        i = list(labels).index(label)
                        row = {k: v if k in ("sensor_id", "timestamp") else float(v)
                               for k, v in rows[i].items() if k not in ("hour", "day_of_week", "anomaly")}
                        response = client.post("/predict", json=row)
                        self.assertEqual(response.status_code, 200, response.text)
                        result = response.json()
                        self.assertEqual(result["detected_anomaly"], model.predict(x[[i]])[0])
                        self.assertAlmostEqual(result["anomaly_probability"], model.predict_proba(x[[i]])[0, 1])
                    for bad in ({"humidity": 110}, {"pm10": -1}, {"timestamp": "2026-01-01T12:00:00"},
                                {"model_uri": "other"}, {"temperature": True}):
                        self.assertEqual(client.post("/predict", json=row | bad).status_code, 422)

    def test_no_implicit_model(self):
        from fastapi.testclient import TestClient
        from src.api import app

        with patch.dict(os.environ, MODEL_URI=""), self.assertRaisesRegex(RuntimeError, "MODEL_URI"):
            with TestClient(app):
                pass
