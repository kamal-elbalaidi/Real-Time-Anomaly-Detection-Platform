import json
import tempfile
import unittest
from pathlib import Path

import joblib
import numpy as np

from src.ml.dataset import FEATURE_COLUMNS, write_dataset
from src.ml.demo_dataset import build_demo, simulated_rows
from src.ml.train_anomaly import evaluate, load_splits, train


class TrainingTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.data = self.root / "dataset"
        build_demo(self.data)

    def test_validation_selection_and_saved_model(self):
        output = self.root / "run"
        report = train(self.data, output)
        self.assertEqual(json.loads((output / "metrics.json").read_text()), report)
        scores = report["validation"]
        self.assertEqual(set(scores), {"logistic_regression", "random_forest"})
        self.assertEqual(report["selected_model"], max(scores, key=lambda k: scores[k]["f1"]))
        model = joblib.load(output / "model.joblib")
        splits, _ = load_splits(self.data)
        self.assertEqual(model.n_features_in_, len(FEATURE_COLUMNS))
        self.assertEqual(evaluate(model, *splits["test"]), report["test"])
        self.assertEqual(np.sum(report["test"]["confusion_matrix"]), 450)

    def test_reject_one_class(self):
        rows = [dict(row, detected_anomaly=0) for row in simulated_rows(15)]
        write_dataset(rows, self.data)
        with self.assertRaisesRegex(ValueError, "both normal and anomalous"):
            load_splits(self.data)

    def test_reject_duplicate_readings(self):
        rows = list(simulated_rows(100))
        write_dataset([rows[0], *rows], self.data)
        with self.assertRaisesRegex(ValueError, "duplicate"):
            load_splits(self.data)

    def test_reject_nonfinite_input(self):
        path = self.data / "train.csv"
        lines = path.read_text().splitlines()
        row = lines[1].split(",")
        row[2] = "nan"
        lines[1] = ",".join(row)
        path.write_text("\n".join(lines))
        with self.assertRaisesRegex(ValueError, "non-finite"):
            load_splits(self.data)

    def test_reject_future_training_data(self):
        path = self.data / "train.csv"
        lines = path.read_text().splitlines()
        lines[1], lines[-1] = lines[-1], lines[1]
        path.write_text("\n".join(lines))
        with self.assertRaisesRegex(ValueError, "chronological"):
            load_splits(self.data)
