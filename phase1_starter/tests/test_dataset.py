import json
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

from src.ml.dataset import prepare_rows, write_dataset


def reading(second: int, anomaly: int = 0) -> dict:
    return {
        "sensor_id": "CAP_001",
        "timestamp": (
            datetime(2026, 1, 1, tzinfo=timezone.utc) + timedelta(seconds=second)
        ).isoformat(),
        "latitude": 48.8,
        "longitude": 2.3,
        "pm2_5": 12.5,
        "pm10": 25.3,
        "no2": 40.2,
        "o3": 80.1,
        "temperature": 22.5,
        "humidity": 65,
        "detected_anomaly": anomaly,
    }


class DatasetPreparationTests(unittest.TestCase):
    def test_invalid_rows_are_excluded_and_features_are_derived(self):
        rows, excluded = prepare_rows([reading(1, 1), {**reading(2), "humidity": None}])

        self.assertEqual(excluded, 1)
        self.assertEqual(rows[0]["anomaly"], 1)
        self.assertEqual(rows[0]["hour"], 0)
        self.assertEqual(rows[0]["day_of_week"], 3)

    def test_dataset_is_split_in_timestamp_order_and_has_metadata(self):
        source = [reading(second, second % 2) for second in range(10)]
        with tempfile.TemporaryDirectory() as directory:
            metadata = write_dataset(source, directory)
            destination = Path(directory)
            self.assertEqual(metadata["row_counts"], {"train": 7, "validation": 1, "test": 2})
            self.assertTrue((destination / "metadata.json").exists())
            self.assertEqual(
                json.loads((destination / "metadata.json").read_text())["target"],
                "anomaly",
            )
            test_lines = (destination / "test.csv").read_text().splitlines()
            self.assertIn("2026-01-01T00:00:08+00:00", test_lines[1])


if __name__ == "__main__":
    unittest.main()
