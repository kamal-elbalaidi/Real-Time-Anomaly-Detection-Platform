import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

from src.ml.forecast_pm25 import (
    build_forecast_rows,
    evaluate,
    fit,
    predict,
)


def rows(count=10):
    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    return [
        {
            "sensor_id": "CAP_001",
            "timestamp": (start + timedelta(minutes=index)).isoformat(),
            "pm2_5": str(10 + index),
            "pm10": "20",
            "no2": "30",
            "o3": "40",
            "temperature": "22",
            "humidity": "60",
        }
        for index in range(count)
    ]


class PM25ForecastTests(unittest.TestCase):
    def test_features_use_only_history_and_next_reading_is_target(self):
        examples = build_forecast_rows(rows(6))

        self.assertEqual(len(examples), 3)
        self.assertEqual(examples[0]["features"][0], 12)
        self.assertEqual(examples[0]["features"][1], 11)
        self.assertEqual(examples[0]["target"], 13)

    def test_ridge_model_can_forecast_linear_series(self):
        examples = build_forecast_rows(rows(12))
        coefficients = fit(examples[:6])
        report = evaluate(predict(coefficients, examples[6:]), examples[6:])

        self.assertLess(report["mae"], 0.01)


if __name__ == "__main__":
    unittest.main()
