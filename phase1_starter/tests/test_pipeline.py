import os
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "airflow/dags"))
import air_quality_alerts as alerts
from air_quality_batch import batch_dates, submit_batch


class PipelineTests(unittest.TestCase):
    def test_inclusive_dates(self):
        days = batch_dates(dict(start_date="2024-02-28", end_date="2024-03-01"))
        self.assertEqual(days, ["2024-02-28", "2024-02-29", "2024-03-01"])
        self.assertEqual(batch_dates(dict(start_date=days[0], end_date=days[0])), days[:1])

    def test_invalid_ranges(self):
        for start in [None, "2023-02-29", "2025-01-02", "2020-01-01", "20250101"]:
            with self.subTest(start=start), self.assertRaises(ValueError):
                batch_dates(dict(start_date=start, end_date="2025-01-01"))

    @patch("air_quality_batch.subprocess.run")
    def test_submit(self, run):
        run.return_value = SimpleNamespace(stdout="", stderr="", returncode=0)
        self.assertEqual(submit_batch("2026-12-22"), "2026-12-22")
        self.assertIn("BATCH_DATE=2026-12-22", run.call_args.args[0])
        run.return_value.returncode = 1
        with self.assertRaises(RuntimeError):
            submit_batch("2026-12-22")

    @patch.dict(os.environ, {"SLACK_WEBHOOK_URL": "https://hooks.slack.com/services/test",
                             "ALERT_TO": "test@example.org", "ALERT_SMTP_HOST": "smtp.example.org",
                             "ALERT_SMTP_USER": "sender@example.org", "ALERT_SMTP_PASSWORD": "test"})
    @patch("air_quality_alerts.smtplib.SMTP")
    @patch("air_quality_alerts.urlopen", side_effect=OSError("secret"))
    def test_delivery_isolation(self, post, smtp):
        ti = SimpleNamespace(dag_id="daily", task_id="batch", run_id="run123",
                             map_index=-1, try_number=3)
        with self.assertLogs(alerts.log, "ERROR") as logs:
            alerts.notify_failure({"ti": ti})
        self.assertNotIn("secret", str(logs.output))
        self.assertIn(b"run123", post.call_args.args[0].data)
        client = smtp.return_value.__enter__.return_value
        client.starttls.assert_called_once()
        client.send_message.assert_called_once()
