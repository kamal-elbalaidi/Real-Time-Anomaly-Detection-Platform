import os
import unittest
from unittest.mock import patch

import httpx
from fastapi.testclient import TestClient

from src.dashboard import app


class DashboardTests(unittest.TestCase):
    def setUp(self):
        self.client = TestClient(app)

    @patch.dict(os.environ, {"DASHBOARD_DEMO": "1"})
    def test_demo(self):
        self.assertEqual(self.client.get("/").status_code, 200)
        response = self.client.get("/data?day=2026-01-01").json()
        self.assertTrue(response["demo"])
        self.assertEqual(len(response["rows"]), 288)
        self.assertEqual(len(response["latest"]), 3)
        self.assertEqual(self.client.get("/data?hours=3").status_code, 422)

    @patch.dict(os.environ, {"DATABASE_URL": "", "DASHBOARD_DEMO": "0"})
    def test_missing_db_never_shows_demo(self):
        self.assertEqual(self.client.get("/data").status_code, 503)

    @patch("src.dashboard.httpx.post", side_effect=httpx.ConnectError("offline"))
    def test_model_unavailable(self, post):
        self.assertEqual(self.client.post("/classify", json={}).status_code, 503)
