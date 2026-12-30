"""Local air quality dashboard, independent of the model server."""
import math
import os
import random
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Literal

import httpx
import psycopg2
from fastapi import FastAPI, HTTPException
from fastapi.staticfiles import StaticFiles
from psycopg2.extras import RealDictCursor

from ..data_generator.sensor_simulator import SENSORS

app = FastAPI(title="AirScope")
POLLUTANTS = ("pm2_5", "pm10", "no2", "o3")


def demo(start, end, step):
    rows = []
    for sensor in SENSORS:
        for i in range(96):
            t = start + i * step
            if t >= end:
                break
            rng = random.Random(sensor["sensor_id"] + str(int(t.timestamp())))
            slot = int(t.timestamp() / step.total_seconds())
            phase = slot / 7 + int(sensor["sensor_id"][-1]) * .35
            values = [round(base * (1 + .25 * math.sin(phase + k) +
                       .11 * math.cos(slot / 2.4) + rng.uniform(-.13, .13)), 2)
                      for k, base in enumerate((19, 39, 25, 45))]
            alert = rng.random() < .055
            if alert:
                values[rng.randrange(4)] = rng.randint(180, 260)
            rows.append(dict(sensor_id=sensor["sensor_id"], timestamp=t,
                             latitude=sensor["location"]["lat"], longitude=sensor["location"]["lon"],
                             temperature=round(rng.uniform(17, 28), 1), humidity=rng.randint(35, 75),
                             count=1, alerts=int(alert), **dict(zip(POLLUTANTS, values))))
    return rows, sorted(rows, key=lambda r: r["timestamp"], reverse=True)


def database(start, end, step):
    # Only aggregated buckets and the most recent reading per station leave PostgreSQL.
    conn = psycopg2.connect(os.environ["DATABASE_URL"], connect_timeout=4,
                            options="-c statement_timeout=8000 -c timezone=UTC")
    try:
        conn.set_session(readonly=True, isolation_level="REPEATABLE READ")
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("""
                SELECT sensor_id, date_bin(%s, timestamp, %s) AS timestamp,
                       count(*) AS count, count(*) FILTER (WHERE detected_anomaly=1) AS alerts,
                       avg(pm2_5) AS pm2_5, avg(pm10) AS pm10, avg(no2) AS no2, avg(o3) AS o3
                FROM sensor_measurements WHERE timestamp >= %s AND timestamp < %s
                GROUP BY 1, 2 ORDER BY 2
            """, (step, start, start, end))
            buckets = cur.fetchall()
            cur.execute("""
                SELECT DISTINCT ON (sensor_id) sensor_id, timestamp, latitude, longitude,
                       pm2_5, pm10, no2, o3, temperature, humidity, detected_anomaly AS alerts
                FROM sensor_measurements WHERE timestamp >= %s AND timestamp < %s
                ORDER BY sensor_id, timestamp DESC
            """, (start, end))
            return buckets, cur.fetchall()
    finally:
        conn.close()


@app.get("/data")
def data(hours: Literal["1", "6", "24"] = "24", day: date | None = None):
    now = datetime.now(timezone.utc)
    duration = timedelta(hours=24 if day else int(hours))
    start = datetime(day.year, day.month, day.day, tzinfo=timezone.utc) if day else now - duration
    end = min(now, start + duration)
    step = duration / 96
    simulated = os.getenv("DASHBOARD_DEMO") == "1"
    if simulated and not day:
        start = now - timedelta(seconds=now.timestamp() % step.total_seconds()) - 95 * step
    if not simulated and not os.getenv("DATABASE_URL"):
        raise HTTPException(503, "Configurez DATABASE_URL ou activez DASHBOARD_DEMO=1.")
    try:
        rows, recent = (demo if simulated else database)(start, end, step)
    except psycopg2.Error:
        raise HTTPException(503, "PostgreSQL indisponible. Vérifiez la connexion et le schéma.")
    latest = {}
    for row in recent:
        latest.setdefault(row["sensor_id"], row)
    return dict(demo=simulated, rows=rows, latest=list(latest.values()), start=start,
                step=step.total_seconds(), updated=now)


@app.post("/classify")
def classify(reading: dict):
    try:
        response = httpx.post("http://127.0.0.1:8000/predict", json=reading, timeout=5)
        if response.status_code == 422:
            raise HTTPException(422, "Mesure hors des limites acceptées par le modèle.")
        response.raise_for_status()
        return response.json()
    except (httpx.HTTPError, ValueError):
        raise HTTPException(503, "Démarrez le service de prédiction sur le port 8000.")


app.mount("/", StaticFiles(directory=Path(__file__).with_name("web"), html=True))
