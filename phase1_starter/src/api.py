"""Serve one pinned version of the KAN-46 anomaly classifier."""

import os
import re
from contextlib import asynccontextmanager

import mlflow.sklearn
import numpy as np
from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, field_validator

from .ml.dataset import FEATURE_COLUMNS


class Reading(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False, str_strip_whitespace=True)

    sensor_id: str = Field(min_length=1, max_length=100)
    timestamp: AwareDatetime
    latitude: float = Field(strict=True, ge=-90, le=90)
    longitude: float = Field(strict=True, ge=-180, le=180)
    pm2_5: float = Field(strict=True, ge=0)
    pm10: float = Field(strict=True, ge=0)
    no2: float = Field(strict=True, ge=0)
    o3: float = Field(strict=True, ge=0)
    temperature: float = Field(strict=True, ge=-273.15)
    humidity: float = Field(strict=True, ge=0, le=100)

    @field_validator("timestamp", mode="before")
    @classmethod
    def require_iso_time(cls, value):
        if not isinstance(value, str) or ":" not in value:
            raise ValueError("Use an ISO 8601 timestamp with a timezone")
        return value

    def features(self):
        values = self.model_dump()
        values.update(hour=self.timestamp.hour, day_of_week=self.timestamp.weekday())
        return np.array([[values[name] for name in FEATURE_COLUMNS]], dtype=np.float64)


class Prediction(BaseModel):
    sensor_id: str
    detected_anomaly: int
    anomaly_probability: float = Field(ge=0, le=1)
    model_uri: str


@asynccontextmanager
async def lifespan(app: FastAPI):
    uri = os.getenv("MODEL_URI", "")
    if not re.fullmatch(r"models:/air-quality-anomaly/[1-9][0-9]*", uri):
        raise RuntimeError("Set MODEL_URI to models:/air-quality-anomaly/<version>")
    info = mlflow.models.get_model_info(uri)
    if (info.metadata or {}).get("feature_order") != FEATURE_COLUMNS:
        raise RuntimeError("Registered feature order differs from the training schema")
    model = mlflow.sklearn.load_model(uri)
    if model.n_features_in_ != len(FEATURE_COLUMNS) or list(model.classes_) != [0, 1]:
        raise RuntimeError("Expected a binary air quality classifier")
    app.state.model = model
    app.state.uri = uri
    yield


app = FastAPI(title="Air Quality Anomaly API", lifespan=lifespan)


@app.exception_handler(RequestValidationError)
async def invalid_reading(request: Request, exc: RequestValidationError):
    # Avoid echoing non-JSON values such as NaN in validation errors.
    return JSONResponse(status_code=422, content={"detail": [
        {"loc": error["loc"], "msg": error["msg"]} for error in exc.errors()
    ]})


@app.get("/health")
def health(request: Request):
    return {"status": "ready", "model_uri": request.app.state.uri}


@app.post("/predict")
def predict(reading: Reading, request: Request) -> Prediction:
    model = request.app.state.model
    x = reading.features()
    return Prediction(
        sensor_id=reading.sensor_id,
        detected_anomaly=int(model.predict(x)[0]),
        anomaly_probability=float(model.predict_proba(x)[0, 1]),
        model_uri=request.app.state.uri,
    )
