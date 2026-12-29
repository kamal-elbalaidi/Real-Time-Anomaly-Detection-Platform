# KAN-44 · Anomaly classification

Run from `phase1_starter` in a Python 3.11 environment. Install with
`python -m pip install -r requirements-ml.txt`. To extract fresh PostgreSQL
readings, install `requirements.txt` too and set the KAN-43 database environment
variables, including `POSTGRES_PASSWORD`.

## Train on PostgreSQL measurements

```sh
python -m src.ml.prepare_ml_dataset --output-dir data/ml_dataset
python -m src.ml.train_anomaly --dataset-dir data/ml_dataset --output-dir artifacts/anomaly
```

Skip the first command when the three CSV files and metadata.json already exist.
All splits must contain both classes. If one class is absent, collect a longer
time range before training. Do not move future readings into earlier splits.

The trainer fits class-balanced logistic regression (with a scaler fitted on
training data) and a class-balanced 150-tree random forest on the first 70%.
It selects the highest anomaly F1 on the next 15%, preferring logistic
regression on ties. The last 15% is reserved for evaluating that model.
The default seed is 42. Only the ten KAN-43 features enter the models.

- `model.joblib` is the fitted classifier, including preprocessing when needed.
  Load only trusted models with the same dependency versions.
- `metrics.json` includes ordered input features under `dataset.features`,
  split counts, validation metrics for both models and held-out test metrics.
  Confusion matrices have rows for actual classes and columns for predictions,
  ordered normal (0), anomaly (1).

For prediction pass a 2D numeric array in the recorded feature order.
Use `predict(X)` for classes and `predict_proba(X)[:, 1]` for anomaly scores.
These labels reproduce Spark's pollutant thresholds. They do not establish
independent detection of air-quality events or humidity outliers.

## KAN-45 · Optional PM2.5 forecasting

The forecasting task is independent from the binary anomaly classifier. It
creates one-step-ahead examples per sensor from the chronological KAN-43 CSV
splits and fits a ridge linear regression using:

- current PM2.5, the previous two PM2.5 readings and their three-reading mean;
- current PM10, NO₂, O₃, temperature and humidity;
- hour and day of week.

Run:

```sh
python -m src.ml.forecast_pm25 \
  --dataset-dir data/ml_dataset \
  --output-dir artifacts/pm25_forecast
```

`metrics.json` reports validation and held-out test MAE/RMSE for the model and
for a persistence baseline (the current PM2.5 value). `model.json` contains the
ordered features and coefficients needed to reproduce the forecast.

## Reproducible simulation and tests

```sh
python -m src.ml.demo_dataset
python -m src.ml.train_anomaly --dataset-dir artifacts/demo/dataset --output-dir artifacts/demo/model
python -m unittest discover -s ml_tests -v
```

The test suite also covers the KAN-45 feature construction and forecast model.

The simulator generates 3,000 observations, applying the Phase 1 detection
rules and KAN-43 data preparation. Its artifacts are isolated from PostgreSQL
training. Results on this synthetic distribution should not be interpreted as
production performance.

## Offline benchmark

When only NumPy is available, run `python -m src.ml.demo_dataset` followed by
`python -m src.ml.offline_benchmark`. This independent implementation fits
balanced logistic regression with Newton updates and a 100-tree bootstrap
forest with random feature subsets. It compares validation F1 and writes
`artifacts/demo/offline_model.json` and `artifacts/demo/offline_metrics.json`.
These JSON files describe the NumPy experiment only. They are separate from
the scikit-learn pipeline and its Joblib model.

To score the saved offline model from Python, use the same ordered features:

```python
import json
from pathlib import Path
from src.ml.offline_benchmark import predict, read

root = Path("artifacts/demo")
bundle = json.loads((root / "offline_model.json").read_text())
metadata = json.loads((root / "dataset/metadata.json").read_text())
assert bundle["features"] == metadata["features"]
x, y = read("test", metadata)
predictions = predict(bundle["model"], x) >= 0.5
```
