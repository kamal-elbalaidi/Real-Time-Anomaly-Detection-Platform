"""Optional MLflow tracking for the anomaly classification pipeline."""

from importlib.metadata import version

import mlflow
import mlflow.sklearn
from mlflow.models import infer_signature

from .dataset import FEATURE_COLUMNS


def track(model, report, sample):
    experiment = mlflow.set_experiment("air-quality-anomaly")
    with mlflow.start_run(experiment_id=experiment.experiment_id,
                          run_name=report["selected_model"]) as run:
        mlflow.log_params({key: report[key] for key in (
            "seed", "selected_model", "selection_metric", "sklearn_version"
        )})
        mlflow.log_params({f"rows_{k}": v for k, v in report["dataset"]["row_counts"].items()})
        mlflow.log_params({f"model_{k}": v for k, v in model.get_params().items()
                           if isinstance(v, (int, float, str, bool))})
        for name, scores in report["validation"].items():
            mlflow.log_metrics({f"validation_{name}_{k}": v for k, v in scores.items()
                                if k != "confusion_matrix"})
        mlflow.log_metrics({f"test_{k}": v for k, v in report["test"].items()
                            if k != "confusion_matrix"})
        mlflow.log_dict(report, "metrics.json")
        info = mlflow.sklearn.log_model(
            model, name="classifier", serialization_format="skops",
            signature=infer_signature(sample, model.predict(sample)),
            metadata={"feature_order": FEATURE_COLUMNS},
            pip_requirements=[f"{pkg}=={version(pkg)}" for pkg in
                              ("scikit-learn", "numpy", "scipy", "joblib", "skops")],
        )
        registered = mlflow.register_model(info.model_uri, "air-quality-anomaly")
        uri = f"models:/{registered.name}/{registered.version}"
        mlflow.set_tag("registry_uri", uri)
        return {"run_id": run.info.run_id, "model_uri": uri}
