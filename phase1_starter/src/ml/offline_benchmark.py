"""Standalone NumPy comparison for an offline machine. No sklearn artefacts."""
import csv
import json
from pathlib import Path
import numpy as np

ROOT = Path("artifacts/demo")
DATA = ROOT / "dataset"



def read(name, meta):
    with (DATA / (name+".csv")).open() as f:
        rows = list(csv.DictReader(f))
    x = np.array([[float(r[k]) for k in meta["features"]] for r in rows])
    y = np.array([int(r["anomaly"]) for r in rows])
    assert np.isfinite(x).all() and set(y) == {0, 1}
    assert len(y) == meta["row_counts"][name] and y.sum() == meta["anomaly_counts"][name]
    return x, y


def sigmoid(z):
    return 1 / (1 + np.exp(-np.clip(z, -50, 50)))


def logistic(x, y):
    mean, std = x.mean(axis=0), x.std(axis=0)
    std[std == 0] = 1
    X = np.column_stack([np.ones(len(y)), (x-mean)/std])
    w = np.zeros(X.shape[1])
    weights = len(y) / (2 * np.bincount(y)[y])
    penalty = np.eye(len(w))
    penalty[0,0] = 0
    for i in range(100):
        p = sigmoid(X @ w)
        gradient = X.T @ (weights * (p-y)) + penalty @ w
        hessian = (X.T * (weights*p*(1-p))) @ X + penalty
        delta = np.linalg.solve(hessian, gradient)
        w -= delta
        if np.linalg.norm(delta) < 1e-7:
            break
    return dict(mean=mean.tolist(), std=std.tolist(), weights=w.tolist())


def tree(x, y, rng, depth=0):
    n = len(y)
    positives = int(y.sum())
    if depth == 12 or positives in (0, n) or n < 4:
        return positives/n
    best, split = 0., None
    for j in rng.choice(x.shape[1], size=3, replace=False):
        order = x[:,j].argsort()
        values = x[order,j]
        k = np.flatnonzero(np.diff(values)>0)+1
        if not len(k):
            continue
        a = y[order].cumsum()[k-1]
        # Weighted reduction of binary Gini impurity.
        gain = a*a/k + (positives-a)**2/(n-k) - positives**2/n
        index = gain.argmax()
        if gain[index] > best:
            best = gain[index]
            cut = k[index]
            split = (int(j), float((values[cut-1]+values[cut])/2))
    if split is None:
        return positives/n
    j, threshold = split
    left = x[:,j] <= threshold
    return [j, threshold, tree(x[left], y[left], rng, depth+1), tree(x[~left], y[~left], rng, depth+1)]


def forest(x, y):
    rng = np.random.default_rng(42)
    result = []
    for _ in range(100):
        indices = rng.integers(0, len(y), len(y))
        result.append(tree(x[indices], y[indices], rng))
    return result


def predict_one(node, row):
    while isinstance(node, list):
        j, cut, left, right = node
        node = left if row[j] <= cut else right
    return node


def predict(model, x):
    if isinstance(model, dict):
        z = (x - model["mean"]) / model["std"]
        return sigmoid(z @ model["weights"][1:] + model["weights"][0])
    return np.array([np.mean([predict_one(t, row) for t in model]) for row in x])


def metrics(model, x, y):
    pred = predict(model, x) >= .5
    tn, fp, fn, tp = map(int, np.bincount(2*y + pred, minlength=4))
    return dict(precision=tp/max(tp+fp,1), recall=tp/(tp+fn),
                f1=2*tp/(2*tp+fp+fn), confusion_matrix=[[tn,fp],[fn,tp]])


if __name__ == "__main__":
    meta = json.loads((DATA/"metadata.json").read_text())
    train = read("train", meta)
    val = read("validation", meta)
    models = dict(logistic_regression=logistic(*train), random_forest=forest(*train))
    validation = {name:metrics(m,*val) for name,m in models.items()}
    winner = max(validation,key=lambda n:validation[n]["f1"])
    bundle = dict(features=meta["features"], selected_model=winner, model=models[winner])
    path = ROOT/"offline_model.json"
    path.write_text(json.dumps(bundle,allow_nan=False))
    restored = json.loads(path.read_text())["model"]
    assert np.array_equal(predict(restored,val[0]), predict(models[winner],val[0]))
    report = dict(backend="NumPy offline benchmark", dataset=meta, seed=42,
                  validation=validation, selected_model=winner, test=metrics(restored,*read("test", meta)))
    (ROOT/"offline_metrics.json").write_text(json.dumps(report,indent=2))
    print(json.dumps(report,indent=2))
