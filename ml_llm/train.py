"""Entraîne l'Isolation Forest et l'évalue avec les modifications annulées."""
import argparse
import json
import os

import joblib
import pandas as pd
from sklearn.ensemble import IsolationForest
from sklearn.metrics import average_precision_score, roc_auc_score
from sklearn.model_selection import train_test_split

from features import FEATURES, extract_features


def load(path):
    with open(path, encoding="utf-8") as f:
        events = [json.loads(line) for line in f]
    events = list({e["rev_new"]: e for e in events}.values())  # doublons
    X = pd.DataFrame([extract_features(e) for e in events], columns=FEATURES)
    y = pd.Series([int(e["reverted"]) for e in events])
    return X, y


def main(data, output, contamination):
    X, y = load(data)
    X_train, X_test, _, y_test = train_test_split(
        X, y, test_size=0.3, random_state=42, stratify=y)

    # Non supervisé : le modèle ne voit jamais les étiquettes.
    model = IsolationForest(n_estimators=200, contamination=contamination,
                            random_state=42)
    model.fit(X_train)

    score = -model.decision_function(X_test)   # plus grand = plus anormal
    alert = model.predict(X_test) == -1
    base = y_test.mean()
    precision = y_test[alert].mean() if alert.any() else 0.0
    metrics = {
        "modifications": len(X),
        "taille_test": len(X_test),
        "taux_annulation": round(float(base), 4),
        "roc_auc": round(float(roc_auc_score(y_test, score)), 4),
        "average_precision": round(float(average_precision_score(y_test, score)), 4),
        "taux_alertes": round(float(alert.mean()), 4),
        "precision_alertes": round(float(precision), 4),
        "rappel_alertes": round(float(alert[y_test == 1].mean()), 4),
    }

    os.makedirs(os.path.dirname(output) or ".", exist_ok=True)
    joblib.dump(model, output)
    with open(os.path.join(os.path.dirname(output) or ".", "metrics.json"), "w") as f:
        json.dump(metrics, f, indent=2)
    print(json.dumps(metrics, indent=2))


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--data", default="data/edits.jsonl")
    p.add_argument("--output", default="model/isolation_forest.joblib")
    p.add_argument("--contamination", type=float, default=0.05)
    a = p.parse_args()
    main(a.data, a.output, a.contamination)
