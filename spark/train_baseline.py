"""Train a baseline Isolation Forest on data/sample_edits.jsonl."""
import argparse
import json
from pathlib import Path

import joblib
import numpy as np
from sklearn.ensemble import IsolationForest
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler

from features import FEATURE_NAMES, event_to_features

ROOT = Path(__file__).resolve().parent.parent


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--input", type=Path, default=ROOT / "data" / "sample_edits.jsonl")
    p.add_argument("--output", type=Path, default=Path(__file__).resolve().parent / "models" / "isolation_forest.joblib")
    p.add_argument("--contamination", type=float, default=0.01)
    args = p.parse_args()

    events = []
    with args.input.open(encoding="utf-8") as f:
        for line in f:
            if not line.strip():
                continue
            e = json.loads(line)
            if e.get("namespace") == 0 and not e.get("is_bot"):
                events.append(e)

    X = np.asarray([event_to_features(e, FEATURE_NAMES) for e in events], dtype=np.float64)
    pipe = Pipeline([
        ("scaler", StandardScaler()),
        ("iforest", IsolationForest(n_estimators=150, contamination=args.contamination, random_state=42)),
    ])
    pipe.fit(X)

    scores = pipe.decision_function(X)
    threshold = float(np.percentile(scores, 0.5))

    args.output.parent.mkdir(parents=True, exist_ok=True)
    joblib.dump({
        "model": pipe,
        "feature_names": FEATURE_NAMES,
        "score_threshold": threshold,
    }, args.output)
    print(f"trained on {len(events)} edits, threshold={threshold:.4f}, saved to {args.output}")


if __name__ == "__main__":
    main()
