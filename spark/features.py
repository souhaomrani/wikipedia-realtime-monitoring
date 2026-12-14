"""Feature extraction and Isolation Forest loading."""
from pathlib import Path

import joblib
import numpy as np

FEATURE_NAMES = [
    "length_old",
    "length_new",
    "length_delta",
    "abs_length_delta",
    "delta_ratio",
    "is_anonymous",
    "is_bot",
    "is_minor",
    "is_new_page",
    "comment_length",
]


def event_to_features(event, cols=FEATURE_NAMES):
    old_len = int(event.get("length_old") or 0)
    new_len = int(event.get("length_new") or 0)
    delta = int(event["length_delta"]) if event.get("length_delta") is not None else new_len - old_len
    ratio = max(-10.0, min(10.0, delta / max(old_len, 1)))
    comment = event.get("comment") or ""

    row = {
        "length_old": float(old_len),
        "length_new": float(new_len),
        "length_delta": float(delta),
        "abs_length_delta": float(abs(delta)),
        "delta_ratio": float(ratio),
        "is_anonymous": 1.0 if event.get("is_anonymous") else 0.0,
        "is_bot": 1.0 if event.get("is_bot") else 0.0,
        "is_minor": 1.0 if event.get("is_minor") else 0.0,
        "is_new_page": 1.0 if event.get("type") == "new" else 0.0,
        "comment_length": float(len(comment)),
    }
    return [row.get(c, 0.0) for c in cols]


def load_model(path, default_threshold=-0.05):
    p = Path(path)
    if not p.exists():
        return None
    obj = joblib.load(p)
    if isinstance(obj, dict) and "model" in obj:
        return {
            "model": obj["model"],
            "feature_names": list(obj.get("feature_names") or FEATURE_NAMES),
            "threshold": float(obj.get("score_threshold", default_threshold)),
        }
    return {
        "model": obj,
        "feature_names": list(FEATURE_NAMES),
        "threshold": default_threshold,
    }


def score_events(bundle, events):
    X = np.asarray([event_to_features(e, bundle["feature_names"]) for e in events], dtype=np.float64)
    return bundle["model"].predict(X), bundle["model"].decision_function(X)
