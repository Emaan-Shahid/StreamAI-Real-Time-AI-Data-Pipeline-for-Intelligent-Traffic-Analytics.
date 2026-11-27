"""Train the traffic congestion model (Random Forest) and save it to ml/model.pkl.

Run from the repo root:  python ml/train.py
Training data comes from the same generator that feeds the stream, with labels.
"""
import json
import logging
import random
import sys
from datetime import datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))  # repo root

import joblib
import pandas as pd
from sklearn.compose import ColumnTransformer
from sklearn.ensemble import RandomForestClassifier
from sklearn.metrics import (accuracy_score, classification_report,
                             confusion_matrix, precision_recall_fscore_support)
from sklearn.model_selection import train_test_split
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder

from data_generator.generator import generate_event

logger = logging.getLogger("train")

ML_DIR = Path(__file__).resolve().parent
MODEL_PATH = ML_DIR / "model.pkl"
METRICS_PATH = ML_DIR / "metrics.json"

NUMERIC_FEATURES = ["vehicle_count", "average_speed", "temperature", "time_hour", "day_of_week"]
CATEGORICAL_FEATURES = ["weather", "location"]
TARGET = "congestion_level"
CLASS_NAMES = ["Low", "Medium", "High"]

N_ROWS = 30000
RANDOM_SEED = 42


def build_dataset(n_rows: int, seed: int) -> pd.DataFrame:
    """Generate labelled events at random times over ~90 days."""
    random.seed(seed)
    start = datetime(2026, 1, 1)
    span_seconds = 90 * 24 * 3600
    rows = []
    for _ in range(n_rows):
        ts = start + timedelta(seconds=random.randint(0, span_seconds))
        event = generate_event(timestamp=ts, with_label=True)
        event["time_hour"] = ts.hour
        event["day_of_week"] = ts.weekday()  # 0 = Monday, same as the Spark job
        rows.append(event)
    return pd.DataFrame(rows)


def build_pipeline() -> Pipeline:
    """One-hot encode categories, pass numbers through, then Random Forest.

    Saving encoder + model as ONE pipeline means the API can never apply
    different preprocessing than training did.
    """
    preprocessor = ColumnTransformer([
        ("categorical", OneHotEncoder(handle_unknown="ignore"), CATEGORICAL_FEATURES),
        ("numeric", "passthrough", NUMERIC_FEATURES),
    ])
    model = RandomForestClassifier(
        n_estimators=100,
        max_depth=12,          # limits model size and overfitting
        min_samples_leaf=5,
        class_weight="balanced",
        random_state=RANDOM_SEED,
        n_jobs=-1,
    )
    return Pipeline([("preprocess", preprocessor), ("model", model)])


def evaluate(pipeline: Pipeline, x_test: pd.DataFrame, y_test: pd.Series) -> dict:
    predictions = pipeline.predict(x_test)
    precision, recall, f1, _ = precision_recall_fscore_support(
        y_test, predictions, average="weighted", zero_division=0)
    metrics = {
        "accuracy": round(accuracy_score(y_test, predictions), 4),
        "precision_weighted": round(precision, 4),
        "recall_weighted": round(recall, 4),
        "f1_weighted": round(f1, 4),
        "confusion_matrix": confusion_matrix(y_test, predictions).tolist(),
        "test_rows": int(len(y_test)),
    }
    print("\n=== Classification report ===")
    print(classification_report(y_test, predictions, target_names=CLASS_NAMES, zero_division=0))
    print("=== Confusion matrix (rows = true, cols = predicted) ===")
    print(pd.DataFrame(metrics["confusion_matrix"], index=CLASS_NAMES, columns=CLASS_NAMES))
    return metrics


def feature_importance(pipeline: Pipeline) -> dict:
    names = pipeline.named_steps["preprocess"].get_feature_names_out()
    scores = pipeline.named_steps["model"].feature_importances_
    ranked = sorted(zip(names, scores), key=lambda pair: pair[1], reverse=True)
    print("\n=== Top 8 features ===")
    for name, score in ranked[:8]:
        print(f"{name:40s} {score:.3f}")
    return {name: round(float(score), 4) for name, score in ranked}


def main() -> None:
    logger.info("Generating %d labelled events...", N_ROWS)
    df = build_dataset(N_ROWS, RANDOM_SEED)
    print("Class distribution:\n", df[TARGET].value_counts(normalize=True).sort_index().round(3))

    x = df[NUMERIC_FEATURES + CATEGORICAL_FEATURES]
    y = df[TARGET]
    x_train, x_test, y_train, y_test = train_test_split(
        x, y, test_size=0.2, stratify=y, random_state=RANDOM_SEED)

    logger.info("Training Random Forest on %d rows...", len(x_train))
    pipeline = build_pipeline()
    pipeline.fit(x_train, y_train)

    metrics = evaluate(pipeline, x_test, y_test)
    metrics["feature_importance"] = feature_importance(pipeline)

    joblib.dump(pipeline, MODEL_PATH, compress=3)
    METRICS_PATH.write_text(json.dumps(metrics, indent=2))
    logger.info("Saved model to %s and metrics to %s", MODEL_PATH, METRICS_PATH)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    main()