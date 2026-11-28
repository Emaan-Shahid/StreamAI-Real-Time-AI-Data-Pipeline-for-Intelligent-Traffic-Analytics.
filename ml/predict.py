"""Reusable inference function. FastAPI imports predict_congestion() from here."""
import sys
from datetime import datetime
from pathlib import Path
from typing import Dict, List, Optional

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import joblib
import pandas as pd

from config.settings import MAX_SPEED_KMH, VALID_LOCATIONS, VALID_WEATHER

MODEL_PATH = Path(__file__).resolve().parent / "model.pkl"
LEVEL_NAMES = {0: "Low", 1: "Medium", 2: "High"}
FEATURE_ORDER = ["vehicle_count", "average_speed", "temperature", "time_hour",
                 "day_of_week", "weather", "location"]

_model = None  # loaded once, reused for every request


def load_model():
    global _model
    if _model is None:
        if not MODEL_PATH.exists():
            raise FileNotFoundError(f"{MODEL_PATH} not found. Run: python ml/train.py")
        _model = joblib.load(MODEL_PATH)
        _model.named_steps["model"].n_jobs = 1  # faster for small requests
    return _model


def predict_congestion(vehicle_count: int, average_speed: float, weather: str,
                       temperature: float, location: str,
                       time: Optional[str] = None) -> Dict:
    """Predict congestion for one reading. `time` is 'YYYY-MM-DD HH:MM:SS' (default: now)."""
    if location not in VALID_LOCATIONS:
        raise ValueError(f"Unknown location '{location}'. Valid: {VALID_LOCATIONS}")
    if weather not in VALID_WEATHER:
        raise ValueError(f"Unknown weather '{weather}'. Valid: {VALID_WEATHER}")
    if vehicle_count < 0 or not 0 <= average_speed <= MAX_SPEED_KMH:
        raise ValueError("vehicle_count must be >= 0 and average_speed within 0-150")

    moment = datetime.strptime(time, "%Y-%m-%d %H:%M:%S") if time else datetime.now()
    row = pd.DataFrame([{
        "vehicle_count": vehicle_count,
        "average_speed": average_speed,
        "temperature": temperature,
        "time_hour": moment.hour,
        "day_of_week": moment.weekday(),
        "weather": weather,
        "location": location,
    }])[FEATURE_ORDER]

    model = load_model()
    probabilities = model.predict_proba(row)[0]
    level = int(model.classes_[probabilities.argmax()])
    return {
        "congestion_level": level,
        "congestion_label": LEVEL_NAMES[level],
        "confidence": round(float(probabilities.max()), 3),
        "probabilities": {LEVEL_NAMES[int(c)]: round(float(p), 3)
                          for c, p in zip(model.classes_, probabilities)},
    }

def predict_batch(rows: List[Dict]) -> List[Dict]:
    """Predict congestion for many rows at once. Each row needs the FEATURE_ORDER keys."""
    if not rows:
        return []
    frame = pd.DataFrame(rows)[FEATURE_ORDER]
    model = load_model()
    probabilities = model.predict_proba(frame)
    results = []
    for probs in probabilities:
        level = int(model.classes_[probs.argmax()])
        results.append({
            "congestion_level": level,
            "congestion_label": LEVEL_NAMES[level],
            "confidence": round(float(probs.max()), 3),
        })
    return results

if __name__ == "__main__":
    # Quick manual check
    print(predict_congestion(210, 15.0, "rain", 22.0, "Main_Road", "2026-11-25 08:15:00"))
    print(predict_congestion(40, 55.0, "clear", 24.0, "Main_Road", "2026-11-25 03:00:00"))