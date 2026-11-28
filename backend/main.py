"""FastAPI backend: serves predictions and traffic data from PostgreSQL.

Run from the repo root:  uvicorn backend.main:app --port 8000
Interactive docs:        http://localhost:8000/docs
"""
import logging
import sys
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Optional

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))  # repo root

import pandas as pd
import psycopg2
from fastapi import FastAPI, HTTPException, Query
from psycopg2.extras import RealDictCursor
from pydantic import BaseModel, Field

from config.settings import (MAX_SPEED_KMH, POSTGRES_DB, POSTGRES_HOST, POSTGRES_PASSWORD,
                             POSTGRES_PORT, POSTGRES_USER)
from ml.predict import load_model, predict_batch, predict_congestion

logger = logging.getLogger("api")
TIME_FORMAT = "%Y-%m-%d %H:%M:%S"


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Load the model once at startup so the first request is fast."""
    try:
        load_model()
        logger.info("Model loaded")
    except FileNotFoundError as exc:
        logger.error("Model missing: %s", exc)
    yield


app = FastAPI(title="StreamAI API", version="1.0",
              description="Real-time traffic congestion predictions", lifespan=lifespan)


class PredictRequest(BaseModel):
    vehicle_count: int = Field(ge=0, examples=[150])
    average_speed: float = Field(ge=0, le=MAX_SPEED_KMH, examples=[30.0])
    weather: str = Field(examples=["rain"])
    temperature: float = Field(ge=-50, le=60, examples=[22.0])
    location: str = Field(examples=["Main_Road"])
    time: Optional[str] = Field(default=None, examples=["2026-11-27 08:15:00"],
                                description="YYYY-MM-DD HH:MM:SS (default: now)")


def run_query(sql: str, params: tuple = ()) -> list:
    """Run a SELECT and return rows as dicts. Raises HTTP 503 if the DB is down."""
    try:
        conn = psycopg2.connect(host=POSTGRES_HOST, port=POSTGRES_PORT, dbname=POSTGRES_DB,
                                user=POSTGRES_USER, password=POSTGRES_PASSWORD,
                                connect_timeout=3)
    except psycopg2.OperationalError:
        logger.exception("Database connection failed")
        raise HTTPException(status_code=503, detail="Database unavailable")
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(sql, params)
            return [dict(row) for row in cur.fetchall()]
    finally:
        conn.close()


@app.get("/health")
def health() -> dict:
    """Reports whether the model and the database are reachable."""
    try:
        load_model()
        model_ok = True
    except Exception:
        model_ok = False
    try:
        run_query("SELECT 1")
        db_ok = True
    except HTTPException:
        db_ok = False
    return {"status": "ok" if model_ok and db_ok else "degraded",
            "model_loaded": model_ok, "database_connected": db_ok}


@app.post("/predict")
def predict(request: PredictRequest) -> dict:
    """On-demand congestion prediction for one reading."""
    try:
        return predict_congestion(**request.model_dump())
    except ValueError as exc:               # unknown location/weather, bad time format
        raise HTTPException(status_code=422, detail=str(exc))
    except FileNotFoundError as exc:
        raise HTTPException(status_code=503, detail=str(exc))


@app.get("/traffic/latest")
def traffic_latest(limit: int = Query(50, ge=1, le=500)) -> list:
    """Most recent clean readings, each with the model's predicted congestion."""
    rows = run_query(
        """SELECT event_time, location, vehicle_count, average_speed, weather,
                  temperature, time_hour, day_of_week
           FROM traffic_clean ORDER BY event_time DESC LIMIT %s""", (limit,))
    predictions = predict_batch(rows)
    for row, prediction in zip(rows, predictions):
        row["event_time"] = row["event_time"].strftime(TIME_FORMAT)
        row.update(prediction)
    return rows


@app.get("/stats/locations")
def location_stats(minutes: int = Query(60, ge=1, le=1440)) -> list:
    """Per-location statistics over the last N minutes of data.

    The window is measured from the newest reading (not from the clock),
    so the endpoint still works if the producer has been stopped.
    """
    rows = run_query(
        """SELECT location, vehicle_count, average_speed, weather, temperature,
                  time_hour, day_of_week
           FROM traffic_clean
           WHERE event_time >= (SELECT MAX(event_time) FROM traffic_clean)
                               - %s * INTERVAL '1 minute'""", (minutes,))
    if not rows:
        return []
    frame = pd.DataFrame(rows)
    frame["congestion_level"] = [p["congestion_level"] for p in predict_batch(rows)]
    summary = frame.groupby("location").agg(
        readings=("vehicle_count", "size"),
        avg_vehicle_count=("vehicle_count", "mean"),
        avg_speed=("average_speed", "mean"),
        avg_congestion=("congestion_level", "mean"),
        high_congestion_pct=("congestion_level", lambda s: (s == 2).mean() * 100),
    ).round(2).reset_index()
    return summary.to_dict(orient="records")


if __name__ == "__main__":
    import uvicorn
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    uvicorn.run(app, host="0.0.0.0", port=8000)