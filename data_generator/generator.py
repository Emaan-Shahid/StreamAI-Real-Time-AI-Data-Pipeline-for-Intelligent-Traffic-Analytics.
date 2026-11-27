"""Synthetic traffic data generator.

Produces realistic traffic events with rush-hour peaks, weekday/weekend
differences, weather effects and location-specific capacity.

Two uses:
  1. Streaming: `python -m data_generator.generator` prints JSON events.
  2. ML training: `generate_event(ts, with_label=True)` adds a congestion label.
"""
import argparse
import json
import logging
import math
import random
import time
from datetime import datetime
from typing import Dict, Iterator, Optional

from config.settings import GENERATOR_INTERVAL_SECONDS, VALID_LOCATIONS

logger = logging.getLogger(__name__)

# capacity = vehicles per interval at full load; free_flow = speed (km/h) on an empty road
LOCATION_PROFILES = {
    "Main_Road":       {"capacity": 200, "free_flow": 60},
    "Highway_1":       {"capacity": 350, "free_flow": 100},
    "City_Center":     {"capacity": 150, "free_flow": 40},
    "Industrial_Zone": {"capacity": 120, "free_flow": 50},
}

# speed_factor: how much the weather slows traffic; weight: how likely it is
WEATHER_PROFILES = {
    "clear":  {"speed_factor": 1.00, "weight": 45, "temp_shift": 0},
    "cloudy": {"speed_factor": 0.98, "weight": 25, "temp_shift": -2},
    "rain":   {"speed_factor": 0.80, "weight": 17, "temp_shift": -4},
    "fog":    {"speed_factor": 0.70, "weight": 8,  "temp_shift": -3},
    "storm":  {"speed_factor": 0.60, "weight": 5,  "temp_shift": -6},
}

LABEL_NOISE_PROBABILITY = 0.07  # flips ~7% of labels to keep metrics realistic
TIME_FORMAT = "%Y-%m-%d %H:%M:%S"


def demand_factor(hour_float: float, is_weekend: bool) -> float:
    """Traffic demand between ~0.25 (night) and ~1.0 (rush hour)."""
    morning_peak = math.exp(-((hour_float - 8.0) ** 2) / (2 * 1.5 ** 2))
    evening_peak = math.exp(-((hour_float - 17.5) ** 2) / (2 * 1.8 ** 2))
    if is_weekend:
        midday = math.exp(-((hour_float - 13.0) ** 2) / (2 * 3.0 ** 2))
        return 0.2 + 0.4 * midday
    return 0.25 + 0.75 * max(morning_peak, evening_peak)


def compute_congestion_label(vehicle_count: int, average_speed: float,
                             weather: str, location: str) -> int:
    """Ground-truth congestion: 0 = Low, 1 = Medium, 2 = High."""
    profile = LOCATION_PROFILES[location]
    load = min(vehicle_count / profile["capacity"], 1.2)
    slowdown = 1 - min(average_speed / profile["free_flow"], 1.0)
    score = 0.5 * load + 0.5 * slowdown
    if weather in ("rain", "fog", "storm"):
        score += 0.05

    if score < 0.35:
        label = 0
    elif score < 0.60:
        label = 1
    else:
        label = 2

    # Label noise: real-world labels are never perfect
    if random.random() < LABEL_NOISE_PROBABILITY:
        label = max(0, min(2, label + random.choice([-1, 1])))
    return label


def generate_event(timestamp: Optional[datetime] = None,
                   location: Optional[str] = None,
                   with_label: bool = False) -> Dict:
    """Create one traffic event. Labels are only added for ML training data."""
    timestamp = timestamp or datetime.now()
    location = location or random.choice(VALID_LOCATIONS)
    profile = LOCATION_PROFILES[location]

    hour_float = timestamp.hour + timestamp.minute / 60
    is_weekend = timestamp.weekday() >= 5

    weather = random.choices(
        list(WEATHER_PROFILES),
        weights=[w["weight"] for w in WEATHER_PROFILES.values()],
    )[0]
    weather_cfg = WEATHER_PROFILES[weather]

    # Vehicle count follows demand, with random jitter
    demand = demand_factor(hour_float, is_weekend)
    vehicle_count = max(0, int(profile["capacity"] * demand * random.uniform(0.85, 1.15)))

    # Speed falls as load rises and is reduced by bad weather
    load = min(vehicle_count / profile["capacity"], 1.0)
    speed = profile["free_flow"] * weather_cfg["speed_factor"] * (1 - 0.7 * load)
    speed = round(min(max(speed + random.gauss(0, 3), 3.0), profile["free_flow"]), 1)

    # Daily temperature curve peaking at 15:00
    temperature = 25 + 7 * math.sin(2 * math.pi * (hour_float - 9) / 24)
    temperature = round(temperature + weather_cfg["temp_shift"] + random.gauss(0, 1), 1)

    event = {
        "time": timestamp.strftime(TIME_FORMAT),
        "location": location,
        "vehicle_count": vehicle_count,
        "average_speed": speed,
        "weather": weather,
        "temperature": temperature,
    }
    if with_label:
        event["congestion_level"] = compute_congestion_label(
            vehicle_count, speed, weather, location
        )
    return event


def stream_events(interval_seconds: float = GENERATOR_INTERVAL_SECONDS,
                  max_events: Optional[int] = None) -> Iterator[Dict]:
    """Yield one event every interval, cycling through all locations."""
    count = 0
    while max_events is None or count < max_events:
        yield generate_event(location=VALID_LOCATIONS[count % len(VALID_LOCATIONS)])
        count += 1
        time.sleep(interval_seconds)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    parser = argparse.ArgumentParser(description="StreamAI traffic data generator")
    parser.add_argument("--interval", type=float, default=GENERATOR_INTERVAL_SECONDS)
    parser.add_argument("--count", type=int, default=None, help="stop after N events")
    args = parser.parse_args()

    logger.info("Generator started (interval=%ss)", args.interval)
    try:
        for evt in stream_events(args.interval, args.count):
            print(json.dumps(evt))
    except KeyboardInterrupt:
        logger.info("Generator stopped")