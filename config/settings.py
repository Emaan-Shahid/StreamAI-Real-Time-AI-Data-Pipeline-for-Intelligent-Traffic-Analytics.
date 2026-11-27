"""Central configuration. All credentials come from environment variables."""
import os

from dotenv import load_dotenv

load_dotenv()  # reads .env if present; harmless if missing

# Kafka
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "traffic-events")

# PostgreSQL
POSTGRES_HOST = os.getenv("POSTGRES_HOST", "localhost")
POSTGRES_PORT = int(os.getenv("POSTGRES_PORT", "5432"))
POSTGRES_DB = os.getenv("POSTGRES_DB", "streamai")
POSTGRES_USER = os.getenv("POSTGRES_USER", "postgres")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "postgres")

# Generator
GENERATOR_INTERVAL_SECONDS = float(os.getenv("GENERATOR_INTERVAL_SECONDS", "1.0"))

# Domain constants, shared by the generator, Spark validation and the API
VALID_LOCATIONS = ["Main_Road", "Highway_1", "City_Center", "Industrial_Zone"]
VALID_WEATHER = ["clear", "cloudy", "rain", "fog", "storm"]
MAX_SPEED_KMH = 150