"""Kafka producer: streams generated traffic events into the traffic-events topic.

Use --inject-bad to corrupt ~10% of events so the Spark data-quality layer
has something to reject (used for demos and testing).
"""
import argparse
import json
import logging
import random
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))  # repo root

from kafka import KafkaProducer
from kafka.errors import KafkaError

from config.settings import GENERATOR_INTERVAL_SECONDS, KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC
from data_generator.generator import stream_events

logger = logging.getLogger("producer")


def corrupt_event(event: dict) -> bytes:
    """Return a deliberately bad payload (as bytes) to test data validation."""
    kind = random.choice(["bad_speed", "bad_location", "negative_count", "garbage"])
    if kind == "bad_speed":
        event["average_speed"] = 999
    elif kind == "bad_location":
        event["location"] = "Unknown_Place"
    elif kind == "negative_count":
        event["vehicle_count"] = -5
    else:
        return b"{this is not valid json"
    return json.dumps(event).encode("utf-8")


def main() -> None:
    parser = argparse.ArgumentParser(description="StreamAI Kafka producer")
    parser.add_argument("--interval", type=float, default=GENERATOR_INTERVAL_SECONDS)
    parser.add_argument("--count", type=int, default=None, help="stop after N events")
    parser.add_argument("--inject-bad", action="store_true", help="corrupt ~10%% of events")
    args = parser.parse_args()

    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        acks="all",       # wait for the broker to confirm: no silent data loss
        retries=5,
    )
    logger.info("Producing to topic '%s' on %s", KAFKA_TOPIC, KAFKA_BOOTSTRAP_SERVERS)

    sent = 0
    try:
        for event in stream_events(args.interval, args.count):
            key = event["location"].encode("utf-8")  # same location -> same partition (ordering)
            if args.inject_bad and random.random() < 0.10:
                value = corrupt_event(event)
            else:
                value = json.dumps(event).encode("utf-8")
            producer.send(KAFKA_TOPIC, key=key, value=value)
            sent += 1
            if sent % 10 == 0:
                logger.info("Sent %d events", sent)
    except KafkaError:
        logger.exception("Kafka error while producing")
    except KeyboardInterrupt:
        logger.info("Producer stopped by user")
    finally:
        producer.flush()
        producer.close()
        logger.info("Total events sent: %d", sent)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    main()