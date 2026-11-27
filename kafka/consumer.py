"""Simple Kafka consumer for inspecting the topic. Spark is the real consumer."""
import argparse
import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from kafka import KafkaConsumer

from config.settings import KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC

logger = logging.getLogger("consumer")


def main() -> None:
    parser = argparse.ArgumentParser(description="StreamAI debug consumer")
    parser.add_argument("--max", type=int, default=10, help="stop after N messages")
    parser.add_argument("--from-start", action="store_true", help="read from the beginning")
    args = parser.parse_args()

    consumer = KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        auto_offset_reset="earliest" if args.from_start else "latest",
        group_id=None,                 # debug reader: don't disturb other consumers
        consumer_timeout_ms=15000,     # stop if nothing arrives for 15 s
    )
    count = 0
    for message in consumer:
        logger.info("partition=%d offset=%d key=%s value=%s", message.partition,
                    message.offset, message.key, message.value.decode("utf-8", "replace"))
        count += 1
        if count >= args.max:
            break
    consumer.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    main()