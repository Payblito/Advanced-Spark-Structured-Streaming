"""
Send every line of the dataset to Kafka, one message per line.

Lines are sent as raw bytes and are never parsed here: malformed records must
reach Spark untouched, because validation is the streaming application's job.

Usage: python producer.py [--delay 0.01]
"""

import argparse
import time
from pathlib import Path

from kafka import KafkaProducer

DEFAULT_FILE = Path(__file__).resolve().parent.parent / "data" / "events_dirty.json"


def parse_args():
    parser = argparse.ArgumentParser(description="Replay a JSON lines file into Kafka")
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument("--topic", default="events")
    parser.add_argument("--file", type=Path, default=DEFAULT_FILE)
    parser.add_argument(
        "--delay", type=float, default=0.01, help="seconds to wait between two messages"
    )
    return parser.parse_args()


def main():
    args = parse_args()
    # acks="all": the broker must confirm that each message was stored.
    producer = KafkaProducer(bootstrap_servers=args.bootstrap_servers, acks="all")

    futures = []
    with args.file.open("rb") as lines:
        for line in lines:
            payload = line.rstrip(b"\r\n")
            if not payload:
                continue
            # send() is asynchronous: it returns a future, not a result.
            futures.append(producer.send(args.topic, value=payload))
            time.sleep(args.delay)

    producer.flush()
    for future in futures:
        future.get(timeout=10)  # raises if the message was not delivered
    producer.close()
    print(f"Sent {len(futures)} messages to topic '{args.topic}'")


if __name__ == "__main__":
    main()
