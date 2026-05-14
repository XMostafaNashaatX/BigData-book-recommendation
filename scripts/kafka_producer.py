"""Stream book rating events into Kafka from a CSV dataset."""

from __future__ import annotations

import argparse
import csv
from datetime import datetime, timezone
import json
from pathlib import Path
import random
import sys
import time

from kafka import KafkaProducer

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from book_recs.events import validate_rating_row


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", default="data/raw/book_ratings.csv")
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument("--topic", default="book-ratings")
    parser.add_argument("--rate-per-second", type=float, default=10.0)
    parser.add_argument("--max-events", type=int, default=0, help="0 means stream the whole file")
    parser.add_argument("--shuffle", action="store_true")
    parser.add_argument("--live-clock", action="store_true", help="Replace CSV timestamps with current UTC time")
    parser.add_argument("--malformed-every", type=int, default=0, help="Send a malformed record every N events")
    parser.add_argument("--seed", type=int, default=42)
    return parser.parse_args()


def iter_rows(input_path: Path, shuffle: bool, seed: int):
    with input_path.open(newline="", encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))
    if shuffle:
        random.Random(seed).shuffle(rows)
    yield from rows


def main() -> None:
    args = parse_args()
    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap_servers,
        key_serializer=lambda value: str(value).encode("utf-8"),
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
        linger_ms=25,
    )

    delay = 0.0 if args.rate_per_second <= 0 else 1.0 / args.rate_per_second
    sent = 0
    invalid = 0

    for row in iter_rows(Path(args.input), args.shuffle, args.seed):
        if args.max_events and sent >= args.max_events:
            break
        if args.live_clock:
            row["timestamp"] = datetime.now(timezone.utc).isoformat()

        if args.malformed_every and sent > 0 and sent % args.malformed_every == 0:
            producer.send(args.topic, key="malformed", value={"bad": "record"})
            sent += 1
            time.sleep(delay)
            continue

        event, error = validate_rating_row(row)
        if error:
            invalid += 1
            continue

        producer.send(args.topic, key=event["user_id"], value=event)
        sent += 1
        if sent % 100 == 0:
            producer.flush()
            print(f"Sent {sent:,} events")
        time.sleep(delay)

    producer.flush()
    producer.close()
    print(f"Finished. Sent={sent:,}, skipped_invalid={invalid:,}")


if __name__ == "__main__":
    main()
