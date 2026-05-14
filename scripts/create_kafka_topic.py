"""Create the Kafka topic used by the streaming recommendation system."""

from __future__ import annotations

import argparse

from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument("--topic", default="book-ratings")
    parser.add_argument("--partitions", type=int, default=2)
    parser.add_argument("--replication-factor", type=int, default=1)
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    admin = KafkaAdminClient(bootstrap_servers=args.bootstrap_servers, client_id="book-topic-admin")
    topic = NewTopic(
        name=args.topic,
        num_partitions=args.partitions,
        replication_factor=args.replication_factor,
    )
    try:
        admin.create_topics([topic], validate_only=False)
        print(f"Created topic {args.topic} with {args.partitions} partitions")
    except TopicAlreadyExistsError:
        print(f"Topic {args.topic} already exists")
    finally:
        admin.close()


if __name__ == "__main__":
    main()
