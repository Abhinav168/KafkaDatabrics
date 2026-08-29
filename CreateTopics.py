#!/usr/bin/env python3
"""
create_topics.py — Python equivalent of:

    kafka-topics.sh --bootstrap-server localhost:9092 --create \
        --topic qsr.orders --partitions 3 --replication-factor 1
    kafka-topics.sh --bootstrap-server localhost:9092 --create \
        --topic qsr.payments --partitions 3 --replication-factor 1

Uses the Kafka Admin API directly (no shell script needed). Safe to re-run —
an already-existing topic is reported and skipped rather than erroring out.
"""

import argparse
import sys

from confluent_kafka.admin import AdminClient, NewTopic
from confluent_kafka import KafkaException


def create_topics(bootstrap_servers, topics, partitions, replication_factor):
    admin = AdminClient({"bootstrap.servers": bootstrap_servers})

    existing = admin.list_topics(timeout=10).topics
    new_topics = [
        NewTopic(name, num_partitions=partitions, replication_factor=replication_factor)
        for name in topics
        if name not in existing
    ]
    already_present = [name for name in topics if name in existing]

    for name in already_present:
        print(f"[create_topics] '{name}' already exists — skipping")

    if not new_topics:
        print("[create_topics] nothing to create")
        return

    futures = admin.create_topics(new_topics)

    for name, future in futures.items():
        try:
            future.result()  # raises on failure
            print(f"[create_topics] created '{name}' "
                  f"(partitions={partitions}, replication_factor={replication_factor})")
        except KafkaException as e:
            print(f"[create_topics] FAILED to create '{name}': {e}", file=sys.stderr)
            raise


def main():
    ap = argparse.ArgumentParser(description="Create the qsr.orders / qsr.payments Kafka topics")
    ap.add_argument("--bootstrap-servers", default="localhost:9092")
    ap.add_argument("--topics", nargs="+", default=["qsr.orders", "qsr.payments"])
    ap.add_argument("--partitions", type=int, default=3)
    ap.add_argument("--replication-factor", type=int, default=1)
    args = ap.parse_args()

    create_topics(args.bootstrap_servers, args.topics, args.partitions, args.replication_factor)


if __name__ == "__main__":
    main()