#!/usr/bin/env python3
"""
delete_topics.py — Python equivalent of:

    kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic qsr.orders
    kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic qsr.payments

Uses the Kafka Admin API directly. Safe to re-run — a topic that doesn't
exist is reported and skipped rather than erroring out.
"""

import argparse
import sys

from confluent_kafka.admin import AdminClient
from confluent_kafka import KafkaException


def delete_topics(bootstrap_servers, topics):
    admin = AdminClient({"bootstrap.servers": bootstrap_servers})

    existing = admin.list_topics(timeout=10).topics
    to_delete = [name for name in topics if name in existing]
    missing = [name for name in topics if name not in existing]

    for name in missing:
        print(f"[delete_topics] '{name}' does not exist — skipping")

    if not to_delete:
        print("[delete_topics] nothing to delete")
        return

    futures = admin.delete_topics(to_delete, operation_timeout=30)

    for name, future in futures.items():
        try:
            future.result()  # raises on failure
            print(f"[delete_topics] deleted '{name}'")
        except KafkaException as e:
            print(f"[delete_topics] FAILED to delete '{name}': {e}", file=sys.stderr)
            raise


def main():
    ap = argparse.ArgumentParser(description="Delete the qsr.orders / qsr.payments Kafka topics")
    ap.add_argument("--bootstrap-servers", default="localhost:9092")
    ap.add_argument("--topics", nargs="+", default=["qsr.orders", "qsr.payments"])
    ap.add_argument("--yes", action="store_true", help="skip the confirmation prompt")
    args = ap.parse_args()

    if not args.yes:
        answer = input(f"Delete topics {args.topics} on {args.bootstrap_servers}? "
                        f"This permanently removes all messages. [y/N] ")
        if answer.strip().lower() != "y":
            print("[delete_topics] aborted")
            return

    delete_topics(args.bootstrap_servers, args.topics)


if __name__ == "__main__":
    main()