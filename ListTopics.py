#!/usr/bin/env python3
"""
list_topics.py — list every topic on the broker (with partition/replica
counts), and optionally dump the messages sitting in one or more of them.

Topics only:
    python list_topics.py

Topics + messages (from the beginning, all topics):
    python list_topics.py --messages

Messages from specific topics only, most recent 20 each:
    python list_topics.py --messages --topics qsr.orders qsr.payments --max-messages 20

Uses a fresh, throwaway consumer group each run, so it never disturbs your
real consumers' (e.g. bridge_consumer.py's) committed offsets.
"""

import argparse
import json
import sys
import time
import uuid

from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.admin import AdminClient


def list_topics(admin, bootstrap_servers):
    metadata = admin.list_topics(timeout=10)
    topics = sorted(metadata.topics.items())

    if not topics:
        print(f"[list_topics] no topics found on {bootstrap_servers}")
        return []

    print(f"[list_topics] {len(topics)} topic(s) on {bootstrap_servers}:\n")
    print(f"{'TOPIC':<30} {'PARTITIONS':<12} {'REPLICATION FACTOR'}")
    for name, meta in topics:
        if meta.error is not None:
            print(f"{name:<30} <error: {meta.error}>")
            continue
        n_partitions = len(meta.partitions)
        # replication factor = replica count of the first partition (assumes uniform RF)
        first_partition = next(iter(meta.partitions.values()))
        rf = len(first_partition.replicas)
        print(f"{name:<30} {n_partitions:<12} {rf}")

    return [name for name, _ in topics]


def dump_messages(bootstrap_servers, topics, from_beginning, max_messages, idle_timeout):
    group_id = f"list-topics-{uuid.uuid4().hex[:8]}"  # throwaway group, never reused
    conf = {
        "bootstrap.servers": bootstrap_servers,
        "group.id": group_id,
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest" if from_beginning else "latest",
    }
    consumer = Consumer(conf)
    consumer.subscribe(topics)

    print(f"\n[list_topics] dumping messages from {topics} "
          f"(from_beginning={from_beginning}, max_per_topic={max_messages}, "
          f"stopping after {idle_timeout}s with no new messages)...\n")

    counts = {t: 0 for t in topics}
    last_message_time = time.monotonic()

    try:
        while True:
            if time.monotonic() - last_message_time > idle_timeout:
                print(f"[list_topics] no messages for {idle_timeout}s, stopping")
                break
            if max_messages and all(counts[t] >= max_messages for t in topics):
                print("[list_topics] max-messages reached for every topic, stopping")
                break

            msg = consumer.poll(timeout=1.0)
            if msg is None:
                continue
            if msg.error():
                print(f"[list_topics] consumer error: {msg.error()}", file=sys.stderr)
                continue

            topic = msg.topic()
            if max_messages and counts[topic] >= max_messages:
                continue

            last_message_time = time.monotonic()
            counts[topic] += 1

            key = msg.key().decode("utf-8") if msg.key() else None
            raw_value = msg.value().decode("utf-8") if msg.value() else None
            try:
                value = json.dumps(json.loads(raw_value), indent=None) if raw_value else None
            except (json.JSONDecodeError, TypeError):
                value = raw_value  # not JSON — print as-is

            print(f"[{topic}] partition={msg.partition()} offset={msg.offset()} "
                  f"key={key} value={value}")

    except KeyboardInterrupt:
        print("\n[list_topics] interrupted")
    finally:
        consumer.close()

    print(f"\n[list_topics] totals: " + ", ".join(f"{t}={counts[t]}" for t in topics))


def main():
    ap = argparse.ArgumentParser(description="List Kafka topics and (optionally) their messages")
    ap.add_argument("--bootstrap-servers", default="localhost:9092")
    ap.add_argument("--topics", nargs="+", default=None,
                     help="specific topics to inspect (default: all topics on the broker)")
    ap.add_argument("--messages", action="store_true", help="also dump each topic's messages")
    ap.add_argument("--from-beginning", action="store_true", default=True,
                     help="read from the earliest offset (default: on)")
    ap.add_argument("--latest-only", dest="from_beginning", action="store_false",
                     help="read only newly-arriving messages instead of from the beginning")
    ap.add_argument("--max-messages", type=int, default=0,
                     help="stop each topic after N messages (0 = unlimited, bounded by --idle-timeout)")
    ap.add_argument("--idle-timeout", type=float, default=5.0,
                     help="stop after this many seconds with no new messages (default 5)")
    args = ap.parse_args()

    admin = AdminClient({"bootstrap.servers": args.bootstrap_servers})
    all_topics = list_topics(admin, args.bootstrap_servers)

    if not args.messages:
        return

    topics_to_dump = args.topics if args.topics else [t for t in all_topics if not t.startswith("__")]
    if not topics_to_dump:
        print("[list_topics] no topics to dump messages from")
        return

    missing = [t for t in topics_to_dump if t not in all_topics]
    if missing:
        print(f"[list_topics] WARNING: not found on broker, skipping: {missing}", file=sys.stderr)
        topics_to_dump = [t for t in topics_to_dump if t in all_topics]

    if topics_to_dump:
        dump_messages(args.bootstrap_servers, topics_to_dump, args.from_beginning,
                       args.max_messages, args.idle_timeout)


if __name__ == "__main__":
    main()