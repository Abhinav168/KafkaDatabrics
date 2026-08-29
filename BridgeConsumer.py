#!/usr/bin/env python3
"""
bridge_consumer.py — long-running daemon: Kafka -> Databricks Unity Catalog Volume.

Start it once and leave it running for the whole session:

    python bridge_consumer.py --group-id qsr-bridge --batch-size 50 --flush-seconds 10

Loop, forever, until you Ctrl+C it (or --crash-after-upload fires deliberately):
  1. Poll qsr.orders and qsr.payments.
  2. Buffer records in memory, per topic.
  3. When a topic's buffer hits --batch-size records OR --flush-seconds elapses,
     serialise it as newline-delimited JSON.
  4. Upload that batch as ONE new, uniquely-named file to the matching Volume path.
  5. Commit Kafka offsets for exactly the records just uploaded.
  6. Go back to step 1.

Credentials (DATABRICKS_HOST, DATABRICKS_TOKEN) come from the environment or a
.env file — never hardcode them, never commit them.
"""

import argparse
import io
import json
import os
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import Consumer, TopicPartition
from databricks.sdk import WorkspaceClient
from dotenv import load_dotenv

# Load this project's .env without overwriting values supplied by the shell/IDE.
# Keeping the path relative to this file means the script works from any cwd.
load_dotenv(dotenv_path=Path(__file__).resolve().parent / ".env")

TOPICS = ["qsr.orders", "qsr.payments"]
TOPIC_DIR = {"qsr.orders": "orders", "qsr.payments": "payments"}


# --------------------------------------------------------------------------
# Databricks Volume upload
# --------------------------------------------------------------------------

def get_workspace_client():
    host = os.environ.get("DATABRICKS_HOST")
    token = os.environ.get("DATABRICKS_TOKEN")
    if not host or not token:
        raise SystemExit(
            "DATABRICKS_HOST and DATABRICKS_TOKEN must be set "
            "(export them, or put them in a .env file)."
        )
    return WorkspaceClient(host=host, token=token)


def volume_dir_for(base_path, topic):
    return f"{base_path.rstrip('/')}/{TOPIC_DIR[topic]}"


def make_filename(topic):
    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    return f"{topic}-{ts}-{uuid.uuid4().hex[:8]}.json"


def upload_batch(w, volume_dir, filename, ndjson_bytes):
    # overwrite=False is deliberate: an overwrite here is a silent data-loss bug.
    w.files.upload(f"{volume_dir}/{filename}", io.BytesIO(ndjson_bytes), overwrite=False)


# --------------------------------------------------------------------------
# Offset helpers
# --------------------------------------------------------------------------

def highest_offsets(msgs):
    """One committable TopicPartition per (topic, partition), offset = last-seen + 1."""
    best = {}
    for m in msgs:
        key = (m.topic(), m.partition())
        if key not in best or m.offset() > best[key]:
            best[key] = m.offset()
    return [TopicPartition(t, p, off + 1) for (t, p), off in best.items()]


def fmt_offsets(offsets):
    return ", ".join(f"{tp.topic}[{tp.partition}]->{tp.offset}" for tp in offsets)


# --------------------------------------------------------------------------
# Main daemon
# --------------------------------------------------------------------------

def main():
    ap = argparse.ArgumentParser(description="Kafka -> Databricks Volume bridge daemon")
    ap.add_argument(
        "--bootstrap-servers",
        default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        help="Kafka bootstrap servers (default: KAFKA_BOOTSTRAP_SERVERS or localhost:9092)",
    )
    ap.add_argument(
        "--group-id",
        default=os.getenv("KAFKA_GROUP_ID"),
        help="Kafka consumer group (default: KAFKA_GROUP_ID)",
    )
    ap.add_argument("--batch-size", type=int, default=50, help="flush after N buffered records")
    ap.add_argument("--flush-seconds", type=float, default=10.0, help="flush at least every S seconds")
    ap.add_argument("--from-beginning", action="store_true", help="start at earliest offset for a new group")
    ap.add_argument("--crash-after-upload", action="store_true",
                     help="exit right after an upload succeeds, before the offset commit — "
                          "simulates the at-least-once failure window from Section 5.4")
    ap.add_argument("--volume-base-path",
                     default=os.environ.get("DATABRICKS_VOLUME_PATH",
                                             "/Volumes/qsr_stream_cat/qsr_stream/landing"))
    args = ap.parse_args()

    if not args.group_id:
        ap.error("--group-id is required unless KAFKA_GROUP_ID is set in the environment or project .env")

    w = get_workspace_client()

    conf = {
        "bootstrap.servers": args.bootstrap_servers,
        "group.id": args.group_id,
        "enable.auto.commit": False,  # we commit explicitly, after upload — never before
        "auto.offset.reset": "earliest" if args.from_beginning else "latest",
    }
    consumer = Consumer(conf)
    consumer.subscribe(TOPICS)

    buffers = {t: [] for t in TOPICS}       # decoded JSON strings, ready to join
    buffer_msgs = {t: [] for t in TOPICS}   # raw Message objects, for offset tracking
    last_flush = {t: time.monotonic() for t in TOPICS}

    print(f"[bridge] starting. group={args.group_id} batch_size={args.batch_size} "
          f"flush_seconds={args.flush_seconds} from_beginning={args.from_beginning} "
          f"crash_after_upload={args.crash_after_upload}")
    print(f"[bridge] volume base path: {args.volume_base_path}")
    print("[bridge] Ctrl+C to stop cleanly (flushes any partial buffers first).")

    def flush_topic(topic):
        records = buffers[topic]
        msgs = buffer_msgs[topic]
        if not records:
            return

        ndjson = "\n".join(records) + "\n"
        filename = make_filename(topic)
        vdir = volume_dir_for(args.volume_base_path, topic)

        # Step 4: upload as one complete, uniquely-named file.
        upload_batch(w, vdir, filename, ndjson.encode("utf-8"))
        print(f"[bridge] FLUSH  topic={topic:<13} records={len(records):<4} "
              f"file={filename}")

        if args.crash_after_upload:
            print("[bridge] --crash-after-upload: exiting BEFORE the offset commit. "
                  "These records are now durably in the Volume but NOT committed — "
                  "restarting the bridge will re-consume and re-upload them as a "
                  "NEW file. That new file is the duplicate you'll trace in Task 5.3.")
            consumer.close()
            sys.exit(1)

        # Step 5: commit offsets ONLY for the records just uploaded, after the
        # upload has already succeeded.
        offsets = highest_offsets(msgs)
        consumer.commit(offsets=offsets, asynchronous=False)
        print(f"[bridge] COMMIT topic={topic:<13} offsets={fmt_offsets(offsets)}")

        buffers[topic] = []
        buffer_msgs[topic] = []
        last_flush[topic] = time.monotonic()

    try:
        while True:
            msg = consumer.poll(timeout=1.0)  # Step 1: poll
            now = time.monotonic()

            if msg is not None:
                if msg.error():
                    print(f"[bridge] consumer error: {msg.error()}", file=sys.stderr)
                else:
                    topic = msg.topic()
                    buffers[topic].append(msg.value().decode("utf-8"))  # Step 2: buffer
                    buffer_msgs[topic].append(msg)
                    if len(buffers[topic]) >= args.batch_size:
                        flush_topic(topic)  # Step 3/4/5: size-triggered flush

            for topic in TOPICS:  # Step 3: time-triggered flush
                if buffers[topic] and (now - last_flush[topic]) >= args.flush_seconds:
                    flush_topic(topic)

    except KeyboardInterrupt:
        print("\n[bridge] shutting down, flushing any partial buffers...")
        for topic in TOPICS:
            flush_topic(topic)
        consumer.close()
        print("[bridge] stopped cleanly.")


if __name__ == "__main__":
    main()
